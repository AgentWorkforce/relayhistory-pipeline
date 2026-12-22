/**
 * READ_API_LAGGING_AS_COMPLETE (self-host service only, default off): a session the search state lists as lagging
 * (its newest complete pass certified lag-safe for its current pointers, SearchProjectionState.partials `lagging`) is
 * answered from the index and reported, never left out; partial sessions are still left out (skip) or refused
 * (refuse, session open). Off: the state is never asked for lagging and every answer is unchanged. Strict parse,
 * entry gates, the Worker refusal and the startup grant check. No database or network: the state is a stub.
 */
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import type { SearchHit, SearchIndexAdapter, SearchQuery } from "@rhc/search-index/contracts.ts";
import { createReadApi } from "../app.ts";
import { LAGGING_MAX_AGE_MS_DEFAULT, READ_API_LAGGING_AS_COMPLETE, READ_API_LAGGING_MAX_AGE_MS, laggingAsCompleteFlag, parseLaggingMaxAgeMs } from "../config.ts";
import { assertLaggingReadable, laggingAsComplete } from "../lambda.ts";
import type { Liveness } from "../page.ts";
import type { SearchServiceBinding } from "../../session-pipeline/search-adapter.ts";
import { handle, type Env } from "../../../packages/session-read-worker/src/index.ts";

const tenant = { orgId: "org-a", workspaceId: "ws-a" };
const liveness: Liveness = { async erased() { return new Set(); }, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: 1 }; }, async livePointerSessions(_o, _w, ids) { return new Set(ids); } };
const hit = (n: number, sessionId = "s"): SearchHit => ({ ...tenant, tsMs: n, sessionId, source: "codex", machineId: "m", eventId: `e${n}`, kind: "history", type: "history", userId: "u", actorName: "", actorRole: "", subagentId: "", projectId: "", taskTitle: "", taskRef: "{}", tags: [], filesTouched: [], toolName: "", toolStatus: "", content: "content" });

type Answer = { sessions: string[]; overflow: boolean; lagging?: string[] };
function rig(answer: Answer, opts: { lagging?: number; skip?: boolean } = {}) {
  const asked: Array<{ lagging?: { maxAgeMs: number } }> = [];
  const queries: SearchQuery[] = [];
  const adapter: SearchServiceBinding = {
    index: { query: async (q: SearchQuery) => { queries.push(q); return { hits: [hit(2, "s-lag"), hit(1, "s-ok")].filter((h) => !q.sessionId || h.sessionId === q.sessionId) }; } } as unknown as SearchIndexAdapter,
    state: { async fromMs() { return 0; }, async record() {}, async partials(_t, o) { asked.push(o); return answer; } },
  };
  const logs: Record<string, unknown>[] = [];
  const app = createReadApi({
    adapter, liveness, completeSinceMs: 0, verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }), log: (f) => logs.push(f),
    ...(opts.skip === false ? {} : { searchSkipsPartialSessions: true }),
    ...(opts.lagging !== undefined ? { laggingMaxAgeMs: opts.lagging } : {}),
  });
  const get = (path: string) => app.request(path, { headers: { authorization: "Bearer synthetic" } });
  return { get, asked, queries, logs };
}

describe("lagging search answers", () => {
  test("off: the state is never asked for lagging; answers unchanged", async () => {
    const r = rig({ sessions: [], overflow: false });
    const res = await r.get("/v1/events?workspace=ws-a&q=x&limit=10");
    expect(res.status).toBe(200);
    expect((await res.json() as any).incomplete).toBeUndefined();
    expect(r.asked.every((o) => o.lagging === undefined)).toBe(true);
  });

  test("skip: a lagging session is answered (not excluded) and reported; the header names it", async () => {
    const r = rig({ sessions: [], overflow: false, lagging: ["s-lag"] }, { lagging: 900_000 });
    const res = await r.get("/v1/events?workspace=ws-a&q=x&limit=10");
    expect(res.status).toBe(200);
    expect(res.headers.get("X-Sessions-Read-Incomplete")).toBe("lagging");
    const body = await res.json() as any;
    expect(body.incomplete).toEqual({ reason: "lagging", sessions: ["s-lag"] });
    expect(body.events.map((e: { sessionId: string }) => e.sessionId)).toContain("s-lag");
    expect(r.queries.every((q) => !("excludeSessionIds" in q))).toBe(true);
    expect(r.asked.every((o) => o.lagging?.maxAgeMs === 900_000)).toBe(true);
    expect(r.logs.find((l) => l.reason === "lagging_served")).toMatchObject({ lagging_sessions: 1, excluded_sessions: 0 });
    expect(JSON.stringify(r.logs)).not.toContain("s-lag");
  });

  test("skip: partial sessions are still left out; lagging ones are listed beside them", async () => {
    const r = rig({ sessions: ["s-part"], overflow: false, lagging: ["s-lag"] }, { lagging: 900_000 });
    const body = await (await r.get("/v1/events?workspace=ws-a&q=x&limit=10")).json() as any;
    expect(body.incomplete).toEqual({ reason: "session_partial", sessions: ["s-part"], lagging: ["s-lag"] });
    expect(r.queries.every((q) => JSON.stringify(q.excludeSessionIds) === JSON.stringify(["s-part"]))).toBe(true);
  });

  test("refuse: a lagging session no longer refuses the search; a partial one still does", async () => {
    const ok = rig({ sessions: [], overflow: false, lagging: ["s-lag"] }, { lagging: 900_000, skip: false });
    const res = await ok.get("/v1/events?workspace=ws-a&q=x&limit=10");
    expect(res.status).toBe(200);
    expect((await res.json() as any).incomplete).toEqual({ reason: "lagging", sessions: ["s-lag"] });
    const refused = rig({ sessions: ["s-part"], overflow: false, lagging: ["s-lag"] }, { lagging: 900_000, skip: false });
    expect((await refused.get("/v1/events?workspace=ws-a&q=x&limit=10")).status).toBe(501);
  });

  test("CORS exposes X-Sessions-Read-Incomplete with lagging on, in refuse mode too; off, unchanged", async () => {
    const build = (lagging?: number) => createReadApi({
      adapter: { index: { query: async () => ({ hits: [] }) } as unknown as SearchIndexAdapter, state: { async fromMs() { return 0; }, async record() {}, async partials() { return { sessions: [], overflow: false, lagging: [] }; } } },
      liveness, completeSinceMs: 0, verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }), log: () => {},
      corsAllowedOrigins: new Set(["https://app.example.test"]), ...(lagging !== undefined ? { laggingMaxAgeMs: lagging } : {}),
    });
    const expose = async (lagging?: number) => (await build(lagging).request("/v1/events?workspace=ws-a&q=x&limit=1",
      { headers: { authorization: "Bearer synthetic", origin: "https://app.example.test" } })).headers.get("access-control-expose-headers") ?? "";
    expect(await expose(900_000)).toContain("X-Sessions-Read-Incomplete");
    expect(await expose()).not.toContain("X-Sessions-Read-Incomplete");
  });

  test("session open: a lagging session opens from the index; a partial one is still refused", async () => {
    const lag = rig({ sessions: [], overflow: false, lagging: ["s-lag"] }, { lagging: 900_000 });
    expect((await lag.get("/v1/sessions/s-lag/events?workspace=ws-a")).status).toBe(200);
    const part = rig({ sessions: ["s-lag"], overflow: false, lagging: [] }, { lagging: 900_000 });
    expect((await part.get("/v1/sessions/s-lag/events?workspace=ws-a")).status).toBe(501);
  });

  test("session reads of a lagging session carry the marker and header, as the list does (review m1)", async () => {
    for (const path of ["/v1/sessions/s-lag/events?workspace=ws-a", "/v1/events?workspace=ws-a&session=s-lag"]) {
      const r = rig({ sessions: [], overflow: false, lagging: ["s-lag"] }, { lagging: 900_000 });
      const res = await r.get(path);
      expect(res.status, path).toBe(200);
      expect(res.headers.get("X-Sessions-Read-Incomplete"), path).toBe("lagging");
      const body = await res.json() as any;
      expect(body.incomplete, path).toEqual({ reason: "lagging", sessions: ["s-lag"] });
      expect(body.events.length, path).toBeGreaterThan(0);
      expect(r.logs.find((l) => l.reason === "lagging_served"), path).toMatchObject({ lagging_sessions: 1 });
      // Complete (not lagging): no marker, unchanged.
      const plain = rig({ sessions: [], overflow: false, lagging: [] }, { lagging: 900_000 });
      const ok = await plain.get(path);
      expect(ok.headers.get("X-Sessions-Read-Incomplete"), path).toBeNull();
      expect((await ok.json() as any).incomplete, path).toBeUndefined();
    }
  });

  test("a state that does not answer lagging when asked, or answers it malformed, is unavailable (503), never complete", async () => {
    for (const answer of [{ sessions: [], overflow: false }, { sessions: [], overflow: false, lagging: [""] }, { sessions: [], overflow: false, lagging: "s" as never }] as Answer[]) {
      const r = rig(answer, { lagging: 900_000 });
      expect((await r.get("/v1/events?workspace=ws-a&q=x&limit=10")).status).toBe(503);
    }
  });
});

describe("READ_API_LAGGING_AS_COMPLETE parsing and gates", () => {
  const env = (on?: string, age?: string) => ({ ...(on === undefined ? {} : { [READ_API_LAGGING_AS_COMPLETE]: on }), ...(age === undefined ? {} : { [READ_API_LAGGING_MAX_AGE_MS]: age }) }) as NodeJS.ProcessEnv;
  test("strict: unset/''/false off, true on; the age defaults to 15 min within 1 min..6 h; never echoes", () => {
    for (const v of [undefined, "", "false"]) expect(laggingAsCompleteFlag(v)).toBe(false);
    expect(laggingAsCompleteFlag("true")).toBe(true);
    expect(() => laggingAsCompleteFlag("s3cret")).toThrow(`${READ_API_LAGGING_AS_COMPLETE} must be unset, "", "true" or "false"`);
    expect(parseLaggingMaxAgeMs(undefined)).toBe(LAGGING_MAX_AGE_MS_DEFAULT);
    expect(parseLaggingMaxAgeMs("60000")).toBe(60_000);
    for (const bad of ["59999", "21600001", "1e5", " 60000", "s3cret"]) {
      let message = "";
      try { parseLaggingMaxAgeMs(bad); } catch (e) { message = (e as Error).message; }
      expect(message).toContain(READ_API_LAGGING_MAX_AGE_MS);
      expect(message).not.toContain("s3cret");
    }
  });
  test("service: the age when on; the Lambda refuses either setting", () => {
    expect(laggingAsComplete(env(), "service")).toBeUndefined();
    expect(laggingAsComplete(env("true"), "service")).toBe(LAGGING_MAX_AGE_MS_DEFAULT);
    expect(laggingAsComplete(env("true", "120000"), "service")).toBe(120_000);
    expect(laggingAsComplete(env(), "lambda")).toBeUndefined();
    expect(() => laggingAsComplete(env("true"), "lambda")).toThrow("served only by the self-host service");
    expect(() => laggingAsComplete(env(undefined, "120000"), "lambda")).toThrow("served only by the self-host service");
  });
  test("startup: refused unless the read role can read every lag-safe column; a failing check refuses too", async () => {
    await expect(assertLaggingReadable({ query: async () => ({ rows: [{ ok: true }] }) }, "search_index")).resolves.toBeUndefined();
    await expect(assertLaggingReadable({ query: async () => ({ rows: [{ ok: false }] }) }, "search_index")).rejects.toThrow(READ_API_LAGGING_AS_COMPLETE);
    await expect(assertLaggingReadable({ query: async () => { throw new Error("column does not exist"); } }, "search_index")).rejects.toThrow(READ_API_LAGGING_AS_COMPLETE);
    await expect(assertLaggingReadable({ query: async () => ({ rows: [{ ok: true }] }) }, "bad schema")).rejects.toThrow("search state configuration invalid");
  });
});

describe("the read Worker refuses READ_API_LAGGING_AS_COMPLETE", () => {
  afterEach(() => { (console.error as { mockRestore?: () => void }).mockRestore?.(); });
  const base = {
    CLICKHOUSE_URL: "https://ch.test.example", CLICKHOUSE_USER: "u", CLICKHOUSE_PASSWORD: "p", CLICKHOUSE_DATABASE: "d",
    READ_API_ORIGIN: "https://read.test.example", READ_API_COMPLETE_SINCE: "epoch",
    RELAYAUTH_JWKS_URL: "https://auth.test.example/jwks", RELAYAUTH_ISSUER: "https://relayauth.dev",
  };
  const ctx = { waitUntil: () => {}, passThroughOnException: () => {} } as never;
  const overrides = { connect: async () => { throw new Error("no database in this test"); }, fetcher: (async () => new Response("{}", { status: 500 })) as never };
  const status = async (extra: Record<string, string>) =>
    (await handle(new Request("https://read.test.example/v1/sessions/s-1/events?workspace=ws"), { ...base, ...extra } as unknown as Env, ctx, overrides as never)).status;
  test("on, a max age, or a bad value: every request 503 as missing_READ_API_LAGGING_AS_COMPLETE; unset/false served", async () => {
    const errors = spyOn(console, "error").mockImplementation(() => {});
    for (const extra of [{ [READ_API_LAGGING_AS_COMPLETE]: "true" }, { [READ_API_LAGGING_MAX_AGE_MS]: "60000" }, { [READ_API_LAGGING_AS_COMPLETE]: "s3cret" }]) {
      errors.mockClear();
      expect(await status(extra)).toBe(503);
      const lines = errors.mock.calls.map((c) => c.map(String).join(" "));
      expect(lines.some((l) => l.includes("missing_READ_API_LAGGING_AS_COMPLETE"))).toBe(true);
      expect(lines.some((l) => l.includes("s3cret"))).toBe(false);
    }
    for (const extra of [{}, { [READ_API_LAGGING_AS_COMPLETE]: "false" }]) expect(await status(extra)).toBe(401);
  });
});
