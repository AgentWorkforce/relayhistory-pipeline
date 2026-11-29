/**
 * W2 wave-1 option (c), read side (c2): ReadApiDeps.orgSearchExclusion wired into the read API routes. Offline,
 * synthetic. Both path choices of GET /v1/sessions/:sessionId/events are set explicitly per fixture (partial or not,
 * with or without a state row, with stale rows), never assumed from the producer. "History calls" are counted by a
 * contract client that falls back only on a 501 (Cloud's acceptance is b1's, separately).
 */
import { describe, expect, test } from "bun:test";
import { createReadApi, SEARCH_EXCLUDED_ROUTES, type ReadApiDeps } from "../app.ts";
import type { PartialCanonicalDeps } from "../partial-canonical.ts";
import type { ClickHouseClient } from "../../session-pipeline/vendor/search-index/clickhouse.ts";
import { memoryLiveness } from "./support.ts";

const tenant = { orgId: "org-a", workspaceId: "ws-a" };
const FLOOR = Date.parse("2026-11-08T22:02:00Z");
const NEW = FLOOR + 3_600_000;
const STALE = "stale-indexed-content";
const CANON = "synthetic-canonical-content";

interface Options {
  /** Partial (needs_full=1) state row for the session; false = not partial. */
  partial?: boolean;
  /** Whether ClickHouse holds (stale) rows for the session. */
  staleRows?: boolean;
  enrolled?: boolean | "throw";
  /** The fallback dep; `wired` = its W2 visibility authority is wired. */
  pc?: false | { wired: boolean };
  operatorFenced?: boolean;
  exclusion?: boolean;
}

function fixture(o: Options = {}) {
  const counts = { indexQueries: 0, reads: 0, lookups: 0, historyCalls: 0 };
  const cand = { ts_ms: NEW + 1000, session_id: "sess", source: "codex", machine_id: "m-1", kind: "message", event_id: "indexed-1" };
  const newest = [{ ...cand, org_id: "org-a", workspace_id: "ws-a", type: "assistant", user_id: "u-1", actor_name: "", actor_role: "", subagent_id: "", project_id: "", task_title: "", task_ref: "", tags: [], files_touched: [], tool_name: "", tool_status: "", content: STALE, in_budget: 1, origin: "canonical", origin_claim_token: "" }];
  const ch: ClickHouseClient = {
    database: "relay_search", async command() {}, async insert() {},
    async select<T>(query: string) {
      if (query.includes("search_ingest_session_state")) return (o.partial ? [{ session_id: "sess" }] : []) as T[];
      counts.indexQueries++;
      if (!o.staleRows) return [] as T[];
      return (query.includes("bytes_before") ? newest : [cand]) as T[];
    },
  };
  const mem = memoryLiveness({ createdAt: { "codex\u0000sess": NEW } });
  const deps: ReadApiDeps = {
    verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }),
    ch, liveness: mem.liveness, completeSinceMs: FLOOR, log: () => {},
  };
  if (o.exclusion !== false && o.enrolled !== undefined)
    deps.orgSearchExclusion = async () => { counts.lookups++; if (o.enrolled === "throw") throw new Error("synthetic enrollment outage"); return o.enrolled === true; };
  if (o.pc) {
    const pc: PartialCanonicalDeps = {
      events: { source: async () => { counts.reads++; return { rows: [{ table: "convergence_events", row: { session_id: "sess", source: "codex", event_id: "canon-1", machine_id: "machine", kind: "history", type: "assistant", ts: "2026-11-09T10:00:01.000Z", content: CANON, user_id: "u" } }], legacyCoverage: null, exists: true, generation: "b".repeat(64) }; } },
      workspaces: "*",
      sources: async () => [{ org_id: "org-a", workspace_id: "ws-a", harness: "codex", session_ids: ["sess"], canonical_ids: [] }],
      deadlineMs: 3000,
      operatorFence: async () => o.operatorFenced === true,
      ...(o.pc.wired ? { visibilityWired: true } : {}),
    };
    deps.canonicalEventsPartial = pc;
  }
  if (o.operatorFenced && !o.pc) deps.operatorErased = async () => true;
  const app = createReadApi(deps);
  const get = async (path: string) => {
    const r = await app.request(path, { headers: { authorization: "Bearer synthetic", "x-correlation-id": "corr-x" } });
    const text = await r.text();
    if (r.status === 501) counts.historyCalls++;
    return { status: r.status, text, headers: [...r.headers.entries()].sort(), body: JSON.parse(text) as Record<string, any> };
  };
  return { deps, counts, get };
}

const EVENTS = "/v1/sessions/sess/events?workspace=ws-a&source=codex";
const EXCLUDED = { code: "search_excluded", message: "not served for this organization", reason: "org_enrolled" };
const UNAVAILABLE = { code: "backend_unavailable", message: "read backend unavailable", reason: "enrollment_unavailable" };
const NO_AUTHORITY = { code: "backend_unavailable", message: "read backend unavailable", reason: "visibility_unavailable" };
const noContent = (text: string) => !text.includes(STALE) && !text.includes(CANON);

describe("GET /v1/sessions/:sessionId/events: the ordinary index path", () => {
  test.each([
    ["no state row, no index rows", false],
    ["no state row, stale index rows", true],
  ] as const)("enrolled, %s: 409 search_excluded, zero index queries, no content, zero History", async (_n, staleRows) => {
    const f = fixture({ enrolled: true, partial: false, staleRows });
    const r = await f.get(EVENTS);
    expect([r.status, r.body.error, noContent(r.text)]).toEqual([409, EXCLUDED, true]);
    expect([f.counts.indexQueries, f.counts.historyCalls]).toEqual([0, 0]);
  });

  test("enrollment lookup fails: 503 enrollment_unavailable, zero index queries, zero History", async () => {
    const f = fixture({ enrolled: "throw", staleRows: true });
    const r = await f.get(EVENTS);
    expect([r.status, r.body.error, noContent(r.text), f.counts.indexQueries, f.counts.historyCalls]).toEqual([503, UNAVAILABLE, true, 0, 0]);
  });

  test("unenrolled positive control: the index page is served", async () => {
    const f = fixture({ enrolled: false, staleRows: true });
    const r = await f.get(EVENTS);
    expect(r.status).toBe(200);
    expect(r.body.events.map((e: any) => e.content)).toEqual([STALE]);
  });

  test("a search cursor page of an enrolled org is refused too (continuation never bypasses)", async () => {
    const { encodeCursor } = await import("../cursor.ts");
    const cursor = encodeURIComponent(encodeCursor({ tsMs: NEW, sessionId: "sess", source: "codex", machineId: "m-1", kind: "message", eventId: "e-0" }));
    const f = fixture({ enrolled: true, staleRows: true });
    const r = await f.get(`${EVENTS}&cursor=${cursor}`);
    expect([r.status, r.body.error, f.counts.indexQueries]).toEqual([409, EXCLUDED, 0]);
  });

  test("operator fence keeps precedence on the index path (self-host middleware): 404, the lookup is not asked", async () => {
    const f = fixture({ enrolled: true, staleRows: true, operatorFenced: true });
    const r = await f.get(EVENTS);
    expect([r.status, r.body.error.code, f.counts.lookups, f.counts.indexQueries]).toEqual([404, "not_found", 0, 0]);
  });
});

describe("GET /v1/sessions/:sessionId/events: the partial-canonical path (session partial)", () => {
  test("enrolled with the W2 visibility authority wired: served from canonical objects", async () => {
    const f = fixture({ enrolled: true, partial: true, pc: { wired: true } });
    const r = await f.get(EVENTS);
    expect([r.status, r.body.events.map((e: any) => e.content), f.counts.reads, f.counts.indexQueries]).toEqual([200, [CANON], 1, 0]);
  });

  test("enrolled WITHOUT the authority wired: 503 visibility_unavailable before any object read", async () => {
    const f = fixture({ enrolled: true, partial: true, pc: { wired: false }, staleRows: true });
    const r = await f.get(EVENTS);
    expect([r.status, r.body.error, noContent(r.text), f.counts.reads, f.counts.indexQueries, f.counts.historyCalls]).toEqual([503, NO_AUTHORITY, true, 0, 0, 0]);
  });

  test("enrollment lookup fails: 503 enrollment_unavailable before any object read", async () => {
    const f = fixture({ enrolled: "throw", partial: true, pc: { wired: true } });
    const r = await f.get(EVENTS);
    expect([r.status, r.body.error, f.counts.reads, f.counts.historyCalls]).toEqual([503, UNAVAILABLE, 0, 0]);
  });

  test("unenrolled, authority not wired: served exactly as before (control)", async () => {
    const f = fixture({ enrolled: false, partial: true, pc: { wired: false } });
    const r = await f.get(EVENTS);
    expect([r.status, f.counts.reads]).toEqual([200, 1]);
  });

  test("operator fence keeps precedence: 404 session_fenced, the lookup is not asked, no read", async () => {
    const f = fixture({ enrolled: true, partial: true, pc: { wired: true }, operatorFenced: true });
    const r = await f.get(EVENTS);
    expect([r.status, r.body.error.code, f.counts.lookups, f.counts.reads]).toEqual([404, "session_fenced", 0, 0]);
  });
});

describe("every listed derived route", () => {
  const concrete = (p: string) => p.replace(":sessionId", "sess").replace("/*", "/topic-1");
  const PATHS = [...new Set(SEARCH_EXCLUDED_ROUTES.map(concrete))].map((p) => `${p}?workspace=ws-a&source=codex`);

  test("the list covers the inventory's routes (docs/design/org-bridge-gate.md, Wave 1 option (c))", () => {
    expect([...SEARCH_EXCLUDED_ROUTES].sort()).toEqual([
      "/v1/coordination/advisories", "/v1/coordination/advisories/*", "/v1/coordination/overlaps", "/v1/delivery/records",
      "/v1/digest/daily", "/v1/events", "/v1/relayfacts", "/v1/relayfacts/*", "/v1/session-intel/workspace",
      "/v1/sessions/:sessionId/analysis", "/v1/sessions/:sessionId/catalog", "/v1/sessions/:sessionId/metadata",
      "/v1/sessions/:sessionId/summary", "/v1/sessions/:sessionId/timing", "/v1/sessions/:sessionId/turns",
      "/v1/sessions/output", "/v1/sessions/summaries/search",
    ].sort());
  });

  test("enrolled: each answers 409 search_excluded, no content, zero index queries, zero History", async () => {
    for (const path of PATHS) {
      const f = fixture({ enrolled: true, staleRows: true });
      const r = await f.get(path);
      expect([path, r.status, r.body.error, noContent(r.text), f.counts.indexQueries, f.counts.historyCalls]).toEqual([path, 409, EXCLUDED, true, 0, 0]);
    }
  });

  test("lookup failure: each answers 503 enrollment_unavailable", async () => {
    for (const path of PATHS) {
      const f = fixture({ enrolled: "throw" });
      const r = await f.get(path);
      expect([path, r.status, r.body.error]).toEqual([path, 503, UNAVAILABLE]);
    }
  });

  test("unenrolled, and the dep absent: every route answers byte-identically to the app without the dep", async () => {
    for (const path of [...PATHS, EVENTS, "/v1/sessions?workspace=ws-a", "/v1/sessions/titles?workspace=ws-a&key=codex:sess"]) {
      const without = await fixture({ staleRows: true }).get(path);
      const unenrolled = await fixture({ enrolled: false, staleRows: true }).get(path);
      expect([path, unenrolled.status, unenrolled.headers, unenrolled.text]).toEqual([path, without.status, without.headers, without.text]);
    }
  });

  test("directory routes are not excluded (disposition is the lander's): the lookup is never asked", async () => {
    for (const path of ["/v1/sessions?workspace=ws-a", "/v1/sessions/activity?workspace=ws-a", "/v1/sessions/users?workspace=ws-a", "/v1/sessions/sess/sources?workspace=ws-a"]) {
      const f = fixture({ enrolled: true });
      await f.get(path);
      expect([path, f.counts.lookups]).toEqual([path, 0]);
    }
  });
});
