/**
 * A read deadline's timeout names the index-backed step it guarded (page.ts DeadlineStep), logged on the 503 as
 * `error_step` beside error_detail "timeout", so a stalled search says whether the coverage check, the partial-session
 * lookup or the index query hung. The response body is unchanged; the detail code stays "timeout". In refuse mode
 * (READ_API_SEARCH_PARTIAL_SESSIONS unset) a coverage or partials timeout is answered 501 session_partial_unbounded,
 * unchanged, so there a 503 timeout is always the index step. No database or network: the adapter is a stub whose one
 * chosen step never answers.
 */
import { describe, expect, test } from "bun:test";
import type { SearchIndexAdapter } from "@rhc/search-index/contracts.ts";
import { createReadApi } from "../app.ts";
import { DEADLINE_STEPS, DeadlineTimeoutError, type DeadlineStep, type Liveness } from "../page.ts";
import type { SearchServiceBinding } from "../../session-pipeline/search-adapter.ts";
import { ERROR_STEP_VALUES, logLine } from "../../shared/log.ts";

const tenant = { orgId: "org-a", workspaceId: "ws-a" };
const liveness: Liveness = { async erased() { return new Set(); }, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: 1 }; }, async livePointerSessions(_o, _w, ids) { return new Set(ids); } };
const never = <T>() => new Promise<T>(() => {});

function rig(hang?: "coverage" | "partials" | "index", skip = true) {
  const adapter: SearchServiceBinding = {
    index: { query: async () => (hang === "index" ? never() : { hits: [] }) } as unknown as SearchIndexAdapter,
    state: {
      async fromMs() { return hang === "coverage" ? never<number>() : 0; },
      async record() {},
      async partials() { return hang === "partials" ? never<{ sessions: string[]; overflow: boolean }>() : { sessions: [], overflow: false }; },
    },
  };
  const logs: Record<string, unknown>[] = [];
  const app = createReadApi({
    adapter, liveness, completeSinceMs: 0, timeoutMs: 25, searchSkipsPartialSessions: skip,
    verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }),
    log: (f) => logs.push(f),
  });
  const get = (path: string) => app.request(path, { headers: { authorization: "Bearer synthetic" } });
  return { get, logs };
}

describe("a read deadline's timeout names its step", () => {
  for (const step of ["coverage", "partials", "index"] as const) {
    test(`${step} hangs: 503, error_detail timeout, error_step ${step}; the body is unchanged`, async () => {
      const { get, logs } = rig(step);
      const r = await get("/v1/events?workspace=ws-a&q=needle&limit=10");
      expect(r.status).toBe(503);
      expect(((await r.json()) as { error: unknown }).error).toEqual({ code: "backend_unavailable", message: "read backend unavailable" });
      const line = logs.find((entry) => entry.reason === "unavailable")!;
      expect(line).toMatchObject({ error_code: "SearchIndexError", error_detail: "timeout", error_step: step, status: 503 });
      // The real log line keeps it (allowlisted, closed set).
      expect(JSON.parse(logLine("info", "session read", line))).toMatchObject({ error_detail: "timeout", error_step: step });
    });
  }

  test("refuse mode: a coverage or partials timeout is still 501 session_partial_unbounded; an index timeout is the 503", async () => {
    for (const step of ["coverage", "partials"] as const) {
      const { get, logs } = rig(step, false);
      expect((await get("/v1/events?workspace=ws-a&q=needle&limit=10")).status).toBe(501);
      expect(logs.some((entry) => entry.reason === "unavailable")).toBe(false);
    }
    const { get, logs } = rig("index", false);
    expect((await get("/v1/events?workspace=ws-a&q=needle&limit=10")).status).toBe(503);
    expect(logs.find((entry) => entry.reason === "unavailable")).toMatchObject({ error_detail: "timeout", error_step: "index" });
  });

  test("nothing hangs: 200 and no error_step", async () => {
    const { get, logs } = rig();
    expect((await get("/v1/events?workspace=ws-a&q=needle&limit=10")).status).toBe(200);
    expect(logs.some((entry) => "error_step" in entry)).toBe(false);
  });

  test("DeadlineTimeoutError stays a SearchIndexError unavailable/timeout (callers match on the detail)", () => {
    const e = new DeadlineTimeoutError("partials");
    expect([e.name, e.code, e.retryable, e.detail, e.step]).toEqual(["SearchIndexError", "unavailable", true, "timeout", "partials"]);
  });

  test("error_step survives the real logLine only as a DeadlineStep; the two sets are equal", () => {
    expect([...ERROR_STEP_VALUES].sort()).toEqual([...DEADLINE_STEPS].sort());
    const line = (v: unknown) => JSON.parse(logLine("info", "session read", { error_step: v })) as Record<string, unknown>;
    for (const v of DEADLINE_STEPS) expect(line(v).error_step).toBe(v satisfies DeadlineStep);
    for (const v of ["Index", "index ", "", "other", "AKIAABCDEFGHIJKLMNOP", 0, true, null, ["index"], { index: 1 }]) {
      expect([v, "error_step" in line(v)]).toEqual([v, false]);
    }
  });
});
