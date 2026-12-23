/**
 * Per-hop timing on read failures (read-timing.ts): a search deadline 503 and the session open's canonical retry
 * line say where the time went (each deadline step, the OpenSearch request's hops and the hop it was in, the
 * request's own event-loop stall, the read pool's queue). Bounded counts and closed values only: the real logLine
 * keeps them and drops anything else. No database or network: fake fetch, fake clock, fake loop-lag and pool.
 */
import { describe, expect, test } from "bun:test";
import { SEARCH_HOP_PHASES, type SearchIndexAdapter } from "@rhc/search-index/contracts.ts";
import { createOpenSearchSearchIndex, type FetchLike } from "@rhc/search-index/opensearch.ts";
import { createReadApi, type ReadApiDeps } from "../app.ts";
import { CanonicalReadError } from "../canonical.ts";
import type { Liveness } from "../page.ts";
import { READ_TIMING_COUNT_FIELDS, ReadTiming, type PoolStats } from "../read-timing.ts";
import type { SearchServiceBinding } from "../../session-pipeline/search-adapter.ts";
import { CANONICAL_REASON_VALUES, OS_PHASE_VALUES, READ_TIMING_FIELDS, logLine } from "../../shared/log.ts";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import type { LoopLag } from "../../shared/loop-lag.ts";

const tenant = { orgId: "org-a", workspaceId: "ws-a" };
const liveness: Liveness = { async erased() { return new Set(); }, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: 1 }; }, async livePointerSessions(_o, _w, ids) { return new Set(ids); } };
const never = <T>() => new Promise<T>(() => {});
const logged = (fields: Record<string, unknown>) => JSON.parse(logLine("info", "session read", fields)) as Record<string, unknown>;
/** A loop-lag stand-in: a fixed stall, whatever the window. */
const fakeLag = (maxMs: number, totalMs: number): LoopLag => ({ now: () => performance.now(), window: () => ({ maxMs, totalMs }), stop() {} });
const pool = (p: PoolStats) => () => p;

describe("ReadTiming", () => {
  test("steps, hops, presend, attempts and the open hop, on its own clock", () => {
    let t = 100;
    const timing = new ReadTiming(undefined, undefined, () => t);
    timing.stepStarted("coverage"); t = 130; timing.stepEnded("coverage");
    timing.stepStarted("index"); t = 135;
    timing.hop("credentials"); t = 140;
    timing.hop("sign"); t = 142;
    timing.hop("gate"); t = 143;
    timing.hop("send"); t = 8_143;
    // The deadline fired while the request was still waiting for headers.
    expect(timing.fields()).toEqual({
      elapsed_ms: 8_043, step_coverage_ms: 30, step_index_ms: 8_013,
      os_phase: "send", os_credentials_ms: 5, os_sign_ms: 2, os_gate_ms: 1, os_send_ms: 8_000,
      os_attempts: 1, os_presend_ms: 13,
    });
  });

  test("a reply that was parsed reads os_phase done; retries are counted and summed", () => {
    let t = 0;
    const timing = new ReadTiming(undefined, undefined, () => t);
    timing.stepStarted("index");
    for (const [phase, after] of [["send", 10], ["body", 2], ["parse", 1], ["done", 0], ["retry_wait", 250], ["send", 20], ["body", 1], ["parse", 1], ["done", 0]] as const) {
      timing.hop(phase); t += after;
    }
    timing.stepEnded("index");
    expect(timing.fields()).toMatchObject({ os_phase: "done", os_attempts: 2, os_retries: 1, os_retry_wait_ms: 250, os_send_ms: 30, os_body_ms: 3, os_parse_ms: 2, step_index_ms: 285 });
  });

  test("a step that runs twice (coverage, in partials and again in the page read) is summed", () => {
    let t = 0;
    const timing = new ReadTiming(undefined, undefined, () => t);
    timing.stepStarted("coverage"); t = 40; timing.stepEnded("coverage");
    timing.stepStarted("partials"); t = 50; timing.stepEnded("partials");
    timing.stepStarted("coverage"); t = 75;
    expect(timing.fields()).toMatchObject({ step_coverage_ms: 65, step_partials_ms: 10 });
    timing.stepEnded("coverage"); timing.stepEnded("coverage"); t = 500;
    expect(timing.fields()).toMatchObject({ step_coverage_ms: 65, elapsed_ms: 500 });
  });

  test("loop lag and the pool come from their sources; a throwing pool source is skipped", () => {
    const timing = new ReadTiming(fakeLag(2_400, 7_300), pool({ total: 2, idle: 0, waiting: 5 }));
    expect(timing.fields()).toMatchObject({ loop_lag_max_ms: 2_400, loop_lag_total_ms: 7_300, pool_total: 2, pool_idle: 0, pool_waiting: 5 });
    const broken = new ReadTiming(undefined, () => { throw new Error("pool gone"); });
    expect(Object.keys(broken.fields())).toEqual(["elapsed_ms"]);
  });

  test("the log allowlist mirrors the emitted fields; os_phase mirrors the hop names", () => {
    expect([...READ_TIMING_FIELDS].sort()).toEqual([...READ_TIMING_COUNT_FIELDS].sort());
    expect([...OS_PHASE_VALUES].sort()).toEqual([...SEARCH_HOP_PHASES].sort());
  });

  test("canonical_reason is a closed set holding every literal CanonicalReadError reason in the read API", () => {
    // The read API and the hosted read Worker (packages/session-read-worker), which share CanonicalReadError.
    const dirs = [join(import.meta.dir, ".."), join(import.meta.dir, "../../../packages/session-read-worker/src")];
    const literals = new Set<string>();
    for (const dir of dirs) for (const file of readdirSync(dir).filter((f) => f.endsWith(".ts"))) {
      for (const m of readFileSync(join(dir, file), "utf8").matchAll(/new CanonicalReadError\(\s*"([a-z0-9_]+)"/g)) literals.add(m[1]!);
    }
    expect(literals.size).toBeGreaterThan(15);
    expect(literals.has("deadline")).toBe(true);
    for (const reason of literals) expect([reason, CANONICAL_REASON_VALUES.has(reason)]).toEqual([reason, true]);
    expect(CANONICAL_REASON_VALUES.has("other")).toBe(true);
  });

  test("the real logLine keeps whole non-negative counts and closed values only", () => {
    for (const field of READ_TIMING_FIELDS) {
      expect(logged({ [field]: 1234 })[field]).toBe(1234);
      for (const bad of [-1, 1.5, "1234", "org-a", null, true, { a: 1 }]) expect([field, bad, field in logged({ [field]: bad })]).toEqual([field, bad, false]);
    }
    for (const phase of SEARCH_HOP_PHASES) expect(logged({ os_phase: phase }).os_phase).toBe(phase);
    for (const bad of ["Send", "send ", "", "q=needle", 3]) expect("os_phase" in logged({ os_phase: bad })).toBe(false);
    expect(logged({ canonical_reason: "deadline" }).canonical_reason).toBe("deadline");
    expect(logged({ canonical_reason: "other" }).canonical_reason).toBe("other");
    // Snake_case alone is not enough: ids or query words in reason shape are dropped.
    for (const bad of ["session_123", "needle", "secret_query", "Deadline", "a b", "org-a/ws-a", "x".repeat(65), 7]) expect([bad, "canonical_reason" in logged({ canonical_reason: bad })]).toEqual([bad, false]);
  });
});

describe("a search deadline 503 carries the request's timing", () => {
  const hits = () => new Response(JSON.stringify({ timed_out: false, _shards: { failed: 0 }, hits: { hits: [] } }), { status: 200 });
  function rig(opts: { fetch?: FetchLike; hangCoverage?: boolean; lag?: LoopLag; poolStats?: () => PoolStats }) {
    const index = createOpenSearchSearchIndex({ url: "https://search.example.com", fetch: opts.fetch ?? (async () => hits()),
      auth: { kind: "sigv4", region: "us-west-2", credentials: async () => ({ accessKeyId: "AKIDEXAMPLE", secretAccessKey: "synthetic" }) } });
    const adapter: SearchServiceBinding = {
      index: index as SearchIndexAdapter,
      state: { async fromMs() { return opts.hangCoverage ? never<number>() : 0; }, async record() {}, async partials() { return { sessions: [], overflow: false }; } },
    };
    const logs: Record<string, unknown>[] = [];
    const deps: ReadApiDeps = {
      adapter, liveness, completeSinceMs: 0, timeoutMs: 30, searchSkipsPartialSessions: true,
      verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }), log: (f) => logs.push(f),
      ...(opts.lag ? { loopLag: opts.lag } : {}), ...(opts.poolStats ? { poolStats: opts.poolStats } : {}),
    };
    const app = createReadApi(deps);
    return { logs, get: () => app.request("/v1/events?workspace=ws-a&q=needle&limit=10", { headers: { authorization: "Bearer synthetic" } }) };
  }

  test("OpenSearch never answers: index step, os_phase send, one attempt, the stall and the pool, all kept by logLine", async () => {
    const hung: FetchLike = (_u, init) => new Promise((_, reject) => init.signal!.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));
    const { get, logs } = rig({ fetch: hung, lag: fakeLag(40, 55), poolStats: pool({ total: 2, idle: 1, waiting: 0 }) });
    const r = await get();
    expect(r.status).toBe(503);
    const line = logs.find((l) => l.reason === "unavailable")!;
    expect(line).toMatchObject({ error_detail: "timeout", error_step: "index", os_phase: "send", os_attempts: 1, loop_lag_max_ms: 40, loop_lag_total_ms: 55, pool_waiting: 0 });
    expect(line.step_index_ms as number).toBeGreaterThanOrEqual(25);
    expect(line.os_send_ms as number).toBeGreaterThanOrEqual(20);
    expect(typeof line.step_coverage_ms).toBe("number");
    expect(typeof line.step_partials_ms).toBe("number");
    expect(typeof line.os_credentials_ms).toBe("number");
    expect(typeof line.os_presend_ms).toBe("number");
    const kept = logged(line);
    for (const k of ["step_index_ms", "step_coverage_ms", "os_phase", "os_send_ms", "os_attempts", "loop_lag_max_ms", "loop_lag_total_ms", "pool_total", "pool_idle", "pool_waiting", "elapsed_ms"])
      expect([k, kept[k]]).toEqual([k, line[k]]);
    // Ids and the query never ride along.
    expect(JSON.stringify(kept)).not.toMatch(/needle|org-a|ws-a|AKIDEXAMPLE/);
  });

  test("coverage hangs with the read pool exhausted: step_coverage_ms and pool_waiting, no search hop", async () => {
    const { get, logs } = rig({ hangCoverage: true, poolStats: pool({ total: 2, idle: 0, waiting: 7 }) });
    expect((await get()).status).toBe(503);
    const line = logs.find((l) => l.reason === "unavailable")!;
    expect(line).toMatchObject({ error_step: "coverage", pool_total: 2, pool_idle: 0, pool_waiting: 7 });
    expect(line.step_coverage_ms as number).toBeGreaterThanOrEqual(25);
    expect(line.os_phase).toBeUndefined();
    expect(line.step_index_ms).toBeUndefined();
  });

  test("a slow but successful search logs search_slow with its timing and the engine's own took", async () => {
    const slow: FetchLike = async () => { await new Promise((r) => setTimeout(r, 20)); return new Response(JSON.stringify({ took: 17, timed_out: false, _shards: { failed: 0 }, hits: { hits: [] } }), { status: 200 }); };
    // The rig's deadline is 30 ms: a 20 ms index step is past SLOW_SEARCH_FRACTION (half) of it.
    const { get, logs } = rig({ fetch: slow, lag: fakeLag(0, 0), poolStats: pool({ total: 2, idle: 2, waiting: 0 }) });
    expect((await get()).status).toBe(200);
    const line = logs.find((l) => l.reason === "search_slow")!;
    expect(line).toMatchObject({ status: 200, os_phase: "done", os_took_ms: 17, os_attempts: 1, pool_waiting: 0 });
    expect(line.step_index_ms as number).toBeGreaterThanOrEqual(15);
    expect(logged(line)).toMatchObject({ reason: "search_slow", os_took_ms: 17, step_index_ms: line.step_index_ms });
  });

  test("a successful search logs no timing (only the request line, unchanged)", async () => {
    const { get, logs } = rig({ lag: fakeLag(1, 1), poolStats: pool({ total: 1, idle: 1, waiting: 0 }) });
    expect((await get()).status).toBe(200);
    expect(logs.some((l) => "os_phase" in l || "loop_lag_max_ms" in l || "step_index_ms" in l)).toBe(false);
  });
});

describe("the session open's canonical retry line carries the request's timing", () => {
  test("a reason outside the closed set is logged as other, never as itself", async () => {
    const floor = Date.parse("2026-11-08T22:02:00Z");
    const adapter: SearchServiceBinding = { index: { backend: "opensearch", async query() { return { hits: [] }; } } as unknown as SearchIndexAdapter,
      state: { async fromMs() { return floor; }, async record() {}, async partials() { return { sessions: [], overflow: false }; } } };
    const logs: Record<string, unknown>[] = [];
    const r = await createReadApi({
      verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }), adapter, completeSinceMs: floor,
      liveness: { ...liveness, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: floor + 86_400_000 }; } },
      selfhost: { login: async () => { throw Error("not used"); } }, directoryWorkspaces: new Set(["ws-a"]), sessionOpenCanonical: true,
      canonicalEvents: { source: async () => { throw new CanonicalReadError("session_secret_123"); } }, log: (f) => logs.push(f),
    }).request("/v1/sessions/new/events?workspace=ws-a&source=claude", { headers: { authorization: "Bearer synthetic" } });
    expect(r.status).toBe(503);
    expect(logs.find((l) => l.reason === "session_open_canonical_retry")).toMatchObject({ canonical_reason: "other" });
    expect(JSON.stringify(logs)).not.toContain("session_secret_123");
  });

  test("a canonical deadline: step_canonical_ms, loop lag, pool and canonical_reason, kept by logLine", async () => {
    const floor = Date.parse("2026-11-08T22:02:00Z");
    const adapter: SearchServiceBinding = { index: { backend: "opensearch", async query() { return { hits: [] }; } } as unknown as SearchIndexAdapter,
      state: { async fromMs() { return floor; }, async record() {}, async partials() { return { sessions: ["new"], overflow: false }; } } };
    const logs: Record<string, unknown>[] = [];
    const deps: ReadApiDeps = {
      verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }), adapter, completeSinceMs: floor,
      liveness: { ...liveness, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: floor + 86_400_000 }; } },
      selfhost: { login: async () => { throw Error("not used"); } }, directoryWorkspaces: new Set(["ws-a"]), sessionOpenCanonical: true,
      canonicalEvents: { source: async () => { await new Promise((r) => setTimeout(r, 15)); throw new CanonicalReadError("deadline"); } },
      loopLag: fakeLag(3_000, 9_000), poolStats: pool({ total: 2, idle: 0, waiting: 3 }), log: (f) => logs.push(f),
    };
    const r = await createReadApi(deps).request("/v1/sessions/new/events?workspace=ws-a&source=claude", { headers: { authorization: "Bearer synthetic" } });
    expect(r.status).toBe(503);
    const line = logs.find((l) => l.reason === "session_open_canonical_retry")!;
    expect(line).toMatchObject({ canonical_reason: "deadline", loop_lag_max_ms: 3_000, loop_lag_total_ms: 9_000, pool_waiting: 3 });
    expect(line.step_canonical_ms as number).toBeGreaterThanOrEqual(10);
    expect(logged(line)).toMatchObject({ canonical_reason: "deadline", step_canonical_ms: line.step_canonical_ms, loop_lag_total_ms: 9_000, pool_waiting: 3 });
  });
});
