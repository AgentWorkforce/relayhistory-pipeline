import { describe, expect, test } from "bun:test";
import { observationWindow, rollupObservations, sessionObservation } from "../session-observation.ts";
import { parseObservationReports } from "../observation-rollup-input.ts";
import { projectRelayhistorySession } from "../../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import type { RelayhistoryStreamRecord } from "../../../packages/pipeline/src/lib/pipeline/relayhistory-transform.ts";
import type { CanonicalRows } from "../session-timing-source.ts";
import { AuthError, createReadApi, type ReadApiDeps, type VerifiedIdentity } from "../app.ts";
import { memoryLiveness } from "./support.ts";

const id = { orgId: "org-a", workspaceId: "ws-a", source: "claude", sessionId: "session-a" };
const time = "2026-11-01T00:00:00.000Z";
const usage = { input_tokens: 10, output_tokens: 20, cache_read_input_tokens: 3,
  cache_creation: { ephemeral_5m_input_tokens: 4, ephemeral_1h_input_tokens: 5 } };
function fixture(payloads: Record<string, unknown>[], source = "claude"): CanonicalRows {
  const records: RelayhistoryStreamRecord[] = payloads.map((p, i) => ({
    kind: "session_event", record_id: `e-${i}`, origin_id: "origin-a", revision: "1", operation: "upsert",
    received_at: "2026-11-30T00:00:00Z", payload: { role: "assistant", message_id: `m-${i}`, request_id: `r-${i}`,
      ts_ms: Date.parse(time), model: "fixture-model", provider: "fixture-provider", text: "SECRET_TRANSCRIPT",
      token_json: JSON.stringify(usage), ...p },
  }));
  return { rows: projectRelayhistorySession(records, { ...id, source, machineId: "machine-a", userId: "user-a" }).rows, legacyCoverage: null };
}
function report(snapshot = fixture([{}]), source = "claude") { return sessionObservation({ ...id, source }, snapshot); }

describe("observation accounting", () => {
  test("deduplicates request block copies and mirrored origins, retains every bucket and no content", () => {
    const snapshot = fixture([{ request_id: "same" }, { request_id: "same" }]);
    snapshot.rows.push({ ...snapshot.rows[0]!, row: { ...snapshot.rows[0]!.row, machine_id: "mirror", event_id: "mirror" } });
    const result = report(snapshot);
    expect(result.coverage.requests.measured).toBe(1);
    expect(result.tokens).toEqual({ input: "10", output: "20", reasoning: "0", cacheRead: "3", cacheCreate: "9", cacheCreate5m: "4", cacheCreate1h: "5" });
    expect(result.days).toHaveLength(1);
    expect(result.days[0]!.day).toBe("2026-11-01");
    expect(JSON.stringify(result)).not.toContain("SECRET_TRANSCRIPT");
    expect(JSON.stringify(result)).not.toContain("same");
    expect(result.cost.totalUsdMicros).toBeNull();
  });
  test("separates missing, invalid, conflicting, unidentified and measured-zero evidence", () => {
    const snapshot = fixture([
      { token_json: null }, { token_json: '{"input_tokens":-1}' },
      { request_id: "conflict", token_json: JSON.stringify(usage) },
      { request_id: "conflict", token_json: JSON.stringify({ ...usage, input_tokens: 11 }) },
      { request_id: null, provider_message_id: null },
      { token_json: '{"input_tokens":0,"output_tokens":0,"cost_usd":0}' },
    ]);
    const result = report(snapshot);
    expect(result.coverage.requests).toEqual({ measured: 1, missing: 1, invalid: 1, conflicting: 1, unidentified: 1, unsupported: 0 });
    expect(result.coverage.complete).toBe(false);
    expect(result.cost).toEqual({ basis: "provider_reported", knownRequests: 1, knownSubtotalUsdMicros: "0", totalUsdMicros: null });
    const zero = report(fixture([{ token_json: '{"input_tokens":0,"output_tokens":0,"cost_usd":0}' }]));
    expect(zero.coverage.complete).toBe(true);
    expect(zero.cost.totalUsdMicros).toBe("0");
  });
  test("partial counters and unknown cache TTLs stay visible", () => {
    const result = report(fixture([{ model: null, token_json: '{"output_tokens":5,"cache_creation_input_tokens":7}' }]));
    expect(result.coverage.missingCoreCounters).toBe(1);
    expect(result.coverage.modelessRequests).toBe(1);
    expect(result.coverage.counterRequests.input).toBe(0);
    expect(result.tokens.cacheCreate5m).toBeNull();
    expect(result.tokens.cacheCreate1h).toBeNull();
    expect(result.coverage.complete).toBe(false);
  });
  test("unsupported harnesses and Grok context occupancy do not become free requests", () => {
    expect(report(fixture([{}], "cursor"), "cursor").coverage.requests.unsupported).toBe(1);
    expect(report(fixture([{ token_json: '{"context_total_tokens":10000}' }], "grok"), "grok").coverage.requests.missing).toBe(1);
  });
  test("Copilot retains measured output without inventing per-request input from shutdown totals", () => {
    const result = report(fixture([{ token_json: '{"outputTokens":123,"inputTokens":9999}' }], "copilot"), "copilot");
    expect(result.tokens).toMatchObject({ input: "0", output: "123" });
    expect(result.coverage.counterRequests).toMatchObject({ input: 0, output: 1 });
    expect(result.coverage.complete).toBe(false);
    expect(result.cost.totalUsdMicros).toBeNull();
  });
  test("Codex cache is excluded from ordinary input and reasoning is retained separately", () => {
    const result = report(fixture([{ token_json: '{"input_tokens":10,"cached_input_tokens":4,"output_tokens":5,"reasoning_output_tokens":2}' }], "codex"), "codex");
    expect(result.tokens).toMatchObject({ input: "6", cacheRead: "4", output: "5", reasoning: "2" });
  });
  test("uses native UTC request time and a half-open window, preserving microsecond boundaries", () => {
    const snapshot = fixture([{}, {}, {}]);
    for (const [i, row] of snapshot.rows.entries()) row.row.ts = ["2026-10-31T23:59:59.999999Z", time, "2026-12-01T00:00:00.000Z"][i];
    const result = sessionObservation(id, snapshot, observationWindow(time, "2026-12-01T00:00:00Z"));
    expect(result.coverage.requests.measured).toBe(1);
    expect(result.days.map(d => d.day)).toEqual(["2026-11-01"]);
  });
  test("does not silently round large counters or claim complete cost from a subtotal", () => {
    const result = report(fixture([{ token_json: '{"input_tokens":9007199254740993,"output_tokens":1,"cost_usd":0.01}' }, {}]));
    expect(result.tokens.input).toBe("9007199254741003");
    expect(result.cost.knownSubtotalUsdMicros).toBe("10000");
    expect(result.cost.totalUsdMicros).toBeNull();
  });
  test("keeps incomplete legacy coverage and recorded native edges/outcomes distinct from success", () => {
    const snapshot = fixture([{}]);
    snapshot.rows.push({ table: "convergence_events", row: { source: id.source, session_id: id.sessionId, actor_role: "assistant", kind: "message" } });
    snapshot.rows.push({ table: "session_relationships", row: { source: id.source, parent_session_id: id.sessionId, relationship: "delegated", relationship_uid: "edge", child_session_id: "child", identity_status: "observed" } });
    snapshot.rows.push({ table: "session_outcomes", row: { source: id.source, session_id: id.sessionId, commit_sha: "abcdef123", reverted: true } });
    const result = report(snapshot);
    expect(result.coverage.legacyAssistantEvents).toBe(1);
    expect(result.coverage.complete).toBe(false);
    expect(result.attribution.delegations[0]!.childSessionId).toBe("child");
    expect(result.attribution.relaySpawnJoin).toBe("unavailable");
    expect(result.outcomes).toMatchObject({ verifiedSuccess: null, commits: [{ sha: "abcdef123", reverted: true }] });
  });
  test("refuses cross-tenant rows and conflicting copies of an event", () => {
    const snapshot = fixture([{}]);
    snapshot.rows[0]!.row.org_id = "other";
    expect(() => report(snapshot)).toThrow("scope_mismatch");
    const duplicate = fixture([{}]);
    duplicate.rows.push({ ...duplicate.rows[0]!, row: { ...duplicate.rows[0]!.row, model: "another" } });
    expect(() => report(duplicate)).toThrow("event_conflict");
  });
  test("does not assign undated native evidence to its upload month", () => {
    expect(() => report(fixture([{ ts_ms: 0 }]))).toThrow("native_time_missing");
    expect(() => report(fixture([{ ts_ms: null }]))).toThrow("native_time_missing");
  });
  test("invalid cache TTL evidence and model conflicts are uncovered", () => {
    const inconsistent = report(fixture([{ token_json: JSON.stringify({ ...usage, cache_creation_input_tokens: 1 }) }]));
    expect(inconsistent.coverage.requests.invalid).toBe(1);
    const result = report(fixture([{ request_id: "same", model: "first" }, { request_id: "same", model: "second" }]));
    expect(result.coverage.requests.conflicting).toBe(1);
    expect(result.tokens.input).toBe("0");
  });
  test("rejects a known TTL exceeding its aggregate and preserves a lone TTL as partial", () => {
    const invalid = report(fixture([{ token_json: '{"input_tokens":1,"output_tokens":2,"cache_creation_input_tokens":3,"cache_creation":{"ephemeral_5m_input_tokens":9}}' }]));
    expect(invalid.coverage.requests.invalid).toBe(1);
    const partial = report(fixture([{ token_json: '{"input_tokens":1,"output_tokens":2,"cache_creation":{"ephemeral_5m_input_tokens":9}}' }]));
    expect(partial.tokens).toMatchObject({ cacheCreate: "0", cacheCreate5m: "9", cacheCreate1h: null });
    expect(partial.coverage.counterRequests).toMatchObject({ cacheCreate: 0, cacheCreate5m: 1, cacheCreate1h: 0 });
    expect(partial.days[0]!.counterRequests).toEqual(partial.coverage.counterRequests);
  });
  test("rejects malformed, regressed and overflowing windows", () => {
    for (const value of ["2026-02-30T00:00:00Z", "2026-11-01", "2026-11-01T00:00:00+00:00", "secret"])
      expect(() => observationWindow(value)).toThrow("window_invalid");
    expect(() => observationWindow(time, time)).toThrow("window_invalid");
  });
});

describe("monthly observation rollup", () => {
  const monthly = () => sessionObservation(id, fixture([{}]), observationWindow(time, "2026-12-01T00:00:00Z"));
  test("rolls up supplied sessions by month/model without double counting repeated reports", () => {
    const first = monthly();
    const next = { ...first, sessionId: "second" };
    const result = rollupObservations(parseObservationReports([first, first, next]));
    expect(result.scope).toBe("supplied_sessions");
    expect(result.sessions).toBe(2);
    expect(result.coverage.requests.measured).toBe(2);
    expect(result.months[0]).toMatchObject({ month: "2026-11", tokens: { input: "20", output: "40", cacheCreate: "18" }, reportedCostUsdMicros: null });
  });
  test("refuses mixed scopes, changing snapshots, mismatched windows and unbounded JSON numbers", () => {
    const first = monthly();
    expect(() => rollupObservations([first, { ...first, workspaceId: "other" }])).toThrow("rollup_window_mismatch");
    expect(() => rollupObservations([first, { ...first, window: observationWindow(time, "2026-11-02T00:00:00Z") }])).toThrow("rollup_window_mismatch");
    const changed = structuredClone(first); changed.days[0]!.tokens.input = "99";
    expect(() => rollupObservations([first, changed])).toThrow("report_conflict");
    const invalid = structuredClone(first) as any; invalid.days[0].tokens.input = 9007199254740993;
    expect(() => parseObservationReports([invalid])).toThrow("reports_invalid");
  });
  test("does not accept inconsistent coverage or a partial cost as a full total", () => {
    const first = monthly();
    const inconsistent = structuredClone(first); inconsistent.coverage.requests.measured++;
    expect(() => parseObservationReports([inconsistent])).toThrow("rollup_coverage_invalid");
    const badCost = structuredClone(first); badCost.days[0]!.cost.totalUsdMicros = "1";
    expect(() => parseObservationReports([badCost])).toThrow("rollup_cost_invalid");
  });
  test("rejects unmeasured token totals and inconsistent complete cache splits", () => {
    const forged = monthly();
    forged.days[0]!.requests.measured = 0; forged.days[0]!.requests.missing = 1;
    forged.coverage.requests = { ...forged.days[0]!.requests }; forged.coverage.complete = false;
    for (const key of Object.keys(forged.coverage.counterRequests) as Array<keyof typeof forged.coverage.counterRequests>) {
      forged.coverage.counterRequests[key] = 0; forged.days[0]!.counterRequests[key] = 0;
    }
    forged.days[0]!.tokens.input = "999";
    expect(() => parseObservationReports([forged])).toThrow("rollup_tokens_unmeasured");
    const split = monthly(); split.days[0]!.tokens.cacheCreate5m = "99";
    expect(() => parseObservationReports([split])).toThrow("rollup_cache_split_invalid");
  });
  test("mixed-harness months retain per-bucket observed request counts", () => {
    const claude = monthly();
    const copilot = sessionObservation({ ...id, source: "copilot" }, fixture([{ token_json: '{"outputTokens":123}' }], "copilot"), claude.window);
    const result = rollupObservations(parseObservationReports([claude, copilot]));
    expect(result.coverage.counterRequests).toMatchObject({ input: 1, output: 2, cacheCreate5m: 1 });
    expect(result.months.find(m => m.source === "copilot")).toMatchObject({
      tokens: { input: "0", output: "123" }, counterRequests: { input: 0, output: 1 },
    });
    expect(result.months.find(m => m.source === "claude")).toMatchObject({ counterRequests: { input: 1, output: 1 } });
  });
  test("unknown TTL totals stay null through external parsing and monthly rollup while reported zeros survive", () => {
    const unknown = sessionObservation(id, fixture([{ token_json: '{"input_tokens":1,"output_tokens":2}' }]), monthly().window);
    const totals = rollupObservations(parseObservationReports([unknown]));
    expect(totals.months[0]!.tokens).toMatchObject({ cacheCreate5m: null, cacheCreate1h: null });
    for (const field of ["cacheCreate5m", "cacheCreate1h"] as const) {
      const forged = structuredClone(unknown); forged.days[0]!.tokens[field] = "0";
      expect(() => rollupObservations(parseObservationReports([forged]))).toThrow("rollup_cache_split_unknown");
    }
    for (const raw of ['{"input_tokens":1,"output_tokens":2,"cache_creation_input_tokens":0}',
      '{"input_tokens":1,"output_tokens":2,"cache_creation":{"ephemeral_5m_input_tokens":0,"ephemeral_1h_input_tokens":0}}']) {
      const zero = sessionObservation(id, fixture([{ token_json: raw }]), monthly().window);
      const result = rollupObservations(parseObservationReports([zero]));
      expect(result.months[0]).toMatchObject({ tokens: { cacheCreate5m: "0", cacheCreate1h: "0" },
        counterRequests: { cacheCreate5m: 1, cacheCreate1h: 1 } });
    }
  });
  test("CLI consumes bounded JSON and returns counts without echoing invalid input", async () => {
    const script = new URL("../../../scripts/session-observation-report.ts", import.meta.url).pathname;
    const run = async (input: string) => {
      const child = Bun.spawn([process.execPath, script], { stdin: "pipe", stdout: "pipe", stderr: "pipe" });
      child.stdin.write(input); child.stdin.end();
      return { code: await child.exited, out: await new Response(child.stdout).text(), err: await new Response(child.stderr).text() };
    };
    const good = await run(JSON.stringify([monthly()]));
    expect(good.code).toBe(0);
    expect(JSON.parse(good.out).months[0].tokens.input).toBe("10");
    const bad = await run('{"password":"DO_NOT_ECHO"}');
    expect(bad.code).toBe(1);
    expect(bad.err).not.toContain("DO_NOT_ECHO");
    expect(bad.out).toBe("");
  });
});

const verified: VerifiedIdentity = { ...id, userId: "user-a", scopes: ["rth:read"] };
function api(overrides: Partial<ReadApiDeps> = {}) {
  return createReadApi({ verify: async token => { if (token !== "good") throw new AuthError(401, "invalid_token", "bad token"); return verified; },
    ch: { database: "unused", async select() { throw Error("observation must not query search"); } } as never,
    liveness: memoryLiveness().liveness, completeSinceMs: 0, directoryWorkspaces: new Set([id.workspaceId]), log: () => {},
    timing: { state: async () => ({ pointers: 1, live: 1 }), source: async () => fixture([{}]), assumeNoTurns: false }, ...overrides });
}
const path = `/v1/sessions/${id.sessionId}/observation?workspace=${id.workspaceId}&source=claude`;
const get = (app: ReturnType<typeof api>, url = path, token = "good") => app.request(url, { headers: { authorization: `Bearer ${token}` } });
describe("observation route", () => {
  test("serves canonical data under existing auth and workspace gates", async () => {
    const response = await get(api());
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ schema: "agent-relay.session-observation.v1", tokens: { input: "10" } });
    expect((await get(api(), path, "bad")).status).toBe(401);
    expect((await get(api(), path.replace("workspace=ws-a", "workspace=other"))).status).toBe(403);
    expect((await get(api({ directoryWorkspaces: new Set() }))).status).toBe(501);
  });
  test("rejects duplicate/unknown parameters before reading", async () => {
    let reads = 0;
    const app = api({ timing: { state: async () => { reads++; return { pointers: 1, live: 1 }; }, source: async () => fixture([{}]), assumeNoTurns: false } });
    for (const suffix of ["&source=codex", "&since=bad", "&q=secret", "&until=bad"])
      expect((await get(app, path + suffix)).status).toBe(400);
    expect(reads).toBe(0);
  });
  test("does not disclose erased or concurrently erased sessions", async () => {
    expect((await get(api({ timing: { state: async () => ({ pointers: 1, live: 0 }), source: async () => { throw Error("must not read"); }, assumeNoTurns: false } }))).status).toBe(404);
    let states = 0;
    const app = api({ timing: { state: async () => ({ pointers: 1, live: ++states === 1 ? 1 : 0 }), source: async () => fixture([{}]), assumeNoTurns: false } });
    const response = await get(app);
    expect(response.status).toBe(404);
    expect(await response.text()).not.toContain("tokens");
  });
  test("refuses partial sibling withdrawal after the canonical read", async () => {
    let states = 0;
    const response = await get(api({ timing: { state: async () => ({ pointers: 2, live: ++states === 1 ? 2 : 1 }), source: async () => fixture([{}]), assumeNoTurns: false } }));
    expect(response.status).toBe(501);
    expect(await response.json()).toMatchObject({ error: { reason: "observation_canonical_source_generation_changed" } });
  });
  test("persistent operator erasure wins over recreated live pointers and checks the requested alias", async () => {
    const checked: string[] = [];
    let read = false;
    const response = await get(api({
      operatorErased: async key => { checked.push(key.sessionId); return read; },
      timing: { state: async () => ({ pointers: 1, live: 1 }), source: async () => {
        read = true;
        const snapshot = fixture([{}]);
        for (const row of snapshot.rows) row.row.session_id = "alias-a";
        return snapshot;
      }, assumeNoTurns: false },
    }), path.replace(id.sessionId, "alias-a"));
    expect(response.status).toBe(404);
    expect(checked).toEqual(["alias-a", "alias-a"]);
    read = false; checked.length = 0;
    const recreated = await get(api({ operatorErased: async key => { checked.push(key.sessionId); return read; },
      timing: { state: async () => ({ pointers: 1, live: 1 }), source: async () => { read = true; return fixture([{}]); }, assumeNoTurns: false } }));
    expect(recreated.status).toBe(404);
    expect(await recreated.text()).not.toContain("tokens");
    expect(checked).toEqual([id.sessionId, id.sessionId]);
  });
  test("bounds canonical IO and reports unavailable rather than incomplete success", async () => {
    let aborted = false;
    const app = api({ timing: { state: async () => ({ pointers: 1, live: 1 }), source: async (_id, signal) => new Promise((_r, reject) => signal.addEventListener("abort", () => { aborted = true; reject(Error("abort")); })), assumeNoTurns: false, deadlineMs: 5 } });
    const response = await get(app);
    expect(response.status).toBe(501);
    expect(await response.json()).toMatchObject({ error: { reason: "observation_canonical_deadline" } });
    expect(aborted).toBe(true);
  });
});
