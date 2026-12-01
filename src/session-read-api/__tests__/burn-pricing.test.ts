import { describe, expect, test } from "bun:test";
import { priceCanonicalSession, sumUsdMicros, type BurnPricer, type BurnRequest } from "../burn-pricing.ts";
import { burnPricingFromEnv } from "../burn-pricing-node.ts";
import { pricingUsage } from "../../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import type { CanonicalRows } from "../session-timing-source.ts";

export const pins = { sdkVersion: "fx-sdk", builtinPricingSha256: "a".repeat(64), overrideSha256: null };
export const scope = { orgId: "org-a", workspaceId: "ws-a", source: "claude", sessionId: "s-a" };
export const claudeUsage = { input_tokens: 100, output_tokens: 20, cache_read_input_tokens: 10, cache_creation_input_tokens: 0 };
export function row(key = "request-id:r-a", usage: unknown = claudeUsage, over: Record<string, unknown> = {}) {
  return { table: "convergence_events", row: { source: "claude", session_id: "s-a", machine_id: "delivery:fx", kind: "session_event", actor_role: "assistant", request_key: key, model: "fx-model", provider: "fx-provider", cost_usd_micros: 987, record: { payload: { token_json: JSON.stringify(usage) } }, ...over } };
}
export function snapshot(rows = [row()]): CanonicalRows { return { rows, legacyCoverage: { version: 1, tables: [] } }; }
export function sdk(total = 0.00000025, change?: (result: any) => void): BurnPricer & { calls: BurnRequest[][] } {
  const calls: BurnRequest[][] = [];
  return { calls, async priceUsage({ requests }) {
    calls.push(requests);
    const result = { schema: "burn.usage-prices.v1", pricing: pins, prices: requests.map((request) => ({ costKnown: true, costUsdMicros: 0, breakdown: { model: request.model, total, input: total, output: 0, reasoning: 0, cacheRead: 0, cacheCreate: 0 } })) };
    change?.(result); return result;
  } };
}
const run = (rows: CanonicalRows = snapshot(), pricer: BurnPricer = sdk(), extra = {}) => priceCanonicalSession(scope, rows, { pins, pricer, assumeNoLegacy: false, ...extra }, new AbortController().signal);

describe("native Burn pricing admission", () => {
  test("prices once per request before aggregation and preserves provider cost", async () => {
    const native = snapshot([row(), row(), row("request-id:r-b"), row("request-id:r-c"), row("request-id:r-d")]);
    const pricer = sdk(), result = await run(native, pricer);
    expect(result.pricedSubtotalUsdMicros).toBe("1");
    expect(result.coverage.nativeRequests).toBe(4);
    expect(result.coverage.pricedRequests).toBe(4);
    expect(result.complete).toBe(true);
    expect(pricer.calls[0]![0]).toEqual({ model: "fx-model", source: "claude-code", aggregate: false, measured: true, usage: { input: 100, output: 20, reasoning: 0, cacheRead: 10, cacheCreate5m: 0, cacheCreate1h: 0 } });
    expect(native.rows[0]!.row.cost_usd_micros).toBe(987);
    expect(JSON.stringify(result)).not.toContain("request-id:");
  });
  test("scope machine is part of request identity", async () => {
    expect((await run(snapshot([row(), row(undefined, undefined, { machine_id: "delivery:other" })]))).coverage.nativeRequests).toBe(2);
  });
  test("fallback record ids, missing IDs and non-assistant rows cannot invent a request", async () => {
    const result = await run(snapshot([row("record-id:fx"), row(undefined, undefined, { request_key: null }), row(undefined, undefined, { actor_role: "tool" })]));
    expect(result.coverage.recordsWithoutRequestIdentity).toBe(2);
    expect(result.pricedSubtotalUsdMicros).toBeNull(); expect(result.complete).toBe(false);
  });
  test("conflicting token, model or provider evidence excludes the entire request", async () => {
    for (const alternate of [row(undefined, { ...claudeUsage, output_tokens: 99 }), row(undefined, undefined, { model: "other" }), row(undefined, undefined, { provider: "other" })]) {
      const result = await run(snapshot([row(), alternate]));
      expect(result.coverage.conflictingRequests).toBe(1);
      expect(result.pricedSubtotalUsdMicros).toBeNull();
    }
  });
  test("missing usage and missing model remain unknown", async () => {
    const result = await run(snapshot([row("request-id:a", { input_tokens: 1 }), row("request-id:b", undefined, { model: null }), row("request-id:c", undefined, { record: {} })]));
    expect(result.coverage.incompleteUsageRequests).toBe(3);
    expect(result.coverage.admittedRequests).toBe(0);
    expect(result.complete).toBe(false);
  });
  test("explicit measured zero remains zero, unknown tariff stays unknown", async () => {
    const zero = { input_tokens: 0, output_tokens: 0, cache_read_input_tokens: 0, cache_creation_input_tokens: 0 };
    expect((await run(snapshot([row(undefined, zero)]), sdk(0))).pricedSubtotalUsdMicros).toBe("0");
    const unknown = sdk(0, (x) => { x.prices[0] = { costKnown: false, costUsdMicros: null, breakdown: null }; });
    const result = await run(snapshot(), unknown);
    expect(result.coverage.unknownModelRequests).toBe(1); expect(result.pricedSubtotalUsdMicros).toBeNull(); expect(result.complete).toBe(false);
  });
  test("cache writes require native TTL split and exact reconciliation", () => {
    expect(pricingUsage("claude", JSON.stringify({ ...claudeUsage, cache_creation_input_tokens: 5 }))).toBeNull();
    expect(pricingUsage("claude", JSON.stringify({ ...claudeUsage, cache_creation_input_tokens: 5, cache_creation: { ephemeral_5m_input_tokens: 3, ephemeral_1h_input_tokens: 2 } }))?.cacheCreate1h).toBe(2n);
    expect(pricingUsage("claude", JSON.stringify({ ...claudeUsage, cache_creation_input_tokens: 4, cache_creation: { ephemeral_5m_input_tokens: 3, ephemeral_1h_input_tokens: 2 } }))).toBeNull();
  });
  test("Codex subtracts cached input and lets SDK account for reasoning inside output", async () => {
    const pricer = sdk();
    const usage = { input_tokens: 100, output_tokens: 20, cached_input_tokens: 10, reasoning_output_tokens: 7, cache_write_input_tokens: 0 };
    await priceCanonicalSession({ ...scope, source: "codex" }, snapshot([row(undefined, usage, { source: "codex" })]), { pins, pricer, assumeNoLegacy: true }, new AbortController().signal);
    expect(pricer.calls[0]![0]?.usage).toMatchObject({ input: 90, cacheRead: 10, output: 20, reasoning: 7 });
    expect(pricer.calls[0]![0]?.source).toBe("codex");
    expect(pricingUsage("codex", JSON.stringify({ ...usage, cached_input_tokens: 101 }))).toBeNull();
    expect(pricingUsage("codex", JSON.stringify({ ...usage, reasoning_output_tokens: 21 }))).toBeNull();
    expect(pricingUsage("codex", JSON.stringify({ ...usage, cache_write_input_tokens: 1 }))).toBeNull();
  });
  test("invalid, fractional and unsafe counts are never truncated or rounded", async () => {
    for (const input_tokens of [-1, 0.1, "10", null, 9007199254740992]) {
      const result = await run(snapshot([row(undefined, { ...claudeUsage, input_tokens })]));
      expect(result.coverage.incompleteUsageRequests).toBe(1);
    }
  });
  test("unsupported harness is counted", async () => {
    const result = await priceCanonicalSession({ ...scope, source: "copilot" }, snapshot([row(undefined, undefined, { source: "copilot" })]), { pins, pricer: sdk(), assumeNoLegacy: true }, new AbortController().signal);
    expect(result.coverage.unsupportedHarnessRequests).toBe(1); expect(result.complete).toBe(false);
  });
  test("legacy unknown, legacy turns and wrong scope refuse", async () => {
    await expect(run({ rows: [], legacyCoverage: null })).rejects.toMatchObject({ reason: "legacy_unknown" });
    await expect(run({ rows: [], legacyCoverage: { version: 1, tables: ["conversation_turns"] } })).rejects.toMatchObject({ reason: "legacy_usage_unsupported" });
    await expect(run({ rows: [{ table: "conversation_turns", row: {} }], legacyCoverage: { version: 1, tables: [] } })).rejects.toMatchObject({ reason: "legacy_usage_unsupported" });
    await expect(run(snapshot([row(undefined, undefined, { session_id: "other" })]))).rejects.toMatchObject({ reason: "scope" });
  });
  test("SDK provenance, cardinality, unknown contract and negative cost fail closed", async () => {
    for (const change of [
      (x: any) => { x.pricing = { ...pins, sdkVersion: "wrong" }; },
      (x: any) => { x.pricing = { ...pins, overrideSha256: "b".repeat(64) }; },
      (x: any) => { x.prices = []; },
      (x: any) => { x.prices[0].costKnown = false; },
      (x: any) => { x.prices[0].breakdown.total = -1; },
      (x: any) => { x.prices[0].breakdown.model = "wrong"; },
    ]) await expect(run(snapshot(), sdk(1, change))).rejects.toBeDefined();
  });
  test("custom rate fallback and aborted pricing never serve estimates", async () => {
    await expect(run(snapshot(), sdk(), { pins: { ...pins, pricingPath: "/fx/rates", overrideSha256: "b".repeat(64) } })).rejects.toMatchObject({ reason: "sdk_contract_or_provenance" });
    const controller = new AbortController(); controller.abort();
    await expect(priceCanonicalSession(scope, snapshot(), { pins, pricer: sdk(), assumeNoLegacy: true }, controller.signal)).rejects.toMatchObject({ reason: "deadline" });
  });
  test("batches are bounded while one rounding covers every batch", async () => {
    const pricer = sdk(); const result = await run(snapshot(Array.from({ length: 260 }, (_, n) => row(`request-id:${n}`))), pricer);
    expect(pricer.calls.map((x) => x.length)).toEqual([256, 4]); expect(result.pricedSubtotalUsdMicros).toBe("65");
  });
  test("decimal rounding handles scientific notation and half micros", () => {
    expect(sumUsdMicros([0.00000025, 0.00000025, 0.00000025, 0.00000025])).toBe("1");
    expect(sumUsdMicros([0.0000005])).toBe("1"); expect(sumUsdMicros([1e-20])).toBe("0");
  });
});

describe("installed Node SDK gate", () => {
  test("off by default, never imports SDK", async () => {
    expect(await burnPricingFromEnv({}, async () => { throw new Error("must not load"); })).toBeUndefined();
  });
  test("enabled needs pins, export and actual provenance", async () => {
    await expect(burnPricingFromEnv({ READ_API_BURN_PRICING_ENABLED: "1" }, async () => sdk())).rejects.toMatchObject({ reason: "pins_invalid" });
    const env = { READ_API_BURN_PRICING_ENABLED: "1", BURN_SDK_VERSION: pins.sdkVersion, BURN_BUILTIN_PRICING_SHA256: pins.builtinPricingSha256 };
    await expect(burnPricingFromEnv(env, async () => ({}))).rejects.toMatchObject({ reason: "sdk_unavailable" });
    expect((await burnPricingFromEnv(env, async () => sdk()))?.pins).toEqual(pins);
    await expect(burnPricingFromEnv(env, async () => sdk(0, (x) => { x.pricing = { ...pins, sdkVersion: "other" }; }))).rejects.toMatchObject({ reason: "sdk_contract_or_provenance" });
  });
});
