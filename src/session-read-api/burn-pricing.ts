/** Native per-request list-price estimates. Never mutates provider-reported cost.
 * This module owns admission/coverage, not tariffs or a second usage ledger.
 */
import { pricingUsage } from "../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import type { CanonicalIdentity } from "./canonical.ts";
import type { CanonicalRows } from "./session-timing-source.ts";

type Json = Record<string, unknown>;
export interface BurnRequest {
  model: string;
  source: "claude-code" | "codex";
  usage: { input: number; output: number; reasoning: number; cacheRead: number; cacheCreate5m: number; cacheCreate1h: number };
  aggregate: false;
  measured: true;
}
export interface BurnPricer {
  priceUsage(options: { requests: BurnRequest[]; pricingPath?: string }): Promise<unknown>;
}
export interface BurnPins {
  sdkVersion: string;
  builtinPricingSha256: string;
  overrideSha256: string | null;
  pricingPath?: string;
}
export interface PricingCanonicalDeps {
  state(identity: CanonicalIdentity): Promise<{ pointers: number; live: number }>;
  source(identity: CanonicalIdentity, signal: AbortSignal): Promise<CanonicalRows & { generation: string; exists: boolean }>;
  assumeNoLegacy: boolean;
  deadlineMs?: number;
}
export interface BurnPricingDeps extends PricingCanonicalDeps {
  pricer: BurnPricer;
  pins: BurnPins;
}
export class BurnPricingError extends Error {
  constructor(readonly reason: string) { super(reason); }
}
const object = (x: unknown): x is Json => !!x && typeof x === "object" && !Array.isArray(x);
const text = (x: unknown): string | null => typeof x === "string" && x.trim().length > 0 ? x : null;
function refuse(reason: string): never { throw new BurnPricingError(reason); }
const HASH = /^[a-f0-9]{64}$/;
export function validateBurnPins(pins: BurnPins): void {
  if (!pins.sdkVersion || !HASH.test(pins.builtinPricingSha256) ||
      (pins.overrideSha256 !== null && !HASH.test(pins.overrideSha256)) ||
      (!!pins.pricingPath !== (pins.overrideSha256 !== null))) refuse("pins_invalid");
}

/** Sum the SDK's non-negative decimal USD representations, then round once.
 * Row-level costUsdMicros has already rounded and is unsuitable for summation.
 */
export function sumUsdMicros(values: number[]): string {
  let sum = 0n, scale = 0;
  for (const value of values) {
    if (!Number.isFinite(value) || value < 0) refuse("sdk_cost_invalid");
    const [mantissa, exponent = "0"] = String(value).toLowerCase().split("e");
    const [whole, fraction = ""] = mantissa!.split(".");
    let digits = BigInt(whole! + fraction), places = fraction.length - Number(exponent);
    if (places < 0) { digits *= 10n ** BigInt(-places); places = 0; }
    if (places > scale) { sum *= 10n ** BigInt(places - scale); scale = places; }
    sum += digits * 10n ** BigInt(scale - places);
  }
  if (scale <= 6) return String(sum * 10n ** BigInt(6 - scale));
  const divisor = 10n ** BigInt(scale - 6);
  return String((sum + divisor / 2n) / divisor);
}

export async function priceCanonicalSession(identity: CanonicalIdentity, snapshot: CanonicalRows, deps: Pick<BurnPricingDeps, "pricer" | "pins" | "assumeNoLegacy">, signal: AbortSignal) {
  validateBurnPins(deps.pins);
  if (!snapshot.legacyCoverage && !deps.assumeNoLegacy) refuse("legacy_unknown");
  // Legacy rows lack native per-request usage and cannot be included as zero.
  if (snapshot.legacyCoverage?.tables.includes("conversation_turns")) refuse("legacy_usage_unsupported");
  if (snapshot.rows.length > 500_000) refuse("row_bound");
  const groups = new Map<string, { blobs: Set<string>; models: Set<string>; providers: Set<string> }>();
  let missingIdentity = 0;
  for (const { table, row } of snapshot.rows) {
    if (signal.aborted) refuse("deadline");
    if (table === "conversation_turns") refuse("legacy_usage_unsupported");
    if (table !== "convergence_events") continue;
    if (row.session_id !== identity.sessionId || row.source !== identity.source) refuse("scope");
    if (row.kind !== "session_event" || row.actor_role !== "assistant") continue;
    const payload = object(row.record) && object(row.record.payload) ? row.record.payload : {};
    const key = text(row.request_key), machine = text(row.machine_id);
    // A record fallback does not identify a provider request in any harness.
    if (!key || !machine || key.startsWith("record-id:")) { missingIdentity++; continue; }
    const id = JSON.stringify([machine, key]);
    const group = groups.get(id) ?? { blobs: new Set<string>(), models: new Set<string>(), providers: new Set<string>() };
    const blob = text(payload.token_json), model = text(row.model), provider = text(row.provider);
    if (blob) group.blobs.add(blob);
    if (model) group.models.add(model);
    if (provider) group.providers.add(provider);
    groups.set(id, group);
    if (groups.size > 10_000) refuse("request_bound");
  }
  const coverage = { nativeRequests: groups.size, recordsWithoutRequestIdentity: missingIdentity, admittedRequests: 0, pricedRequests: 0, unknownModelRequests: 0, conflictingRequests: 0, incompleteUsageRequests: 0, unsupportedHarnessRequests: 0 };
  const requests: BurnRequest[] = [];
  for (const group of groups.values()) {
    if (group.blobs.size > 1 || group.models.size > 1 || group.providers.size > 1) { coverage.conflictingRequests++; continue; }
    if (identity.source !== "claude" && identity.source !== "codex") { coverage.unsupportedHarnessRequests++; continue; }
    const blob = [...group.blobs][0], model = [...group.models][0];
    const usage = blob ? pricingUsage(identity.source, blob) : null;
    if (!model || !usage) { coverage.incompleteUsageRequests++; continue; }
    const counters = [usage.input, usage.output, usage.reasoning, usage.cacheRead, usage.cacheCreate5m ?? 0n, usage.cacheCreate1h ?? 0n];
    if (counters.some((x) => x > BigInt(Number.MAX_SAFE_INTEGER))) { coverage.incompleteUsageRequests++; continue; }
    requests.push({ model, source: identity.source === "claude" ? "claude-code" : "codex", aggregate: false, measured: true, usage: {
      input: Number(usage.input), output: Number(usage.output), reasoning: Number(usage.reasoning), cacheRead: Number(usage.cacheRead), cacheCreate5m: Number(usage.cacheCreate5m ?? 0n), cacheCreate1h: Number(usage.cacheCreate1h ?? 0n),
    } });
  }
  coverage.admittedRequests = requests.length;
  const byModel = new Map<string, number[]>();
  // Even an empty batch verifies the loaded SDK's provenance, never invents it.
  for (let offset = 0; offset < Math.max(1, requests.length); offset += 256) {
    if (signal.aborted) refuse("deadline");
    const batch = requests.slice(offset, offset + 256);
    const result = await deps.pricer.priceUsage({ requests: batch, ...(deps.pins.pricingPath ? { pricingPath: deps.pins.pricingPath } : {}) });
    if (signal.aborted) refuse("deadline");
    if (!object(result) || result.schema !== "burn.usage-prices.v1" || !object(result.pricing) ||
        result.pricing.sdkVersion !== deps.pins.sdkVersion || result.pricing.builtinPricingSha256 !== deps.pins.builtinPricingSha256 || result.pricing.overrideSha256 !== deps.pins.overrideSha256 ||
        !Array.isArray(result.prices) || result.prices.length !== batch.length) refuse("sdk_contract_or_provenance");
    for (let i = 0; i < batch.length; i++) {
      const price: unknown = result.prices[i], request = batch[i]!;
      if (!object(price) || typeof price.costKnown !== "boolean") refuse("sdk_contract");
      if (!price.costKnown) {
        if (price.costUsdMicros !== null || price.breakdown !== null) refuse("sdk_contract");
        coverage.unknownModelRequests++; continue;
      }
      const breakdown = price.breakdown;
      if (!object(breakdown) || breakdown.model !== request.model ||
          !["total", "input", "output", "reasoning", "cacheRead", "cacheCreate"].every((key) => typeof breakdown[key] === "number" && Number.isFinite(breakdown[key]) && (breakdown[key] as number) >= 0) ||
          !((typeof price.costUsdMicros === "bigint" && price.costUsdMicros >= 0n) || (typeof price.costUsdMicros === "number" && Number.isSafeInteger(price.costUsdMicros) && price.costUsdMicros >= 0))) refuse("sdk_contract");
      const held = byModel.get(request.model) ?? [];
      held.push(breakdown.total as number); byModel.set(request.model, held);
      coverage.pricedRequests++;
    }
  }
  return {
    schema: "sessions.burn-pricing.v1" as const,
    basis: "burn_list_price_estimate" as const,
    pricing: { sdkVersion: deps.pins.sdkVersion, builtinPricingSha256: deps.pins.builtinPricingSha256, overrideSha256: deps.pins.overrideSha256 },
    coverage,
    complete: missingIdentity === 0 && coverage.pricedRequests === groups.size,
    // A partial priced subtotal is labelled; it never becomes a complete cost.
    pricedSubtotalUsdMicros: coverage.pricedRequests ? sumUsdMicros([...byModel.values()].flat()) : null,
    models: [...byModel].sort(([a], [b]) => a.localeCompare(b)).map(([model, values]) => ({ model, pricedRequests: values.length, estimateUsdMicros: sumUsdMicros(values) })),
  };
}
