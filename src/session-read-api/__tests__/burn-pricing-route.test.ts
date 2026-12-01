import { expect, test } from "bun:test";
import { AuthError, createReadApi } from "../app.ts";
import type { BurnPricingDeps } from "../burn-pricing.ts";

const pins = { sdkVersion: "fx-sdk", builtinPricingSha256: "a".repeat(64), overrideSha256: null };
const generation = "c".repeat(64);
const rows = [{ table: "convergence_events", row: { session_id: "s-a", source: "claude", machine_id: "delivery:fx", kind: "session_event", actor_role: "assistant", request_key: "request-id:fx", model: "fx-model", record: { payload: { token_json: JSON.stringify({ input_tokens: 1, output_tokens: 1, cache_read_input_tokens: 0, cache_creation_input_tokens: 0 }) } } } }];
const path = "/v1/sessions/s-a/pricing?workspace=ws-a&source=claude";
function api(options: { pricing?: Partial<BurnPricingDeps> | null; canary?: boolean; partial?: () => boolean; erased?: () => boolean; fence?: () => Promise<boolean> } = {}) {
  const calls: unknown[] = [];
  const pricing: BurnPricingDeps = {
    pins, assumeNoLegacy: true,
    state: async (scope) => { calls.push(scope); return { pointers: 1, live: 1 }; },
    source: async (scope) => { calls.push(scope); return { rows, legacyCoverage: null, generation, exists: true }; },
    pricer: { async priceUsage({ requests }) { return { schema: "burn.usage-prices.v1", pricing: pins, prices: requests.map((r) => ({ costKnown: true, costUsdMicros: 1, breakdown: { model: r.model, total: 0.000001, input: 0.000001, output: 0, reasoning: 0, cacheRead: 0, cacheCreate: 0 } })) }; } },
    ...options.pricing,
  };
  const app = createReadApi({
    verify: async (token) => { if (token !== "good") throw new AuthError(401, "invalid_token", "invalid"); return { orgId: "org-a", workspaceId: "ws-a", userId: "u-a", scopes: ["rth:read"] }; },
    ch: { database: "relay_search", async command() {}, async insert() {}, async select() { return options.partial?.() ? [{ session_id: "s-a" }] as never : []; } },
    liveness: { erased: async () => options.erased?.() ? new Set(["claude\u0000s-a"]) : new Set(), sessionStart: async () => ({ pointers: 1, live: 1, createdAtMs: 0 }), livePointerSessions: async () => new Set(["s-a"]) },
    completeSinceMs: 0,
    directoryWorkspaces: options.canary === false ? new Set() : new Set(["ws-a"]),
    ...(options.fence ? { operatorErased: options.fence } : {}),
    ...(options.pricing === null ? {} : { burnPricing: pricing }),
  });
  return { calls, get: (url = path, token: string | null = "good") => app.request(url, { headers: token ? { authorization: `Bearer ${token}` } : {} }) };
}
const body = async (r: Response) => await r.json() as any;
test("pricing authenticated, scoped and private, using canonical source", async () => {
  const fixture = api(); const response = await fixture.get();
  expect(response.status).toBe(200);
  expect(response.headers.get("cache-control")).toContain("no-store");
  expect(await body(response)).toMatchObject({ basis: "burn_list_price_estimate", complete: true, pricedSubtotalUsdMicros: "1", sourceGeneration: generation });
  expect(fixture.calls.every((x: any) => x.orgId === "org-a" && x.workspaceId === "ws-a" && x.sessionId === "s-a" && x.source === "claude")).toBe(true);
  expect((await fixture.get(path, null)).status).toBe(401);
  expect((await fixture.get(path.replace("ws-a", "ws-b"))).status).toBe(403);
});
test("off by default and canary denied before IO", async () => {
  const off = api({ pricing: null }); expect(await body(await off.get())).toMatchObject({ error: { reason: "pricing_not_configured" } }); expect(off.calls).toHaveLength(0);
  const denied = api({ canary: false }); expect((await denied.get()).status).toBe(501); expect(denied.calls).toHaveLength(0);
});
test("source cannot be duplicated or padded", async () => {
  for (const url of [path + "&source=codex", path.replace("source=claude", "source=%20claude%20"), path.replace("&source=claude", "")]) expect((await api().get(url)).status).toBe(400);
});
test("partial, no pointers, erased, absent canonical snapshot refuse", async () => {
  for (const fixture of [api({ partial: () => true }), api({ erased: () => true }), api({ pricing: { state: async () => ({ pointers: 0, live: 0 }) } }), api({ pricing: { state: async () => ({ pointers: 1, live: 0 }) } }), api({ pricing: { source: async () => ({ rows, legacyCoverage: null, generation, exists: false }) } })]) expect((await fixture.get()).status).toBe(501);
});
test("generation changes during pricing cannot serve stale estimates", async () => {
  let reads = 0;
  const fixture = api({ pricing: { source: async () => ({ rows, legacyCoverage: null, generation: ++reads === 1 ? generation : "d".repeat(64), exists: true }) } });
  expect(await body(await fixture.get())).toMatchObject({ error: { reason: "pricing_generation_changed" } });
});
test("erasure and partial changes during pricing win before return", async () => {
  for (const mode of ["erased", "partial"]) {
    let changed = false;
    const fixture = api({ erased: () => mode === "erased" && changed, partial: () => mode === "partial" && changed, pricing: { pricer: { async priceUsage() { changed = true; return { schema: "burn.usage-prices.v1", pricing: pins, prices: [{ costKnown: false, costUsdMicros: null, breakdown: null }] }; } } } });
    expect(await body(await fixture.get())).toMatchObject({ error: { reason: mode === "erased" ? "pricing_erased" : "pricing_session_partial" } });
  }
});
test("operator fence after IO suppresses the success payload", async () => {
  let checks = 0;
  expect((await api({ fence: async () => ++checks > 1 }).get()).status).toBe(404);
});
test("deadline covers state, source and SDK; slow SDK cannot return later payload", async () => {
  const fixture = api({ pricing: { deadlineMs: 5, pricer: { async priceUsage() { await new Promise((resolve) => setTimeout(resolve, 30)); return {}; } } } });
  expect(await body(await fixture.get())).toMatchObject({ error: { reason: "pricing_deadline" } });
});
test("SDK error is unavailable and does not expose native message", async () => {
  const fixture = api({ pricing: { pricer: { async priceUsage() { throw new Error("fx-private-payload"); } } } });
  const response = await fixture.get(); expect(response.status).toBe(503); expect(await response.text()).not.toContain("fx-private-payload");
});
test("synchronous SDK work cannot serve after the deadline before timers run", async () => {
  const fixture = api({ pricing: { deadlineMs: 5, pricer: { async priceUsage() {
    const until = performance.now() + 15;
    while (performance.now() < until) { /* synchronous native-call stand-in */ }
    return { schema: "burn.usage-prices.v1", pricing: pins, prices: [{ costKnown: false, costUsdMicros: null, breakdown: null }] };
  } } } });
  expect(await body(await fixture.get())).toMatchObject({ error: { reason: "pricing_deadline" } });
});
