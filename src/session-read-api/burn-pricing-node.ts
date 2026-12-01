/** Self-host Node only. The publisher must install an immutable qualified SDK.
 * No runtime downloads, arbitrary import paths, CLI/ledger fallback or tariffs.
 */
import { validateBurnPins, BurnPricingError, type BurnPins, type BurnPricer } from "./burn-pricing.ts";

export async function burnPricingFromEnv(env: Record<string, string | undefined>, load: () => Promise<unknown> = loadInstalledSdk): Promise<{ pricer: BurnPricer; pins: BurnPins } | undefined> {
  if (env.READ_API_BURN_PRICING_ENABLED !== "1") return undefined;
  const pins: BurnPins = {
    sdkVersion: env.BURN_SDK_VERSION ?? "",
    builtinPricingSha256: env.BURN_BUILTIN_PRICING_SHA256 ?? "",
    overrideSha256: env.BURN_PRICING_OVERRIDE_SHA256 ?? null,
    ...(env.BURN_PRICING_PATH ? { pricingPath: env.BURN_PRICING_PATH } : {}),
  };
  validateBurnPins(pins);
  const sdk = await load();
  if (!sdk || typeof sdk !== "object" || !("priceUsage" in sdk) || typeof sdk.priceUsage !== "function") throw new BurnPricingError("sdk_unavailable");
  const pricer: BurnPricer = { priceUsage: sdk.priceUsage.bind(sdk) };
  // Verify actual loaded provenance and override admission at startup too.
  const proof = await pricer.priceUsage({ requests: [], ...(pins.pricingPath ? { pricingPath: pins.pricingPath } : {}) }) as { schema?: string; pricing?: Record<string, unknown>; prices?: unknown[] };
  if (proof?.schema !== "burn.usage-prices.v1" || proof.pricing?.sdkVersion !== pins.sdkVersion || proof.pricing?.builtinPricingSha256 !== pins.builtinPricingSha256 || proof.pricing?.overrideSha256 !== pins.overrideSha256 || !Array.isArray(proof.prices) || proof.prices.length !== 0) throw new BurnPricingError("sdk_contract_or_provenance");
  return { pricer, pins };
}
async function loadInstalledSdk(): Promise<unknown> {
  // A fixed package name, intentionally external to the service bundle. The
  // package/native binary must come from the reviewed image's dependency lock.
  const packageName = "@relayburn/sdk";
  return import(packageName);
}
