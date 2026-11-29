/** Bob Costas object fallback for the self-host service only; exact flag, default off. */
import type { TenantRunner } from "./liveness.ts";
import { pointerSummaryFallback, type SummaryFallback } from "./summary-fallback.ts";

export async function serviceSummaryFallback(
  env: NodeJS.ProcessEnv,
  run: TenantRunner,
  fetcher: typeof fetch = (input, init) => fetch(input, init),
): Promise<SummaryFallback | undefined> {
  if (env.READ_API_SUMMARY_FALLBACK_ENABLED !== "true") return undefined;
  if (!env.LOCKER_BUCKET?.trim()) throw new Error("session read api: summary fallback requires LOCKER_BUCKET");
  if (env.PIPELINE_ORG_FROM_PREFIX !== "true")
    throw new Error("session read api: summary fallback requires PIPELINE_ORG_FROM_PREFIX=true");
  // Import only for the selected self-host path. Use the same native provider
  // selection as canonical reads, never the vendor's S3-only configuration.
  const { buildLockerStore, lockerStorageNamespace } = await import("../shared/locker.ts");
  // Azure: the configured Locker's physical namespace, checked on every lookup before any Blob GET (startup fails
  // without PIPELINE_KEY_PREFIX). Undefined on S3/GCS: the unchanged SQL and checks.
  const namespace = lockerStorageNamespace(env);
  const { keyringFromEnv } = await import("../shared/keyring.ts");
  let keyring: Awaited<ReturnType<typeof keyringFromEnv>>;
  try {
    // Includes SUMMARY_MASTER_KEYS_FILE (mounted Secret); resolve once at boot.
    keyring = await keyringFromEnv(env);
  } catch {
    // File errors can carry paths; parser errors can carry key IDs. Neither
    // belongs in the startup error, nor should broken custody serve empty200.
    throw new Error("session read api: summary fallback requires valid SUMMARY_MASTER_KEYS or SUMMARY_MASTER_KEYS_FILE");
  }
  const bounded: typeof fetch = (input, init) => {
    const deadline = AbortSignal.timeout(5_000);
    return fetcher(input, { ...init, signal: init?.signal ? AbortSignal.any([init.signal, deadline]) : deadline });
  };
  const raw = buildLockerStore(env, { fetch: bounded });
  return pointerSummaryFallback({
    run,
    raw: () => raw,
    prefix: { PIPELINE_KEY_PREFIX: env.PIPELINE_KEY_PREFIX, PIPELINE_ORG_FROM_PREFIX: "true" },
    keyring: async () => keyring,
    ...(namespace ? { storageNamespaceSha256: namespace.storageNamespaceSha256 } : {}),
  });
}
