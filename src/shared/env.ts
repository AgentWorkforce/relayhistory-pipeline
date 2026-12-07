/** Typed access to the service environment. Secrets are read, never logged. */
import { assertLockerSelection, azureLockerCredentialSource, azureNeedsNodeLocker, lockerProvider } from "./locker-selection.ts";

export function required(name: string): string {
  const v = process.env[name];
  if (!v) throw new Error(`96bulls: missing required env ${name}`);
  return v;
}

export function optional(name: string, fallback: string): string {
  return process.env[name] || fallback;
}

export function flag(name: string, fallback = false): boolean {
  const v = process.env[name];
  if (v === undefined || v === "") return fallback;
  return v === "1" || v.toLowerCase() === "true";
}

export function integer(name: string, fallback: number): number {
  const v = Number(process.env[name]);
  return Number.isFinite(v) && v >= 0 ? v : fallback;
}

/** The Locker settings. Provider selection lives in locker-selection.ts. */
export function lockerEnv() {
  return {
    endpoint: process.env.LOCKER_ENDPOINT || undefined,
    bucket: required("LOCKER_BUCKET"),
    region: optional("LOCKER_REGION", "us-east-1"),
    accessKeyId: process.env.LOCKER_ACCESS_KEY_ID || undefined,
    secretAccessKey: process.env.LOCKER_SECRET_ACCESS_KEY || undefined,
  };
}

export function tenantEnv() {
  return {
    orgId: required("TENANT_ORG_ID"),
    workspaceId: optional("WORKSPACE_ID", "default"),
  };
}

/**
 * The vendored relayhistory-cloud code reads its own env names (`PIPELINE_*`,
 * `RELAYAUTH_*`). Map ours onto them once so one `LOCKER_*` block configures
 * both our services and the vendored routes.
 */
export function vendorBindings(
  extra: Record<string, string | undefined> = {},
  options: { ownLocker?: boolean } = {},
): Record<string, string | undefined> {
  assertLockerSelection();
  const locker = lockerEnv();
  const provider = lockerProvider();
  // rawStoreFromEnv (shared with the Workers) builds s3/r2/gcs/azure; fs has no vendored store, so it fails here,
  // not as "not configured". `ownLocker`: the caller reads the Locker only through buildLockerStore and nothing it
  // runs calls rawStoreFromEnv (the self-host pipeline consumer); for fs and azure it gets no PIPELINE_RAW_* at
  // all, so a stray rawStoreFromEnv sees "not configured" instead of a second store.
  const ownOnly = (provider === "fs" || provider === "azure") && options.ownLocker === true;
  if (provider === "fs" && !options.ownLocker)
    throw new Error("96bulls: LOCKER_PROVIDER=fs is not available to the vendored pipeline routes; use s3, gcs or azure");
  // The vendored (Worker-safe) adapter cannot open the pod-local lease socket, and no account key may stand in for it:
  // a sas-socket Locker serves only callers that read it through buildLockerStore (ownLocker, e.g. the consumer).
  // The vendored (Worker-safe) adapter only signs with an account key. Any other Azure credential (Entra identity or
  // SAS socket) serves only callers that read the Locker through buildLockerStore (ownLocker / custom Node stages).
  if (provider === "azure" && !options.ownLocker && azureNeedsNodeLocker(process.env))
    throw new Error(`96bulls: the Azure ${azureLockerCredentialSource(process.env)} credential is not available to the vendored pipeline routes; this worker must read the Locker through its Node store`);
  // azure: the same account, container, endpoint and Shared Key the Locker uses (assertLockerSelection validated
  // them). The key is the process's own secret env value (LOCKER_AZURE_ACCOUNT_KEY), handed to the Worker-safe
  // adapter as a value; it is never logged.
  const azure = provider === "azure" && !ownOnly;
  // Org-derived key prefixes (`<PIPELINE_KEY_PREFIX>/<org>/v1/...`): the org
  // comes from each object's prefix, so no static PIPELINE_ORG_ID may be set
  // (it would win in orgResolverFromEnv and pin every object to one org).
  const orgFromPrefix = process.env.PIPELINE_ORG_FROM_PREFIX === "true";
  const tenant = orgFromPrefix ? undefined : tenantEnv();
  return {
    ENVIRONMENT: optional("ENVIRONMENT", "local"),
    ...(ownOnly ? {} : { PIPELINE_RAW_PROVIDER: provider, PIPELINE_RAW_S3_BUCKET: locker.bucket }),
    ...(azure
      ? {
          PIPELINE_RAW_AZURE_ACCOUNT: process.env.LOCKER_AZURE_ACCOUNT?.trim(),
          PIPELINE_RAW_AZURE_ACCOUNT_KEY: process.env.LOCKER_AZURE_ACCOUNT_KEY?.trim(),
          ...(locker.endpoint ? { PIPELINE_RAW_AZURE_ENDPOINT: locker.endpoint } : {}),
        }
      : {}),
    // S3 and R2 still consume these names. GCS must not receive HMAC keys;
    // rawStoreFromEnv builds the GCS adapter from the bucket and a metadata token.
    ...(provider === "s3"
      ? {
          PIPELINE_RAW_S3_ENDPOINT: locker.endpoint,
          PIPELINE_RAW_S3_REGION: locker.region,
          PIPELINE_RAW_S3_ACCESS_KEY_ID: locker.accessKeyId,
          PIPELINE_RAW_S3_SECRET_ACCESS_KEY: locker.secretAccessKey,
        }
      : {}),
    ...(orgFromPrefix ? { PIPELINE_ORG_FROM_PREFIX: "true" } : { PIPELINE_ORG_ID: tenant!.orgId }),
    PIPELINE_RECONCILE_ENABLED: optional("PIPELINE_RECONCILE_ENABLED", "true"),
    PIPELINE_RECONCILE_LOOKBACK_MINUTES: optional("PIPELINE_RECONCILE_LOOKBACK_MINUTES", "15"),
    ...(process.env.PIPELINE_KEY_PREFIX ? { PIPELINE_KEY_PREFIX: process.env.PIPELINE_KEY_PREFIX } : {}),
    ...extra,
  };
}
