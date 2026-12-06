/**
 * The Locker client every service uses.
 *
 * LOCKER_PROVIDER selects the adapter. Unset is S3:
 *   - static keys when LOCKER_ACCESS_KEY_ID/LOCKER_SECRET_ACCESS_KEY are set (local MinIO);
 *   - otherwise EKS Pod Identity: the agent injects AWS_CONTAINER_CREDENTIALS_FULL_URI and
 *     AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE; credentials are short-lived and refreshed
 *     before expiry by the S3 driver's cached provider. No key is stored anywhere.
 * LOCKER_ENDPOINT is optional for S3: unset means AWS S3 in LOCKER_REGION.
 *
 * LOCKER_PROVIDER=gcs uses the GCS adapter and a GKE metadata-server token.
 * HMAC keys are refused. Production AWS S3 does not set LOCKER_PROVIDER.
 *
 * LOCKER_PROVIDER=fs (LOCKER_FS_ROOT) and LOCKER_PROVIDER=azure (Shared Key) are self-host
 * options, only when named; see locker-selection.ts for their rules.
 */
import { readFile } from "node:fs/promises";
import { createGcsStore, createS3Store, isObjectStoreError, objectKey, objectStoreManifestReader, readAll, type ManifestReader, type ObjectStore, type RawStore } from "./vendor.ts";
import type { AwsCredentials } from "../../packages/object-store/src/sigv4.ts";
import type { GcsToken } from "../../packages/object-store/src/gcs.ts";
import { createAzureBlobStore } from "../../packages/object-store/src/azure.ts";
import { createFsStore } from "../../packages/object-store/src/fs.ts";
import { optional, required } from "./env.ts";
import { assertLockerSelection, azureLockerAuth, gcsTokenUri, lockerProvider, trustedGcsTokenUri } from "./locker-selection.ts";
import { azureSasSocketToken } from "./azure-sas-socket.ts";
import { resolveAzureCredential, type ResolvedAzureCredential } from "./azure-credential.ts";
import { azureStorageNamespace, type AzureStorageNamespace } from "./storage-namespace.ts";
import { azureStorageSelfCheck } from "./azure-self-check.ts";
import { destinationPolicy } from "./destination-url.ts";

export type CredentialSource = "static" | "pod-identity";

export function lockerSettings() {
  return {
    endpoint: process.env.LOCKER_ENDPOINT || undefined,
    bucket: required("LOCKER_BUCKET"),
    region: optional("LOCKER_REGION", "us-east-1"),
  };
}

export function credentialSource(env: NodeJS.ProcessEnv = process.env): CredentialSource {
  if (env.LOCKER_ACCESS_KEY_ID && env.LOCKER_SECRET_ACCESS_KEY) return "static";
  if (env.AWS_CONTAINER_CREDENTIALS_FULL_URI) return "pod-identity";
  throw new Error("96bulls: no Locker credentials: set LOCKER_ACCESS_KEY_ID/LOCKER_SECRET_ACCESS_KEY, or run with EKS Pod Identity");
}

interface ContainerCredentials {
  AccessKeyId: string;
  SecretAccessKey: string;
  Token?: string;
  Expiration?: string;
}

/**
 * The only hosts the credentials token may be sent to: the EKS Pod Identity agent
 * (169.254.170.23, fd00:ec2::23), the ECS endpoint (169.254.170.2) and loopback.
 * Mirrors the AWS SDKs' allowlist, so a misconfigured URI can't capture the token.
 */
const TRUSTED_CREDENTIAL_HOSTS = new Set(["169.254.170.23", "[fd00:ec2::23]", "169.254.170.2", "127.0.0.1", "localhost", "[::1]"]);

export function trustedCredentialsUri(uri: string): boolean {
  try {
    const u = new URL(uri);
    if (u.protocol === "https:") return true;
    return u.protocol === "http:" && TRUSTED_CREDENTIAL_HOSTS.has(u.hostname.startsWith("[") ? u.hostname : u.hostname);
  } catch {
    return false;
  }
}

/** EKS Pod Identity / container credentials endpoint (the same contract the AWS SDKs use). */
export async function podIdentityCredentials(env: NodeJS.ProcessEnv = process.env, fetcher: typeof fetch = fetch): Promise<AwsCredentials> {
  const uri = env.AWS_CONTAINER_CREDENTIALS_FULL_URI;
  if (!uri) throw new Error("96bulls: AWS_CONTAINER_CREDENTIALS_FULL_URI is not set");
  if (!trustedCredentialsUri(uri)) throw new Error("96bulls: AWS_CONTAINER_CREDENTIALS_FULL_URI is not a trusted credentials endpoint; refusing to send the token");
  const tokenFile = env.AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE;
  const token = tokenFile ? (await readFile(tokenFile, "utf8")).trim() : env.AWS_CONTAINER_AUTHORIZATION_TOKEN;
  const res = await fetcher(uri, { headers: token ? { authorization: token } : {} });
  if (!res.ok) throw Object.assign(new Error(`96bulls: pod identity credentials: http ${res.status}`), { code: "credentials_unavailable", retryable: true });
  const c = (await res.json()) as ContainerCredentials;
  return {
    accessKeyId: c.AccessKeyId,
    secretAccessKey: c.SecretAccessKey,
    ...(c.Token ? { sessionToken: c.Token } : {}),
    ...(c.Expiration ? { expiresAt: new Date(c.Expiration) } : {}),
  };
}

export function lockerCredentials(env: NodeJS.ProcessEnv = process.env): AwsCredentials | (() => Promise<AwsCredentials>) {
  return credentialSource(env) === "static"
    ? { accessKeyId: env.LOCKER_ACCESS_KEY_ID!, secretAccessKey: env.LOCKER_SECRET_ACCESS_KEY! }
    : () => podIdentityCredentials(env);
}

interface GcsMetadataToken {
  access_token?: string;
  expires_in?: number;
}

/** GKE Workload Identity token. The access token is not logged. */
export async function gcsMetadataToken(env: NodeJS.ProcessEnv = process.env, fetcher: typeof fetch = fetch): Promise<GcsToken> {
  const uri = gcsTokenUri(env);
  if (!trustedGcsTokenUri(uri)) {
    throw new Error("96bulls: LOCKER_GCS_TOKEN_URI is not the GKE metadata server or loopback");
  }
  const res = await fetcher(uri, { headers: { "Metadata-Flavor": "Google" } });
  if (!res.ok) throw Object.assign(new Error(`96bulls: GKE metadata token: http ${res.status}`), { code: "credentials_unavailable", retryable: true });
  const body = (await res.json()) as GcsMetadataToken;
  if (!body.access_token) throw new Error("96bulls: GKE metadata server returned no access_token");
  const expiresAt = typeof body.expires_in === "number" ? new Date(Date.now() + body.expires_in * 1000) : undefined;
  return { accessToken: body.access_token, ...(expiresAt ? { expiresAt } : {}) };
}

/**
 * Optional overrides for buildLockerStore; omitted, the store is exactly as before.
 *   fetch        the object requests' fetch (e.g. one that carries a request's abort signal)
 *   credentials  the S3 credentials (e.g. one process-wide cached provider shared by short-lived stores)
 *   gcsToken     the GCS token source (likewise)
 */
export interface LockerStoreOptions {
  fetch?: typeof fetch;
  credentials?: AwsCredentials | (() => Promise<AwsCredentials>);
  gcsToken?: () => Promise<GcsToken>;
}

/** Build the store described by env. Does not cache and does not read process.env unless env is omitted. */
export function buildLockerStore(env: NodeJS.ProcessEnv = process.env, options: LockerStoreOptions = {}): RawStore {
  assertLockerSelection(env);
  const provider = lockerProvider(env);
  const bucket = env.LOCKER_BUCKET;
  if (!bucket) throw new Error("96bulls: missing required env LOCKER_BUCKET");
  if (provider === "gcs") {
    return {
      provider: "gcs",
      bucket,
      store: createGcsStore({
        bucket,
        ...(env.LOCKER_ENDPOINT ? { baseUrl: env.LOCKER_ENDPOINT } : {}),
        token: options.gcsToken ?? (() => gcsMetadataToken(env)),
        ...(options.fetch ? { fetch: options.fetch } : {}),
      }),
    };
  }
  if (provider === "fs") {
    return { provider: "fs", bucket, store: createFsStore({ root: env.LOCKER_FS_ROOT!.trim() }) };
  }
  if (provider === "azure") {
    return {
      provider: "azure",
      bucket,
      store: createAzureBlobStore({
        account: env.LOCKER_AZURE_ACCOUNT!.trim(),
        container: bucket,
        ...(env.LOCKER_ENDPOINT ? { endpoint: env.LOCKER_ENDPOINT } : {}),
        auth: lockerAzureCredential(env).auth,
        ...(options.fetch ? { fetch: options.fetch } : {}),
      }),
    };
  }
  return {
    provider: "s3",
    bucket,
    store: createS3Store({
      bucket,
      region: env.LOCKER_REGION || "us-east-1",
      ...(env.LOCKER_ENDPOINT ? { endpoint: env.LOCKER_ENDPOINT } : {}),
      credentials: options.credentials ?? lockerCredentials(env),
      ...(options.fetch ? { fetch: options.fetch } : {}),
    }),
  };
}

/**
 * The configured Azure Locker's physical namespace capability (storage-namespace.ts), or undefined for every
 * other provider. Built from the same settings buildLockerStore uses (LOCKER_AZURE_ACCOUNT, LOCKER_BUCKET,
 * LOCKER_ENDPOINT) plus the writer key root PIPELINE_KEY_PREFIX, which is REQUIRED on azure: a guessed root
 * would name another namespace. Never reads the account key; never derived from a pointer row, manifest or
 * notification. The indexer stamps pointers with it and the read API refuses any pointer that does not carry it.
 */
export function lockerStorageNamespace(env: NodeJS.ProcessEnv = process.env): AzureStorageNamespace | undefined {
  if (lockerProvider(env) !== "azure") return undefined;
  assertLockerSelection(env);
  const keyRoot = (env.PIPELINE_KEY_PREFIX ?? "").replace(/^\/+|\/+$/g, "");
  if (!keyRoot) throw Object.assign(new Error("96bulls: LOCKER_PROVIDER=azure needs PIPELINE_KEY_PREFIX (the writer key root)"), { code: "storage_namespace_invalid" });
  return azureStorageNamespace({
    account: env.LOCKER_AZURE_ACCOUNT!.trim(),
    container: env.LOCKER_BUCKET!,
    ...(env.LOCKER_ENDPOINT ? { endpoint: env.LOCKER_ENDPOINT } : {}),
  }, keyRoot, destinationPolicy(env));
}

/**
 * One process-wide lease source per socket path, so the per-request stores the read API builds (service-canonical.ts)
 * share one lease instead of one GET /lease each. Renewal starts 5 minutes before the held lease's expiry; a failed
 * renewal keeps serving the held lease while it has more than 30 s left (the receiver keeps it valid until expiry),
 * then fails closed with the helper's retryable credentials_unavailable. After a failed renewal the socket is not asked
 * again for 5 s while the held lease is served (bounded retry). Only a later expiry replaces the held lease.
 * Never a Shared Key fallback.
 */
const SAS_RENEW_BEFORE_MS = 300_000, SAS_MIN_REMAINING_MS = 30_000, SAS_RETRY_AFTER_MS = 5_000;
const sasLeases = new Map<string, () => Promise<{ sas: string; expiresAt: Date }>>();
export function sasSocketLease(
  socketPath: string,
  fetchLease: () => Promise<{ sas: string; expiresAt: Date }> = azureSasSocketToken({ socketPath }),
  now: () => number = Date.now,
): () => Promise<{ sas: string; expiresAt: Date }> {
  const existing = sasLeases.get(socketPath);
  if (existing) return existing;
  let held: { sas: string; expiresAt: Date } | undefined;
  let inflight: Promise<{ sas: string; expiresAt: Date }> | undefined;
  let retryAt = 0;
  const lease = async () => {
    const usable = () => held !== undefined && held.expiresAt.getTime() - SAS_MIN_REMAINING_MS > now();
    if (held && held.expiresAt.getTime() - SAS_RENEW_BEFORE_MS > now()) return held;
    if (usable() && now() < retryAt) return held!;
    try {
      inflight ??= fetchLease().finally(() => { inflight = undefined; });
      const fresh = await inflight;
      if (!held || fresh.expiresAt.getTime() > held.expiresAt.getTime()) held = fresh;
      // A successful answer that does not extend the lease (same or earlier expiry) is still subject to the 30 s floor.
      if (!usable()) throw Object.assign(new Error("credentials_unavailable"), { code: "credentials_unavailable", retryable: true });
      return held!;
    } catch (error) {
      retryAt = now() + SAS_RETRY_AFTER_MS;
      if (usable()) return held!;
      throw error;
    }
  };
  sasLeases.set(socketPath, lease);
  return lease;
}

/** Test-only: forget every process-wide lease source. */
export function resetSasLeasesForTests(): void { sasLeases.clear(); }

/**
 * The Azure Locker's credential (DefaultAzureCredential chain, azure-credential.ts): workload identity, managed
 * identity, account key or SAS socket, per LOCKER_AZURE_AUTH (unset = default chain). Entra credentials are resolved
 * once per process and identity settings, so the per-request stores share one cached token (never one per request).
 */
const azureCredentials = new Map<string, ResolvedAzureCredential>();
export function lockerAzureCredential(env: NodeJS.ProcessEnv = process.env): ResolvedAzureCredential {
  const accountKey = env.LOCKER_AZURE_ACCOUNT_KEY?.trim() || undefined;
  const inputs = {
    mode: azureLockerAuth(env),
    env,
    ...(accountKey ? { accountKey: () => accountKey } : {}),
    ...(env.LOCKER_AZURE_SAS_SOCKET ? { sas: sasSocketLease(env.LOCKER_AZURE_SAS_SOCKET) } : {}),
  };
  const id = JSON.stringify([inputs.mode, env.LOCKER_AZURE_ACCOUNT ?? "", !!accountKey, env.LOCKER_AZURE_SAS_SOCKET ?? "",
    env.AZURE_FEDERATED_TOKEN_FILE ?? "", env.AZURE_CLIENT_ID ?? "", env.AZURE_TENANT_ID ?? "", env.AZURE_AUTHORITY_HOST ?? "",
    env.IDENTITY_ENDPOINT ?? "", env.AZURE_STORAGE_TOKEN_SCOPE ?? ""]);
  const resolved = resolveAzureCredential(inputs);
  // Only Entra credentials are cached (they hold a token cache); a key or SAS lease source is already process-wide.
  if (resolved.source !== "workload-identity" && resolved.source !== "managed-identity") return resolved;
  const known = azureCredentials.get(id);
  if (known) return known;
  azureCredentials.set(id, resolved);
  return resolved;
}

/** Test-only: forget every process-wide Azure credential. */
export function resetAzureCredentialsForTests(): void { azureCredentials.clear(); }

let cached: RawStore | undefined;

/** The one Locker store for this process. */
export function lockerStore(): RawStore {
  if (cached) return cached;
  cached = buildLockerStore();
  return cached;
}

/**
 * LOCKER_PROVIDER=azure only: the startup self-check (azure-self-check.ts) against the Locker container with this
 * process's real credential, before the service reports ready. Writers prove write / read / list / delete; the read
 * API proves list / read. A failure throws one plain-English AzureSelfCheckError (the entrypoint exits non-zero, so
 * the pod never becomes ready). Any other provider: no-op. AZURE_STORAGE_SELF_CHECK=off skips it.
 */
export async function assertLockerAzureReady(service: string, access: "read-write" | "read-only",
  env: NodeJS.ProcessEnv = process.env, store?: ObjectStore, keyRoot?: string): Promise<void> {
  if (lockerProvider(env) !== "azure") return;
  const endpoint = env.LOCKER_ENDPOINT?.trim();
  const account = env.LOCKER_AZURE_ACCOUNT?.trim() ?? "", container = env.LOCKER_BUCKET ?? "";
  const credential = lockerAzureCredential(env);
  await azureStorageSelfCheck({
    store: store ?? lockerStore().store,
    account, container, ...(endpoint ? { endpoint } : {}),
    source: credential.source,
    keyRoot: keyRoot ?? env.PIPELINE_KEY_PREFIX ?? "",
    service, access, env,
    // The Locker container is versioned (the erase jobs require it): erase the probe's previous version, best effort.
    purge: async (key, prefix) => {
      const { purgeAzureBlobVersions } = await import("../session-analysis/blob-versioning.ts");
      await purgeAzureBlobVersions({ account, container, ...(endpoint ? { endpoint } : {}), auth: credential.auth }, prefix, key);
    },
  });
}

/** A Locker manifest reader; on azure it carries the configured namespace capability (lockerStorageNamespace). */
export type LockerManifestReader = ManifestReader & { readonly storageNamespace?: AzureStorageNamespace };

export function lockerManifestReader(): LockerManifestReader {
  const raw = lockerStore();
  const reader = objectStoreManifestReader(raw.store, { provider: raw.provider, bucket: raw.bucket });
  const storageNamespace = raw.provider === "azure" ? lockerStorageNamespace() : undefined;
  return storageNamespace ? Object.assign(reader, { storageNamespace }) : reader;
}

/**
 * Conditional writes, proven against the live backend. Both adapters send them already: S3 / MinIO a
 * create-only PUT with `If-None-Match: *` and a compare-and-swap with `If-Match: <etag>`; GCS
 * `x-goog-if-generation-match: 0` and `x-goog-if-generation-match: <generation>`. A backend that silently
 * ignores the header (an old MinIO, a proxy that strips it, an S3 look-alike) would turn a create into an
 * overwrite, so a feature that depends on them (the self-host async admission inbox and its privacy
 * journal) calls this once at startup and refuses to start when it throws.
 *
 * The probe writes one small object at `key` (create, refused re-create, CAS, refused stale CAS), checks
 * the stored bytes, and deletes it best effort. Errors name the failed property and an error code only,
 * never a key, a body or a credential.
 */
export class ConditionalWriteUnsupported extends Error {
  constructor(readonly property: "create_only" | "compare_and_swap" | "probe_failed", detail: string) {
    super(`96bulls: the Locker backend does not honour conditional writes (${property}: ${detail}); refusing to start`);
    this.name = "ConditionalWriteUnsupported";
  }
}

export async function assertConditionalWrites(store: ObjectStore, key: string): Promise<void> {
  const k = objectKey(key);
  const text = (v: string) => new TextEncoder().encode(JSON.stringify({ v: 1, kind: "conditional-write-probe", step: v }));
  const codeOf = (error: unknown) => {
    const c = (error as { code?: unknown })?.code;
    return typeof c === "string" && /^[A-Za-z0-9_]{1,64}$/.test(c) ? c : "error";
  };
  const step = async <T>(name: string, work: () => Promise<T>): Promise<T> => {
    try { return await work(); } catch (error) { throw new ConditionalWriteUnsupported("probe_failed", `${name} ${codeOf(error)}`); }
  };
  const refused = async (property: "create_only" | "compare_and_swap", expect: "already_exists" | "precondition_failed", work: () => Promise<unknown>) => {
    try {
      await work();
    } catch (error) {
      if (isObjectStoreError(error, expect)) return;
      throw new ConditionalWriteUnsupported("probe_failed", `${property} ${codeOf(error)}`);
    }
    throw new ConditionalWriteUnsupported(property, "a conditional PUT that must be refused succeeded");
  };
  try {
    const first = await step("create", () => store.put(k, text("a"), { ifNoneMatch: true, contentType: "application/json" }));
    if (!first.created) throw new ConditionalWriteUnsupported("create_only", "the probe object already existed");
    // A create over an existing object with other bytes must be refused (S3 412 / GCS 412).
    await refused("create_only", "already_exists", () => store.put(k, text("b"), { ifNoneMatch: true, contentType: "application/json" }));
    const swapped = await step("swap", () => store.put(k, text("c"), { ifMatch: first.version, contentType: "application/json" }));
    // The first version is now stale: a CAS against it must be refused.
    await refused("compare_and_swap", "precondition_failed", () => store.put(k, text("d"), { ifMatch: first.version, contentType: "application/json" }));
    const stored = new TextDecoder().decode(await step("read", async () => readAll((await store.getObject(k)).body)));
    if (stored !== new TextDecoder().decode(text("c")) || !swapped.created) throw new ConditionalWriteUnsupported("compare_and_swap", "the stored bytes are not the last accepted write");
  } finally {
    await store.delete(k).catch(() => {});
  }
}
