/**
 * Azure Blob startup self-check: before a service reports ready it proves, against the real container with the real
 * credential, the operations it needs, and fails with one plain-English sentence that names the cause and the fix.
 *
 *   read-write (writers: consumer, indexer, workers, publisher, analysis runner, erase):
 *     write a probe blob, read it back (bytes compared), list its prefix, delete it.
 *   read-only (the read API), or operations "list-read" (a writer whose own probe proves write and delete): list the
 *     probe prefix and read a probe key (a 404 proves authorization). Nothing is written.
 * In a versioned container the deleted probe leaves a previous version; `purge` (best effort) erases it.
 *
 * The probe lives under <keyRoot>/.self-check/<service>/ and is removed. AZURE_STORAGE_SELF_CHECK=off skips it (for
 * emulators or break-glass); anything else runs it. No token, key or SAS appears in any message.
 */
import { ObjectStoreError } from "../../packages/object-store/src/errors.ts";
import type { ObjectStore } from "../../packages/object-store/src/index.ts";
import type { AzureCredentialSource } from "./azure-credential.ts";

/** Upper bound on list pages the self-check follows to find its own probe. */
const SELF_CHECK_MAX_LIST_PAGES = 50;

export type SelfCheckStep = "credential" | "write" | "read" | "list" | "delete";

export class AzureSelfCheckError extends Error {
  constructor(readonly code: string, readonly step: SelfCheckStep, message: string) {
    super(message);
    this.name = "AzureSelfCheckError";
  }
}

export interface AzureSelfCheckArgs {
  store: ObjectStore;
  account: string;
  container: string;
  endpoint?: string;
  source: AzureCredentialSource;
  /** Key root (e.g. PIPELINE_KEY_PREFIX), service name and the access the service needs. */
  keyRoot: string;
  service: string;
  access: "read-write" | "read-only";
  env?: NodeJS.ProcessEnv;
  id?: () => string;
  /** Where the failure sentence goes before the throw (default stderr): entrypoints log codes only, so this is the
   * line an operator reads. The sentence never carries a key, token or SAS. */
  report?: (line: string) => void;
  /**
   * Which operations to prove (default: by access). "list-read" is for a writer whose own startup probe already proves
   * write and version-delete with the same credential (the analysis runner and the erase jobs: blob-versioning.ts),
   * so the self-check writes nothing; its messages still name the writer role.
   */
  operations?: "write-read-list-delete" | "list-read";
  /** The probe directory (no trailing "/"); default <keyRoot>/.self-check/<service>. A job with its own reserved probe
   * directory (the runner's and the erase jobs' .runner-probe/<job>) passes that. */
  probePrefix?: string;
  /** The service deletes exact blob versions (runner, erase, publication GC): messages name ROLE_VERSION_ERASE. */
  deletesVersions?: boolean;
  /**
   * After a successful delete, erase the probe's remaining versions (a versioned container keeps the deleted blob as
   * a previous version). Best effort: deleting a version needs a permission beyond Storage Blob Data Contributor
   * (blobs/deleteBlobVersion/action), which a service that never deletes versions must not be required to hold.
   */
  purge?: (key: string, prefix: string) => Promise<void>;
}

/** The key root used when none is configured: the repository default (INGEST_KEY_ROOT defaults to it too). */
export const DEFAULT_KEY_ROOT = "96bulls";
const ROLE = "Storage Blob Data Contributor";
const ROLE_READ = "Storage Blob Data Reader";
/** Services that delete exact blob versions (analysis runner, erase, publication GC): Contributor is not enough. */
export const ROLE_VERSION_ERASE = "Storage Blob Data Contributor plus the data action Microsoft.Storage/storageAccounts/blobServices/containers/blobs/deleteBlobVersion/action (a custom role), or Storage Blob Data Owner";
const roleFor = (a: AzureSelfCheckArgs) => a.access === "read-only" ? ROLE_READ : a.deletesVersions ? ROLE_VERSION_ERASE : ROLE;

function who(a: AzureSelfCheckArgs): string {
  return a.source === "workload-identity" ? "the pod's workload identity"
    : a.source === "managed-identity" ? "the managed identity"
    : a.source === "shared-key" ? "the storage account key"
    : "the leased SAS";
}

/** The Azure error code carried in a store error's detail (the service's <Code> or x-ms-error-code). */
export function azureErrorCode(error: unknown): string | undefined {
  const m = /<Code>([A-Za-z]+)<\/Code>/.exec(String((error as Error)?.message ?? ""));
  return m?.[1];
}

/** The sentence printed when a version-erasing service's versioning probe is refused (verified live: Contributor alone
 * gets 403 OperationNotAllowedOnAutomaticSnapshot on an exact-version delete). */
export function versionEraseRefusedSentence(account: string, container: string): string {
  return `Azure Blob versioning check refused: this identity can read and write container "${container}" on storage account ` +
    `"${account}" but cannot delete exact blob versions, which analysis cleanup, erase and publication GC need. ` +
    `Grant "${ROLE_VERSION_ERASE}" on the container or the storage account.`;
}

/** One plain-English sentence for a failed step. Exported for tests. */
export function explainSelfCheckFailure(a: AzureSelfCheckArgs, step: SelfCheckStep, error: unknown): AzureSelfCheckError {
  const where = `container "${a.container}" on storage account "${a.account}"`;
  const e = error as { code?: string; status?: number; message?: string; name?: string };
  // Credential errors from the chain are already plain English.
  if (e?.name === "AzureCredentialError")
    return Object.assign(new AzureSelfCheckError(e.code ?? "azure_credential", "credential", String(e.message)),
      { retryable: (error as { retryable?: boolean }).retryable === true });
  const az = azureErrorCode(error);
  const status = e?.status ?? (error instanceof ObjectStoreError ? (error as ObjectStoreError & { status?: number }).status : undefined);
  if (az === "KeyBasedAuthenticationNotPermitted")
    return new AzureSelfCheckError("azure_shared_key_disabled", step,
      `Azure Blob self-check failed (${step}): Shared Key access is disabled on storage account "${a.account}", so ${who(a)} cannot be used. ` +
      `Use workload identity or a managed identity instead (set the auth mode to default or workload-identity and remove the account key), ` +
      `and grant that identity "${roleFor(a)}" on ${where}.`);
  if (az === "AuthorizationPermissionMismatch" || az === "AuthorizationFailure")
    return new AzureSelfCheckError("azure_permission_missing", step,
      `Azure Blob self-check failed (${step}): ${who(a)} is authenticated but not allowed to ${step} blobs in ${where}. ` +
      `Assign the role "${roleFor(a)}" to that identity on the container or the storage account` +
      `${az === "AuthorizationFailure" ? " (or the storage firewall / private endpoint is blocking this network)" : ""}.`);
  if (az === "AuthenticationFailed" || az === "InvalidAuthenticationInfo" || status === 401)
    return new AzureSelfCheckError("azure_authentication_failed", step,
      `Azure Blob self-check failed (${step}): Azure rejected ${who(a)} for storage account "${a.account}". ` +
      (a.source === "shared-key" ? "The account key is wrong or was rotated; update the key Secret."
        : "The token was not accepted for this storage account; check the identity's tenant and the token scope (AZURE_STORAGE_TOKEN_SCOPE)."));
  if (az === "ContainerNotFound" || (status === 404 && step === "list"))
    return new AzureSelfCheckError("azure_container_missing", step, `Azure Blob self-check failed (${step}): ${where} does not exist. Create it, or fix the container name.`);
  if (az === "AccountIsDisabled" || az === "ResourceNotFound" && step === "list")
    return new AzureSelfCheckError("azure_account_unavailable", step, `Azure Blob self-check failed (${step}): storage account "${a.account}" is disabled or was not found at ${a.endpoint ?? "its public endpoint"}.`);
  if (e?.code === "transient" && status === undefined)
    return new AzureSelfCheckError("azure_unreachable", step,
      `Azure Blob self-check failed (${step}): could not reach the blob endpoint ${a.endpoint ?? `https://${a.account}.blob.core.windows.net`}. ` +
      `Check DNS and network access (for a private endpoint, the private DNS zone privatelink.blob.core.windows.net and the VNet link).`);
  // The store's own transient classes: 408 (timeout), 429 (throttling) and 5xx are retryable, never refusals.
  if (status !== undefined && (status >= 500 || status === 408 || status === 429))
    return Object.assign(new AzureSelfCheckError("azure_unavailable", step,
      `Azure Blob self-check failed (${step}): the storage service answered HTTP ${status} for ${where} (${status === 429 ? "throttled" : status === 408 ? "request timeout" : "server error"}). This is usually temporary; the service will retry.`), { retryable: true });
  if (status === 403)
    return new AzureSelfCheckError("azure_forbidden", step,
      `Azure Blob self-check failed (${step}): access to ${where} was denied${az ? ` (${az})` : ""}. Check the identity's role ("${roleFor(a)}") and the storage firewall.`);
  return new AzureSelfCheckError("azure_self_check_failed", step,
    `Azure Blob self-check failed (${step}) on ${where}${az ? ` (${az})` : status ? ` (HTTP ${status})` : ""}.`);
}

/**
 * For jobs whose exit code says "do not retry" (2) versus "retry" (1): the self-check codes a rerun cannot fix, as
 * the job's existing refusal kind ("auth_refused" or "container_missing"), else undefined (transient: unreachable,
 * a 5xx, an unclassified failure).
 */
export function selfCheckRefusalKind(error: unknown): "auth_refused" | "container_missing" | undefined {
  if (!(error instanceof AzureSelfCheckError)) return undefined;
  // Retryable failures (a token endpoint blip, IMDS unavailable, a 5xx, an unreachable endpoint) are never refusals.
  if ((error as { retryable?: boolean }).retryable || error.code === "azure_unreachable" || error.code === "azure_unavailable") return undefined;
  if (error.code === "azure_container_missing") return "container_missing";
  // Everything else is deterministic (configuration, permission, an unclassified 4xx): a rerun cannot fix it.
  return "auth_refused";
}

/** Run the check; resolves when every required operation succeeded, else throws AzureSelfCheckError. */
export async function azureStorageSelfCheck(a: AzureSelfCheckArgs): Promise<void> {
  try { await selfCheck(a); } catch (error) {
    const report = a.report ?? ((line: string) => console.error(line));
    report(error instanceof AzureSelfCheckError ? error.message : `Azure Blob self-check failed: ${(error as { code?: string })?.code ?? "unknown error"}`);
    throw error;
  }
}

async function selfCheck(a: AzureSelfCheckArgs): Promise<void> {
  if ((a.env ?? process.env).AZURE_STORAGE_SELF_CHECK?.trim().toLowerCase() === "off") return;
  // No configured root (PIPELINE_KEY_PREFIX unset): the repo's default key root (INGEST_KEY_ROOT's default). A key may not
  // start with "." (reserved), so the probe stays under "<root>/.self-check/", never at the container top.
  const root = a.keyRoot.replace(/^\/+|\/+$/g, "") || DEFAULT_KEY_ROOT;
  // The store refuses a trailing "/" in a list prefix (an empty key segment): list the directory name, match exactly.
  const prefix = a.probePrefix?.replace(/\/+$/, "") ?? `${root}/.self-check/${a.service}`;
  const key = `${prefix}/${(a.id ?? (() => crypto.randomUUID()))()}.txt`;
  const run = async <T>(step: SelfCheckStep, op: () => Promise<T>): Promise<T> => {
    try { return await op(); } catch (error) { throw explainSelfCheckFailure(a, step, error); }
  };
  if (a.access === "read-only" || a.operations === "list-read") {
    await run("list", () => a.store.list(prefix as never));
    await run("read", async () => { try { return await a.store.get(key as never); } catch (e) { if ((e as { code?: string }).code === "not_found") return null; throw e; } });
    return;
  }
  const body = new TextEncoder().encode(`self-check ${a.service} ${new Date().toISOString()}`);
  await run("write", () => a.store.put(key as never, body));
  let failure: unknown;
  try {
    const stream = await run("read", () => a.store.get(key as never));
    const bytes = new Uint8Array(await new Response(stream).arrayBuffer());
    if (bytes.length !== body.length || bytes.some((x, i) => x !== body[i]))
      throw new AzureSelfCheckError("azure_read_mismatch", "read", `Azure Blob self-check failed (read): the probe blob read back from container "${a.container}" did not match what was written.`);
    // Follow continuation pages: other probes (or a busy prefix) can push the new key past the first page. Bounded, so
    // a misbehaving listing cannot loop forever; not finding the key within the bound is the list failure.
    let listed = false;
    let cursor: string | undefined;
    for (let pages = 0; pages < SELF_CHECK_MAX_LIST_PAGES && !listed; pages++) {
      const page = await run("list", () => a.store.list(prefix as never, cursor));
      listed = page.items.some((o) => String(o.key) === key);
      cursor = page.nextCursor;
      if (!cursor) break;
    }
    if (!listed)
      throw new AzureSelfCheckError("azure_list_mismatch", "list", `Azure Blob self-check failed (list): the probe blob was not listed in container "${a.container}".`);
  } catch (error) {
    failure = error;
  }
  // Always remove the probe. A failed delete is the reported failure only when nothing failed before it (cleanup never
  // masks the first, more useful error).
  let deleted = false;
  try { await run("delete", () => a.store.delete(key as never)); deleted = true; }
  catch (error) { if (!failure) failure = error; }
  if (deleted && a.purge) await a.purge(key, `${prefix}/`).catch(() => {});
  if (failure) throw failure;
}
