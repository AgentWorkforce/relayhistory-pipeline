/** Native Azure target binding and version-preserving publication GC. */
import { objectKey, type ObjectStore } from "../../packages/object-store/src/index.ts";
import { azureBlobSettings, type AzureBlobSettings, type SettingsFail } from "../shared/azure-blob-settings.ts";
import { writerAzureEndpoint } from "../session-erase/azure-target.ts";
import type { AzureAuth } from "../../packages/object-store/src/azure.ts";
import { createAzureBlobEraser } from "../migration/azure-blob-erasure/eraser.ts";
import type { ListedVersion, PreservedVersionEraser } from "../migration/neon-s3-erasure/eraser.ts";
import { publicationGenerationKey } from "./publication-runtime.ts";

export function publicationAzureSettings(env: NodeJS.ProcessEnv, fail: SettingsFail): AzureBlobSettings {
  if (Object.keys(env).some(k => k.startsWith("INGEST_PUBLISH_S3_") && env[k] !== undefined)
      || env.LOCKER_ACCESS_KEY_ID || env.LOCKER_SECRET_ACCESS_KEY) fail("azure_s3_settings_conflict");
  const settings = azureBlobSettings(env, fail, "INGEST_PUBLISH_AZURE");
  const writerAccount = env.LOCKER_AZURE_ACCOUNT?.trim() ?? "";
  const writerEndpoint = writerAzureEndpoint(env.LOCKER_ENDPOINT, writerAccount);
  if (settings.account !== writerAccount || settings.container !== env.LOCKER_BUCKET
      || writerEndpoint === undefined || writerEndpoint !== (settings.endpoint ?? null)
      || (env.INGEST_PUBLISH_BUCKET !== undefined && env.INGEST_PUBLISH_BUCKET !== settings.container))
    fail("azure_target_not_writer_store");
  return settings;
}

const no = (code: string): never => { throw Object.assign(new Error(`publication_${code}`), { code: `publication_${code}` }); };

/**
 * Reuse the strict Azure inventory/deletion traversal, keeping the CURRENT
 * redaction barrier. No base-blob DELETE is permitted: historical versions and
 * snapshots are removed by exact identity. A version-enabled store is required.
 * Retention/permanent-delete refusal, malformed inventory, changed current copy,
 * or bounded traversal exhaustion all throw; callers must not finish the ledger.
 */
export function azurePublicationEraser(args: {
  settings: AzureBlobSettings; store: ObjectStore;
  /** Entra credential (workload / managed identity; RBAC Storage Blob Data Contributor) or, legacy, the account key. */
  auth?: AzureAuth; accountKey?: () => string;
  fetcher: typeof fetch; signal: AbortSignal; deadline: number;
}): PreservedVersionEraser {
  const eraser = createAzureBlobEraser({ ...args.settings, ...(args.auth ? { auth: args.auth } : { accountKey: args.accountKey! }), fetch: args.fetcher });
  return { async eraseObjectExcept(key, preservedVersionId) {
    if (!publicationGenerationKey(key) || !preservedVersionId || preservedVersionId === "null"
        || /^(?:deleted:|snapshot:)/.test(preservedVersionId)) no("azure_gc_scope");
    const authorize = async () => {
      args.signal.throwIfAborted();
      if (Date.now() >= args.deadline) no("azure_gc_deadline");
      const head = await args.store.head(objectKey(key));
      if (!head || head.version.version !== preservedVersionId) no("azure_gc_barrier_changed");
    };
    let barrierSeen = 0;
    const select = (v: ListedVersion) => {
      if (v.versionId === preservedVersionId) {
        if (!v.latest || v.deleteMarker || ++barrierSeen > 1) no("azure_gc_barrier_changed");
        return false;
      }
      if (v.latest) no("azure_gc_barrier_changed");
      return true;
    };
    const prefix = key.slice(0, key.lastIndexOf("/") + 1);
    const budget = { pages: 100, versions: 10_000, deadlineAt: args.deadline };
    await authorize();
    const result = await eraser.eraseStep(prefix, { exactKey: key, scope: `publication-barrier:${preservedVersionId}`, select, authorize, budget });
    if (result.status !== "traversed") no("azure_gc_incomplete");
    if (barrierSeen !== 1) no("azure_gc_barrier_missing");
    barrierSeen = 0;
    const verified = await eraser.verifyErased(prefix, { exactKey: key, select, authorize, budget });
    if (verified.status !== "erased") no("azure_gc_incomplete");
    if (barrierSeen !== 1) no("azure_gc_barrier_missing");
    await authorize();
    return { deleted: result.deleted, kept: 1 };
  } };
}
