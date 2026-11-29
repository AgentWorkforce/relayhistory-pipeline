/**
 * The once-only warning claim, as a create-only object in the pipeline's object store: the first writer of a pull
 * request's key wins, so two triggers (or two runner replicas) racing on one pull request send one warning. No
 * database table, so no migration.
 *
 * The key is a hash of the repository and number, under its own prefix; the record holds the pair, the score,
 * the trigger and the time, never session content or a workspace id. A store error throws: the caller then sends
 * nothing, because sending without a claim could repeat a warning.
 */
import { createHash } from "node:crypto";
import { isObjectStoreError, objectKey, readAll, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import type { FilesCache } from "./github.ts";

/** Under stacks/aws/session-pipeline.ts OVERLAP_ALERTS_OBJECT_GLOB, the only root the pipeline role may use for these. */
export const CLAIM_PREFIX = "overlap-alerts/v1/claims";

export function claimKey(key: string): string {
  return `${CLAIM_PREFIX}/${createHash("sha256").update(key).digest("hex")}.json`;
}

export function objectStoreClaim(store: ObjectStore): (key: string, record: Record<string, unknown>) => Promise<boolean> {
  return async (key, record) => {
    const bytes = new TextEncoder().encode(JSON.stringify({ key, ...record }));
    try {
      const ack = await store.put(objectKey(claimKey(key)), bytes, { ifNoneMatch: true, contentType: "application/json" });
      return ack.created;
    } catch (error) {
      if (isObjectStoreError(error, "already_exists") || isObjectStoreError(error, "precondition_failed")) return false;
      throw error;
    }
  };
}

export const FILES_PREFIX = "overlap-alerts/v1/closed-files";

/** Closed pull requests' file lists (repository metadata only), create-only, read on cold start. */
export function objectStoreFilesCache(store: ObjectStore): FilesCache {
  const key = (k: string) => objectKey(`${FILES_PREFIX}/${createHash("sha256").update(k).digest("hex")}.json`);
  return {
    async get(k) {
      try {
        const v = JSON.parse(new TextDecoder().decode(await readAll(await store.get(key(k))))) as { files?: unknown; complete?: unknown };
        return Array.isArray(v.files) && v.files.every((f) => typeof f === "string") && typeof v.complete === "boolean" ? { files: v.files as string[], complete: v.complete } : null;
      } catch { return null; }
    },
    async put(k, value) {
      try { await store.put(key(k), new TextEncoder().encode(JSON.stringify(value)), { ifNoneMatch: true, contentType: "application/json" }); } catch { /* a cache */ }
    },
  };
}
