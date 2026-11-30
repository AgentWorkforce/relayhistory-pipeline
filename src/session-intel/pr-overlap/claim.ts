/**
 * Overlap alerts' records and cache in the pipeline's object store, under their own root
 * (stacks/aws/session-pipeline.ts OVERLAP_ALERTS_OBJECT_GLOB, the only root the pipeline role may use for them).
 * No database table, so no migration.
 *
 * Records are create-only: the first writer of a key wins (alert.ts uses them for the verdict, the per-minute
 * delivery attempt and the delivered marker). Keys are hashes of the repository, number and record name; a record
 * holds pull request numbers, the judge's p and reason, the trigger and times, never session content or a workspace
 * id. A store error throws: the caller then sends nothing, because sending without a record could repeat a warning.
 */
import { createHash } from "node:crypto";
import { isObjectStoreError, objectKey, readAll, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import type { RecordStore } from "./alert.ts";
import type { FilesCache } from "./github.ts";

export const RECORD_PREFIX = "overlap-alerts/v1/records";
export const FILES_PREFIX = "overlap-alerts/v1/closed-files";
const MAX_RECORD_BYTES = 16 * 1024;

const hashed = (prefix: string, k: string) => objectKey(`${prefix}/${createHash("sha256").update(k).digest("hex")}.json`);
export const recordKey = (k: string): string => hashed(RECORD_PREFIX, k);

export function objectStoreRecords(store: ObjectStore): RecordStore {
  return {
    async create(key, record) {
      const bytes = new TextEncoder().encode(JSON.stringify({ key, ...record }));
      try {
        return (await store.put(hashed(RECORD_PREFIX, key), bytes, { ifNoneMatch: true, contentType: "application/json" })).created;
      } catch (error) {
        if (isObjectStoreError(error, "already_exists") || isObjectStoreError(error, "precondition_failed")) return false;
        throw error;
      }
    },
    async read(key) {
      let bytes: Uint8Array;
      try { bytes = await readAll(await store.get(hashed(RECORD_PREFIX, key))); }
      catch (error) { if (isObjectStoreError(error, "not_found")) return null; throw error; }
      if (bytes.length > MAX_RECORD_BYTES) return null;
      try {
        const v = JSON.parse(new TextDecoder().decode(bytes)) as unknown;
        return v && typeof v === "object" && !Array.isArray(v) && (v as { key?: unknown }).key === key ? v as Record<string, unknown> : null;
      } catch { return null; }
    },
  };
}

/** Closed pull requests' file lists (repository metadata only), create-only, read on cold start. A cache: errors are misses. */
export function objectStoreFilesCache(store: ObjectStore): FilesCache {
  return {
    async get(k) {
      try {
        const v = JSON.parse(new TextDecoder().decode(await readAll(await store.get(hashed(FILES_PREFIX, k))))) as { files?: unknown; complete?: unknown };
        return Array.isArray(v.files) && v.files.every((f) => typeof f === "string") && typeof v.complete === "boolean" ? { files: v.files as string[], complete: v.complete } : null;
      } catch { return null; }
    },
    async put(k, value) {
      try { await store.put(hashed(FILES_PREFIX, k), new TextEncoder().encode(JSON.stringify(value)), { ifNoneMatch: true, contentType: "application/json" }); } catch { /* a cache */ }
    },
  };
}
