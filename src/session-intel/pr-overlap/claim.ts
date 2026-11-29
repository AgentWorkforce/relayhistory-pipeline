/**
 * The once-only warning claim, as a create-only object in the pipeline's object store: the first writer of a pull
 * request's key wins, so two triggers (or two runner replicas) racing on one pull request send one warning. No
 * database table, so no migration.
 *
 * The key is a hash of the repository and number, under its own prefix; the record holds the pair, the judge's p,
 * the trigger and the time, never session content or a workspace id. A store error throws: the caller then sends
 * nothing, because sending without a claim could repeat a warning.
 */
import { createHash } from "node:crypto";
import { isObjectStoreError, objectKey, type ObjectStore } from "../../../packages/object-store/src/index.ts";

export const CLAIM_PREFIX = "overlap-alerts/claims/v1";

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
