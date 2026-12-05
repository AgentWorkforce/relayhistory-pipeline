/**
 * Azure canonical read: the pointer's persisted physical namespace (sessions.session_index.storage_namespace_sha256,
 * slot 20261205174327) must equal the configured Locker's (shared/locker.ts lockerStorageNamespace) before any Blob
 * GET. A container name alone is not a destination: two storage accounts can hold the same container and key, so an
 * Azure pointer stamped for another account, or a legacy NULL (unqualified) one, is refused, never guessed.
 *
 * Non-Azure Lockers (S3, GCS, fs) are unchanged: the check is the identity. Non-Azure pointer rows on an Azure Locker
 * are left to canonical.ts's own provider/bucket check, which refuses them.
 */
import { CanonicalReadError, type CanonicalIdentity, type CanonicalPointer } from "./canonical.ts";
import type { AzureStorageNamespace } from "../shared/storage-namespace.ts";

const DIGEST = /^[0-9a-f]{64}$/;

/** A pointer row as the read role returns it, with the namespace column (session-timing-source.ts SESSION_POINTERS_SQL). */
export type NamespacedPointer = CanonicalPointer & { storage_namespace_sha256?: string | null };

/**
 * Throws CanonicalReadError (no id, key or digest in it) unless every Azure pointer carries exactly the configured
 * namespace: `pointer_namespace_unqualified` for a NULL/absent stamp, `pointer_namespace_mismatch` for any other.
 */
export function assertAzurePointerNamespaces(
  pointers: readonly NamespacedPointer[],
  configured: Pick<AzureStorageNamespace, "storageNamespaceSha256"> | undefined,
): void {
  if (configured === undefined) return;
  const expected = configured.storageNamespaceSha256;
  if (!DIGEST.test(expected)) throw new CanonicalReadError("storage_namespace_invalid");
  for (const p of pointers) {
    if (p.storage_provider !== "azure") continue;
    const stamp = p.storage_namespace_sha256;
    if (stamp === null || stamp === undefined) throw new CanonicalReadError("pointer_namespace_unqualified");
    if (typeof stamp !== "string" || stamp !== expected) throw new CanonicalReadError("pointer_namespace_mismatch");
  }
}

/** The pointer source with the namespace check applied to every lookup (first read and the generation recheck). */
export function namespaceCheckedPointers(
  pointers: (identity: CanonicalIdentity) => Promise<NamespacedPointer[]>,
  configured: Pick<AzureStorageNamespace, "storageNamespaceSha256"> | undefined,
): (identity: CanonicalIdentity) => Promise<NamespacedPointer[]> {
  if (configured === undefined) return pointers;
  return async (identity) => {
    const rows = await pointers(identity);
    assertAzurePointerNamespaces(rows, configured);
    return rows;
  };
}
