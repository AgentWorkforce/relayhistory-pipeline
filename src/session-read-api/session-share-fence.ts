/**
 * share-transcript's and share-check's read of the S3 upload ledger's fence (ledger-s3.ts `upload-fences.json`). With INGEST_LEDGER=s3
 * every deselection and reset lands there first and reaches SQL afterwards (withSqlControlMirror), or not at all when
 * that step fails, so SQL alone could still call a withdrawn session eligible. The fence never leaves the Locker
 * bucket, even when the rest of the ledger does (ledger-store.ts). Operator erases are the other way round: SQL first.
 */
import { hasPendingReset, s3LedgerObjects, sessionKeyHash } from "../session-ingest/ledger-s3.ts";
import type { ObjectStore } from "../shared/vendor.ts";

export interface ShareFenceKey { orgId: string; workspaceId: string; userId: string; source: string; sessionId: string }

/**
 * `lastResetAtMs`: the caller's latest "delete all my uploads", 0 for none. A reset withdraws the sessions the ledger
 * has an ownership stub for; the caller of this compares the time with the session's lines, for one it has no stub for.
 */
export interface ShareFenceVerdict { withdrawn: boolean; lastResetAtMs: number }

/**
 * Has the caller EVER withdrawn this session, under any upload origin? Turning uploads on again lifts the deletion and
 * leaves the old lines in the objects; only the session's epoch, which each deletion raises and nothing lowers, still
 * tells. An ordinary upload never raises it. A pending deselection counts. A reset still running
 * has not said which sessions it takes: that throws, as an unreadable fence does. No fence object: nothing was ever
 * withdrawn (a store that answers a missing key with "denied" throws instead).
 */
export async function shareFenced(store: ObjectStore, keyRoot: string, key: ShareFenceKey): Promise<ShareFenceVerdict> {
  const io = s3LedgerObjects(store, keyRoot);
  const read = await io.readFence(io.keysFor({ orgId: key.orgId, workspaceId: key.workspaceId, userId: key.userId }).fence);
  if (read.state === "absent") return { withdrawn: false, lastResetAtMs: 0 };
  const f = read.fence;
  const pending = Object.values(f.pending ?? {}).flatMap((p) => (p.kind === "selection" ? p.sessions : []));
  const epoch = sessionKeyHash(key.source, key.sessionId);
  if (Object.values(f.epochs).some((m) => Object.hasOwn(m, epoch) && m[epoch]! > 0)
    || [...Object.values(f.deleted).flat(), ...pending].some(([source, id]) => source === key.source && id === key.sessionId)) return { withdrawn: true, lastResetAtMs: f.lastResetAtMs };
  if (hasPendingReset(f) || Object.values(f.resetRequests).includes(null) || f.resetsCompleted < f.resets) throw new Error("a reset of the caller's uploads is running");
  return { withdrawn: false, lastResetAtMs: f.lastResetAtMs };
}
