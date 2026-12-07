import type { CanonicalRows } from "../session-read-api/session-timing-source.ts";
import type { LedgerTenant } from "./ledger.ts";
import { directTurnRevisionProof, turnRecordId } from "./turns.ts";
import type { DirectTurnsAcceptance } from "./direct-turns.ts";
import type { PreparedDelivery } from "./vendor/delivery/prepare.ts";

/**
 * Decide against the canonical reader's folded, tenant-scoped rows only. S3
 * ledger commits and staging manifests are deliberately insufficient. A stale
 * batch terminates only if a newer revision of that same turn is readable.
 */
export function directTurnsVisibility(
  tenant: LedgerTenant,
  prepared: Pick<PreparedDelivery, "records">,
  snapshots: readonly CanonicalRows[],
): DirectTurnsAcceptance {
  const sessions = new Set(prepared.records.map((record) => record.session_id));
  const winners = new Map<string, { revision: string; proof: unknown }>();
  for (const { rows } of snapshots) {
    for (const { table, row } of rows) {
      if (table !== "conversation_turns" || row.live_revision === undefined) continue;
      const { org_id, workspace_id, source, session_id, turn_index, live_revision } = row;
      if (org_id !== tenant.orgId || workspace_id !== tenant.workspaceId ||
        typeof source !== "string" || typeof session_id !== "string" || !sessions.has(session_id) ||
        typeof turn_index !== "number" || !Number.isSafeInteger(turn_index) || turn_index < 0 ||
        typeof live_revision !== "string" || !/^[1-9][0-9]{0,15}$/.test(live_revision) ||
        !Number.isSafeInteger(Number(live_revision))) return "pending";
      const key = turnRecordId(tenant.workspaceId, source, session_id, turn_index);
      // The public reader must have selected one winner. Duplicate rows here
      // do not prove which revision a caller sees.
      if (winners.has(key)) return "pending";
      winners.set(key, { revision: live_revision, proof: row.turn_revision_proof });
    }
  }

  let missing = false;
  for (const record of prepared.records) {
    const winner = winners.get(record.record_id);
    if (winner !== undefined && Number(winner.revision) > record.revision) return "superseded";
    if (winner?.revision !== String(record.revision) || winner.proof !== directTurnRevisionProof(record)) missing = true;
  }
  return missing || prepared.records.length === 0 ? "pending" : "visible";
}
