import type { DirectTurnsAcceptance } from "./direct-turns.ts";
import type { CanonicalRows } from "../session-read-api/session-timing-source.ts";
import { directTurnsVisibility } from "./direct-turns-visibility.ts";
import { batchIdConflict, revisionConflict } from "./deliver.ts";
import type { LedgerRecord, LedgerTenant } from "./ledger.ts";
import type { S3IngestLedger } from "./ledger-s3.ts";
import { DeliveryError } from "./vendor/delivery/delivery-contracts.ts";
import type { PreparedDelivery } from "./vendor/delivery/prepare.ts";
import { liveMachineId } from "./writer.ts";

export interface DirectTurnBatch {
  tenant: LedgerTenant;
  prepared: PreparedDelivery;
  sessions: [string, string][];
  machineId: string;
}

interface DirectTurnPublicationScope {
  /** Read the current winners through the canonical reader's coverage and snapshot checks. */
  readCurrent(): Promise<readonly CanonicalRows[]>;
  /** Resume the candidate belonging to this committed S3 ledger attempt. */
  recover(committedWriteToken: string): Promise<boolean>;
}

export interface DirectTurnPublication {
  /**
   * Durably record the batch's scoped write obligations and recheck privacy
   * before any S3 evidence PUT. Write only to unpublished canonical generation
   * objects, with recovery details persisted before each PUT.
   */
  stage(batch: DirectTurnBatch, records: PreparedDelivery["records"], claimToken: string): Promise<void>;
  /** Check both fences and authoritative consent again before committing the S3 ledger. */
  authorizeCommit(batch: DirectTurnBatch): Promise<void>;
  /**
   * Revalidate privacy and keep the read, recovery, and final read under the
   * same fence, consent, and publication barrier. Recovery must compare
   * against the current publication before making any revision readable.
   */
  withPublicationBarrier(
    batch: DirectTurnBatch,
    work: (scope: DirectTurnPublicationScope) => Promise<DirectTurnsAcceptance>,
  ): Promise<DirectTurnsAcceptance>;
}

const erased = () => new DeliveryError("operator_session_erased", 409, "A turn session is fenced");
const unavailable = () => new DeliveryError("delivery_unavailable", 503, "Durable delivery is temporarily unavailable");
const ledgerRecord = (record: PreparedDelivery["records"][number]): LedgerRecord => ({
  source: record.source, sessionId: record.session_id, recordId: record.record_id,
  revisionId: record.revision_id, revision: record.revision, digest: record.digest,
});

/** Coordinate canonical S3 acceptance with a synchronous, separately fenced publication. */
export function acceptDirectTurns(
  ledger: Pick<S3IngestLedger, "claim" | "commit" | "committedWriteToken">,
  publication: DirectTurnPublication,
) {
  return async (tenant: LedgerTenant, prepared: PreparedDelivery) => {
    const pairs = new Map<string, [string, string]>();
    for (const { source, session_id } of prepared.records) {
      if (session_id === null) throw unavailable();
      pairs.set(JSON.stringify([source, session_id]), [source, session_id]);
    }
    const batch = {
      tenant, prepared, sessions: [...pairs.values()],
      machineId: liveMachineId(tenant.workspaceId, prepared.originId, tenant.userId),
    };
    const envelope = {
      tenant, originId: prepared.originId, batchId: prepared.batchId,
      batchDigest: prepared.batchDigest, sessions: batch.sessions,
    };
    const requested = {
      ...envelope,
      receiptId: prepared.receipt.receiptId,
      records: prepared.records.map(ledgerRecord),
    };
    const claim = await ledger.claim(requested);
    if (claim.kind === "batch_conflict") throw batchIdConflict(prepared, claim.currentDigest);
    if (claim.kind === "revision_conflict") throw revisionConflict(prepared.originId, claim.conflicts, claim.count);
    if (claim.kind === "replay") {
      if (claim.receiptId !== prepared.receipt.receiptId) throw unavailable();
    } else {
      if (claim.deleted.length > 0) throw erased();
      if (claim.kind !== "replay_fast") {
        const staged = claim.kind === "resume" && claim.staged === true;
        const stale = new Set(claim.stale);
        const accepted = staged ? prepared.records : prepared.records.filter((_, index) => !stale.has(index));
        if (!staged) await publication.stage(batch, accepted, claim.claimToken);
        await publication.authorizeCommit(batch);
        const committed = await ledger.commit({
          ...envelope, claimToken: claim.claimToken, machineId: batch.machineId,
          records: accepted.map(ledgerRecord),
        });
        if (committed.rearmed > 0) throw erased();
      }
    }
    return publication.withPublicationBarrier(batch, async ({ readCurrent, recover }) => {
      const current = directTurnsVisibility(tenant, prepared, await readCurrent());
      if (current !== "pending") return current;
      const token = await ledger.committedWriteToken(requested);
      if (!token || !await recover(token)) return "pending";
      return directTurnsVisibility(tenant, prepared, await readCurrent());
    });
  };
}
