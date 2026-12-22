/**
 * The INGEST_ADMISSION consumer (docs/design/s3-first-async-ingest.md): one message, one
 * acknowledged inbox object, admitted through the UNCHANGED buffered path (deliverPrepared:
 * claim -> stage intent -> PUT -> receipt ACK) with the upload-time privacy gate between the
 * claim and any write. Every Supabase lock wait now happens here, retried by the queue,
 * never in front of a Desktop.
 *
 * Outcomes: `ack` after a terminal outcome is durably recorded (admitted / refused) and the
 * inbox content tombstoned; `retry` for anything transient (ledger lock/timeout, baseline
 * pending, generation mismatch, slot busy, S3) and for a malformed message or inbox (which
 * then walks to the DLQ for an operator, never silently dropped).
 */
import { checkUploadConsent, UploadConsentRequired, type OperatorSharingCap, type UploadConsentConfig } from "./upload-consent.ts";
import { isObjectStoreError, objectKey } from "../shared/vendor.ts";
import type { DeliverDeps, DeliverResult } from "./deliver.ts";
import { ClaimLockBusy, deliverPrepared, IngestUnavailable, isOrgAdmissionHeld, ORG_ADMISSION_HELD_RETRY_AFTER_SECONDS } from "./deliver.ts";
import { log } from "../shared/log.ts";
import { LedgerUnavailableError, ORG_ADMISSION_HELD_CODE, type FrozenWitnessInput, type LedgerTenant } from "./ledger.ts";
import type { LogStreams } from "./ledger-log-admit.ts";
import type { LogMaterializer } from "./ledger-log-materialize.ts";
import { DeliveryBusyError, DeliveryError } from "./vendor/delivery/delivery-contracts.ts";
import type { PreparedDelivery } from "./vendor/delivery/prepare.ts";
import { releaseFlags, type CapturePolicyGate, type CapturePolicyMode, type CapturePolicyRuntime } from "./capture-policy-hold.ts";
import type { InboxCapturePolicy } from "./async-admission.ts";
import { TURN_ORIGIN_ID } from "./turns.ts";

export interface ConsumerCapturePolicy {
  runtime: CapturePolicyRuntime;
  mode: CapturePolicyMode;
  /** The caller's "new sessions only" time from relay-control (undefined: no restriction). Throws when it cannot say. */
  resolve?: (tenant: LedgerTenant) => Promise<number | undefined>;
}

/**
 * The capture policy a queued batch is judged under: the inbox's own (the request path's), else relay-control's
 * answer for the user now. Undefined: nothing to judge. Throws a retryable 503 when the policy cannot be read.
 */
export async function consumerCapturePolicy(cp: ConsumerCapturePolicy | undefined, tenant: LedgerTenant, originId: string, carried: InboxCapturePolicy | undefined): Promise<InboxCapturePolicy | undefined> {
  if (!cp || originId === TURN_ORIGIN_ID) return undefined;
  if (carried) return carried;
  if (!cp.resolve) {
    // Report only logs; enforce never stores what it could not judge.
    if (cp.mode === "enforce") throw new IngestUnavailable("capture_policy", "capture_policy_unresolved");
    return undefined;
  }
  let sinceMs: number | undefined;
  try { sinceMs = await cp.resolve(tenant); }
  catch {
    cp.runtime.log({ route: "ingest.capture_policy", outcome: "policy_unresolved", count: 1, capture_policy_mode: cp.mode });
    if (cp.mode === "enforce") throw new IngestUnavailable("capture_policy", "capture_policy_unresolved");
    return undefined;
  }
  return { sinceMs: sinceMs ?? null };
}

/**
 * The gate for one queued batch. A released hold goes through deliverPrepared with the same deps, consent-checked as
 * its own batch for its own tenant (a sweep can release another user's hold) with the batch's operator cap.
 */
export function consumerGate(cp: ConsumerCapturePolicy, policy: InboxCapturePolicy, deliver: DeliverDeps,
  consent?: { uploadConsent?: UploadConsentConfig; consentCap?: OperatorSharingCap; log?: (fields: Record<string, unknown>) => void }): CapturePolicyGate {
  const on = (consent?.uploadConsent && consent.uploadConsent.enforcement !== "off") || consent?.consentCap;
  const releaseConsent = (t: LedgerTenant, released: PreparedDelivery) => on
    ? { consentGate: async (dropped: ReadonlySet<string>, phase: "admit" | "commit") => {
        await checkUploadConsent(consent!.uploadConsent, t, released.originId, released.records, { dropped, phase, route: "capture_policy.release", ...(consent!.consentCap ? { operator: consent!.consentCap } : {}) }, consent!.log);
      } }
    : {};
  const gate: CapturePolicyGate = { runtime: cp.runtime, mode: cp.mode, ...(policy.sinceMs !== null ? { sinceMs: policy.sinceMs } : {}),
    release: async (t, released, privacyGate) => { await deliverPrepared({ ...deliver, ...releaseFlags(released), capturePolicy: gate, admissionGate: privacyGate, ...releaseConsent(t, released) }, t, released); } };
  return gate;
}
import {
  INBOX_NAMESPACE,
  PrivacyControlPending,
  assertNoLaterPrivacyControl,
  decodeInbox,
  outcomeKey,
  readInbox,
  receiptDir,
  tombstoneInbox,
  writeOutcome,
  type AsyncAdmissionMode,
} from "./async-admission.ts";

export interface AdmissionConsumerDeps {
  mode: AsyncAdmissionMode;
  /** The same deliver deps the request app uses (buffered ledger, slots, target, generation). */
  deliver: DeliverDeps;
  custodySource: "relayhistory" | "shadow" | "frozen-supabase";
  decompress: (bytes: Uint8Array) => Uint8Array;
  nowMs?: () => number;
  /**
   * INGEST_UPLOAD_CONSENT (upload-consent.ts): re-checked here, after the claim and before any write, at
   * the CURRENT policy. A narrowing that landed after the upload was queued (or after a direct upload
   * was presigned) still refuses it. A refusal is a retry, never a terminal outcome: the inbox keeps the
   * bytes, and once the person confirms, a redrive admits them.
   */
  uploadConsent?: UploadConsentConfig;
  /**
   * "New sessions only" (capture-policy-hold.ts), self-host: the verdict and hold runtime and the upload check mode.
   * An inbox carries the request path's judgment of the caller's policy; one that carries none (a presigned direct
   * upload, or an object an older edge wrote) is judged with the policy `resolve` reads from relay-control for its
   * user now. A failed read is a retry (the inbox keeps the bytes), never an unjudged store. Absent: nothing judged.
   */
  capturePolicy?: ConsumerCapturePolicy;
  log?: (fields: Record<string, unknown>) => void;
  /**
   * The decoded inbox object's tenant, before any claim (selfhost-admission.ts learnUsers). In-process only;
   * a throw is ignored, so it can never change an admission's outcome. Absent: nothing is called (unchanged).
   */
  onTenant?: (tenant: LedgerTenant) => void;
  /**
   * INGEST_LEDGER_LOG_COMMIT=on (ledger-log-admit.ts): a batch whose stream is in log mode (entry 0 exists) is
   * admitted through the stream's log; every other stream keeps the legacy path, unchanged. Absent: legacy only.
   */
  logStreams?: LogStreams;
  /** With logStreams: applies a stream's entries to the read-side state after each append. */
  logMaterializer?: LogMaterializer;
  /**
   * The per-org admission hold alert (OrgAdmissionHoldAlertFields): one line per held message, every attempt.
   * Absent: `log.error`. A throw is ignored, so it can never change the deferral.
   */
  alert?: (fields: OrgAdmissionHoldAlertFields) => void;
}

/**
 * A queued admission refused by a per-org admission hold (RH042). The admission queue is drained before a hold is
 * installed (docs/design/org-admission-hold.md section 4), so a held message here means that protocol was broken:
 * an operator must look before the queue's retries run out, because a dead-lettered message of a held org must not
 * be replayed. Closed values only (codes, the stage, the delivery attempt, and the org id every route line carries).
 */
export interface OrgAdmissionHoldAlertFields {
  route: "ingest.admission_hold_alert";
  error_code: typeof ORG_ADMISSION_HELD_CODE;
  stage?: string;
  org_id: string;
  attempt: number;
}

export type AdmissionAction =
  | { action: "ack"; outcome: "admitted" | "refused" | "already_terminal"; code: string; lagMs?: number; timingMs?: Record<string, number> }
  | { action: "retry"; delaySeconds: number; code: string; stage?: string; error?: unknown; deferShepherd?: true; alert?: "org_admission_held" };

/** Exponential, 15 s .. 5 min, by the queue's delivery attempt (1-based). */
export function backoffSeconds(attempts: number): number {
  const n = Number.isSafeInteger(attempts) && attempts > 0 ? attempts : 1;
  return Math.min(300, 15 * 2 ** Math.min(n - 1, 5));
}

function witnessInput(tenant: LedgerTenant, p: PreparedDelivery): FrozenWitnessInput {
  return { kind: "batch", tenant, originId: p.originId, batchId: p.batchId, batchDigest: p.batchDigest, originalRecordCount: p.receipt.acceptedRevisionIds.length,
    candidates: p.records.map((r, i) => ({ preparedOrd: i, recordId: r.record_id, revision: String(r.revision), revisionId: r.revision_id, candidateDigest: r.digest, source: r.source, sessionId: r.session_id ?? null })) };
}

function classify(error: unknown, attempts: number): AdmissionAction | { terminal: string } {
  // A per-org admission hold (RH042): a deferral at the hold's fixed pace, never a terminal refusal (a refusal would
  // write an outcome and retire the acknowledged bytes). Raised before any write, so the retry starts clean.
  if (isOrgAdmissionHeld(error)) return { action: "retry", delaySeconds: ORG_ADMISSION_HELD_RETRY_AFTER_SECONDS, code: ORG_ADMISSION_HELD_CODE,
    ...(error instanceof IngestUnavailable ? { stage: error.stage } : {}), error, alert: "org_admission_held" };
  // A reset / re-enable is in flight for this user: wait for it (never admit across it).
  if (error instanceof IngestUnavailable && error.cause_code === new PrivacyControlPending().code) return { action: "retry", delaySeconds: 15, code: "privacy_control_pending", stage: error.stage, error };
  // INGEST_CLAIM_LOCK_BUSY / INGEST_CLAIM_TIMEOUT_BUSY turn a claim lock wait / statement timeout into a
  // 429 for the HTTP client only: the queue keeps the IngestUnavailable backoff, code and stage, so the
  // flags change nothing on this path.
  if (error instanceof ClaimLockBusy) return { action: "retry", delaySeconds: backoffSeconds(attempts), code: error.cause_code, stage: error.stage, error };
  // Held for consent: wait (long), never a terminal refusal; the inbox keeps the bytes for a redrive.
  if (error instanceof UploadConsentRequired) return { action: "retry", delaySeconds: 300, code: error.code, stage: "consent", error };
  if (error instanceof DeliveryBusyError) return { action: "retry", delaySeconds: error.retryAfterSeconds, code: error.code, error };
  if (error instanceof IngestUnavailable) return { action: "retry", delaySeconds: backoffSeconds(attempts), code: error.cause_code, stage: error.stage, error };
  // 403 (another user's record), 409 (batch id / revision conflict, privacy superseded), 413/422 (budget), 400: the same answer forever.
  if (error instanceof DeliveryError && error.status !== 503 && error.status !== 429) return { terminal: error.code };
  if (error instanceof LedgerUnavailableError) return { action: "retry", delaySeconds: backoffSeconds(attempts), code: error.code, error };
  return { action: "retry", delaySeconds: backoffSeconds(attempts), code: (error as { code?: unknown })?.code && typeof (error as { code?: unknown }).code === "string" && /^[A-Za-z0-9_]{1,64}$/.test((error as { code: string }).code) ? (error as { code: string }).code : "admission_failed", error };
}

/** The alert never changes the deferral: a throwing sink is ignored. */
function holdAlert(deps: Pick<AdmissionConsumerDeps, "alert">, fields: OrgAdmissionHoldAlertFields): void {
  try { (deps.alert ?? ((f: OrgAdmissionHoldAlertFields) => log.error("session ingest admission alert", { ...f })))(fields); } catch { /* alert only */ }
}

export async function admitMessage(deps: AdmissionConsumerDeps, body: unknown, attempts: number): Promise<AdmissionAction> {
  // off: the journal is not being raised, so nothing may be admitted; wait for drain/on (or the DLQ).
  if (deps.mode === "off") return { action: "retry", delaySeconds: 300, code: "async_admission_off" };
  const { store, keyRoot } = deps.deliver.target;
  const m = body as { v?: unknown; kind?: unknown; key?: unknown };
  if (!m || m.v !== 1 || m.kind !== "ingest-admission" || typeof m.key !== "string" || !m.key.startsWith(`${keyRoot}/${INBOX_NAMESPACE}/`))
    return { action: "retry", delaySeconds: 300, code: "admission_message_invalid" };
  const key = m.key;
  let raw: Uint8Array | null;
  const readStarted = Date.now();
  try {
    raw = await readInbox(store, key, deps.decompress);
  } catch (error) {
    return { action: "retry", delaySeconds: backoffSeconds(attempts), code: "inbox_unavailable", error };
  }
  // The send follows a successful PUT, so a missing object is an operator problem: DLQ, never a silent ack.
  if (!raw) return { action: "retry", delaySeconds: 300, code: "inbox_missing" };
  let decoded;
  try {
    decoded = await decodeInbox(keyRoot, key, raw);
  } catch {
    return { action: "retry", delaySeconds: 300, code: "admission_invalid" };
  }
  if (!decoded) return { action: "ack", outcome: "already_terminal", code: "tombstoned" };
  const { tenant, prepared, receivedAtMs, journalSeq, consentCap, shepherd, capturePolicy: carriedPolicy } = decoded;
  // Self-host always uses a canonical ledger and inline writes. A buffered
  // consumer can replay a buffer receipt before the later fan-out commits it.
  // Leave the inbox untouched for the canonical consumer, even on a replay.
  if (shepherd && (deps.deliver.acceptanceMode !== "canonical" ||
      deps.deliver.inlineMaxSessions !== undefined || deps.custodySource !== "relayhistory"))
    return { action: "retry", delaySeconds: 60, code: "shepherd_canonical_required", deferShepherd: true };
  if (deps.onTenant) { try { deps.onTenant(tenant); } catch { /* a hint only */ } }
  const now = (deps.nowMs ?? Date.now)();
  const lagMs = Math.max(0, now - receivedAtMs);
  const dir = receiptDir(keyRoot, tenant, prepared.originId, prepared.receipt.receiptId, shepherd);
  const read = Date.now() - readStarted;
  const finish = async (state: "admitted" | "refused", code: string, delivery?: DeliverResult): Promise<AdmissionAction> => {
    const t = Date.now();
    try {
      // Only the deliverPrepared path supplies this evidence. A log append, old
      // consumer or frozen receipt can use identical outcome codes without a commit.
      const proof = shepherd && delivery &&
        (delivery.outcome === "accepted" || delivery.outcome === "replay" ||
          delivery.outcome === "replay_fast" || delivery.outcome === "accepted_all_deleted") ? { committed: true as const } : {};
      await writeOutcome(store, dir, { v: 1, state, code, atMs: now, ...proof });
      await tombstoneInbox(store, key);
    } catch (error) {
      // Re-running is idempotent (claim replay / the same refusal); the outcome must not be lost.
      return { action: "retry", delaySeconds: backoffSeconds(attempts), code: "outcome_unavailable", error };
    }
    // Per-phase wall time (codes only): the inbox read, deliverPrepared's own phases, and the outcome writes.
    const timingMs = { read, ...(delivery?.stats.timing_ms ?? {}), finish: Date.now() - t };
    return { action: "ack", outcome: state, code, lagMs, timingMs };
  };
  try {
    // No age limit: an acknowledged upload stays admissible for as long as its message (or an
    // operator's redrive) exists; only an outcome retires its bytes.
    const ledger = deps.deliver.ledger;
    let custody;
    if (deps.custodySource === "frozen-supabase") {
      // relayhistory's two frozen-mode reads, now off its request path: the legacy (Neon) receipt
      // of a retried pre-cutover batch, then the current-source witness (refuses while a control is pending).
      if (ledger.frozenReceipt) {
        const stored = await ledger.frozenReceipt({ tenant, originId: prepared.originId, batchId: prepared.batchId });
        if (stored) return finish(stored.digest === prepared.batchDigest ? "admitted" : "refused", stored.digest === prepared.batchDigest ? "legacy_replay" : "delivery_conflict");
      }
      if (!ledger.frozenWitness) throw new IngestUnavailable("fence", "custody_source_unavailable");
      custody = await ledger.frozenWitness(witnessInput(tenant, prepared));
      if (custody.witness.originalRecordCount !== prepared.receipt.acceptedRevisionIds.length) throw new IngestUnavailable("fence", "custody_record_count");
    }
    const policy = await consumerCapturePolicy(deps.capturePolicy, tenant, prepared.originId, carriedPolicy);
    const consentGate = (deps.uploadConsent && deps.uploadConsent.enforcement !== "off") || consentCap
      ? async (dropped: ReadonlySet<string>, phase: "admit" | "commit") => { await checkUploadConsent(deps.uploadConsent, tenant, prepared.originId, prepared.records, { dropped, phase, route: "admission.consumer", ...(consentCap ? { operator: consentCap } : {}) }, deps.log); }
      : undefined;
    // Log mode is decided per stream by its durable marker, never by this message: a legacy stream stays legacy.
    if (deps.logStreams && await deps.logStreams.isLogMode(tenant, prepared.originId)) {
      // A consumer configured differently from the HTTP replica can pick this inbox
      // object up. Preserve it for retry rather than append or tombstone it.
      if (shepherd) throw new LedgerUnavailableError("ledger_stream_log_mode");
      const logStreams = deps.logStreams;
      const outcome = await logStreams.admit(tenant, prepared, { journalSeq, ...(consentGate ? { consent: consentGate } : {}), ...(consentCap ? { consentCap } : {}), ...(policy ? { capturePolicy: policy } : {}) });
      // A batch the materializer already skipped for good (its skip record): a replay of it answers refused, never
      // admitted (admissionStatus lets admitted win, so admitted must not be written over a final refusal).
      // Durable at the append; readable once applied. The outcome is written BEFORE the materializer is kicked.
      // A materializer (this process's sweep, or another replica) may skip the batch between the read below and our
      // write: it writes the skip record BEFORE it retires the admitted outcome, so the re-read AFTER our write sees
      // every skip whose retirement could have run before our write. The inbox is retired only after that re-read,
      // so a failure anywhere here retries the message (admit answers replay, and both reads run again).
      const t = Date.now();
      let refusedAs: string | undefined;
      try {
        refusedAs = await logStreams.skipped(tenant, prepared.originId, prepared.batchId);
        if (!refusedAs) {
          await writeOutcome(store, dir, { v: 1, state: "admitted", code: outcome, atMs: now });
          refusedAs = await logStreams.skipped(tenant, prepared.originId, prepared.batchId);
        }
        // Refused (before or after our write): the refused outcome, and any admitted one retired, ours or one left by
        // a materializer that crashed between its skip record and its own retirement.
        if (refusedAs) {
          await writeOutcome(store, dir, { v: 1, state: "refused", code: refusedAs, atMs: now });
          await store.delete(objectKey(outcomeKey(dir, "admitted"))).catch((error) => { if (!(isObjectStoreError(error) && error.code === "not_found")) throw error; });
        }
        await tombstoneInbox(store, key);
      } catch (error) {
        return { action: "retry", delaySeconds: backoffSeconds(attempts), code: "outcome_unavailable", error };
      }
      const timingMs = { read, finish: Date.now() - t };
      if (refusedAs) return { action: "ack", outcome: "refused", code: refusedAs, lagMs, timingMs };
      // Never awaited: the materializer runs off this path.
      deps.logMaterializer?.kick(tenant, prepared.originId);
      return { action: "ack", outcome: "admitted", code: outcome, lagMs, timingMs };
    }
    const result = await deliverPrepared({
      ...deps.deliver,
      ...(shepherd ? { guardLog: true as const } : {}),
      ...(custody ? { custody } : {}),
      admissionGate: () => assertNoLaterPrivacyControl(store, keyRoot, tenant, journalSeq, (deps.nowMs ?? Date.now)()),
      ...(consentGate ? { consentGate } : {}),
      ...(policy && deps.capturePolicy ? { capturePolicy: consumerGate(deps.capturePolicy, policy, deps.deliver, { ...(deps.uploadConsent ? { uploadConsent: deps.uploadConsent } : {}), ...(consentCap ? { consentCap } : {}), ...(deps.log ? { log: deps.log } : {}) }) } : {}),
    }, tenant, prepared);
    return finish("admitted", result.outcome, result);
  } catch (error) {
    const c = classify(error, attempts);
    if ("terminal" in c) return finish("refused", c.terminal);
    if (c.action === "retry" && c.alert === "org_admission_held") holdAlert(deps, { route: "ingest.admission_hold_alert", error_code: ORG_ADMISSION_HELD_CODE,
      ...(c.stage ? { stage: c.stage } : {}), org_id: tenant.orgId, attempt: Number.isSafeInteger(attempts) && attempts > 0 ? attempts : 1 });
    if (shepherd && c.action === "retry" && c.code === "ledger_stream_log_mode") return { ...c, deferShepherd: true };
    return c;
  }
}
