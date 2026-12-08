/**
 * The per-org fence-authority marker, written WITHOUT the W2 admission hold (decision 0005 rollout step 4, the
 * two-phase cutover of docs/backlog-ops-workflow.md). It runs as the backlog-ops workflow's `marker-dry` and
 * `marker-execute` modes (src/session-ingest/backlog-ops.ts) through scripts/fence-authority-marker.ts. Owner decisions
 * (Khaliq, 2026-11-30, #owner-decisions): 253024802855415808 skip the W2 hold; 253029345053110272 build this no-hold
 * marker tool. For the orgs in BACKLOG_OPS_ORGS only.
 *
 * Writes `<keyRoot>/.ledger/fence-authority/<org>.json` (ledger-s3.ts OrgFenceAuthorityDoc), the object admission
 * (ledger-s3 requireFenceAuthority) and the drain (buffered-drain.ts step 0b) read first for the org. Order: the
 * buffered marker comes AFTER the org's catch-up and BEFORE its drain-execute, because the drain writes nothing of an org
 * without a valid marker (buffered-drain.ts:18-21, :539-556) and the drain's catch-up must still be under 3 h old.
 *
 * What makes each marker field true (ledger-s3.ts:284-310), and how this tool knows it:
 *   fenceBackfill, revisionBackfill, ownershipBackfill   PROVEN by the bound receipts, checked by the credential step
 *       before any credential (scripts/backlog-ops.ts checkBoundReceipts): the FULL backfill-execute (all three
 *       sections complete) and the catch-up after the stop (all three complete, failed 0 each, its t equal to the
 *       gate's), both at this commit, exactly this run's scope, the catch-up under 3 h old. PLUS, here, SQL has not
 *       moved since the catch-up began: the scope's input fingerprint re-read now with the backfill's own SQL
 *       (upload-fence-backfill.ts readBackfillFingerprint) equals the catch-up receipt's, field by field
 *       (`marker_sql_moved` otherwise), and no upload_deletions / upload_resets row of the scope is stamped at or after
 *       the catch-up's created_at minus BACKLOG_OPS_CATCHUP_MARGIN_MS (`marker_sql_controls_moved`), both in one
 *       read-only snapshot. A control, an admission or any other SQL writer after the stop therefore refuses, and the
 *       operator reruns the catch-up. Empty-ledger runs instead prove there is no SQL history to backfill.
 *   revisionLayout "4096"   PROVEN here, two ways, through the same routed store the backfill and the drain use:
 *       (a) revision-reshard.ts verify (read-only): every LEGACY (64-shard) entry is in the new layout (missing,
 *       invalid and failed 0, else `revision_layout_unverified`); and (b) the revision POPULATION (verifyRevisionPopulation):
 *       in the same snapshot as the fingerprint, every revision record the backfill writes for the org (each
 *       ingest_record_revisions row and each owned ingest_lazy_native_slots row: exactly the backfill's revisions
 *       section, upload-fence-backfill.ts `add`) must be judged STALE by ledger-s3's own claim rule (`judge`): a stored
 *       entry in its 4096-layout shard (`keysFor(tenant).revisions(origin, record)`, the doc's origin and shard checked
 *       as the ledger's writer and reader do), not forgotten by the CURRENT fence (`entryForgotten`), at an equal or
 *       higher revision. Only COMMITTED deletions (`isDeleted`) are not expected; any unresolved control in a population
 *       user's fence (a pending selection or reset, a reset begun but not completed) refuses `marker_controls_pending`. Only those shard objects are read: owner
 *       stubs and every other key never count. Missing, short, stale or forgotten: `revision_layout_incomplete`. Any row
 *       the backfill would call invalid: `revision_population_invalid`. A genuine zero passes with no shard read.
 *       Cross-check with the receipts: the distinct population may not exceed what the FULL and the catch-up merged
 *       (`revisions.merged`, entry inputs: duplicates per record collapse into one entry), else
 *       `revision_population_mismatch`. The sum of per-org populations must fit the receipts' scope-wide counts.
 *       Memory: the rows are read through server-side cursors in that snapshot (FETCH batches) and kept compact
 *       (PopulationRows: per row only what the proof uses), then judged one shard at a time; above
 *       MARKER_POPULATION_MAX_ROWS rows of either kind in the scope refuses `revision_population_too_large`.
 *   rearmSweeper "live"   PROVEN here: rearm-sweeper-receipt.ts freshSweeperPass per org, against the serving sweeper's
 *       expectation from the execute environment's protected variables (never from the store): a fresh receipt in the
 *       org's own scope, or in `.all` when the org's own is absent or only stale; `rearm_sweeper_org_not_covered` when neither
 *       holds one, `rearm_sweeper_unproven` otherwise. Fresh: the pass both started and finished within rearmMaxAgeMs
 *       (at most BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS): the guarantee is that the receipt's pass ran within that age
 *       (rearm-sweeper-receipt.ts rearmReceiptAge). Caveat (freshSweeperPass): a receipt is evidence only where no other principal can write
 *       `.ledger/rearm-sweeper/`; the backlog-ops write role's PutObject on `96bulls/*` is such a principal. Residual.
 *   workerHttpAdmission "off", controlMirror "on"   ATTESTED by the pinned human dispatcher in the execute's
 *       confirmation (`ATTEST <scope id> worker_http_admission_off,control_mirror_on`): the Worker's HTTP admission
 *       stopped for the scope (INGEST_HTTP_ADMISSION_STOPPED_ORGS deployed), its admission queue drained and the orgs'
 *       turns on `neon`, all before the catch-up was dispatched; and INGEST_S3_FENCE_MIRROR on in every serving ingest
 *       Worker since before the catch-up was dispatched (so every NARROWING control from then on, a disable or a reset,
 *       reached the S3 fence first; enables and lifts reach SQL first, while S3 stays conservative until its own lift).
 *       The SQL proof above covers most of the first (nothing reached SQL after the catch-up began) and backs the
 *       second (no control after the catch-up). The receipt records the attestation.
 *
 * Run: the deployment-wide stop `.ledger/fence-authority/.stop.json` present, valid or not, refuses every org; then the
 * SQL proof once, then preflight each org before publishing. A preflight refusal blocks all PUTs. Late refusals
 * and confirmed writes are recorded by org index. The run exits nonzero if any org refused.
 *   1. read the org's marker (at most 64 KB): absent -> continue; present, valid and naming the org -> `present`
 *      (nothing to do, not a refusal); present otherwise (not JSON, wrong shape, another org, too large) ->
 *      `marker_invalid_present`.
 *   2. freshSweeperPass for the org, and its receipt's age re-judged at a clock read after that read.
 *   3. the reshard verify for the org: `revision_layout_unverified` (missing, invalid or failed above 0),
 *      `revision_layout_unreadable` (it threw); then the population: `revision_layout_incomplete`,
 *      `revision_population_mismatch`, `revision_population_too_large`, `revision_layout_unreadable`.
 *   4. dry run: `ready`. Execute: past the deadline (the catch-up's created_at plus BACKLOG_OPS_FRESH_BACKFILL_MS, the
 *      drain's own freshness bound) -> `marker_deadline_passed`; the stop re-read -> `fence_authority_stopped`; the
 *      freshSweeperPass again at write time (re-read from the store: the receipt may have aged, or the scope moved, while
 *      steps 2-3 ran) -> `rearm_sweeper_unproven` / `rearm_sweeper_org_not_covered`; then ONE clock reading `writeAt`,
 *      taken after all of those reads, re-checks both time bounds: the deadline (`marker_deadline_passed`) and the late
 *      receipt's startedAtMs and finishedAtMs against rearmMaxAgeMs and the future skew (`rearm_sweeper_unproven`
 *      stale / future; no valid startedAtMs or finishedAtMs is malformed). freshSweeperPass judges age at a
 *      clock read before its own store reads, so step 2's receipt is re-judged after its read the same way. Nothing is
 *      awaited between that check and the PUT, and the doc's writtenAtMs is writeAt. Then PUT
 *      create-only (If-None-Match: *) of the exact doc, read it back and require it byte-equal to what was written
 *      (`marker_readback_mismatch` when the read returns anything else). A failed readback GET is retried
 *      (MARKER_READBACK_ATTEMPTS); still unread, `marker_write_unconfirmed` (never `written`: rerun marker-dry or
 *      marker-execute, which find the marker `present` if it landed). A PUT that fails otherwise may still have landed
 *      (its ack lost), so it is read back the same way: our exact bytes are `written`, nothing there
 *      `marker_write_failed`, unread `marker_write_unconfirmed`, anything else as a lost race. Lost the create race:
 *      re-read; a valid marker for the org is `present` (it is a valid marker whoever wrote it), anything else, or
 *      nothing, `marker_conflict`.
 *
 * Publication race (a control between the checks and the PUT). The checks are point-in-time and the create-only PUT
 * guards only the marker key, so a control can land in between. That is benign, and no interlock is needed, because
 * of what the marker asserts: that no control state exists only in SQL. With INGEST_S3_FENCE_MIRROR on since before
 * the catch-up (attested; the controls check proves none reached SQL by itself until the check), every later
 * NARROWING control (a disable or a reset) goes through ledger-s3's own control path, S3 first:
 * s3Ledger.resetUploadedSessions / setSessionUploads (disable), and for ordered ones s3ControlMirror.beginOrdered
 * (pending: admission refuses or treats the sessions as deleted), then finishOrdered or abortOrdered on SQL's
 * verdict. withSqlControlMirror then tells SQL the same (the reset, then the S3 fence's deletions). Enables and lifts
 * are the other way round: app.ts excludes enables from beginOrdered, so an ordered enable applies in SQL BEFORE
 * finishOrdered lands it in S3, and an unordered lift reaches SQL first too. That is safe in this window: until its
 * own lift lands, S3 stays conservative (the session still disabled, its epoch already bumped by the disable), so
 * admission can only be STRICTER than SQL meanwhile, never looser. None of this reads the marker (controls are
 * never gated by fence authority), and the marker's bytes do not depend on the fence. So for a narrowing control,
 * "check, control, marker" and "check, marker, control" leave the same fence, index shards, owner stub, re-arm
 * marker and marker, and admission afterwards judges them identically. fence-authority-marker-race.test.ts drives
 * the narrowing paths and a mirrored reset both ways and compares: identical durable state, identical claim outcomes
 * through a fenceAuthority-required ledger (nothing of a reset or disabled session escapes, and a pending reset
 * refuses every claim), identical SQL calls. It does not cover every control: enables and lifts rest on the
 * conservative-S3 argument above. With the mirror OFF a narrowing control would land in SQL alone, but then the
 * marker's controlMirror field is false from the start, which is the attestation, not the race.
 *
 * A run is scoped to at most 64 orgs. For a buffered scope the catch-up fingerprint covers the exact set, and
 * the layout, population and controls checks run separately per org. An empty-ledger run substitutes one SQL
 * snapshot proving no scoped org has batch rows, stage intents or state needing backfill. Both paths
 * preflight the full scope before the first create-only PUT and keep the same stop, sweeper and readback checks.
 *
 * Counts and closed codes only in the summary: no org id, key or bucket (the receipt is echoed to a public log).
 */
import { isObjectStoreError, objectKey, ObjectStoreError, readAll, type ObjectStore, type StoreTransportCause } from "../shared/vendor.ts";
import { checkIndexEntryInput, fenceAuthorityStopKey, hasPendingReset, isDeleted, judge, orgFenceAuthorityKey, recordGeneration, revisionShard,
  s3LedgerObjects, validOrgFenceAuthority, type FenceDoc, type OrgFenceAuthorityDoc } from "./ledger-s3.ts";
import type { LedgerRecord } from "./ledger.ts";
import { reshardRevisions, type ReshardSummary } from "./revision-reshard.ts";
import { freshSweeperPass, rearmReceiptAge, type FreshSweeperPassRefusal, type RearmPassExpectation, type RearmPassReceipt } from "./rearm-sweeper-receipt.ts";
import { backfillUserQueries, readBackfillFingerprint, inBackfillReadSnapshot, type BackfillFingerprint, type BackfillSql } from "./upload-fence-backfill.ts";
import { BACKLOG_OPS_CATCHUP_MARGIN_MS, BACKLOG_OPS_FINGERPRINT_FIELDS, BACKLOG_OPS_MAX_ORGS, BACKLOG_OPS_FRESH_BACKFILL_MS, BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS, MARKER_ATTESTATIONS, MARKER_ATTEST_CLAUSE,
  type MarkerAttestation } from "./backlog-ops.ts";

/** The deployment facts the dispatcher attests on an execute (the contract owns them: backlogOpsConfirmation `ATTEST`). */
export { MARKER_ATTESTATIONS, MARKER_ATTEST_CLAUSE, type MarkerAttestation };

export const MARKER_ORG_CODES = [
  "marker_sql_not_empty", "marker_cohort_refused", "marker_prewrite_failed",
  "fence_authority_stopped", "marker_sql_moved", "marker_sql_controls_moved", "marker_invalid_present", "marker_unreadable",
  "rearm_sweeper_unproven", "rearm_sweeper_org_not_covered", "marker_controls_pending", "marker_controls_unreadable", "revision_layout_unverified", "revision_layout_unreadable", "revision_layout_incomplete",
  "revision_population_mismatch", "revision_population_too_large", "revision_population_invalid",
  "marker_deadline_passed", "marker_write_failed", "marker_write_unconfirmed", "marker_readback_mismatch", "marker_conflict",
] as const;
export type MarkerOrgCode = (typeof MARKER_ORG_CODES)[number];
const REARM_REASONS = ["invalid_request", "not_covered", "malformed", "mismatch", "stale", "future", "unreadable"] as const;
type RearmReason = (typeof REARM_REASONS)[number];

/** A marker object larger than this is not a marker (the drain's orgAuthority reads at most the same). */
export const MARKER_READ_MAX_BYTES = 64 * 1024;

export interface MarkerSummary {
  mode: "dry_run" | "execute";
  orgs: number;
  /** Orgs that pass every check (dry run: would be written). */
  orgs_ready: number;
  /** Orgs whose valid marker is already there (before the run, or written by a concurrent writer). */
  orgs_present: number;
  /** Execute: markers this run wrote. */
  orgs_written: number;
  orgs_refused: number;
  /** Results in sorted scope order, named org_0 through org_63. Contains no org ids. */
  org_results: Record<string, OrgVerdict>;
  refused_codes: Record<MarkerOrgCode, number>;
  /** The deployment-wide stop at the run's start: always `absent` on a run that reached the orgs. */
  stop: "absent" | "present";
  /** The SQL proof: unchanged since the catch-up, empty on the fast path, or why it refused. */
  sql: "unchanged" | "moved" | "controls_moved" | "empty" | "not_empty" | "not_run";
  /** What the dispatcher attested (execute: all true, or the run refuses before any read). */
  attested: Record<MarkerAttestation, boolean>;
  /** Why freshSweeperPass refused, per reason (counts). */
  rearm_refusals: Record<RearmReason, number>;
  /** The reshard verify (legacy entries) over the scope's orgs, summed. */
  reshard: { listed: number; legacy_shards: number; entries: number; verified: number; missing: number; invalid: number; failed: number };
  /** The revision population (verifyRevisionPopulation): SQL rows read, distinct records expected, and what the shards hold. */
  population: PopulationSummary;
  /** Every user of the org, checked for unresolved controls (checkOrgControls). */
  controls: ControlsSummary;
  /**
   * Why a stage that refuses `revision_layout_unreadable` or `marker_controls_unreadable` THREW, as closed error classes
   * (markerErrorClass), counted per stage. Diagnostic only: the refusal itself is unchanged. Holds no keys, ids or messages.
   */
  unreadable_causes: Record<MarkerUnreadableStage, Record<MarkerErrorClass, number>>;
  /** Those throws' ledger codes (MARKER_LEDGER_CODES; `ledger_other` for an unlisted one), counted. */
  unreadable_ledger_codes: Partial<Record<MarkerLedgerCode, number>>;
  /** Transient read errors retried (MARKER_READ_RETRY), per stage, over the scope's orgs. */
  read_retries: Record<MarkerUnreadableStage, number>;
}

/** The stages whose throw is reported in `unreadable_causes`. */
export const MARKER_UNREADABLE_STAGES = ["layout_verify", "controls", "population"] as const;
export type MarkerUnreadableStage = (typeof MARKER_UNREADABLE_STAGES)[number];
/** Closed classes for a thrown error (markerErrorClass). */
export const MARKER_ERROR_CLASSES = ["access_denied", "not_found", "kms", "throttled", "timeout", "network", "memory", "sql", "invalid_object", "other"] as const;
export type MarkerErrorClass = (typeof MARKER_ERROR_CLASSES)[number];

/** Error names reported as themselves; any other name is reported as `other` (a name can carry an id, so never echo it). */
export const MARKER_ERROR_NAMES = ["Error", "TypeError", "RangeError", "SyntaxError", "AbortError", "TimeoutError", "ObjectStoreError",
  "LedgerUnavailableError", "AccessDenied", "NoSuchKey", "NotFound", "SlowDown", "Throttling", "ThrottlingException", "RequestTimeout",
  "InternalError", "ServiceUnavailable", "KMS"] as const;
/**
 * The ledger codes the marker's reads can throw (LedgerUnavailableError: ledger.ts, ledger-s3.ts, revision-reshard.ts, and
 * `ledger_store_<ObjectStoreErrorCode>` from storeFailure). Any other `ledger_*` value is reported as `ledger_other`.
 */
export const MARKER_LEDGER_CODES = ["ledger_attempt_mismatch", "ledger_attempt_superseded", "ledger_batch_contended",
  "ledger_batch_record_invalid", "ledger_control_conflict", "ledger_control_mirror_unstable", "ledger_control_pending",
  "ledger_fence_authority_invalid", "ledger_fence_authority_missing", "ledger_fence_authority_org_mismatch",
  "ledger_fence_authority_stopped", "ledger_fence_contended", "ledger_fence_instance_invalid", "ledger_fence_invalid",
  "ledger_home_invalid", "ledger_input_refused", "ledger_log_mode_unreadable", "ledger_no_claim", "ledger_org_admission_held",
  "ledger_owner_contended", "ledger_owner_invalid", "ledger_parallel_invalid", "ledger_rearm_contended", "ledger_rearm_invalid",
  "ledger_reset_owner_invalid", "ledger_revision_contended", "ledger_revision_index_invalid", "ledger_s3_acquisition_unsupported",
  "ledger_s3_custody_unsupported", "ledger_s3_mode_refused", "ledger_s3_options_refused", "ledger_stream_log_mode",
  "ledger_tenant_not_a_segment", "ledger_store_error", "ledger_store_not_found", "ledger_store_already_exists",
  "ledger_store_precondition_failed", "ledger_store_content_mismatch", "ledger_store_invalid_key", "ledger_store_invalid_argument",
  "ledger_store_unsupported", "ledger_store_unauthorized", "ledger_store_transient", "ledger_store_backend", "ledger_other"] as const;
export type MarkerLedgerCode = (typeof MARKER_LEDGER_CODES)[number];

/** A field read only if it is already the expected primitive: no getters invoked beyond one property read, no coercion. */
function field(e: unknown, k: string): unknown {
  if (typeof e !== "object" || e === null) return undefined;
  try { return (e as Record<string, unknown>)[k]; } catch { return undefined; }
}
const diagStr = (v: unknown): string => (typeof v === "string" ? v : "");
const diagNum = (v: unknown): number => (typeof v === "number" && Number.isFinite(v) ? v : Number.NaN);

/** The fixed label for an error's name (MARKER_ERROR_NAMES, `KMS` for any KMS.* name, else `other`). */
export function markerErrorName(e: unknown): string {
  const name = diagStr(field(e, "name"));
  if (/^KMS(\.|$)/u.test(name)) return "KMS";
  return (MARKER_ERROR_NAMES as readonly string[]).includes(name) ? name : "other";
}

/** A LedgerUnavailableError's code as a member of MARKER_LEDGER_CODES (`ledger_other` for an unlisted ledger_*), or undefined. */
export function markerLedgerCode(e: unknown): MarkerLedgerCode | undefined {
  const code = diagStr(field(e, "code"));
  if (!code.startsWith("ledger_")) return undefined;
  return (MARKER_LEDGER_CODES as readonly string[]).includes(code) ? (code as MarkerLedgerCode) : "ledger_other";
}

/**
 * A thrown error's closed class, from STRUCTURED fields only: its constructor (RangeError), name, code, HTTP status,
 * the ledger's storeStatus/storeCause and SQLSTATE. Never message text, keys or ids. Never throws.
 */
export function markerErrorClass(e: unknown): MarkerErrorClass {
  try {
    if (e instanceof RangeError) return "memory";
    const name = diagStr(field(e, "name")), code = diagStr(field(e, "code"));
    const meta = field(e, "$metadata");
    const status = [diagNum(field(e, "status")), diagNum(field(e, "statusCode")), diagNum(field(meta, "httpStatusCode")), diagNum(field(e, "storeStatus"))]
      .find((n) => !Number.isNaN(n)) ?? Number.NaN;
    const cause = diagStr(field(e, "storeCause")) || diagStr(field(e, "transportCause"));
    if (/^KMS(\.|$)/u.test(name) || /^KMS(\.|[A-Z])/u.test(code)) return "kms";
    if (/_invalid$/u.test(code) && code.startsWith("ledger_")) return "invalid_object";
    if (code === "unauthorized" || code === "ledger_store_unauthorized" || status === 401 || status === 403 || name === "AccessDenied")
      return "access_denied";
    if (code === "not_found" || code === "ledger_store_not_found" || status === 404 || name === "NoSuchKey" || name === "NotFound")
      return "not_found";
    if (status === 429 || status === 503 || name === "SlowDown" || name === "Throttling" || name === "ThrottlingException") return "throttled";
    if (status === 408 || name === "AbortError" || name === "TimeoutError" || name === "RequestTimeout" || code === "57014" ||
        code === "ETIMEDOUT" || cause === "etimedout" || cause === "timeout" || cause === "abort") return "timeout";
    if (/^(ECONNRESET|ECONNREFUSED|EPIPE|ENOTFOUND|EAI_AGAIN)$/u.test(code) ||
        ["econnreset", "econnrefused", "epipe", "dns", "tls", "socket", "other"].includes(cause)) return "network";
    if (/^[0-9A-Z]{5}$/u.test(code) && typeof field(e, "severity") === "string") return "sql";
    return "other";
  } catch { return "other"; }
}

/**
 * Bounded per-object retry of the marker's READS (layout verify, controls, population). Over tens of thousands of GETs a
 * single transient store error is near-certain, and before this one such error refused the whole org (Kareem marker-dry,
 * 3 of 3 runs: population.network, ledger_store_transient). A read is retried only when its error is TRANSIENT
 * (markerReadRetryable): the store's `transient` code or the ledger's ledger_store_transient, or a network, timeout or
 * throttled class. Anything else (denied, missing, kms, invalid object, sql, other) throws at once, as before, and a read
 * still failing after `attempts` throws its last error, so a persistent fault still refuses. Writes are never retried.
 */
export const MARKER_READ_RETRY = { attempts: 5, baseMs: 200, maxMs: 5_000 } as const;
export interface MarkerReadRetry {
  /** Total tries per read, including the first (>= 1). */
  attempts: number;
  /** Full-jitter exponential backoff: before retry n, a random pause in [0, min(maxMs, baseMs * 2^(n-1))]. */
  baseMs: number;
  maxMs: number;
  /** Tests: the pause (default setTimeout) and the jitter source (default Math.random). */
  sleep?: (ms: number) => Promise<void>;
  random?: () => number;
}
/**
 * One stage's retry state: retries spent (for the receipt, MarkerSummary.read_retries) and `stopped`, set by markerPool
 * on a terminal failure so in-flight reads stop retrying and no new object is started.
 */
export type MarkerRetryCounter = { retries: number; stopped?: boolean };

/** True for a transient read error (structured fields only; never throws). */
export function markerReadRetryable(e: unknown): boolean {
  try {
    const code = diagStr(field(e, "code"));
    if (code === "transient" || code === "ledger_store_transient") return true;
    const cls = markerErrorClass(e);
    return cls === "network" || cls === "timeout" || cls === "throttled";
  } catch { return false; }
}

const realSleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/**
 * `read()`, retried per MarkerReadRetry while its error is transient and the stage is not stopped; every retry is
 * counted in `counter`. The last error is rethrown as is.
 */
export async function withMarkerReadRetry<T>(read: () => Promise<T>, retry: MarkerReadRetry, counter: MarkerRetryCounter): Promise<T> {
  const attempts = Math.max(1, Math.floor(retry.attempts));
  for (let n = 1; ; n++) {
    try { return await read(); } catch (e) {
      if (n >= attempts || counter.stopped || !markerReadRetryable(e)) throw e;
      const cap = Math.min(retry.maxMs, retry.baseMs * 2 ** (n - 1));
      await (retry.sleep ?? realSleep)(Math.floor((retry.random ?? Math.random)() * cap));
      if (counter.stopped) throw e;
      // Charged only now, just before the extra attempt is actually made.
      counter.retries++;
    }
  }
}

/** The closed transport cause of a non-store transient error (its code or name), so the ledger can report it. */
function transportCauseOf(e: unknown): StoreTransportCause {
  const code = diagStr(field(e, "code")), name = diagStr(field(e, "name"));
  if (code === "ECONNRESET") return "econnreset";
  if (code === "ETIMEDOUT") return "etimedout";
  if (code === "ECONNREFUSED") return "econnrefused";
  if (code === "EPIPE") return "epipe";
  if (code === "ENOTFOUND" || code === "EAI_AGAIN") return "dns";
  if (name === "AbortError") return "abort";
  if (name === "TimeoutError") return "timeout";
  return "other";
}

/** A body as a one-chunk stream (the bytes were already read whole inside the retry). */
const bytesStream = (bytes: Uint8Array) => new ReadableStream<Uint8Array>({ start(c) { if (bytes.byteLength) c.enqueue(bytes); c.close(); } });

/**
 * The store with its READS retried per withMarkerReadRetry, ONE budget per object covering the request AND its body:
 * get and getObject read the body whole inside the retry (every marker reader reads it whole anyway: readDoc, the
 * reshard verify), so a reset mid-body is retried like a reset before the headers. A transient error that is not a store
 * error (a raw ECONNRESET from the body) is rethrown, once the budget is spent, as the store's `transient` with its
 * closed transport cause, so the ledger reports ledger_store_transient, not ledger_store_error. head and list are
 * retried as requests; put and delete pass through untouched (writes are never retried).
 */
export function markerRetryingReadStore(store: ObjectStore, retry: MarkerReadRetry, counter: MarkerRetryCounter): ObjectStore {
  const read = async <T>(fn: () => Promise<T>): Promise<T> => {
    try { return await withMarkerReadRetry(fn, retry, counter); } catch (e) {
      if (!isObjectStoreError(e) && markerReadRetryable(e))
        throw new ObjectStoreError("transient", store.backend, "marker read failed", { transportCause: transportCauseOf(e) });
      throw e;
    }
  };
  return {
    get backend() { return store.backend; },
    head: (k) => read(() => store.head(k)),
    get: (k, r) => read(async () => bytesStream(await readAll(await store.get(k, r)))),
    getObject: (k, r, op) => read(async () => { const got = await store.getObject(k, r, op); return { meta: got.meta, body: bytesStream(await readAll(got.body)) }; }),
    list: (p, c) => read(() => store.list(p, c)),
    presignGet: (k, t) => store.presignGet(k, t),
    put: (k, b, op) => store.put(k, b, op),
    delete: (k) => store.delete(k),
  };
}

/**
 * `fn` over `items` with at most `concurrency` in flight. On the first throw it stops: no new item starts, `gate.stopped`
 * is set (in-flight reads stop retrying), and every in-flight item SETTLES before the first error is rethrown, so the
 * caller's counters are final and the next org never overlaps this one.
 */
export async function markerPool<T>(items: readonly T[], concurrency: number, fn: (item: T) => Promise<void>, gate: { stopped?: boolean }): Promise<void> {
  let next = 0, failed = false, first: unknown;
  await Promise.all(Array.from({ length: Math.min(Math.max(1, concurrency), items.length) }, async () => {
    while (!failed && next < items.length) {
      const item = items[next++]!;
      try { await fn(item); } catch (e) { if (!failed) { failed = true; first = e; gate.stopped = true; } }
    }
  }));
  if (failed) throw first;
}
export interface ControlsSummary {
  /** Users from the backfill's own SQL enumeration (the fences section's users). */
  sql_users: number;
  /** Fence objects found under the org's admission prefix (the routed store's listing). */
  fence_objects: number;
  /** Distinct fence keys checked (the union of both), absent fences, unresolved ones, unreadable ones. */
  users: number; absent: number; pending: number; unreadable: number;
}

/** A user's fence under an org's admission prefix: `<root>/.admission-inbox/<org>/v1/ws=<ws>/m=srv_<32 hex>/upload-fences.json`. */
const FENCE_KEY = /^[^/]+\/\.admission-inbox\/[^/]+\/v1\/ws=[^/]+\/m=srv_[0-9a-f]{32}\/upload-fences\.json$/u;

/**
 * Every user of `org`, checked for an unresolved control (markerFenceUnresolved), whatever rows they have: the union of
 * (a) the users the backfill's fences section enumerates (backfillUserQueries, run in the marker's snapshot: `users`),
 * each mapped to its fence key with ledger-s3's keysFor, and (b) every `upload-fences.json` found by listing the org's
 * admission prefix through the routed store. Each fence is read with ledger-s3's readFence: absent counts as no control,
 * unreadable (or a key keysFor refuses) as `unreadable`. The caller refuses on any pending or unreadable.
 */
export async function checkOrgControls(store: ObjectStore, keyRoot: string, org: string, users: Record<string, unknown>[], concurrency = 8,
  gate: { stopped?: boolean } = {}): Promise<ControlsSummary> {
  const io = s3LedgerObjects(store, keyRoot);
  const c: ControlsSummary = { sql_users: 0, fence_objects: 0, users: 0, absent: 0, pending: 0, unreadable: 0 };
  const keys = new Set<string>();
  const seen = new Set<string>();
  for (const u of users) {
    const k = JSON.stringify([u.workspace_id, u.user_id]);
    if (seen.has(k)) continue;
    seen.add(k);
    c.sql_users++;
    if (u.org_id !== org || typeof u.workspace_id !== "string" || !id(u.user_id)) { c.unreadable++; continue; }
    try { keys.add(io.keysFor({ orgId: org, workspaceId: u.workspace_id, userId: u.user_id }).fence); } catch { c.unreadable++; }
  }
  const prefix = `${keyRoot}/.admission-inbox/${org}/`;
  let cursor: string | undefined;
  do {
    const page = await store.list(objectKey(prefix.replace(/\/$/u, "")), cursor);
    for (const item of page.items) {
      const key = String(item.key);
      if (!key.startsWith(prefix) || !FENCE_KEY.test(key)) continue;
      c.fence_objects++;
      keys.add(key);
    }
    cursor = page.nextCursor;
  } while (cursor);
  const all = [...keys];
  c.users = all.length;
  await markerPool(all, concurrency, async (key) => {
    let read;
    try { read = await io.readFence(key); } catch { c.unreadable++; return; }
    if (read.state !== "present") c.absent++;
    else if (markerFenceUnresolved(read.fence)) c.pending++;
  }, gate);
  return c;
}
export interface PopulationSummary {
  /** ingest_record_revisions and owned slot rows read for the org. */
  revision_rows: number; slot_rows: number;
  /** Rows the backfill would not write either: invalid (its `add` checks), or a session the fence has COMMITTED deleted. */
  invalid_rows: number; deleted_rows: number;
  /** Users of the population whose fence holds an unresolved control (markerFenceUnresolved): the org refuses. */
  users_with_pending_controls: number;
  /** Distinct (user, origin, record) the shards must cover, and how many do, and do not. */
  expected: number; covered: number; missing: number;
  /** Users without a fence (their records cannot have been written), and 4096-layout shard objects read / found / of the
   * wrong identity (another origin or shard: they never cover). */
  users_without_fence: number; shards_read: number; shards_found: number; shards_mismatched: number;
}

/** What the credential step proved from the bound catch-up's receipt, and the serving sweeper's expectation. */
export interface EmptyMarkerEvidence {
  emptyLedger: true;
  rearm: RearmPassExpectation;
  rearmMaxAgeMs: number;
}

export interface MarkerEvidence {
  emptyLedger?: false;
  /** The catch-up receipt's input fingerprint (every BACKLOG_OPS_FINGERPRINT_FIELDS a non-negative safe integer). */
  fingerprint: BackfillFingerprint;
  /** The revision entries the FULL and the catch-up merged (their receipts' `revisions.merged`, summed). */
  revisionsWritten: number;
  /** The catch-up's created_at (the gate's, from the GitHub API). */
  catchupCreatedMs: number;
  /** The serving re-arm sweeper (protected environment variables) and the receipt's maximum age. */
  rearm: RearmPassExpectation;
  rearmMaxAgeMs: number;
}

export interface MarkerRunOptions {
  store: ObjectStore;
  keyRoot: string;
  /** The scope's orgs (validated lowercase UUIDs, at least one: an unscoped marker run is refused upstream). */
  orgs: readonly string[];
  execute: boolean;
  /** Execute only: exactly MARKER_ATTESTATIONS (the dispatcher's tokens). */
  attested: readonly string[];
  /** Read-only owner database (default_transaction_read_only on); the SQL proof runs in one READ ONLY transaction. */
  sql: BackfillSql;
  evidence: MarkerEvidence | EmptyMarkerEvidence;
  now?: () => number;
  /** The read-only reshard verify for one org (tests); default revision-reshard.ts reshardRevisions with verify. */
  verify?: (org: string) => Promise<ReshardSummary>;
  /** freshSweeperPass (tests); default rearm-sweeper-receipt.ts. */
  sweeperPass?: typeof freshSweeperPass;
  /**
   * Execute only: awaited after the stop and sweeper reads and BEFORE the final freshness check (writeAt), so nothing it
   * awaits can carry the clock past the deadline or the receipt's age unnoticed. The tool passes its ledger-home fork
   * guard here. A failure stops the remaining PUTs. Earlier cohort writes stay recorded in the receipt.
   */
  preWrite?: () => Promise<void>;
  concurrency?: number;
  /** The per-read retry of transient errors (default MARKER_READ_RETRY; tests pass a zero-delay sleep). */
  readRetry?: MarkerReadRetry;
  /** Tests: the population cap per row kind (default MARKER_POPULATION_MAX_ROWS) and the cursor batch (default MARKER_POPULATION_FETCH_ROWS). */
  populationMaxRows?: number;
  populationFetchRows?: number;
  /** Tests: the pause before readback retry n is n times this (default MARKER_READBACK_DELAY_MS). */
  readbackDelayMs?: number;
}

const ORG_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
const KEY_ROOT = /^[a-z0-9][a-z0-9_.-]{0,63}$/u;

export class MarkerRunRefusal extends Error {
  constructor(readonly code: string) { super(code); this.name = "MarkerRunRefusal"; }
}
const refuseRun = (code: string): never => { throw new MarkerRunRefusal(code); };

/** The exact doc the marker holds for `org` (every field ledger-s3 validOrgFenceAuthority requires). */
export function orgMarkerDoc(org: string, writtenAtMs: number): OrgFenceAuthorityDoc {
  return { v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on",
    rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs, orgId: org };
}

/**
 * The most SQL rows of either kind (revision rows, owned slot rows) the population read holds; an org above it refuses
 * revision_population_too_large. Matches the backfill's per-org slot read (SLOTS_ORG_READ_MAX_ROWS; the largest
 * production org has about 2.9M owned slots). Memory, measured (bun 1.4.2, process RSS) with pg-shaped rows (each
 * field a fresh string decoded from a buffer, 36-char ids, 48-char record ids, 64-hex digests, fed 5,000 at a time):
 * PopulationRows holds about 510 B per row, and at the cap with both kinds full (8M rows) the run peaked at about 4.9
 * GB all in ONE (user, origin) and 5.0 GB over 1,000 users, against the GitHub-hosted runner's 16 GB. The previous
 * read, the driver's row objects held whole and judged per (user, origin) at once, measured about 1.5 KB per row held
 * and 2 to 4 KB per row at peak: 16 to 32 GB at this cap, which is why the read is streamed and compacted.
 */
export const MARKER_POPULATION_MAX_ROWS = 4_000_000;
/** Rows per FETCH of the population cursors (the backfill's unpaced slot fetch). */
export const MARKER_POPULATION_FETCH_ROWS = 5_000;
/** The org's revision population, in the fingerprint's snapshot: exactly the rows the backfill's revisions section reads. */
export const MARKER_REVISION_ROWS_SQL = `
SELECT workspace_id, user_id, origin_id, record_id, revision::text AS revision, revision_id, digest, source, session_id
FROM sessions.ingest_record_revisions WHERE org_id = ANY($1::text[]) LIMIT $2::int`;
export const MARKER_SLOT_ROWS_SQL = `
SELECT workspace_id, current_owner AS user_id, origin_id, record_id, current_revision::text AS revision, NULL::text AS revision_id,
       current_digest AS digest, current_source AS source, current_session AS session_id
FROM sessions.ingest_lazy_native_slots WHERE org_id = ANY($1::text[]) AND current_owner IS NOT NULL LIMIT $2::int`;

/** One (workspace, user, origin) of the population: its rows, column by column. */
interface PopulationGroup {
  workspaceId: string; userId: string; origin: string;
  recordId: string[]; revision: number[]; source: string[]; session: (string | null)[];
  /** checkIndexEntryInput's verdict on the row's own entry fields (record id, revision, revision id, digest). */
  entryShapeOk: boolean[];
}
/**
 * The org's revision population as verifyRevisionPopulation needs it, filled one SQL row at a time (a cursor batch at a
 * time) and never holding the driver's row objects: rows are grouped by (workspace, user, origin) and each keeps only
 * its record id, revision, source and session (sources and sessions interned). `add` applies the row checks the
 * backfill's `add` makes; a row failing them is counted in `invalid_rows` and not kept. Counts are of every row read,
 * valid or not (the cap is on them).
 *
 * The revision id and digest are not kept: the proof's verdict never reads them (judge decides staleness from the
 * stored entry's revision alone; they only order its conflict report). What it does need from them is the entry check,
 * and ledger-s3's checkIndexEntryInput checks each field of the entry on its own (entryOk is a conjunction over the
 * fields). So `add` runs it on the row's own fields with a neutral generation (no session key, epoch 0, resets 0) and
 * keeps the verdict; verifyRevisionPopulation runs it again on the record id and revision with the fence's generation.
 * Both passing is exactly checkIndexEntryInput passing on the whole entry the backfill builds.
 */
export class PopulationRows {
  revision_rows = 0;
  slot_rows = 0;
  invalid_rows = 0;
  readonly groups = new Map<string, PopulationGroup>();
  private readonly names = new Map<string, string>();
  private intern(v: string): string {
    const got = this.names.get(v);
    if (got !== undefined) return got;
    this.names.set(v, v);
    return v;
  }
  add(r: Record<string, unknown>, kind: "revision" | "slot"): void {
    if (kind === "revision") this.revision_rows++; else this.slot_rows++;
    const ws = r.workspace_id, user = r.user_id, origin = r.origin_id, record = r.record_id, source = r.source, session = r.session_id;
    const n = typeof r.revision === "string" || typeof r.revision === "number" || typeof r.revision === "bigint" ? Number(r.revision) : Number.NaN;
    if (!id(user) || typeof ws !== "string" || !id(origin) || !id(record) || !id(source) || !Number.isSafeInteger(n) || n < 0 ||
        !(session === null || id(session)) || !(r.revision_id === null || typeof r.revision_id === "string") || !(r.digest === null || typeof r.digest === "string")) {
      this.invalid_rows++;
      return;
    }
    let entryShapeOk = true;
    try {
      checkIndexEntryInput({ recordId: record, revision: n, revisionId: r.revision_id as string | null, digest: r.digest as string | null, sessionKey: null, epoch: 0, resets: 0 });
    } catch { entryShapeOk = false; }
    const k = JSON.stringify([ws, user, origin]);
    let g = this.groups.get(k);
    if (!g) {
      g = { workspaceId: ws, userId: user, origin, recordId: [], revision: [], source: [], session: [], entryShapeOk: [] };
      this.groups.set(k, g);
    }
    g.recordId.push(record); g.revision.push(n); g.entryShapeOk.push(entryShapeOk);
    g.source.push(this.intern(source)); g.session.push(session === null ? null : this.intern(session as string));
  }
  static of(rows: { revisions: Record<string, unknown>[]; slots: Record<string, unknown>[] }): PopulationRows {
    const p = new PopulationRows();
    for (const r of rows.revisions) p.add(r, "revision");
    for (const r of rows.slots) p.add(r, "slot");
    return p;
  }
}

const id = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v !== "__proto__";

/**
 * An unresolved control in a user's fence, by ledger-s3's own fence fields and functions: a pending ordered control in
 * `fence.pending` (a selection, i.e. a provisional disable, or a reset: `hasPendingReset`), or a reset BEGUN but not
 * COMPLETED (`resetsCompleted < resets`, or a `resetRequests` entry still `null`, the running state applyFenceChange
 * itself tests). A pending control can clear without ever committing, so it must never change the expected population,
 * and while one is open the population is not final: the marker refuses the org (`marker_controls_pending`) and the
 * operator reruns once the controls resolved.
 */
export function markerFenceUnresolved(fence: FenceDoc): boolean {
  // hasPendingReset is the pending-reset case of `pending`; any other entry is a pending selection (a provisional disable).
  return hasPendingReset(fence) || Object.keys(fence.pending ?? {}).length > 0 ||
    fence.resetsCompleted < fence.resets || Object.values(fence.resetRequests).some((r) => r === null);
}

/**
 * Does every revision record the backfill writes for `org` sit in its 4096-layout shard, usable as the SERVING path
 * reads it? `rows` are the org's ingest_record_revisions rows and owned slot rows (MARKER_*_ROWS_SQL), as PopulationRows
 * (or the raw rows, which it builds one from). Per row, the backfill's own `add` checks (an invalid row is counted: the
 * run then refuses revision_population_invalid, as the backfill would leave its section incomplete). Per (user,
 * origin), ledger-s3's functions decide, never a rule of ours:
 *   - the fence: `readFence` (absent: every record of that user missing, as the backfill skips it: skipped_no_fence);
 *   - unresolved controls: markerFenceUnresolved (counted; the org then refuses marker_controls_pending);
 *   - deleted sessions: ONLY committed tombstones (`isDeleted`, `fence.deleted`: the backfill's own rule) are not
 *     expected. A pending or provisional disable never removes a record (it can clear without committing);
 *   - entry validity: `checkIndexEntryInput` with `recordGeneration`, as the backfill builds the entry (in two parts:
 *     PopulationRows);
 *   - the shard: `keysFor(tenant).revisions(origin, record)`, read with `readIndex` (validIndex), and its identity checked
 *     as the writer (mergeIndexBatches) and the reader (readShards) do: `doc.originId` is the origin and `doc.shard` is
 *     `revisionShard(record)`. A document for another origin or shard never covers;
 *   - coverage: `judge`, the claim's own rule. A record is covered when every live row of it is judged STALE: a stored
 *     entry the fence has not forgotten (`entryForgotten`, inside judge) at an equal or higher revision. That is exactly
 *     "a re-upload of it is already stored", so a forgotten entry, at any revision, never covers.
 * Judged one shard at a time (bounded memory for a large user): a record lives in exactly one shard, and judge decides
 * each row's staleness from that row's own shard entry and the fence alone, so per-shard calls give the same verdict
 * per row as one call over the (user, origin). Reads only those shard objects. Throws when a fence or a shard cannot
 * be read.
 */
export async function verifyRevisionPopulation(store: ObjectStore, keyRoot: string, org: string,
  rows: PopulationRows | { revisions: Record<string, unknown>[]; slots: Record<string, unknown>[] }, concurrency = 8,
  gate: { stopped?: boolean } = {}): Promise<PopulationSummary> {
  const pop = rows instanceof PopulationRows ? rows : PopulationRows.of(rows);
  const io = s3LedgerObjects(store, keyRoot);
  const p: PopulationSummary = { revision_rows: pop.revision_rows, slot_rows: pop.slot_rows, invalid_rows: pop.invalid_rows, deleted_rows: 0, expected: 0, covered: 0,
    missing: 0, users_without_fence: 0, users_with_pending_controls: 0, shards_read: 0, shards_found: 0, shards_mismatched: 0 };
  const unfencedUsers = new Set<string>(), pendingUsers = new Set<string>();
  for (const g of pop.groups.values()) {
    const { origin } = g, n = g.recordId.length;
    const tenant = { orgId: org, workspaceId: g.workspaceId, userId: g.userId };
    let keys: ReturnType<typeof io.keysFor>;
    try { keys = io.keysFor(tenant); } catch { p.invalid_rows += n; continue; }
    const read = await io.readFence(keys.fence);
    if (read.state !== "present") {
      unfencedUsers.add(JSON.stringify([tenant.workspaceId, tenant.userId]));
      const distinct = new Set(g.recordId).size;
      p.expected += distinct; p.missing += distinct;
      continue;
    }
    const fence = read.fence;
    if (markerFenceUnresolved(fence)) pendingUsers.add(JSON.stringify([tenant.workspaceId, tenant.userId]));
    // The rows to judge, by the shard their record names (in row order within each shard).
    const byShard = new Map<string, number[]>();
    for (let i = 0; i < n; i++) {
      const source = g.source[i]!, session = g.session[i]!, recordId = g.recordId[i]!;
      // Only a COMMITTED tombstone (the backfill's isDeleted) excludes a record; a pending disable never does.
      if (session !== null && isDeleted(fence, origin, source, session)) { p.deleted_rows++; continue; }
      const [sessionKey, epoch, resets] = recordGeneration(fence, origin, source, session);
      if (!g.entryShapeOk[i]) { p.invalid_rows++; continue; }
      let key: string;
      try {
        // The entry's generation part (its own fields were checked in PopulationRows.add).
        checkIndexEntryInput({ recordId, revision: g.revision[i]!, revisionId: null, digest: null, sessionKey, epoch, resets });
        key = keys.revisions(origin, recordId);
      } catch { p.invalid_rows++; continue; }
      const at = byShard.get(key);
      if (at) at.push(i); else byShard.set(key, [i]);
    }
    const shardKeys = [...byShard.keys()];
    await markerPool(shardKeys, concurrency, async (key) => {
      {
        const rowsOf = byShard.get(key)!;
        p.shards_read++;
        const doc = (await io.readIndex(key))?.doc;
        if (doc) p.shards_found++;
        // The shard's identity, checked as the ledger's writer and reader do.
        const ok = !!doc && doc.originId === origin && doc.shard === revisionShard(g.recordId[rowsOf[0]!]!);
        if (doc && !ok) p.shards_mismatched++;
        // judge reads revisionId / digest only to order its conflict report, never for staleness: not kept, "" here.
        const records: LedgerRecord[] = rowsOf.map((i) => ({ source: g.source[i]!, sessionId: g.session[i]!, recordId: g.recordId[i]!,
          revisionId: "", revision: g.revision[i]!, digest: "" }));
        // The claim's own judgement: STALE means a usable stored entry at an equal or higher revision.
        const verdict = judge({ originId: origin, sessions: [], records }, keys, fence, new Map([[key, ok ? doc!.records : {}]]));
        const stale = new Set(verdict.stale);
        const perRecord = new Map<string, boolean>();
        records.forEach((r, ord) => perRecord.set(r.recordId, (perRecord.get(r.recordId) ?? true) && stale.has(ord)));
        for (const covered of perRecord.values()) { p.expected++; if (covered) p.covered++; else p.missing++; }
      }
    }, gate);
  }
  p.users_without_fence = unfencedUsers.size;
  p.users_with_pending_controls = pendingUsers.size;
  return p;
}

/** The scope's SQL controls in the same snapshot as the fingerprint: the latest deletion and reset, epoch ms (0 = none). */
export const MARKER_CONTROLS_SQL = `
SELECT coalesce(floor(extract(epoch FROM (SELECT max(deleted_at) FROM sessions.upload_deletions WHERE org_id = ANY($1::text[]))) * 1000), 0)::bigint AS deletion_ms,
       coalesce(floor(extract(epoch FROM (SELECT max(reset_at) FROM sessions.upload_resets WHERE org_id = ANY($1::text[]))) * 1000), 0)::bigint AS reset_ms`;

/**
 * The fence backfill enumerates every user with an ingest_batches row, including canonical receipts.
 * Check every batch state, even unowned slots and any stage intent (including preparing/retired).
 * Historical SQL-only resets or deletions must go through the full backfill too.
 * Every EXISTS can stop at the first match and uses the org-scoped indexes.
 */
export const MARKER_EMPTY_ORGS_SQL = `
SELECT NOT (
  EXISTS (SELECT 1 FROM sessions.ingest_batches WHERE org_id = o.org_id)
  OR EXISTS (SELECT 1 FROM sessions.ingest_stage_intents WHERE org_id = o.org_id)
  OR EXISTS (SELECT 1 FROM sessions.ingest_lazy_native_slots WHERE org_id = o.org_id)
  OR EXISTS (SELECT 1 FROM sessions.ingest_record_revisions WHERE org_id = o.org_id)
  OR EXISTS (SELECT 1 FROM sessions.ingest_session_ownership WHERE org_id = o.org_id)
  OR EXISTS (SELECT 1 FROM sessions.upload_deletions WHERE org_id = o.org_id)
  OR EXISTS (SELECT 1 FROM sessions.upload_resets WHERE org_id = o.org_id)
) AS empty
FROM unnest($1::text[]) WITH ORDINALITY AS o(org_id, position)
ORDER BY o.position`;


type Read = { kind: "absent" } | { kind: "present"; bytes: Uint8Array } | { kind: "too_large" };
/** A key, at most MARKER_READ_MAX_BYTES (more is `too_large`, never read further). */
async function readKey(store: ObjectStore, key: string): Promise<Read> {
  let o;
  try { o = await store.getObject(objectKey(key)); } catch (error) {
    if (isObjectStoreError(error, "not_found")) return { kind: "absent" };
    throw error;
  }
  const reader = o.body.getReader();
  const parts: Uint8Array[] = [];
  let n = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      n += value.length;
      if (n > MARKER_READ_MAX_BYTES) { await reader.cancel().catch(() => {}); return { kind: "too_large" }; }
      parts.push(value);
    }
  } finally { reader.releaseLock?.(); }
  const bytes = new Uint8Array(n);
  let at = 0;
  for (const p of parts) { bytes.set(p, at); at += p.length; }
  return { kind: "present", bytes };
}
const parse = (bytes: Uint8Array): unknown => {
  try { return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); } catch { return null; }
};
const validFor = (doc: unknown, org: string) => validOrgFenceAuthority(doc) && doc.orgId === org;
const sameBytes = (a: Uint8Array, b: Uint8Array) => a.length === b.length && a.every((x, i) => x === b[i]);
const num = (v: unknown) => {
  const n = typeof v === "bigint" || typeof v === "string" ? Number(v) : v;
  return typeof n === "number" && Number.isSafeInteger(n) && n >= 0 ? n : undefined;
};
const validFingerprint = (f: unknown): f is BackfillFingerprint => !!f && typeof f === "object" && !Array.isArray(f) &&
  Object.keys(f).length === BACKLOG_OPS_FINGERPRINT_FIELDS.length &&
  BACKLOG_OPS_FINGERPRINT_FIELDS.every((k) => num((f as Record<string, unknown>)[k]) !== undefined && typeof (f as Record<string, unknown>)[k] === "number");

export type OrgVerdict = { verdict: "ready" | "present" | "written" } | { verdict: "refused"; code: MarkerOrgCode; rearm?: RearmReason };

type SweeperProof = { ok: true; receipt: RearmPassReceipt } | { ok: false; refused: OrgVerdict };

/**
 * The org's freshSweeperPass at `now()`: the validated receipt when proven, else the refusal (any throw is `unreadable`;
 * no receipt in the org's own scope or `.all` is `rearm_sweeper_org_not_covered`, every other `rearm_sweeper_unproven`).
 * freshSweeperPass judges the receipt's age at the clock it is given, which is read BEFORE its store reads: the caller
 * re-judges the returned receipt with sweeperReceiptAged at a clock read after them.
 */
async function sweeperProof(o: MarkerRunOptions, org: string, now: () => number): Promise<SweeperProof> {
  let pass;
  try { pass = await (o.sweeperPass ?? freshSweeperPass)(o.store, o.keyRoot, org, now(), o.evidence.rearmMaxAgeMs, o.evidence.rearm); }
  catch { return { ok: false, refused: { verdict: "refused", code: "rearm_sweeper_unproven", rearm: "unreadable" } }; }
  if (pass.ok) return { ok: true, receipt: pass.receipt };
  const rearm: RearmReason = (REARM_REASONS as readonly string[]).includes(pass.reason) ? pass.reason as FreshSweeperPassRefusal : "unreadable";
  // Neither the org's own scope nor `.all` holds a receipt: the serving sweeper does not cover the org.
  return { ok: false, refused: { verdict: "refused", code: rearm === "not_covered" ? "rearm_sweeper_org_not_covered" : "rearm_sweeper_unproven", rearm } };
}

/**
 * A proven receipt re-judged at `atMs` (a clock read after the reads that proved it), with freshSweeperPass's own
 * bounds (rearm-sweeper-receipt.ts rearmReceiptAge): started or finished more than rearmMaxAgeMs before `atMs` is
 * `stale`, either more than REARM_RECEIPT_FUTURE_SKEW_MS after it `future`. Fails closed: a receipt without valid
 * startedAtMs and finishedAtMs (positive safe integers, as validRearmPassReceipt requires) is `malformed`. Undefined
 * when still fresh.
 */
function sweeperReceiptAged(o: MarkerRunOptions, receipt: RearmPassReceipt, atMs: number): OrgVerdict | undefined {
  const verdict = rearmReceiptAge(receipt, atMs, o.evidence.rearmMaxAgeMs);
  return verdict === null ? undefined : { verdict: "refused", code: "rearm_sweeper_unproven", rearm: verdict };
}

/** Readback GETs after the marker PUT: a failed GET is retried, a read that returns anything is final. */
export const MARKER_READBACK_ATTEMPTS = 4;
/** The pause before readback retry n is n times this. */
export const MARKER_READBACK_DELAY_MS = 1_000;

/** The key read back: `undefined` when every attempt failed (the write is then unconfirmed, never `written`). */
async function readBack(o: MarkerRunOptions, key: string): Promise<Read | undefined> {
  const delay = o.readbackDelayMs ?? MARKER_READBACK_DELAY_MS;
  for (let attempt = 0; attempt < MARKER_READBACK_ATTEMPTS; attempt++) {
    if (attempt > 0 && delay > 0) await new Promise((r) => setTimeout(r, delay * attempt));
    try { return await readKey(o.store, key); } catch { /* retried */ }
  }
  return undefined;
}

/**
 * Counts a stage's thrown error by class and ledger code, and writes ONE stderr line of fixed labels (stage, class, the
 * error-name label, the ledger code): never a key, an id or message text. Contained: a diagnostic failure is swallowed,
 * so it can never change the refusal the caller returns.
 */
function noteUnreadable(summary: MarkerSummary, stage: MarkerUnreadableStage, e: unknown): void {
  try {
    const cls = markerErrorClass(e);
    summary.unreadable_causes[stage][cls]++;
    const ledgerCode = markerLedgerCode(e);
    if (ledgerCode) summary.unreadable_ledger_codes[ledgerCode] = (summary.unreadable_ledger_codes[ledgerCode] ?? 0) + 1;
    console.error(`fence_authority_marker_unreadable stage=${stage} class=${cls} error=${markerErrorName(e)}` + (ledgerCode ? ` code=${ledgerCode}` : ""));
  } catch { /* diagnostic only */ }
}

async function proveOrg(o: MarkerRunOptions, org: string, now: () => number, summary: MarkerSummary,
  rows: { population: PopulationRows; maxRows: number; users: Record<string, unknown>[] }): Promise<OrgVerdict> {
  const key = orgFenceAuthorityKey(o.keyRoot, org);
  let existing: Read;
  try { existing = await readKey(o.store, key); } catch { return { verdict: "refused", code: "marker_unreadable" }; }
  if (existing.kind === "too_large") return { verdict: "refused", code: "marker_invalid_present" };
  if (existing.kind === "present")
    return validFor(parse(existing.bytes), org) ? { verdict: "present" } : { verdict: "refused", code: "marker_invalid_present" };
  // rearmSweeper "live": a fresh, clean, full pass of the serving sweeper over this org, its age re-judged after the read.
  const first = await sweeperProof(o, org, now);
  if (!first.ok) return first.refused;
  const firstAged = sweeperReceiptAged(o, first.receipt, now());
  if (firstAged) return firstAged;
  // revisionLayout "4096".
  const retry = o.readRetry ?? MARKER_READ_RETRY;
  const layoutRetries: MarkerRetryCounter = { retries: 0 }, controlRetries: MarkerRetryCounter = { retries: 0 },
    populationRetries: MarkerRetryCounter = { retries: 0 };
  const countRetries = () => {
    summary.read_retries.layout_verify += layoutRetries.retries; layoutRetries.retries = 0;
    summary.read_retries.controls += controlRetries.retries; controlRetries.retries = 0;
    summary.read_retries.population += populationRetries.retries; populationRetries.retries = 0;
  };
  let v: ReshardSummary;
  try {
    v = await (o.verify ?? ((g: string) => reshardRevisions(markerRetryingReadStore(o.store, retry, layoutRetries), o.keyRoot,
      { prefix: `${o.keyRoot}/.admission-inbox/${g}/`, execute: false, verify: true, concurrency: o.concurrency ?? 8 })))(org);
  } catch (e) { countRetries(); noteUnreadable(summary, "layout_verify", e); return { verdict: "refused", code: "revision_layout_unreadable" }; }
  countRetries();
  for (const k of ["listed", "legacy_shards", "entries", "verified", "missing", "invalid", "failed"] as const) {
    const n = v[k];
    if (!Number.isSafeInteger(n) || n < 0) return { verdict: "refused", code: "revision_layout_unreadable" };
    summary.reshard[k] += n;
  }
  if (v.missing !== 0 || v.invalid !== 0 || v.failed !== 0) return { verdict: "refused", code: "revision_layout_unverified" };
  // Every user of the org (SQL's and the store's), whatever rows they have: no unresolved control, every fence readable.
  let controls: ControlsSummary;
  try { controls = await checkOrgControls(markerRetryingReadStore(o.store, retry, controlRetries), o.keyRoot, org, rows.users, o.concurrency ?? 8, controlRetries); }
  catch (e) { countRetries(); noteUnreadable(summary, "controls", e); return { verdict: "refused", code: "marker_controls_unreadable" }; }
  countRetries();
  for (const k of Object.keys(controls) as (keyof ControlsSummary)[]) summary.controls[k] += controls[k];
  if (controls.unreadable !== 0) return { verdict: "refused", code: "marker_controls_unreadable" };
  if (controls.pending !== 0) return { verdict: "refused", code: "marker_controls_pending" };
  // The revision population: every record the backfill writes for the org is in its 4096-layout shard.
  // The read is LIMITed to the cap plus one per kind, so more than the cap means the population was not read whole.
  if (rows.population.revision_rows > rows.maxRows || rows.population.slot_rows > rows.maxRows)
    return { verdict: "refused", code: "revision_population_too_large" };
  let pop: PopulationSummary;
  try { pop = await verifyRevisionPopulation(markerRetryingReadStore(o.store, retry, populationRetries), o.keyRoot, org, rows.population, o.concurrency ?? 8, populationRetries); }
  catch (e) { countRetries(); noteUnreadable(summary, "population", e); return { verdict: "refused", code: "revision_layout_unreadable" }; }
  countRetries();
  for (const k of Object.keys(pop) as (keyof PopulationSummary)[]) summary.population[k] += pop[k];
  // An unresolved control anywhere in the population's fences: the population is not final yet. Wait and rerun.
  if (pop.users_with_pending_controls !== 0) return { verdict: "refused", code: "marker_controls_pending" };
  // The backfill leaves its revisions section incomplete on any invalid row (upload-fence-backfill.ts: revisions complete
  // only with skipped_no_fence + invalid + failed = 0), and the bound FULL and catch-up are complete with SQL unchanged
  // since: a row the backfill would call invalid now means SQL moved or the rules disagree. Either way, refuse.
  if (pop.invalid_rows !== 0) return { verdict: "refused", code: "revision_population_invalid" };
  if (!o.evidence.emptyLedger && pop.expected > o.evidence.revisionsWritten)
    return { verdict: "refused", code: "revision_population_mismatch" };
  if (pop.missing !== 0 || pop.covered !== pop.expected) return { verdict: "refused", code: "revision_layout_incomplete" };
  return { verdict: "ready" };
}

async function writeOrg(o: MarkerRunOptions, org: string, now: () => number): Promise<OrgVerdict> {
  const key = orgFenceAuthorityKey(o.keyRoot, org);
  // Past the drain's freshness bound the drain could no longer bind this catch-up: never write a marker for it.
  const deadline = o.evidence.emptyLedger ? Infinity : o.evidence.catchupCreatedMs + BACKLOG_OPS_FRESH_BACKFILL_MS;
  // A cheap early check (no further read once it has passed); the binding one is at writeAt below.
  if (now() >= deadline) return { verdict: "refused", code: "marker_deadline_passed" };
  // The stop again, right before the write (it may have been written since the run began).
  try { if ((await readKey(o.store, fenceAuthorityStopKey(o.keyRoot))).kind !== "absent") return { verdict: "refused", code: "fence_authority_stopped" }; }
  catch { return { verdict: "refused", code: "marker_unreadable" }; }
  // The sweeper receipt again, at write time: the one proven above may have aged past rearmMaxAgeMs while the layout,
  // controls and population were verified (hours for a large org). The marker asserts rearmSweeper "live" when written.
  const late = await sweeperProof(o, org, now);
  if (!late.ok) return late.refused;
  // The caller's own pre-write guard (the tool's ledger-home check), still before the final clock reading.
  if (o.preWrite) await o.preWrite();
  // The final pre-write check, at ONE clock reading taken after every awaited read above (the stop, the late sweeper
  // proof, the pre-write guard): both time bounds again, the catch-up deadline and the late receipt's age. Nothing is
  // awaited from here to the PUT (the doc and its bytes are built synchronously), and the doc carries this same instant.
  const writeAt = now();
  if (!Number.isSafeInteger(writeAt) || writeAt >= deadline) return { verdict: "refused", code: "marker_deadline_passed" };
  const lateAged = sweeperReceiptAged(o, late.receipt, writeAt);
  if (lateAged) return lateAged;
  const doc = orgMarkerDoc(org, writeAt);
  if (!validFor(doc, org)) return { verdict: "refused", code: "marker_write_failed" };
  const bytes = new TextEncoder().encode(JSON.stringify(doc));
  const ours = (r: Read) => r.kind === "present" && sameBytes(r.bytes, bytes) && validFor(parse(r.bytes), org);
  try {
    await o.store.put(objectKey(key), bytes, { ifNoneMatch: true, contentType: "application/json" });
  } catch (error) {
    if (!isObjectStoreError(error, "precondition_failed") && !isObjectStoreError(error, "already_exists")) {
      // The PUT may have landed with only its ack lost: read the key back before calling it failed.
      const after = await readBack(o, key);
      if (after === undefined) return { verdict: "refused", code: "marker_write_unconfirmed" };
      if (ours(after)) return { verdict: "written" };
      if (after.kind === "absent") return { verdict: "refused", code: "marker_write_failed" };
      // Something else is there: create-only, so not ours. As a lost race.
      return after.kind === "present" && validFor(parse(after.bytes), org) ? { verdict: "present" } : { verdict: "refused", code: "marker_conflict" };
    }
    // Lost the create race: whoever wrote first, a valid marker for this org is what admission needs.
    let raced: Read;
    try { raced = await readKey(o.store, key); } catch { return { verdict: "refused", code: "marker_unreadable" }; }
    return raced.kind === "present" && validFor(parse(raced.bytes), org) ? { verdict: "present" } : { verdict: "refused", code: "marker_conflict" };
  }
  // A failed GET proves nothing either way (the marker may well be there): unconfirmed, never written, never a mismatch.
  const back = await readBack(o, key);
  if (back === undefined) return { verdict: "refused", code: "marker_write_unconfirmed" };
  if (!ours(back)) return { verdict: "refused", code: "marker_readback_mismatch" };
  return { verdict: "written" };
}

/** The run (header). Throws MarkerRunRefusal for a run-level refusal before any org is touched. */
export async function runFenceAuthorityMarker(o: MarkerRunOptions): Promise<MarkerSummary> {
  if (!KEY_ROOT.test(o.keyRoot)) refuseRun("marker_key_root");
  if (o.orgs.length === 0 || o.orgs.length > BACKLOG_OPS_MAX_ORGS || !o.orgs.every((g) => ORG_UUID.test(g)) || new Set(o.orgs).size !== o.orgs.length)
    refuseRun("marker_scope");
  const orgs = [...o.orgs].sort();
  const attested = Object.fromEntries(MARKER_ATTESTATIONS.map((a) => [a, o.attested.includes(a)])) as Record<MarkerAttestation, boolean>;
  // Exactly the tokens on an execute; none on a dry run (it attests nothing and writes nothing).
  if (o.execute ? (o.attested.length !== MARKER_ATTESTATIONS.length || !MARKER_ATTESTATIONS.every((a) => attested[a])) : o.attested.length !== 0)
    refuseRun("marker_attestation");
  const e = o.evidence;
  if (!e || (e.emptyLedger !== undefined && typeof e.emptyLedger !== "boolean") || !Number.isSafeInteger(e.rearmMaxAgeMs) || e.rearmMaxAgeMs < 1 ||
      e.rearmMaxAgeMs > BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS * 1000 || !e.rearm || typeof e.rearm !== "object" ||
      (e.emptyLedger !== true && (!validFingerprint(e.fingerprint) || typeof e.revisionsWritten !== "number" ||
        num(e.revisionsWritten) === undefined || num(e.catchupCreatedMs) === undefined || e.catchupCreatedMs < 1)))
    refuseRun("marker_evidence");
  const maxRows = o.populationMaxRows ?? MARKER_POPULATION_MAX_ROWS, fetchRows = o.populationFetchRows ?? MARKER_POPULATION_FETCH_ROWS;
  if (!Number.isSafeInteger(maxRows) || maxRows < 1 || maxRows > MARKER_POPULATION_MAX_ROWS || !Number.isSafeInteger(fetchRows) || fetchRows < 1 ||
      fetchRows > MARKER_POPULATION_FETCH_ROWS || (o.readbackDelayMs !== undefined && (!Number.isSafeInteger(o.readbackDelayMs) || o.readbackDelayMs < 0)))
    refuseRun("marker_options");
  const now = o.now ?? Date.now;
  const summary: MarkerSummary = {
    mode: o.execute ? "execute" : "dry_run", orgs: o.orgs.length, orgs_ready: 0, orgs_present: 0, orgs_written: 0, orgs_refused: 0,
    refused_codes: Object.fromEntries(MARKER_ORG_CODES.map((c) => [c, 0])) as Record<MarkerOrgCode, number>,
    stop: "absent", sql: "not_run", attested, org_results: {},
    rearm_refusals: Object.fromEntries(REARM_REASONS.map((r) => [r, 0])) as Record<RearmReason, number>,
    reshard: { listed: 0, legacy_shards: 0, entries: 0, verified: 0, missing: 0, invalid: 0, failed: 0 },
    population: { revision_rows: 0, slot_rows: 0, invalid_rows: 0, deleted_rows: 0, expected: 0, covered: 0, missing: 0, users_without_fence: 0,
      users_with_pending_controls: 0, shards_read: 0, shards_found: 0, shards_mismatched: 0 },
    controls: { sql_users: 0, fence_objects: 0, users: 0, absent: 0, pending: 0, unreadable: 0 },
    unreadable_causes: Object.fromEntries(MARKER_UNREADABLE_STAGES.map((st) => [st,
      Object.fromEntries(MARKER_ERROR_CLASSES.map((c) => [c, 0])) as Record<MarkerErrorClass, number>])) as MarkerSummary["unreadable_causes"],
    unreadable_ledger_codes: {},
    read_retries: { layout_verify: 0, controls: 0, population: 0 },
  };
  const record = (i: number, r: OrgVerdict) => {
    summary.org_results[`org_${i}`] = r;
    if (r.verdict === "refused") {
      summary.orgs_refused++;
      summary.refused_codes[r.code]++;
      if (r.rearm) summary.rearm_refusals[r.rearm]++;
    } else if (r.verdict === "ready") summary.orgs_ready++;
    else if (r.verdict === "present") summary.orgs_present++;
    else summary.orgs_written++;
  };
  const refuse = (code: MarkerOrgCode): OrgVerdict => ({ verdict: "refused", code });
  const refuseAll = (code: MarkerOrgCode) => {
    orgs.forEach((_, i) => record(i, refuse(code)));
    return summary;
  };
  let stop: Read;
  try { stop = await readKey(o.store, fenceAuthorityStopKey(o.keyRoot)); } catch { return refuseRun("marker_stop_unreadable"); }
  if (stop.kind !== "absent") {
    summary.stop = "present";
    return refuseAll("fence_authority_stopped");
  }

  const populations = orgs.map(() => new PopulationRows());
  const users: Record<string, unknown>[][] = orgs.map(() => []);
  const sqlRefusals = new Map<number, OrgVerdict>();
  if (e.emptyLedger) {
    let proof;
    try {
      proof = await inBackfillReadSnapshot(o.sql, async () => (await o.sql.query(MARKER_EMPTY_ORGS_SQL, [orgs])).rows, 60_000);
    } catch { return refuseRun("marker_sql_unreadable"); }
    if (proof.length !== orgs.length || proof.some((row) => typeof row.empty !== "boolean")) return refuseRun("marker_sql_unreadable");
    proof.forEach((row, i) => { if (!row.empty) sqlRefusals.set(i, refuse("marker_sql_not_empty")); });
    summary.sql = sqlRefusals.size ? "not_empty" : "empty";
  } else {
    // Recheck the catch-up's aggregate fingerprint over exactly the bound scope in one snapshot.
    // Controls, user rows and revision population stay separated by org in that same snapshot.
    const controls: [string, unknown[]][] = orgs.map((org) => [MARKER_CONTROLS_SQL, [[org]]]);
    const userQueries = orgs.map(backfillUserQueries);
    const totals = { revision: 0, slot: 0 };
    const limit = maxRows + 1;
    const cursors = orgs.flatMap((org, i) => (["revision", "slot"] as const).map((kind) => ({
      text: kind === "revision" ? MARKER_REVISION_ROWS_SQL : MARKER_SLOT_ROWS_SQL,
      params: [[org], limit], fetchRows,
      onRows(rows: Record<string, unknown>[]) {
        totals[kind] += rows.length;
        // Bound memory for the whole scope, including when individual orgs would fit.
        if (orgs.length > 1 && totals[kind] > maxRows) refuseRun("revision_population_too_large");
        for (const row of rows) populations[i]!.add(row, kind);
      },
    })));
    let read;
    try {
      read = await readBackfillFingerprint(o.sql, orgs, { extra: [...controls, ...userQueries.flat()], cursors });
    } catch (error) {
      if (error instanceof MarkerRunRefusal && error.code === "revision_population_too_large") return refuseAll(error.code);
      return refuseRun("marker_sql_unreadable");
    }
    if (BACKLOG_OPS_FINGERPRINT_FIELDS.some((k) => read.fingerprint[k] !== e.fingerprint[k])) {
      summary.sql = "moved";
      return refuseAll("marker_sql_moved");
    }
    const floor = e.catchupCreatedMs - BACKLOG_OPS_CATCHUP_MARGIN_MS;
    let userStart = controls.length;
    for (const i of orgs.keys()) {
      const c = read.extra[i]?.[0], deletionMs = num(c?.deletion_ms), resetMs = num(c?.reset_ms);
      if (deletionMs === undefined || resetMs === undefined) return refuseRun("marker_sql_unreadable");
      if (deletionMs >= floor || resetMs >= floor) sqlRefusals.set(i, refuse("marker_sql_controls_moved"));
      const next = userStart + userQueries[i]!.length;
      users[i] = read.extra.slice(userStart, next).flat();
      userStart = next;
    }
    summary.sql = sqlRefusals.size ? "controls_moved" : "unchanged";
  }

  const results: OrgVerdict[] = [];
  for (const [i, org] of orgs.entries()) {
    results.push(sqlRefusals.get(i) ?? await proveOrg(o, org, now, summary, { population: populations[i]!, maxRows, users: users[i]! }));
  }
  // The receipt counts only prove a cohort-wide write bound. Compare the sum before any PUT.
  if (!e.emptyLedger && summary.population.expected > e.revisionsWritten) {
    for (const i of orgs.keys()) if (results[i]?.verdict === "ready") results[i] = refuse("revision_population_mismatch");
  }
  const preflightRefused = results.some((r) => r.verdict === "refused");
  let writeGuardFailed = false;
  for (const [i, org] of orgs.entries()) {
    const result = results[i]!;
    if (!o.execute || result.verdict !== "ready") {
      record(i, result);
    } else if (preflightRefused || writeGuardFailed) {
      record(i, refuse("marker_cohort_refused"));
    } else {
      try { record(i, await writeOrg(o, org, now)); }
      catch (error) {
        // Keep the original single-org tool refusal. A cohort receipt must retain any earlier writes.
        if (orgs.length === 1) throw error;
        writeGuardFailed = true;
        record(i, refuse("marker_prewrite_failed"));
      }
    }
  }
  return summary;
}

/** The run passed: no org refused, and every org is ready (dry run) or present / written (execute). */
export const markerRunPassed = (s: MarkerSummary) =>
  s.orgs_refused === 0 && s.stop === "absent" && (s.sql === "unchanged" || s.sql === "empty") &&
  (s.mode === "dry_run" ? s.orgs_ready + s.orgs_present === s.orgs && s.orgs_written === 0 : s.orgs_written + s.orgs_present === s.orgs && s.orgs_ready === 0);
