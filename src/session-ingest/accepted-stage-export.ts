/**
 * The one-time accepted-stage export (docs/decisions/0005-s3-native-upload-ledger.md, "The buffered backlog",
 * step 0b). S3 alone cannot tell a stage SQL would publish from one it would not: a stage object can exist after
 * `putBufferedStage` without an acknowledged receipt (the consent gate refused it between the PUT and the ACK), a
 * stage can be acknowledged and later superseded (a disable then a re-enable bumps the session's fence version, so
 * SQL never shows the pre-disable stage again), and SQL keeps lines per group and per line (the GC's kept groups,
 * the lazy ACK decisions' `body_accepted`). This export records SQL's OWN verdict per stage, read-only, so the drain
 * (buffered-drain.ts) writes exactly what SQL's buffered reader would show and nothing else.
 *
 *   the verdict   the predicates of SQL's owner buffered reader, `buffered_session_stages_for_target_paged`
 *                 (20261105047020, its `stg` / `grp` / `bad_stage` / `rec` / `recn` / `ev` / `judged` / `kept` CTEs),
 *                 evaluated per candidate stage over all its sessions instead of one target session:
 *                   - the stage: the outbox row's ACTIVE stage (so a GC original is never named), acknowledged, not
 *                     redacted, of a committed buffered batch, with matching identities; the user's reset count
 *                     equals the stage's reset epoch and no reset was recorded at or after the batch's commit (an
 *                     exact check, both times on the database clock); the lazy source identity and the admission's
 *                     control version are the current ones; a GC lineage of one claim;
 *                   - each line (claim ordinal): its record resolves uniquely; its session's recorded epoch equals
 *                     the CURRENT `ingest_fence_versions` epoch and its reset epoch the current reset count (so a
 *                     disable then re-enable makes it not live); no upload or frozen-source deletion; under the lazy
 *                     policy, its ACK decision is `body_accepted` and the native slot still names it;
 *                   - a group is kept only when all its lines are one session, and (outside lazy) all are live;
 *                     under lazy each live line counts.
 *                 Two inputs the reader takes from its caller are derived here: the admission epoch is the lazy
 *                 policy's control epoch, and the admission version is the user's mirrored current control head
 *                 (`ingest_source_control_heads`), never max(receipts) (see `the gate`). The claim-sessions side-row
 *                 check applies as in the reader; the export refuses to run with that reader gate off
 *                 (`export_claim_sessions_gate_off`), because the reader then answers from 047010's fallback, which
 *                 is not transcribed here. Any divergence makes a stage NOT live, never live.
 *   the gate      the reader's PER-USER gate (`owner_buffered_read_scope`, 20261105043700), read-only, per user: the
 *                 privacy authority not fenced; the lazy policy valid now; the mirrored head at the policy's control
 *                 epoch and not pending, with `owner_buffered_parity_expected` (reused as is) proving receipts exactly
 *                 1..version at that epoch with the head's tip digest and kind and none on another epoch; an absent
 *                 head counts as version 0 only when the privacy authority is ACTIVE on the policy's control epoch,
 *                 the user has no receipt on any epoch, and the current parity row proves no_head; else it is
 *                 unproven; and the owner's G2 parity row matching that head and the deletion-set,
 *                 reset-set and lineage digests recomputed now. A closed gate is not live, counted by reason
 *                 (`gated`). The export role must be able to run the owner-only parity function (the owner login).
 *   path B        `noHeadParity` (default off; docs/decisions/0005 step 0b, "Path B"): for the listed orgs only, an absent
 *                 head also counts as version 0 WITHOUT an active privacy authority, exactly as the SQL reader's own
 *                 no-head branch accepts it (owner_buffered_read_scope, 20261105043700: it never consults the
 *                 authority's state beyond `fenced`): the user has no control receipt on any epoch, the current
 *                 parity row says no_head, and (the checks below, unchanged) it still matches the digests recomputed
 *                 now; and, beyond the reader, the parity row is at most `maxAgeSeconds` old on the database clock at
 *                 THIS run's verdict (`head_unproven_parity_stale` otherwise). A fenced authority still wins
 *                 (`privacy_fenced`). A stage live by this path gets, besides its unchanged sidecar, a proof record
 *                 `<keyRoot>/.drain/accepted-proofs/v1/<org>/<sha256(stage key)>.json` {proof: "no_head_parity"}
 *                 (execute only, before the sidecar; never deleted). The sidecar itself is unchanged, because the
 *                 drain (buffered-drain.ts, untouched) accepts only the six-key v2 marker. With `noHeadParity` unset
 *                 the verdict, the objects and the summary are byte-identical to before.
 *   the S3 fence  the user's S3 fence as the export saw it (instance, resets, resetsCompleted, and the epoch of every
 *                 kept session), read BEFORE the SQL snapshot of the verdict (a candidate page lists the users first):
 *                 the drain refuses a stage when any of these has moved since (`fence_moved_since_export`), so a
 *                 control that lands after the fence read, during the snapshot or before the drain, is honoured. A
 *                 row whose user was not read first is `fence_late`: no sidecar, and the org stays incomplete (a
 *                 guard: each verdict page takes exactly the keys whose users were just read, so it should not occur).
 *   per stage     a sidecar `<stage key>.accepted.json` (v2): {stage_sha256, live, kept: per object group the line
 *                 indexes SQL keeps, fence}. Replaced by CAS when a rerun's verdict differs.
 *   superseded    a create-only `<stage key>.superseded.json` for an earlier LIVE sidecar whose stage is no longer a
 *                 candidate (its outbox row erased or replaced, its receipt or batch no longer accepted): the drain
 *                 never writes a superseded stage (`stage_superseded`). Never deleted or undone.
 *   per org       `<keyRoot>/.drain/accepted-stages/v1/<org>.complete.json`, create-only, once every candidate stage
 *                 of the org has its verdict and its stale sidecars are superseded. Without it the drain writes
 *                 nothing of the org.
 *
 * One export at a time: an --execute run holds a fenced lease (`.drain/export-lock.json`, as the drain's).
 *
 * Cases outside a snapshot verdict, and how they stay safe:
 *   - a GC swap after the export: the replacement has no sidecar (`stage_unacknowledged`), and the original, once its
 *     key is a redaction barrier, is `redacted`; a GC that dropped lines because of a deletion moved the S3 fence too.
 *   - an outbox erased after the export (a user erase): the erase deletes the user's S3 fence, so the drain refuses
 *     the user (`fence_absent`); the next export also supersedes the stage's sidecar.
 *   - an org with no stage intent left in SQL is not visited by the stale pass unless named with --org (its users'
 *     erase deleted their fences: `fence_absent`).
 *
 * SQL: every page is its own short `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` transaction, checked with
 * `SHOW transaction_read_only` and always ended by ROLLBACK; SELECTs only: the candidate keys read once, then a
 * verdict per page of those keys, optionally scoped to a set of orgs. Counts only: never a key, tenant id or hash.
 */
import { createHash, randomUUID } from "node:crypto";
import { isObjectStoreError, objectKey, readAll, type ObjectStore, type ObjectVersion } from "../shared/vendor.ts";
import { REQUEST_TIMEOUT_MS, TRANSIENT_ATTEMPTS, retryTransient, timedReads, transientBackoffMs } from "./transient-reads.ts";
import {
  ACCEPTED_SUFFIX, SUPERSEDED_SUFFIX, acceptedCompleteKey, acquireExclusiveLock, assertDrainUnlocked, assertPeerUnlocked, drainLockKey, exportLockKey, parseAcceptedComplete, parseAcceptedMarker, parseStagedKey,
  DRAIN_LOCK_TTL_MS, type AcceptedComplete, type AcceptedMarker, type DrainLease, type SupersededRecord,
} from "./buffered-drain.ts";
import { fenceEpoch, s3LedgerObjects, sessionKeyHash, type FenceDoc } from "./ledger-s3.ts";
import { liveMachineId } from "./writer.ts";
import { layoutComponent } from "../shared/layout-component.ts";

const ORG = /^(?!\.)[A-Za-z0-9._-]{1,128}$/;
const HEX64 = /^[0-9a-f]{64}$/;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const sha256Hex = (v: string) => createHash("sha256").update(v).digest("hex");
export const MAX_EXPORT_CONCURRENCY = 16;
export { exportLockKey };

export interface ExportSql {
  query(sql: string, params?: unknown[]): Promise<{ rows: Record<string, unknown>[] }>;
}

export interface ExportOptions {
  sql: ExportSql;
  store: ObjectStore;
  keyRoot: string;
  dryRun: boolean;
  orgs?: string[];
  pageSize?: number;
  concurrency?: number;
  statementTimeoutMs?: number;
  nowMs?: () => number;
  lockTtlMs?: number;
  /**
   * Attempts per object-store call on `transient` (a throttle, 408/429 or 5xx), including the first; default
   * EXPORT_TRANSIENT_ATTEMPTS. 1 = no retry (the behaviour before). Any other code is never retried.
   */
  transientAttempts?: number;
  /** The pause between transient retries (tests); default setTimeout. */
  sleep?: (ms: number) => Promise<void>;
  /** The jitter source of the transient backoff (tests); default Math.random. */
  random?: () => number;
  /**
   * Per object-store read attempt (getObject with its body, head, list), milliseconds; default
   * EXPORT_REQUEST_TIMEOUT_MS. A read that outlives it is aborted (and awaited to its end) and is the store's
   * `transient`, retried like any other.
   */
  requestTimeoutMs?: number;
  /** A progress line every this many verdict pages (and after the last); 0 = none. Default EXPORT_PROGRESS_EVERY. */
  progressEvery?: number;
  /** Where a progress line goes (counts only); default stderr. */
  progress?: (line: string) => void;
  /**
   * Where the phase-timing lines go (fixed labels and numbers only): right after each progress line, the per-page
   * verdict line (formatVerdictPagesLine) and the phase line (formatPhaseLine); the phase line once more when the
   * run ends (also on a throw). None when progressEvery is 0. Default stderr.
   */
  phaseLine?: (line: string) => void;
  /** Tests only: called once as the run ends, with the size of the per-page verdict bookkeeping still held. */
  phaseProbe?: (state: { pendingPages: number; distinctUsers: number }) => void;
  /**
   * Read the NEXT page's S3 fences while this page's sidecars are read and written (one page ahead; never its SQL
   * verdict, which is read at the page's own turn as before), so up to twice `concurrency` object-store calls can be in
   * flight. Default true; false = strictly one page after another (the behaviour before).
   */
  prefetch?: boolean;
  /**
   * Path B (header): orgs whose absent control heads may be proven by a fresh no_head parity row alone. Every org must
   * also be in `orgs` (a scoped run); maxAgeSeconds in [1, NO_HEAD_PARITY_MAX_AGE_SECONDS]. Unset: off.
   */
  noHeadParity?: { orgs: string[]; maxAgeSeconds: number };
  /**
   * How a verdict page reads the lazy native slots. "probe" (the default: exactly the behaviour before) is
   * VERDICT_PAGE, one lookup per record. "set" is VERDICT_PAGE_SLOT_SET: the page's slot keys are read first
   * (SLOT_KEYS_PAGE) and passed back as a bound array, in the same read-only transaction, so the slots come in one
   * set read; every transaction of the run then uses a custom plan (the planner must see the array). The verdict is
   * the same row for row; a page whose keys were incomplete is refused (export_slot_keys_incomplete), never judged.
   */
  slotRead?: "probe" | "set";
  /**
   * With slotRead "set": effective_io_concurrency for the run's read-only transactions (1..1000), so a bitmap heap
   * scan reads ahead. Unset (the default): the server's setting is left alone. A server that refuses the setting is
   * tolerated: the transaction continues with the server's own value (EXPORT_IO_CONCURRENCY_REFUSED on the progress
   * line, once).
   */
  ioConcurrency?: number;
}

/**
 * Object-store attempts on `transient` per call (first included). A 50k-stage production export saw ~0.2% transient
 * failures on single attempts (failed_codes store_transient), which leaves every org incomplete; retried, they clear.
 */
export const EXPORT_TRANSIENT_ATTEMPTS = TRANSIENT_ATTEMPTS;
/** Backoff ceiling before retry n (0-based): 250 ms doubling, capped at 4 s (the read retry draws in [0, ceiling]). */
export const exportTransientBackoffMs = transientBackoffMs;
/** Per object-store read attempt (ExportOptions.requestTimeoutMs). */
export const EXPORT_REQUEST_TIMEOUT_MS = REQUEST_TIMEOUT_MS;
/** The largest ExportOptions.pageSize with slotRead "set" (about 130 records a stage on production: ~4 MB of keys). */
export const EXPORT_SLOT_SET_MAX_PAGE = 500;
/** The largest verdict page (records' stages per page) for any slot read; the CLI parses against it. */
export const EXPORT_MAX_PAGE = 5_000;
/**
 * The SQLSTATEs that mean the server refused `SET LOCAL effective_io_concurrency` itself, which the set read tolerates
 * once: insufficient_privilege, invalid_parameter_value, numeric_value_out_of_range, feature_not_supported,
 * cant_change_runtime_param, undefined_object. Nothing else is swallowed.
 */
export const EXPORT_IO_CONCURRENCY_REFUSAL_CODES: ReadonlySet<string> = new Set(["42501", "22023", "22003", "0A000", "55P02", "42704"]);
/** The one progress line of a run whose server refused ExportOptions.ioConcurrency (the run continues without it). */
export const EXPORT_IO_CONCURRENCY_REFUSED = "accepted-stage-export io_concurrency refused by the server; continuing with its own setting";
/** A progress line every this many verdict pages (ExportOptions.progressEvery). */
export const EXPORT_PROGRESS_EVERY = 10;
/** The export's read timeout and transient retry (transient-reads.ts, shared with the buffered drain). */
export { retryTransient, timedReads };

/**
 * The phase-timing labels, in line order (diagnostics only, never in the summary). Two kinds:
 * - `wall_*`: wall time of the run's strictly sequential segments (their sum is at most the elapsed time):
 *   wall_start (lease, gate and orgs, completion reads and revocations), wall_candidates (the CANDIDATE_KEYS
 *   transaction), wall_fences (waiting for a page's fence reads; mostly hidden by the one-page-ahead read),
 *   wall_verdict (a page's whole VERDICT_PAGE transaction), wall_rows (a page's sidecar wave, until its last row),
 *   wall_stale (the stale pass), wall_complete (the completion writes), wall_release (the lease release).
 * - every other label: per call, summed over all calls, concurrent ones included (so a 16-way phase can exceed the
 *   elapsed time; ms / calls is the latency per call, retries and their backoff included). sql_* are SQL round trips
 *   by statement class; fence_get, sidecar_get (the main pass's read), sidecar_put, sidecar_readback (after a write
 *   conflict), proof_get, proof_put, completion_list, completion_get, completion_put are object-store calls;
 *   stale_list, stale_get, stale_put are the stale pass's; lease (acquire or check, release) and lease_renew (in
 *   the background); retry_sleep is the transient backoff slept.
 */
export const EXPORT_PHASES = [
  "wall_start", "wall_candidates", "wall_fences", "wall_verdict", "wall_rows", "wall_stale", "wall_complete", "wall_release",
  "sql_begin", "sql_show", "sql_set", "sql_rollback", "sql_gate", "sql_orgs", "sql_candidates", "sql_verdict", "sql_candidates_in",
  "fence_get", "sidecar_get", "sidecar_put", "sidecar_readback", "proof_get", "proof_put",
  "completion_list", "completion_get", "completion_put", "stale_list", "stale_get", "stale_put", "lease", "lease_renew", "retry_sleep",
] as const;
export type ExportPhase = (typeof EXPORT_PHASES)[number];
export type PhaseTotals = Record<ExportPhase, { ms: number; calls: number }>;

/** One verdict page: its keys, its distinct users, and its VERDICT_PAGE statement's own time (ms). */
export interface VerdictPageRecord { keys: number; users: number; ms: number }

/**
 * The per-page verdict line, so VERDICT_PAGE's per-user gate cost can be told from its page-size work offline (a
 * regression of ms on keys and users): `accepted-stage-export verdict_pages from=<first page, 1-based>
 * keys_sum=<n> users_sum=<n> ms_sum=<n> distinct_users=<n> pages=<keys>:<users>:<ms>,...` with the records of the
 * pages since the previous line, in page order, and the run's cumulative sums (users_sum adds each page's distinct
 * users; distinct_users counts users over the whole run). Numbers only.
 */
export function formatVerdictPagesLine(from: number, records: VerdictPageRecord[], sums: { keys: number; users: number; ms: number }, distinctUsers: number): string {
  const pages = records.map((r) => `${r.keys}:${r.users}:${Math.round(r.ms)}`).join(",");
  return `accepted-stage-export verdict_pages from=${from} keys_sum=${sums.keys} users_sum=${sums.users} ms_sum=${Math.round(sums.ms)} distinct_users=${distinctUsers} pages=${pages}`;
}

/**
 * The phase line: `accepted-stage-export phases at=<page|end> elapsed_ms=<n>` then, for every label of
 * EXPORT_PHASES in order, ` <label>=<ms>ms/<calls>c/<pct>%` (ms whole, pct of elapsed with one decimal). Fixed labels
 * and numbers only.
 */
export function formatPhaseLine(at: "page" | "end", elapsedMs: number, totals: PhaseTotals): string {
  const elapsed = Math.max(0, Math.round(elapsedMs));
  const fields = EXPORT_PHASES.map((label) => {
    const { ms, calls } = totals[label];
    const pct = elapsed > 0 ? (100 * ms) / elapsed : 0;
    return `${label}=${Math.round(ms)}ms/${calls}c/${pct.toFixed(1)}%`;
  });
  return `accepted-stage-export phases at=${at} elapsed_ms=${elapsed} ${fields.join(" ")}`;
}

/** Path B's ceiling on a parity row's age (6 h). */
export const NO_HEAD_PARITY_MAX_AGE_SECONDS = 6 * 60 * 60;
/** The audit record of a stage made live by Path B (never read by the drain). */
export const acceptedProofKey = (keyRoot: string, orgId: string, stageKey: string) =>
  `${keyRoot}/.drain/accepted-proofs/v1/${orgId}/${sha256Hex(stageKey)}.json`;
export interface AcceptedProof { v: 1; kind: "buffered-accepted-proof"; proof: "no_head_parity"; stage_sha256: string; max_age_seconds: number }
/** A proof record, or null when it does not parse as one. */
export function parseAcceptedProof(text: string): AcceptedProof | null {
  try {
    const v = JSON.parse(text) as Record<string, unknown>;
    return v !== null && typeof v === "object" && !Array.isArray(v) && Object.keys(v).length === 5 && v.v === 1 && v.kind === "buffered-accepted-proof" &&
      v.proof === "no_head_parity" && typeof v.stage_sha256 === "string" && HEX64.test(v.stage_sha256) &&
      Number.isSafeInteger(v.max_age_seconds) && (v.max_age_seconds as number) >= 1 ? (v as unknown as AcceptedProof) : null;
  } catch {
    return null;
  }
}

/** Why the reader's per-user gate is closed (closed codes, from VERDICT_PAGE's `gate`). */
export const GATE_REASONS = ["privacy_fenced", "policy_invalid", "head_unproven", "head_unproven_parity_stale", "head_pending", "head_foreign_epoch", "receipts_mismatch", "parity_missing", "parity_mismatch"] as const;
export type GateReason = (typeof GATE_REASONS)[number];

export class ExportError extends Error {
  constructor(readonly code: "export_claim_sessions_gate_off" | "export_slot_keys_unreadable" | "export_slot_keys_incomplete") {
    super(code);
    this.name = "ExportError";
  }
}

export interface ExportSummary {
  mode: "dry_run" | "execute";
  /** Candidate stages (active, acknowledged, of a committed buffered batch). */
  rows: number;
  /** SQL's verdict: live (some lines kept), or not live. */
  live: number;
  not_live: number;
  /** Live by SQL but the user has no S3 fence yet: recorded with no fence view (the drain refuses until re-exported). */
  fence_absent: number;
  written: number;
  updated: number;
  already: number;
  would_write: number;
  /** A row whose stage key, tenant or sha does not bind (never written). */
  invalid: number;
  failed: number;
  /**
   * `failed`, by cause: a closed lowercase code per failure (ObjectStoreError `store_<code>`, a tool code such as
   * `export_proof_mismatch`, `fence_<cause>` for an unreadable fence, `no_head_parity_unlisted`, `supersede_<cause>`),
   * never a key, an id or a message. Sums to `failed`.
   */
  failed_codes: Partial<Record<string, number>>;
  /** Not live because the reader's per-user gate is closed, by reason (stages, not users). */
  gated: Partial<Record<GateReason, number>>;
  /**
   * A row of a user whose S3 fence was not read before the verdict snapshot: no sidecar, and the org stays incomplete
   * until a rerun. A guard: a verdict page takes exactly the keys whose users were just read.
   */
  fence_late: number;
  /** Earlier live sidecars of stages no longer candidates: create-only superseded records written / that would be. */
  superseded: number;
  would_supersede: number;
  orgs: { complete: number; would_complete: number; already_complete: number; incomplete: number };
  /**
   * Path B only (absent when `noHeadParity` is unset, so the summary is byte-identical then): stages live by a no_head
   * parity proof without an active authority, and their proof records written / that would be.
   */
  no_head_parity?: { live: number; proofs: number; would_proof: number; proofs_existing: number };
}

/** The candidate stages: active, acknowledged, not redacted, of a committed buffered batch (one definition, three uses). */
const CANDIDATE_FROM = `
    FROM sessions.ingest_buffer_outbox AS o
    JOIN sessions.ingest_stage_intents AS s ON s.stage_token = o.active_stage_token
    JOIN sessions.ingest_claim_attempts AS a ON a.claim_token = s.claim_token
    JOIN sessions.ingest_batches AS b
      ON b.org_id = o.org_id AND b.workspace_id = o.workspace_id AND b.origin_id = o.origin_id AND b.batch_id = o.batch_id
   WHERE o.state = 'buffered' AND s.receipt_state = 'acknowledged' AND s.cleanup_state <> 'redacted'
     AND b.state = 'committed' AND b.digest = o.digest`;

/** The reader's v2 claim-sessions gate (044090): the export only runs while it is on (finding 5). */
export const CLAIM_SESSIONS_GATE = `
SELECT coalesce(bool_or(cp.read_enabled AND cp.write_enabled AND cp.backfill_complete_at IS NOT NULL), false) AS v2
  FROM sessions.ingest_claim_sessions_policy AS cp WHERE cp.singleton`;

/**
 * Every candidate key and its user, read ONCE per run (one read-only transaction), then paged in memory. Per page the
 * export reads those users' S3 fences BEFORE SQL's verdict over exactly those keys (finding 6). A keyset page here
 * re-joined every buffered outbox row with its batch and sorted them on every page (about 23 s a page on production);
 * collected once it is one such join. A stage that becomes a candidate after this read is not in this run: it gets
 * no sidecar, and once this run completes the org the drain records it `stage_unacknowledged` (refused, never written;
 * terminal for that generation) until a later export covers it. Hence the drain needs an export after its backfill,
 * and a scoped run follows the scope's HTTP admission stop.
 */
export const CANDIDATE_KEYS = `
SELECT s.stage_key, s.org_id, s.workspace_id, s.user_id${CANDIDATE_FROM}
     AND ($1::text[] IS NULL OR o.org_id = ANY($1::text[]))
   ORDER BY s.stage_key`;

/** Which of these stage keys are candidates now (the stale-sidecar pass, finding 7). */
export const CANDIDATES_IN = `
SELECT s.stage_key${CANDIDATE_FROM}
     AND s.stage_key = ANY($1::text[])`;

/**
 * A scoped run's text (as the backfill's scopedSql): the "$1 IS NULL OR ..." form cannot use an org index in a generic
 * plan, so a scoped export sends plain `org_id = ANY($1)` / `o.org_id = ANY($1)`. Unscoped text is unchanged.
 */
export function scopedExportSql(query: string, scoped: boolean): string {
  return scoped
    ? query.split("($1::text[] IS NULL OR org_id = ANY($1::text[]))").join("org_id = ANY($1::text[])")
        .split("($1::text[] IS NULL OR o.org_id = ANY($1::text[]))").join("o.org_id = ANY($1::text[])")
    : query;
}

/** Orgs with any stage at all, so an org whose stages were all refused still completes (with 0). */
const ORGS = `
SELECT DISTINCT org_id FROM sessions.ingest_stage_intents
WHERE ($1::text[] IS NULL OR org_id = ANY($1::text[]))
ORDER BY org_id`;

/**
 * SQL's verdict for a page of candidate stages. Transcribed from 20261105047020's keep predicate (see the header);
 * `st.*` stands for the reader's `v_org` / `v_ws` / `v_user`, per stage.
 */
export const VERDICT_PAGE = `
WITH pol AS MATERIALIZED (
  SELECT EXISTS (SELECT 1 FROM sessions.ingest_lazy_policy AS lp WHERE lp.singleton) AS lazy,
         (SELECT lp.source_identity_sha256 FROM sessions.ingest_lazy_policy AS lp WHERE lp.singleton) AS pol_identity,
         (SELECT lp.control_epoch FROM sessions.ingest_lazy_policy AS lp WHERE lp.singleton) AS pol_epoch,
         (SELECT lp.privacy_baseline_sha256 FROM sessions.ingest_lazy_policy AS lp WHERE lp.singleton) AS pol_baseline,
         EXISTS (SELECT 1 FROM sessions.ingest_lazy_policy AS lp WHERE lp.singleton AND lp.valid_until > clock_timestamp()) AS pol_valid,
         EXISTS (SELECT 1 FROM sessions.ingest_privacy_authority AS pa WHERE pa.singleton AND pa.state = 'fenced') AS authority_fenced,
         EXISTS (SELECT 1 FROM sessions.ingest_privacy_authority AS pa WHERE pa.singleton AND pa.state = 'active') AS authority_active,
         (SELECT pa.control_epoch FROM sessions.ingest_privacy_authority AS pa WHERE pa.singleton) AS authority_epoch,
         (SELECT ck.control_epoch FROM sessions.ingest_receipt_seat_clock AS ck WHERE ck.singleton) AS clock_epoch,
         (SELECT ck.source_identity_sha256 FROM sessions.ingest_receipt_seat_clock AS ck WHERE ck.singleton) AS clock_identity,
         coalesce((SELECT bool_or(cp.read_enabled AND cp.write_enabled AND cp.backfill_complete_at IS NOT NULL)
                     FROM sessions.ingest_claim_sessions_policy AS cp WHERE cp.singleton), false) AS v2
), cand AS MATERIALIZED (
  SELECT s.stage_token, s.claim_token, s.stage_key, s.stage_sha256, s.org_id, s.workspace_id, s.user_id, s.origin_id,
         s.batch_id, s.digest, s.group_ordinals, s.reset_epoch, s.parent_stage_token,
         a.records, a.epochs, a.reset_epoch AS a_reset, a.source_control_version AS adm_version,
         a.source_identity_sha256 AS a_identity, b.committed_at,
         (ROW(s.org_id, s.workspace_id, s.user_id, s.origin_id, s.batch_id, s.digest)
            = ROW(o.org_id, o.workspace_id, o.user_id, o.origin_id, o.batch_id, o.digest)
          AND ROW(a.org_id, a.workspace_id, a.user_id, a.origin_id, a.batch_id, a.digest, a.reset_epoch)
            IS NOT DISTINCT FROM ROW(s.org_id, s.workspace_id, s.user_id, s.origin_id, s.batch_id, s.digest, s.reset_epoch)
          AND b.user_id = s.user_id AND b.publication_state = 'buffered' AND b.committed_at IS NOT NULL
          AND jsonb_typeof(a.records) = 'array' AND jsonb_typeof(a.epochs) = 'array'
          AND jsonb_typeof(s.group_ordinals) = 'array' AND a.reset_epoch IS NOT NULL) AS shape_ok
${CANDIDATE_FROM}
     AND ($1::text[] IS NULL OR o.org_id = ANY($1::text[]))
     AND s.stage_key = ANY($2::text[])
), users AS MATERIALIZED (
  SELECT DISTINCT c.org_id, c.workspace_id, c.user_id FROM cand AS c
), gate AS MATERIALIZED (
  -- The reader's per-user gate (owner_buffered_read_scope, 20261105043700) and its control head, per user, read-only.
  -- The head is the mirrored current head (ingest_source_control_heads), never max(receipts): it must be at the
  -- policy's control epoch and not pending, and owner_buffered_parity_expected (reused as is) must prove the user's
  -- receipts are exactly 1..version at that epoch with the head's tip digest and kind, and none on another epoch. An
  -- absent head is version 0 only when proven absent (all four conditions below; or, Path B, for an org in $3 only,
  -- the three that are not the authority plus a parity row at most $4 seconds old).
  -- Then the owner's G2 parity row must match that head and the digests recomputed now. The first failing check names
  -- the reason; a NULL reason is an open gate.
  SELECT u.org_id, u.workspace_id, u.user_id, coalesce(h.version, 0) AS head_version,
         CASE
           WHEN pol.authority_fenced THEN 'privacy_fenced'
           WHEN NOT pol.pol_valid OR pol.pol_epoch IS NULL OR pol.pol_baseline IS NULL THEN 'policy_invalid'
           -- An absent head is version 0 only when ALL hold: the privacy authority is active, on the policy's control
           -- epoch; the user has no receipt on ANY epoch; and the current G2 parity row proves no_head.
           -- Path B ($3): or, for a listed org, the last two without the authority (the SQL reader's no-head branch)...
           WHEN h.org_id IS NULL AND NOT pf.authority_proof AND NOT pf.nhp_proof THEN 'head_unproven'
           -- ... and that parity row at most $4 seconds old now (this run's database clock, never an earlier run's).
           WHEN h.org_id IS NULL AND NOT pf.authority_proof AND NOT pf.nhp_fresh THEN 'head_unproven_parity_stale'
           WHEN h.pending IS NOT FALSE AND h.org_id IS NOT NULL THEN 'head_pending'
           WHEN h.org_id IS NOT NULL AND h.epoch IS DISTINCT FROM pol.pol_epoch THEN 'head_foreign_epoch'
           WHEN NOT coalesce(x.receipts_ok, false) THEN 'receipts_mismatch'
           WHEN par.org_id IS NULL THEN 'parity_missing'
           WHEN NOT coalesce(x.target_generation IS NOT NULL
             AND par.cutover_epoch = pol.pol_epoch AND par.privacy_baseline_sha256 = pol.pol_baseline
             AND par.no_head = (h.org_id IS NULL)
             AND par.head_epoch IS NOT DISTINCT FROM h.epoch AND par.head_version IS NOT DISTINCT FROM h.version
             AND par.head_digest IS NOT DISTINCT FROM h.digest AND par.head_kind IS NOT DISTINCT FROM h.kind
             AND par.target_generation = x.target_generation
             AND par.deletion_set_digest = x.deletion_set_digest AND par.reset_set_digest = x.reset_set_digest
             AND par.target_lineage_digest = x.target_lineage_digest, false) THEN 'parity_mismatch'
           ELSE NULL
         END AS gate_reason,
         -- Which proof opened an absent head (read only when the gate is open): Path B when the authority's did not.
         CASE WHEN h.org_id IS NULL AND NOT pf.authority_proof THEN 'no_head_parity' END AS head_proof
    FROM users AS u CROSS JOIN pol
    LEFT JOIN sessions.ingest_source_control_heads AS h
      ON h.org_id = u.org_id AND h.workspace_id = u.workspace_id AND h.user_id = u.user_id
    LEFT JOIN sessions.owner_buffered_parity AS par
      ON par.org_id = u.org_id AND par.workspace_id = u.workspace_id AND par.user_id = u.user_id
    LEFT JOIN LATERAL sessions.owner_buffered_parity_expected(u.org_id, u.workspace_id, u.user_id, pol.pol_epoch,
                                                              h.version, h.digest, h.kind) AS x ON true
    CROSS JOIN LATERAL (
      SELECT NOT EXISTS (SELECT 1 FROM sessions.ingest_control_receipts AS r
                          WHERE r.org_id = u.org_id AND r.workspace_id = u.workspace_id AND r.user_id = u.user_id) AS none
    ) AS rc
    CROSS JOIN LATERAL (
      SELECT coalesce(pol.authority_active AND pol.authority_epoch = pol.pol_epoch
               AND rc.none AND par.org_id IS NOT NULL AND par.no_head, false) AS authority_proof,
             -- $3 NULL (the default): never.
             coalesce(u.org_id = ANY($3::text[]) AND rc.none AND par.org_id IS NOT NULL AND par.no_head, false) AS nhp_proof,
             coalesce(par.written_at <= clock_timestamp()
               AND par.written_at >= clock_timestamp() - make_interval(secs => $4::double precision), false) AS nhp_fresh
    ) AS pf
), stg AS MATERIALIZED (
  SELECT c.*, pol.lazy, pol.pol_identity, pol.pol_epoch, pol.clock_epoch, pol.clock_identity, pol.v2,
         (SELECT count(*) FROM sessions.upload_resets AS ur
           WHERE ur.org_id = c.org_id AND ur.workspace_id = c.workspace_id AND ur.user_id = c.user_id) AS resets,
         g.head_version, g.gate_reason, g.head_proof
    FROM cand AS c CROSS JOIN pol
    JOIN gate AS g ON g.org_id = c.org_id AND g.workspace_id = c.workspace_id AND g.user_id = c.user_id
), stage_ok AS (
  SELECT st.stage_token,
         coalesce(st.gate_reason IS NULL AND st.shape_ok AND st.resets = st.reset_epoch
           AND NOT EXISTS (SELECT 1 FROM sessions.upload_resets AS ur
                            WHERE ur.org_id = st.org_id AND ur.workspace_id = st.workspace_id AND ur.user_id = st.user_id
                              AND (ur.reset_at IS NULL OR ur.reset_at >= st.committed_at))
           AND st.adm_version IS NOT NULL AND st.a_identity IS NOT NULL
           AND st.pol_identity IS NOT NULL AND st.pol_epoch IS NOT NULL
           AND st.a_identity = st.pol_identity AND st.adm_version = st.head_version
           AND NOT EXISTS (
             WITH RECURSIVE anc(claim_token, parent_stage_token, depth) AS (
               SELECT p.claim_token, p.parent_stage_token, 1
                 FROM sessions.ingest_stage_intents AS p WHERE p.stage_token = st.parent_stage_token
               UNION ALL
               SELECT p.claim_token, p.parent_stage_token, an.depth + 1
                 FROM anc AS an JOIN sessions.ingest_stage_intents AS p ON p.stage_token = an.parent_stage_token
                WHERE an.depth < 64)
             SELECT 1 FROM anc
              WHERE anc.claim_token IS DISTINCT FROM st.claim_token
                 OR (anc.depth >= 64 AND anc.parent_stage_token IS NOT NULL)), false) AS ok
    FROM stg AS st
), grp AS (
  SELECT st.stage_token, (g.idx - 1)::integer AS group_index, (e.value::text)::integer AS ord
    FROM stg AS st
   CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(st.group_ordinals) = 'array' THEN st.group_ordinals ELSE '[]'::jsonb END) WITH ORDINALITY AS g(value, idx)
   CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(g.value) = 'array' THEN g.value ELSE '[null]'::jsonb END) AS e(value)
   WHERE jsonb_typeof(e.value) = 'number' AND e.value::text ~ '^(0|[1-9][0-9]{0,2})$'
), bad_stage AS MATERIALIZED (
  SELECT st.stage_token
    FROM stg AS st
   WHERE jsonb_typeof(st.group_ordinals) IS DISTINCT FROM 'array'
      OR EXISTS (SELECT 1 FROM jsonb_array_elements(st.group_ordinals) AS g(value)
                  WHERE jsonb_typeof(g.value) IS DISTINCT FROM 'array' OR jsonb_array_length(g.value) = 0
                     OR EXISTS (SELECT 1 FROM jsonb_array_elements(g.value) AS e(value)
                                 WHERE jsonb_typeof(e.value) IS DISTINCT FROM 'number'
                                    OR e.value::text !~ '^(0|[1-9][0-9]{0,2})$'))
      OR st.stage_token IN (SELECT g2.stage_token FROM grp AS g2 GROUP BY g2.stage_token, g2.ord HAVING count(*) > 1)
), rec AS (
  SELECT st.stage_token, r.ord, r.source, r.session_id, r.record_id, r.revision, r.digest
    FROM stg AS st
   CROSS JOIN LATERAL jsonb_to_recordset(CASE WHEN jsonb_typeof(st.records) = 'array' THEN st.records ELSE '[]'::jsonb END)
         AS r(ord integer, source text, session_id text, record_id text, revision bigint, digest text)
), recn AS (
  SELECT w.stage_token, w.ord, w.source, w.session_id, w.record_id, w.revision, w.digest
    FROM (SELECT rc.*, count(*) OVER (PARTITION BY rc.stage_token, rc.ord) AS n FROM rec AS rc) AS w
   WHERE w.ord IS NOT NULL AND w.n = 1
), ev AS (
  SELECT st.stage_token, x.source, x.session_id, min(x.epoch) AS epoch, max(x.epoch) AS epoch_max,
         min(x.reset_epoch) AS reset_epoch, max(x.reset_epoch) AS reset_max, count(*) AS n
    FROM stg AS st
   CROSS JOIN LATERAL jsonb_to_recordset(CASE WHEN jsonb_typeof(st.epochs) = 'array' THEN st.epochs ELSE '[]'::jsonb END)
         AS x(source text, session_id text, epoch bigint, reset_epoch bigint)
   GROUP BY st.stage_token, x.source, x.session_id
), judged AS MATERIALIZED (
  -- MATERIALIZED: \`kept\` reads \`live\` three times (its array_agg FILTER and two count FILTERs). Inlined, PostgreSQL
  -- copies the whole expression, every subplan in it, into each use: on production each record's probes ran three
  -- times (about 1.4 ms a record, the export's whole cost). Computed once per record here; the rows are the same.
  SELECT gr.stage_token, gr.group_index, gr.ord, rc.source, rc.session_id,
         coalesce(rc.session_id IS NOT NULL AND ev.n IS NOT NULL
          AND ev.epoch = ev.epoch_max AND ev.reset_epoch = ev.reset_max
          AND coalesce(fv.epoch, 0) = ev.epoch AND st.resets = ev.reset_epoch
          AND NOT EXISTS (SELECT 1 FROM sessions.upload_deletions AS d
                           WHERE d.org_id = st.org_id AND d.workspace_id = st.workspace_id AND d.user_id = st.user_id
                             AND d.origin_id = st.origin_id AND d.source = rc.source AND d.session_id = rc.session_id)
          AND rc.source IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM sessions.ingest_frozen_source_deletions AS fd
                           WHERE fd.org_id = st.org_id AND fd.workspace_id = st.workspace_id AND fd.user_id = st.user_id
                             AND fd.source = rc.source AND fd.session_id = rc.session_id)
          AND NOT EXISTS (SELECT 1 FROM sessions.upload_deletions AS d2
                           WHERE d2.org_id = st.org_id AND d2.workspace_id = st.workspace_id AND d2.user_id = st.user_id
                             AND d2.source = rc.source AND d2.session_id = rc.session_id)
          -- The reader's side-row identity, when its claim-sessions reader gate is on. The row is found by its primary
          -- key (claim_token, source, session_id); its org, workspace and user are then compared as one row with IS NOT
          -- DISTINCT FROM, which no index can serve. Written with \`=\`, the planner used the session index (org,
          -- workspace, user, source, session_id), read every claim of the session (about 244 on production) and
          -- filtered by claim_token afterwards. All six columns are NOT NULL (ingest_claim_sessions, ingest_stage_intents),
          -- so the result is the same as \`=\`.
          AND (NOT st.v2 OR EXISTS (SELECT 1 FROM sessions.ingest_claim_sessions AS cs
                                     WHERE cs.claim_token = st.claim_token AND cs.source = rc.source AND cs.session_id = rc.session_id
                                       AND ROW(cs.org_id, cs.workspace_id, cs.user_id)
                                           IS NOT DISTINCT FROM ROW(st.org_id, st.workspace_id, st.user_id)))
          AND (NOT st.lazy OR EXISTS (
            SELECT 1 FROM sessions.ingest_lazy_ack_decisions AS ad
              JOIN sessions.ingest_lazy_native_slots AS ns ON ns.key_sha256 = ad.native_key_sha256
             WHERE ad.claim_token = st.claim_token AND ad.ord = gr.ord AND ad.body_accepted
               AND ad.source_control_version = st.adm_version
               AND rc.record_id IS NOT NULL AND rc.source IS NOT NULL AND rc.revision > 0
               AND rc.digest ~ '^[0-9a-f]{64}$' AND ev.n = 1 AND ev.epoch >= 0 AND ev.reset_epoch = st.a_reset
               AND ad.candidate_key_sha256 = encode(sha256(convert_to(jsonb_build_array('buffer-first-ack-seat-v1',
                     st.clock_epoch, st.clock_identity, st.org_id, st.workspace_id, st.user_id, st.origin_id, rc.record_id,
                     rc.revision::text, st.a_reset::text, rc.source, rc.session_id, ev.epoch::text)::text, 'UTF8')), 'hex')
               AND ad.candidate_digest = rc.digest AND ad.reset_epoch = st.a_reset AND ad.fence_epoch = ev.epoch
               AND ns.org_id = st.org_id AND ns.workspace_id = st.workspace_id AND ns.origin_id = st.origin_id
               AND ns.record_id = rc.record_id AND ns.current_owner = st.user_id
               AND ns.current_seat_key = ad.seat_key_sha256 AND ns.current_digest = ad.candidate_digest
               AND ns.current_revision = rc.revision
               AND ns.current_source IS NOT DISTINCT FROM rc.source
               AND ns.current_session IS NOT DISTINCT FROM rc.session_id)), false) AS live
    FROM grp AS gr
    JOIN stg AS st ON st.stage_token = gr.stage_token
    LEFT JOIN recn AS rc ON rc.stage_token = gr.stage_token AND rc.ord = gr.ord
    LEFT JOIN ev ON ev.stage_token = gr.stage_token AND ev.source = rc.source AND ev.session_id = rc.session_id
    LEFT JOIN sessions.ingest_fence_versions AS fv
      ON fv.org_id = st.org_id AND fv.workspace_id = st.workspace_id AND fv.user_id = st.user_id AND fv.origin_id = st.origin_id
     AND fv.source = rc.source AND fv.session_id = rc.session_id
   WHERE NOT EXISTS (SELECT 1 FROM bad_stage AS bs WHERE bs.stage_token = gr.stage_token)
), kept AS MATERIALIZED (
  SELECT j.stage_token, j.group_index, min(j.source) AS source, min(j.session_id) AS session_id,
         array_agg(j.ord ORDER BY j.ord) FILTER (WHERE j.live) AS ords
    FROM judged AS j JOIN stg AS st ON st.stage_token = j.stage_token
   GROUP BY j.stage_token, j.group_index, st.lazy
  HAVING count(j.session_id) = count(*) AND count(j.source) = count(*)
     AND count(DISTINCT j.source) = 1 AND count(DISTINCT j.session_id) = 1
     AND count(*) FILTER (WHERE j.live) > 0
     AND (st.lazy OR count(*) FILTER (WHERE j.live) = count(*))
), kept_json AS MATERIALIZED (
  -- Each stage's kept groups, aggregated once for the page (a per-stage correlated subquery here re-evaluated
  -- judged -> grp -> stg for every stage: quadratic in the page, ~72 ms a stage on production).
  SELECT k.stage_token,
         jsonb_agg(jsonb_build_object('group', k.group_index, 'ords', to_jsonb(k.ords), 'source', k.source, 'session', k.session_id)) AS kept
    FROM kept AS k GROUP BY k.stage_token
)
SELECT st.stage_key, st.stage_sha256, st.claim_token::text AS claim_token, st.org_id, st.workspace_id, st.user_id,
       st.origin_id, st.digest, st.group_ordinals, st.v2, st.gate_reason, st.head_proof,
       (so.ok AND NOT EXISTS (SELECT 1 FROM bad_stage AS bs WHERE bs.stage_token = st.stage_token)) AS stage_ok,
       coalesce(kj.kept, '[]'::jsonb) AS kept
  FROM stg AS st JOIN stage_ok AS so ON so.stage_token = st.stage_token
  LEFT JOIN kept_json AS kj ON kj.stage_token = st.stage_token
 ORDER BY st.stage_key`;

/** The per-record probe of VERDICT_PAGE that VERDICT_PAGE_SLOT_SET replaces (matched exactly: see slotSetVerdict). */
const SLOT_PROBE = `          AND (NOT st.lazy OR EXISTS (
            SELECT 1 FROM sessions.ingest_lazy_ack_decisions AS ad
              JOIN sessions.ingest_lazy_native_slots AS ns ON ns.key_sha256 = ad.native_key_sha256
             WHERE ad.claim_token = st.claim_token AND ad.ord = gr.ord AND ad.body_accepted
`;
const SLOT_PROBE_END = `               AND ns.current_session IS NOT DISTINCT FROM rc.session_id)), false) AS live
`;
const SLOT_JOIN = `          AND (NOT st.lazy OR coalesce(ad.claim_token IS NOT NULL AND ns.key_sha256 IS NOT NULL AND ad.body_accepted
`;
const SLOT_JOIN_END = `               AND ns.current_session IS NOT DISTINCT FROM rc.session_id, false)), false) AS live
`;
const JUDGED_HEAD = `), judged AS MATERIALIZED (
`;
const JUDGED_FV_JOIN = `    LEFT JOIN sessions.ingest_fence_versions AS fv
`;
const VERDICT_SELECT_TAIL = `       coalesce(kj.kept, '[]'::jsonb) AS kept
`;

/**
 * VERDICT_PAGE with the lazy ACK decisions and native slots of the page read as SETS instead of once per record.
 *
 * Why: under the lazy policy VERDICT_PAGE probes, for every record of every stage (about 13,000 a page on
 * production), its ACK decision and that decision's native slot, one index lookup after another. Each slot is a
 * random page of a table far larger than memory, so a cold page spent about 10 of its 12 s waiting for those reads
 * one at a time. Read as \`key_sha256 = ANY($5)\` the slots can come through a bitmap heap scan, whose heap reads
 * PostgreSQL issues ahead of itself (effective_io_concurrency). The keys must be a bound array: the planner sizes
 * an array it cannot see as ten elements and would keep the one-at-a-time index scan.
 *
 * The same verdict, row for row (the equivalence the tests check against VERDICT_PAGE on mixed pages):
 * - VERDICT_PAGE's test is \`EXISTS (SELECT 1 FROM ack_decisions ad JOIN native_slots ns ON ns.key_sha256 =
 *   ad.native_key_sha256 WHERE ad.claim_token = st.claim_token AND ad.ord = gr.ord AND P)\`, P a conjunction over
 *   ad, ns and the record. (claim_token, ord) is the decisions' primary key and key_sha256 the slots', so that join
 *   has AT MOST ONE row per record: the EXISTS is true exactly when that one decision exists, its one slot exists,
 *   and P is true (not false, not null) on them.
 * - Here \`acks\` holds every decision of the page's claims and \`slots\` every slot named by $5; \`judged\` LEFT JOINs
 *   each record to its decision on the primary key and that decision to its slot on the primary key, so no record
 *   row is multiplied or dropped, and tests \`coalesce(ad row present AND ns row present AND P, false)\`: the same
 *   three conditions. P is VERDICT_PAGE's text, unchanged (the replacement below touches only the lines around it).
 * - $5 must name the slot of every body-accepted decision of the page (SLOT_KEYS_PAGE, read in the SAME repeatable
 *   read transaction, so over the same snapshot). A decision that is not body-accepted fails P whatever its slot,
 *   so its key is not needed. A key missing from $5 would read as "slot absent" and judge a live record not live;
 *   the statement therefore reports \`slot_keys_complete\`, false if any accepted decision's key is not in $5, and
 *   the export refuses the page (export_slot_keys_incomplete) before writing anything.
 * - Not under the lazy policy \`acks\` reads nothing (and VERDICT_PAGE's probe is never needed): \`NOT st.lazy\`
 *   decides alone, in both.
 */
function slotSetVerdict(base: string): string {
  const once = (text: string, find: string, put: string) => {
    if (text.split(find).length !== 2) throw new Error("export_slot_set_text_drift");
    return text.replace(find, () => put);
  };
  let text = once(base, SLOT_PROBE, SLOT_JOIN);
  text = once(text, SLOT_PROBE_END, SLOT_JOIN_END);
  text = once(text, JUDGED_HEAD, `), acks AS MATERIALIZED (
  -- Every ACK decision of the page's claims, by the primary key's leading column (one range per claim).
  SELECT ad.claim_token, ad.ord, ad.native_key_sha256, ad.body_accepted, ad.source_control_version,
         ad.candidate_key_sha256, ad.candidate_digest, ad.reset_epoch, ad.fence_epoch, ad.seat_key_sha256
    FROM (SELECT DISTINCT st.claim_token FROM stg AS st WHERE st.lazy) AS c
    JOIN sessions.ingest_lazy_ack_decisions AS ad ON ad.claim_token = c.claim_token
), slots AS MATERIALIZED (
  -- The page's native slots in one read, by primary key, from the bound array.
  SELECT ns.key_sha256, ns.org_id, ns.workspace_id, ns.origin_id, ns.record_id, ns.current_owner, ns.current_seat_key,
         ns.current_digest, ns.current_revision, ns.current_source, ns.current_session
    FROM sessions.ingest_lazy_native_slots AS ns
   WHERE ns.key_sha256 = ANY($5::text[])
), slot_keys AS MATERIALIZED (
  -- False if any body-accepted decision's slot key was not passed in $5 (the page is then refused, never judged).
  SELECT NOT EXISTS (SELECT 1 FROM acks AS a LEFT JOIN unnest($5::text[]) AS k(key) ON k.key = a.native_key_sha256
                      WHERE a.body_accepted AND k.key IS NULL) AS complete
${JUDGED_HEAD}`);
  text = once(text, JUDGED_FV_JOIN, `    LEFT JOIN acks AS ad ON ad.claim_token = st.claim_token AND ad.ord = gr.ord
    LEFT JOIN slots AS ns ON ns.key_sha256 = ad.native_key_sha256
${JUDGED_FV_JOIN}`);
  return once(text, VERDICT_SELECT_TAIL, `${VERDICT_SELECT_TAIL.slice(0, -1)},
       (SELECT sk.complete FROM slot_keys AS sk) AS slot_keys_complete
`);
}
/** VERDICT_PAGE with the set-based slot read ($5: the page's slot keys from SLOT_KEYS_PAGE). Opt-in: ExportOptions.slotRead. */
export const VERDICT_PAGE_SLOT_SET = slotSetVerdict(VERDICT_PAGE);

/**
 * The slot keys VERDICT_PAGE_SLOT_SET needs for a page: the native slot of every body-accepted ACK decision of the
 * page's candidate stages' claims ($1 org scope, $2 stage keys, as VERDICT_PAGE's \`cand\`). One row, \`keys\`. Empty
 * when the lazy policy is absent (VERDICT_PAGE_SLOT_SET reads no decision then either).
 */
export const SLOT_KEYS_PAGE = `
SELECT coalesce(array_agg(DISTINCT ad.native_key_sha256), '{}'::text[]) AS keys
  FROM sessions.ingest_lazy_ack_decisions AS ad
 WHERE ad.body_accepted
   AND EXISTS (SELECT 1 FROM sessions.ingest_lazy_policy AS lp WHERE lp.singleton)
   AND ad.claim_token IN (
    SELECT s.claim_token${CANDIDATE_FROM}
     AND ($1::text[] IS NULL OR o.org_id = ANY($1::text[]))
     AND s.stage_key = ANY($2::text[]))`;

/**
 * `fn` over `items`, at most `limit` at a time. On the first throw no new item starts, and every item already started
 * settles before that first error is rethrown: nothing of this call is still running when it returns or throws.
 */
async function mapLimit<T>(items: readonly T[], limit: number, fn: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  let failed: { error: unknown } | undefined;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (!failed && next < items.length) {
      try {
        await fn(items[next++]!);
      } catch (error) {
        failed ??= { error };
      }
    }
  }));
  if (failed) throw failed.error;
}

/** The stage key must be exactly the one this row's tenant, batch, claim and bytes produce (staging.ts stagedKey). */
function binds(keyRoot: string, r: Record<string, unknown>): boolean {
  const key = r.stage_key, sha = r.stage_sha256;
  if (typeof key !== "string" || typeof sha !== "string" || !HEX64.test(sha)) return false;
  const p = parseStagedKey(key);
  if (!p || p.keyRoot !== keyRoot || p.orgId !== r.org_id || typeof r.workspace_id !== "string" || typeof r.origin_id !== "string" ||
      typeof r.user_id !== "string" || typeof r.digest !== "string" || typeof r.claim_token !== "string") return false;
  return p.workspace === layoutComponent(r.workspace_id) && p.machine === liveMachineId(r.workspace_id, r.origin_id, r.user_id) &&
    p.batch32 === sha256Hex(r.digest).slice(0, 32) && p.claim32 === sha256Hex(r.claim_token).slice(0, 32) && p.content16 === sha.slice(0, 16);
}

/** SQL's kept ordinals -> per object group (staging.ts: group g, line j = original ordinal group_ordinals[g][j]) the kept line indexes. */
export function keptLines(groupOrdinals: unknown, kept: { group: number; ords: number[] }[]): number[][] | null {
  if (!Array.isArray(groupOrdinals)) return null;
  const byGroup = new Map(kept.map((k) => [k.group, new Set(k.ords)]));
  const out: number[][] = [];
  for (let g = 0; g < groupOrdinals.length; g++) {
    const ords = groupOrdinals[g];
    if (!Array.isArray(ords)) return null;
    const keep = byGroup.get(g);
    out.push(keep ? ords.flatMap((o, j) => (keep.has(o as number) ? [j] : [])) : []);
  }
  return out;
}

export async function exportAcceptedStages(opts: ExportOptions): Promise<ExportSummary> {
  const pageSize = opts.pageSize ?? 500;
  const concurrency = opts.concurrency ?? 8;
  const statementTimeoutMs = opts.statementTimeoutMs ?? 30_000;
  if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > EXPORT_MAX_PAGE) throw new Error("export_page_size_invalid");
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > MAX_EXPORT_CONCURRENCY) throw new Error("export_concurrency_invalid");
  if (!Number.isInteger(statementTimeoutMs) || statementTimeoutMs < 1_000 || statementTimeoutMs > 600_000) throw new Error("export_statement_timeout_invalid");
  if (!/^[a-z0-9][a-z0-9-]{0,62}$/.test(opts.keyRoot)) throw new Error("export_key_root_invalid");
  if (opts.orgs) for (const org of opts.orgs) if (!ORG.test(org)) throw new Error("export_org_invalid");
  const orgScope = opts.orgs && opts.orgs.length ? [...new Set(opts.orgs)] : null;
  // Path B: off unless given; when given, a non-empty list of orgs inside this run's scope and a bounded age.
  const nhp = opts.noHeadParity;
  if (nhp !== undefined) {
    if (!Array.isArray(nhp.orgs) || nhp.orgs.length === 0 || !nhp.orgs.every((o) => ORG.test(o))) throw new Error("export_no_head_parity_orgs_invalid");
    if (!orgScope || !nhp.orgs.every((o) => orgScope.includes(o))) throw new Error("export_no_head_parity_outside_scope");
    if (!Number.isInteger(nhp.maxAgeSeconds) || nhp.maxAgeSeconds < 1 || nhp.maxAgeSeconds > NO_HEAD_PARITY_MAX_AGE_SECONDS)
      throw new Error("export_no_head_parity_max_age_invalid");
  }
  const nhpOrgs = nhp ? [...new Set(nhp.orgs)].sort() : null;
  const nhpAge = nhp ? nhp.maxAgeSeconds : null;
  const nowMs = opts.nowMs ?? Date.now;
  // The dry run's defence in depth: every mutation throws.
  const attempts = opts.transientAttempts ?? EXPORT_TRANSIENT_ATTEMPTS;
  if (!Number.isInteger(attempts) || attempts < 1 || attempts > 10) throw new Error("export_transient_attempts_invalid");
  const baseSleep = opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const requestTimeoutMs = opts.requestTimeoutMs ?? EXPORT_REQUEST_TIMEOUT_MS;
  if (!Number.isInteger(requestTimeoutMs) || requestTimeoutMs < 1 || requestTimeoutMs > 600_000) throw new Error("export_request_timeout_invalid");
  const progressEvery = opts.progressEvery ?? EXPORT_PROGRESS_EVERY;
  if (!Number.isInteger(progressEvery) || progressEvery < 0 || progressEvery > 1_000_000) throw new Error("export_progress_every_invalid");
  const progress = opts.progress ?? ((line: string) => { process.stderr.write(line + "\n"); });
  const phaseLine = opts.phaseLine ?? ((line: string) => { process.stderr.write(line + "\n"); });
  // Phase timing (diagnostics only): a monotonic clock, never opts.nowMs (which tests fix and the lease uses).
  const clock = () => performance.now();
  const runStart = clock();
  const totals = Object.fromEntries(EXPORT_PHASES.map((l) => [l, { ms: 0, calls: 0 }])) as PhaseTotals;
  const addPhase = (label: ExportPhase, ms: number) => { totals[label].ms += ms; totals[label].calls++; };
  /** `work()`, its time added to `label` (one call); its result or error passed through unchanged. */
  const timed = async <T>(label: ExportPhase, work: () => Promise<T>): Promise<T> => {
    const t0 = clock();
    try {
      return await work();
    } finally {
      addPhase(label, clock() - t0);
    }
  };
  // Per verdict page: (keys, distinct users, VERDICT_PAGE ms), buffered until the next progress line.
  let verdictRecords: VerdictPageRecord[] = [];
  let verdictFrom = 1;
  const verdictSums = { keys: 0, users: 0, ms: 0 };
  const runUsers = new Set<string>();
  let ended = false;
  const emitPhases = (at: "page" | "end") => {
    if (at === "end") {
      if (ended) return;
      ended = true;
      try { opts.phaseProbe?.({ pendingPages: verdictRecords.length, distinctUsers: runUsers.size }); } catch { /* tests only */ }
    }
    if (progressEvery === 0) return;
    try {
      if (at === "page") {
        phaseLine(formatVerdictPagesLine(verdictFrom, verdictRecords, verdictSums, runUsers.size));
        verdictFrom += verdictRecords.length;
        verdictRecords = [];
      }
      phaseLine(formatPhaseLine(at, clock() - runStart, totals));
    } catch { /* diagnostics only: never fails the run */ }
  };
  const prefetch = opts.prefetch ?? true;
  const slotRead = opts.slotRead ?? "probe";
  if (slotRead !== "probe" && slotRead !== "set") throw new Error("export_slot_read_invalid");
  const slotSet = slotRead === "set";
  // The page's slot keys travel as one bound array (64 characters a record): bounded, so a mistyped page size cannot
  // turn it into a statement parameter of hundreds of megabytes.
  if (slotSet && pageSize > EXPORT_SLOT_SET_MAX_PAGE) throw new Error("export_slot_read_page_size");
  const ioConcurrency = opts.ioConcurrency;
  if (ioConcurrency !== undefined && (!slotSet || !Number.isInteger(ioConcurrency) || ioConcurrency < 1 || ioConcurrency > 1000)) throw new Error("export_io_concurrency_invalid");
  let ioConcurrencyRefused = false;
  const sleep = (ms: number) => timed("retry_sleep", () => baseSleep(ms));
  // Every read of the run, the lease's included, is bounded in time (timedReads); writes are not.
  const timedStore = timedReads(opts.store, requestTimeoutMs);
  const base: ObjectStore = opts.dryRun
    ? new Proxy(timedStore, {
        get(target, prop) {
          if (prop === "put" || prop === "delete") return async () => { throw new Error("export_dry_run_write_refused"); };
          const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
          return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
        },
      })
    : timedStore;
  // Every read and write of the run retries transients; the lease below uses `base` (a replayed CAS renewal could
  // find its own write and read as lost).
  const store = retryTransient(base, attempts, sleep, opts.random);
  const io = s3LedgerObjects(store, opts.keyRoot);
  const summary: ExportSummary = {
    mode: opts.dryRun ? "dry_run" : "execute", rows: 0, live: 0, not_live: 0, fence_absent: 0,
    written: 0, updated: 0, already: 0, would_write: 0, invalid: 0, failed: 0, failed_codes: {}, gated: {}, fence_late: 0, superseded: 0, would_supersede: 0,
    orgs: { complete: 0, would_complete: 0, already_complete: 0, incomplete: 0 },
    ...(nhpOrgs ? { no_head_parity: { live: 0, proofs: 0, would_proof: 0, proofs_existing: 0 } } : {}),
  };
  const perOrg = new Map<string, { stages: number; bad: boolean }>();
  const { sql } = opts;

  /** One SQL round trip, timed under its statement class. */
  const query = (label: ExportPhase, text: string, params?: unknown[]) => timed(label, () => sql.query(text, params));
  /** One short, verified read-only transaction (finding 8's rule here too): never one long snapshot. */
  async function readOnly<T>(work: () => Promise<T>): Promise<T> {
    await query("sql_begin", "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    try {
      const ro = (await query("sql_show", "SHOW transaction_read_only")).rows[0]?.transaction_read_only;
      if (ro !== "on") throw new Error("export_not_read_only");
      await query("sql_set", `SET LOCAL statement_timeout = ${statementTimeoutMs}`);
      // The set read's bound array is only as good as the plan made for it: always a custom plan then.
      if (orgScope || slotSet) await query("sql_set", "SET LOCAL plan_cache_mode = force_custom_plan");
      if (ioConcurrency !== undefined && !ioConcurrencyRefused) {
        // In a savepoint: a server that does not allow the setting (a managed role, or a platform without read-ahead)
        // must not cost the transaction. Tried once per run; refused, the server's own value stays.
        await query("sql_set", "SAVEPOINT export_io");
        // Only the SET is guarded, and only the server refusing the SETTING is tolerated: insufficient privilege, an
        // invalid or out-of-range value, a parameter it cannot change or does not support. Anything else (a
        // cancellation or statement timeout, a lost connection) propagates and fails the transaction as before. The
        // RELEASE and the ROLLBACK TO are outside the guard: any error of theirs propagates too.
        let refused = false;
        try {
          await query("sql_set", `SET LOCAL effective_io_concurrency = ${ioConcurrency}`);
        } catch (e) {
          const code = (e as { code?: unknown } | null)?.code;
          if (typeof code !== "string" || !EXPORT_IO_CONCURRENCY_REFUSAL_CODES.has(code)) throw e;
          refused = true;
        }
        if (refused) {
          ioConcurrencyRefused = true;
          await query("sql_set", "ROLLBACK TO SAVEPOINT export_io");
          try { progress(EXPORT_IO_CONCURRENCY_REFUSED); } catch { /* diagnostics only: never fails the run */ }
        } else {
          await query("sql_set", "RELEASE SAVEPOINT export_io");
        }
      }
      return await work();
    } finally {
      await query("sql_rollback", "ROLLBACK").catch(() => {});
    }
  }

  // One export at a time (finding 9): the drain's fenced lease, under its own key. Never beside a drain (third
  // review): both modes refuse while the drain's lease is live (drain_peer_locked).
  let lease: DrainLease | undefined;
  try {
    if (opts.dryRun) {
      await timed("lease", () => assertDrainUnlocked(timedStore, opts.keyRoot, nowMs(), exportLockKey(opts.keyRoot)));
      await timed("lease", () => assertPeerUnlocked(timedStore, drainLockKey(opts.keyRoot), nowMs()));
    } else lease = await timed("lease", () => acquireExclusiveLock(base, opts.keyRoot, { holder: `export-${randomUUID()}`, ttlMs: opts.lockTtlMs ?? DRAIN_LOCK_TTL_MS, now: nowMs, key: exportLockKey(opts.keyRoot), peerKey: drainLockKey(opts.keyRoot) }));
  } catch (error) {
    // A refusal at the start (a live lease, either mode) still ends with its terminal phase line; the error wins.
    emitPhases("end");
    throw error;
  }
  const ttl = opts.lockTtlMs ?? DRAIN_LOCK_TTL_MS;
  // A renewal that fails transiently is tried again (bounded) before the next tick: one missed renewal is the safety
  // margin alive() keeps, so a single 503 used to end the run (export_lock_lost). A renewal that lost the lock (its CAS
  // found another version, including its own earlier write after an ambiguous 5xx) stays lost: a hard stop.
  // At the end of the run `stopped` is set first, so a renewal sleeping in backoff never fires after the release (it
  // would extend the lock for a full TTL); the release then waits for any renewal in flight.
  let stopped = false;
  let inFlight: Promise<void> | undefined;
  const renewBounded = async () => {
    for (let n = 0; n < attempts && !stopped; n++) {
      try {
        await timed("lease_renew", () => lease!.renew());
        return;
      } catch (error) {
        if (!isObjectStoreError(error, "transient") || n + 1 >= attempts) return;
        await sleep(exportTransientBackoffMs(n));
      }
    }
  };
  const renew = lease ? setInterval(() => {
    if (inFlight || stopped) return;
    inFlight = renewBounded().finally(() => { inFlight = undefined; });
  }, Math.max(500, Math.floor(ttl / 3))) : undefined;
  const leaseOk = () => opts.dryRun || (lease !== undefined && lease.alive());

  try {
    const orgRows = await readOnly(async () => {
      // Finding 5: with the v2 claim-sessions reader gate off, the reader answers from 047010's fallback, which this
      // export does not transcribe. Refuse before any write rather than claim equivalence.
      if ((await query("sql_gate", CLAIM_SESSIONS_GATE)).rows[0]?.v2 !== true) throw new ExportError("export_claim_sessions_gate_off");
      return (await query("sql_orgs", scopedExportSql(ORGS, orgScope !== null), [orgScope])).rows;
    });
    for (const r of orgRows)
      if (typeof r.org_id === "string") perOrg.set(r.org_id, { stages: 0, bad: !ORG.test(r.org_id) });
    // Lander P2-1 (#585): an execute run first REVOKES each org's completion, and writes it again only if this run ends
    // clean for the org. A rerun that fails for some stages, or dies part way, leaves the org refused by the drain
    // (stage_export_missing) instead of opening it on an earlier run's verdicts for the stages this run could not
    // refresh. Overwritten in place under the export lease (which excludes the drain and every other export).
    // P3-2: an org with a completion but no stage intent left in SQL (in --org, or, unscoped, any completion object) joins
    // the run too, so its stale sidecars are superseded and its completion is revoked and renewed like every other org's.
    const fail = (code: string) => {
      summary.failed++;
      summary.failed_codes[code] = (summary.failed_codes[code] ?? 0) + 1;
    };
    // A completion object that could not be read (anything but a definite not_found, retries spent) is never taken as
    // absent: the org joins the run as failed (`completion_<code>`, once per org), so it is revoked like any other and
    // ends incomplete, never renewed and never left as it was.
    const completionUnreadable = new Set<string>();
    const completionStateOf = async (org: string): Promise<"complete" | "revoked" | "none" | "unreadable"> => {
      try {
        return await completionState(org);
      } catch (error) {
        if (!completionUnreadable.has(org)) {
          completionUnreadable.add(org);
          fail(`completion_${failureCode(error)}`);
        }
        return "unreadable";
      }
    };
    for (const org of orgScope ?? (await completionOrgs())) {
      if (!ORG.test(org) || perOrg.has(org)) continue;
      const state = await completionStateOf(org);
      if (state !== "none") perOrg.set(org, { stages: 0, bad: state === "unreadable" });
    }
    const hadCompletion = new Set<string>();
    if (!opts.dryRun) {
      for (const org of [...perOrg.keys()].filter((o) => ORG.test(o)).sort()) {
        // P3-3: a revocation left by an aborted run still means an earlier export completed the org.
        const state = await completionStateOf(org);
        if (state === "unreadable") perOrg.get(org)!.bad = true;
        else if (state !== "none") hadCompletion.add(org);
        await putCompletion(org, { v: 1, kind: "buffered-accepted-revoked", revokedAtMs: nowMs() });
      }
    }
    const userKey = (r: Record<string, unknown>) => JSON.stringify([r.org_id, r.workspace_id, r.user_id]);
    interface PageFences {
      /** The users whose fences were read before the verdict snapshot. */
      preRead: Set<string>;
      /** The user's S3 fence, once per page per user (the backfill wrote it; absent means not backfilled). */
      fenceOf: (org: string, ws: string, user: string) => Promise<FenceDoc | null | "invalid">;
      /** Why a user's fence read as "invalid" (its failure code), for failed_codes. */
      fenceCauseOf: (org: string, ws: string, user: string) => string;
    }
    /**
     * Finding 6: the page's users and their S3 fences FIRST, then (in the loop below) SQL's verdict over exactly these
     * keys. A control landing after the fence read moves the fence past what the sidecar records, so the drain refuses
     * (fence_moved_since_export); read the other way round, the sidecar could carry the post-control fence beside a
     * pre-control verdict. S3 reads only: nothing here writes, and nothing here reads SQL.
     */
    const readPageFences = async (page: Record<string, unknown>[]): Promise<PageFences> => {
      const fences = new Map<string, Promise<FenceDoc | null | "invalid">>();
      const fenceCauses = new Map<string, string>();
      const fenceOf = (org: string, ws: string, user: string) => {
        const k = JSON.stringify([org, ws, user]);
        if (!fences.has(k)) fences.set(k, (async () => {
          try {
            const read = await timed("fence_get", () => io.readFence(io.keysFor({ orgId: org, workspaceId: ws, userId: user }).fence));
            return read.state === "present" ? read.fence : null;
          } catch (error) {
            fenceCauses.set(k, failureCode(error));
            return "invalid" as const;
          }
        })());
        return fences.get(k)!;
      };
      const fenceCauseOf = (org: string, ws: string, user: string) => fenceCauses.get(JSON.stringify([org, ws, user])) ?? "internal";
      const preRead = new Set<string>();
      await mapLimit([...new Map(page.map((r) => [userKey(r), r])).values()], concurrency, async (r) => {
        if (typeof r.org_id !== "string" || typeof r.workspace_id !== "string" || typeof r.user_id !== "string") return;
        preRead.add(userKey(r));
        await fenceOf(r.org_id, r.workspace_id, r.user_id);
      });
      return { preRead, fenceOf, fenceCauseOf };
    };
    /** A page's verdict rows: their sidecars (and Path B proofs) read, compared, written. */
    const processPage = (pf: PageFences, rows: Record<string, unknown>[]) => mapLimit(rows, concurrency, async (r) => {
        summary.rows++;
        const org = typeof r.org_id === "string" ? r.org_id : "";
        const tally = perOrg.get(org) ?? { stages: 0, bad: true };
        perOrg.set(org, tally);
        tally.stages++;
        if (!binds(opts.keyRoot, r)) {
          summary.invalid++;
          tally.bad = true;
          return;
        }
        if (!pf.preRead.has(userKey(r))) {
          summary.fence_late++;
          tally.bad = true;
          return;
        }
        const keptRows = (Array.isArray(r.kept) ? r.kept : []) as { group: number; ords: number[]; source: string; session: string }[];
        const lines = keptLines(r.group_ordinals, keptRows);
        // Finding 3: a closed per-user gate is not live (r.stage_ok is false then too), counted by reason.
        const gate = typeof r.gate_reason === "string" ? r.gate_reason : null;
        if (gate !== null) {
          const reason = (GATE_REASONS as readonly string[]).includes(gate) ? (gate as GateReason) : "parity_mismatch";
          summary.gated[reason] = (summary.gated[reason] ?? 0) + 1;
        }
        const live = gate === null && r.stage_ok === true && lines !== null && lines.some((l) => l.length > 0);
        let fenceView: AcceptedMarker["fence"] = null;
        if (live) {
          const fence = await pf.fenceOf(org, r.workspace_id as string, r.user_id as string);
          if (fence === "invalid") {
            fail(`fence_${pf.fenceCauseOf(org, r.workspace_id as string, r.user_id as string)}`);
            tally.bad = true;
            return;
          }
          if (fence === null) {
            // Not backfilled yet: SQL's verdict is kept, with no fence view; the drain refuses the user until a fresh
            // export after the backfill records one (fence_absent, then fence_moved_since_export).
            summary.fence_absent++;
          } else {
            const epochs: Record<string, number> = {};
            for (const k of keptRows) {
              const sk = sessionKeyHash(k.source, k.session);
              epochs[sk] = fenceEpoch(fence, r.origin_id as string, sk);
            }
            fenceView = { instance: fence.instance, resets: fence.resets, resetsCompleted: fence.resetsCompleted, epochs };
          }
        }
        if (live) summary.live++;
        else summary.not_live++;
        // Path B: live with an absent head the authority did not prove. Only for a listed org (SQL already requires it;
        // checked again here), and only when Path B is on (otherwise SQL cannot open such a gate at all).
        const byParity = live && r.head_proof === "no_head_parity";
        if (byParity && (nhpOrgs === null || !nhpOrgs.includes(org))) {
          fail("no_head_parity_unlisted");
          tally.bad = true;
          return;
        }
        const marker: AcceptedMarker = {
          v: 2, kind: "buffered-accepted", stage_sha256: r.stage_sha256 as string, live,
          kept: live ? lines! : [], fence: fenceView,
        };
        const key = (r.stage_key as string) + ACCEPTED_SUFFIX;
        try {
          if (byParity) {
            // The proof record first, so every sidecar this path made live has one. Create-only: a rerun never rewrites
            // it. One already there must name this stage's bytes (proofs_existing); one that does not parse or names
            // other bytes fails the stage (the catch below). A dry run only reads (its store refuses every write).
            const proofKey = objectKey(acceptedProofKey(opts.keyRoot, org, r.stage_key as string));
            const existingProof = async (): Promise<"absent" | "match"> => {
              let text: string;
              try {
                text = decoder.decode(await readAll((await timed("proof_get", () => store.getObject(proofKey))).body));
              } catch (error) {
                if (isObjectStoreError(error, "not_found")) return "absent";
                throw error;
              }
              if (parseAcceptedProof(text)?.stage_sha256 !== r.stage_sha256) throw new Error("export_proof_mismatch");
              return "match";
            };
            if (opts.dryRun) {
              if ((await existingProof()) === "match") summary.no_head_parity!.proofs_existing++;
              else summary.no_head_parity!.would_proof++;
            } else {
              if (!leaseOk()) throw new Error("export_lock_lost");
              const proof: AcceptedProof = { v: 1, kind: "buffered-accepted-proof", proof: "no_head_parity", stage_sha256: r.stage_sha256 as string, max_age_seconds: nhpAge! };
              try {
                // An identical record already there is not an error (created false): it is an existing proof.
                const put = await timed("proof_put", () => store.put(proofKey, encoder.encode(JSON.stringify(proof)), { ifNoneMatch: true, contentType: "application/json" }));
                if (put.created) summary.no_head_parity!.proofs++;
                else summary.no_head_parity!.proofs_existing++;
              } catch (error) {
                if (!isObjectStoreError(error, "already_exists") && !isObjectStoreError(error, "precondition_failed")) throw error;
                if ((await existingProof()) !== "match") throw new Error("export_proof_mismatch");
                summary.no_head_parity!.proofs_existing++;
              }
            }
            summary.no_head_parity!.live++;
          }
          const existing = await timed("sidecar_get", () => readMarker(store, key));
          const same = existing !== null && existing !== "invalid" && JSON.stringify(existing.doc) === JSON.stringify(marker);
          if (same) { summary.already++; return; }
          if (opts.dryRun) { summary.would_write++; return; }
          if (!leaseOk()) throw new Error("export_lock_lost");
          // A verdict that changed since an earlier export replaces it (CAS): the drain acts on the latest.
          try {
            await timed("sidecar_put", () => store.put(objectKey(key), encoder.encode(JSON.stringify(marker)),
              existing && existing !== "invalid" ? { ifMatch: existing.version, contentType: "application/json" } : existing === "invalid" ? { contentType: "application/json" } : { ifNoneMatch: true, contentType: "application/json" }));
          } catch (error) {
            // A retried create/CAS whose first attempt landed (a transient after the write): the sidecar is then exactly
            // this verdict. Anything else is the conflict it was.
            if (!isObjectStoreError(error, "already_exists") && !isObjectStoreError(error, "precondition_failed")) throw error;
            const now = await timed("sidecar_readback", () => readMarker(store, key));
            if (now === null || now === "invalid" || JSON.stringify(now.doc) !== JSON.stringify(marker)) throw error;
          }
          if (existing) summary.updated++;
          else summary.written++;
        } catch (error) {
          fail(failureCode(error));
          tally.bad = true;
        }
    });
    addPhase("wall_start", clock() - runStart);
    const candidates = (await timed("wall_candidates", () => readOnly(() => query("sql_candidates", scopedExportSql(CANDIDATE_KEYS, orgScope !== null), [orgScope])))).rows;
    const totalPages = Math.ceil(candidates.length / pageSize);
    const pageKeys = (p: number) => candidates.slice(p * pageSize, (p + 1) * pageSize);
    const startedMs = nowMs();
    // (D) One page ahead, S3 fence reads only: page p+1's fences are read while page p's sidecars are. Its SQL verdict
    // is NOT read ahead: it is read at page p+1's turn, after page p's writes, exactly where the page-after-page run
    // reads it, so a verdict (and the v2 gate check on it) is always as of the page boundary. A fence read earlier
    // only widens the fence-then-verdict window finding 6 already allows (a control landing in it moves the fence past
    // the sidecar's view: the drain refuses). The run never returns or throws with a fence prefetch in flight.
    let nextFences: Promise<PageFences> | undefined = totalPages > 0 ? readPageFences(pageKeys(0)) : undefined;
    for (let p = 0; p < totalPages; p++) {
      const fences = await timed("wall_fences", () => nextFences!);
      nextFences = undefined;
      const page = pageKeys(p);
      // ONE sample of the VERDICT_PAGE statement (whole ms) feeds both sql_verdict and this page's verdict record.
      let verdictMs = 0;
      const rows = (await timed("wall_verdict", () => readOnly(async () => {
        const t0 = clock();
        try {
          const stageKeys = page.map((r) => String(r.stage_key));
          if (!slotSet) return await sql.query(scopedExportSql(VERDICT_PAGE, orgScope !== null), [orgScope, stageKeys, nhpOrgs, nhpAge]);
          // The page's slot keys, then the verdict over them: two statements of ONE repeatable-read snapshot (both are
          // this page's verdict cost, so both are in its sample).
          const keys = (await sql.query(scopedExportSql(SLOT_KEYS_PAGE, orgScope !== null), [orgScope, stageKeys])).rows[0]?.keys;
          if (!Array.isArray(keys) || !keys.every((k) => typeof k === "string")) throw new ExportError("export_slot_keys_unreadable");
          return await sql.query(scopedExportSql(VERDICT_PAGE_SLOT_SET, orgScope !== null), [orgScope, stageKeys, nhpOrgs, nhpAge, keys]);
        } finally {
          verdictMs = Math.round(clock() - t0);
          addPhase("sql_verdict", verdictMs);
        }
      }))).rows;
      if (progressEvery > 0) {
        // Kept only when it is printed (progressEvery 0: no per-page records, no user set).
        const pageUsers = new Set(page.map(userKey));
        for (const u of pageUsers) runUsers.add(u);
        verdictRecords.push({ keys: page.length, users: pageUsers.size, ms: verdictMs });
        verdictSums.keys += page.length;
        verdictSums.users += pageUsers.size;
        verdictSums.ms += verdictMs;
      }
      // A slot key the verdict needed was not passed: the page was not judged on complete data. Stop before writing it.
      if (slotSet && rows.some((r) => r.slot_keys_complete !== true)) throw new ExportError("export_slot_keys_incomplete");
      // The v2 gate turned off mid-export: stop before writing this page.
      if (rows.some((r) => r.v2 !== true)) throw new ExportError("export_claim_sessions_gate_off");
      if (prefetch && p + 1 < totalPages) {
        nextFences = readPageFences(pageKeys(p + 1));
        nextFences.catch(() => {}); // awaited at its turn, or settled below before a throw
      }
      try {
        await timed("wall_rows", () => processPage(fences, rows));
      } catch (error) {
        await nextFences?.catch(() => {});
        throw error;
      }
      if (!prefetch && p + 1 < totalPages) nextFences = readPageFences(pageKeys(p + 1));
      const done = p + 1;
      if (progressEvery > 0 && (done % progressEvery === 0 || done === totalPages)) {
        // Counts only: never an org, a key or a session.
        const elapsedS = Math.max(0, (nowMs() - startedMs) / 1000);
        const rate = elapsedS > 0 ? summary.rows / elapsedS : 0;
        try {
          progress(`accepted-stage-export progress pages=${done}/${totalPages} rows=${summary.rows} elapsed_s=${Math.round(elapsedS)} rows_per_s=${rate.toFixed(2)}`);
        } catch { /* diagnostics only: never fails the run */ }
        emitPhases("page");
      }
    }
    // Finding 7: an earlier export's LIVE sidecar whose stage is no longer a candidate (its outbox row erased or
    // replaced, its receipt or batch no longer accepted) gets a create-only superseded record, which the drain honours
    // over any sidecar (stage_superseded). Never deleted, never undone. Before the completion objects, so a failure
    // here leaves a first completion unwritten.
    // Every org SQL still names, and every org the operator scoped (one with no stage intent left in SQL included).
    for (const org of [...new Set([...perOrg.keys(), ...(orgScope ?? [])])].sort()) {
      if (!ORG.test(org)) continue;
      try {
        await timed("wall_stale", () => supersedeStale(org));
      } catch (error) {
        summary.failed++;
        const code = `supersede_${failureCode(error)}`;
        summary.failed_codes[code] = (summary.failed_codes[code] ?? 0) + 1;
        const tally = perOrg.get(org);
        if (tally) tally.bad = true;
      }
    }
    // Completion objects (finding 9), after every candidate stage of the org has its verdict: written only for an org
    // this run ended clean for; a bad org stays revoked (above), so the drain refuses it.
    for (const [org, t] of [...perOrg].sort(([a], [b]) => (a < b ? -1 : 1))) {
      if (t.bad || !ORG.test(org)) {
        summary.orgs.incomplete++;
        continue;
      }
      if (opts.dryRun) {
        summary.orgs.would_complete++;
        continue;
      }
      const doc: AcceptedComplete = { v: 1, kind: "buffered-accepted-complete", stages: t.stages, completedAtMs: nowMs() };
      try {
        await timed("wall_complete", () => putCompletion(org, doc));
        // A renewal of an earlier export's completion counts as already_complete.
        if (hadCompletion.has(org)) summary.orgs.already_complete++;
        else summary.orgs.complete++;
      } catch {
        summary.orgs.incomplete++;
      }
    }
  } finally {
    try {
      stopped = true;
      if (renew) clearInterval(renew);
      await inFlight;
      if (lease) await timed("wall_release", () => timed("lease", () => lease!.release()));
    } finally {
      // Once, best-effort, whatever the cleanup threw (the error precedence is unchanged).
      emitPhases("end");
    }
  }
  return summary;

  /**
   * An org's completion object: a valid completion, a revocation (an execute run began and has not renewed it), or
   * none. Only a definite not_found is none; any other read failure (retries spent) throws.
   */
  async function completionState(org: string): Promise<"complete" | "revoked" | "none"> {
    let text: string;
    try {
      text = decoder.decode(await readAll((await timed("completion_get", () => store.getObject(objectKey(acceptedCompleteKey(opts.keyRoot, org))))).body));
    } catch (error) {
      if (isObjectStoreError(error, "not_found")) return "none";
      throw error;
    }
    if (parseAcceptedComplete(text)) return "complete";
    try {
      const v = JSON.parse(text) as { v?: unknown; kind?: unknown };
      return v.v === 1 && v.kind === "buffered-accepted-revoked" ? "revoked" : "none";
    } catch {
      return "none";
    }
  }
  /** Every org with an object under the completion prefix (an unscoped run's view of orgs an earlier export completed). */
  async function completionOrgs(): Promise<string[]> {
    const prefix = `${opts.keyRoot}/.drain/accepted-stages/v1/`;
    const out: string[] = [];
    let cursor: string | undefined;
    do {
      const page = await timed("completion_list", () => store.list(objectKey(prefix.slice(0, -1)), cursor));
      cursor = page.nextCursor;
      for (const item of page.items) {
        const m = /^(.+)\.complete\.json$/.exec(String(item.key).slice(prefix.length));
        if (m && String(item.key).startsWith(prefix)) out.push(m[1]!);
      }
    } while (cursor);
    return out.sort();
  }
  /** Replace an org's completion object (a completion, or a revocation the drain reads as absent), under the lease. */
  async function putCompletion(org: string, doc: AcceptedComplete | { v: 1; kind: "buffered-accepted-revoked"; revokedAtMs: number }): Promise<void> {
    if (!leaseOk()) throw new Error("export_lock_lost");
    await timed("completion_put", () => store.put(objectKey(acceptedCompleteKey(opts.keyRoot, org)), encoder.encode(JSON.stringify(doc)), { contentType: "application/json" }));
  }

  /** The stale-sidecar pass for one org: list its sidecars, ask SQL which stages are still candidates, supersede the rest. */
  async function supersedeStale(org: string): Promise<void> {
    // The listing is on a `/` boundary (object-store list), so this prefix is exactly the org's staged objects.
    const prefix = `${opts.keyRoot}/${org}/buffered-batches/v1`;
    // Per stage key: has a sidecar / a superseded record (they list right after the stage, in key order).
    let batch: string[] = [];
    const superseded = new Set<string>();
    const flush = async () => {
      const keys = batch.filter((k) => !superseded.has(k));
      batch = [];
      if (!keys.length) return;
      // The sidecars are read again here, `concurrency` at a time, not taken from the main pass: this pass also sees
      // sidecars of stages that are not candidates of this run (the ones it exists for), which the main pass never
      // read, and a candidate's sidecar the main pass just wrote must be judged as it is now, not as it was read.
      // Judged in key order as the serial loop did: the first key (in order) whose read failed or is invalid throws
      // exactly what it threw before; keys after it may have been read too (reads only), never acted on.
      const got: ({ ok: Awaited<ReturnType<typeof readMarker>> } | { error: unknown } | undefined)[] = new Array(keys.length);
      let failedAt = Infinity;
      await mapLimit(keys.map((_, i) => i), concurrency, async (i) => {
        if (i > failedAt) return; // past a key that already failed: never reached in order
        try {
          const read = await timed("stale_get", () => readMarker(store, keys[i]! + ACCEPTED_SUFFIX));
          got[i] = { ok: read };
          if (read === "invalid") failedAt = Math.min(failedAt, i);
        } catch (error) {
          got[i] = { error };
          failedAt = Math.min(failedAt, i);
        }
      });
      const live: { key: string; sha: string }[] = [];
      for (let i = 0; i < keys.length; i++) {
        const g = got[i];
        if (g === undefined) throw new Error("export_supersede_unread"); // unreachable: only keys past a failure are skipped
        if ("error" in g) throw g.error;
        if (g.ok === "invalid") throw new Error("export_sidecar_invalid");
        if (g.ok && g.ok.doc.live) live.push({ key: keys[i]!, sha: g.ok.doc.stage_sha256 });
      }
      if (!live.length) return;
      const still = new Set((await readOnly(() => query("sql_candidates_in", CANDIDATES_IN, [live.map((l) => l.key)]))).rows.map((r) => String(r.stage_key)));
      for (const l of live) {
        if (still.has(l.key)) continue;
        if (opts.dryRun) {
          summary.would_supersede++;
          continue;
        }
        if (!leaseOk()) throw new Error("export_lock_lost");
        const doc: SupersededRecord = { v: 1, kind: "buffered-superseded", stage_sha256: l.sha };
        try {
          await timed("stale_put", () => store.put(objectKey(l.key + SUPERSEDED_SUFFIX), encoder.encode(JSON.stringify(doc)), { ifNoneMatch: true, contentType: "application/json" }));
          summary.superseded++;
        } catch (error) {
          // Already superseded (an earlier run, or a lost response): it is there either way.
          if (!isObjectStoreError(error, "already_exists") && !isObjectStoreError(error, "precondition_failed")) throw error;
        }
      }
    };
    let cursor: string | undefined;
    do {
      const listed = await timed("stale_list", () => store.list(objectKey(prefix), cursor));
      cursor = listed.nextCursor;
      for (const item of listed.items) {
        const key = String(item.key);
        if (key.endsWith(SUPERSEDED_SUFFIX)) superseded.add(key.slice(0, -SUPERSEDED_SUFFIX.length));
        else if (key.endsWith(ACCEPTED_SUFFIX)) {
          const stage = key.slice(0, -ACCEPTED_SUFFIX.length);
          if (parseStagedKey(stage)?.orgId === org) batch.push(stage);
        }
      }
      // A stage's superseded record lists right after its sidecar, possibly on the next listing page: `superseded` only
      // saves a write, the create-only put is what makes a second record impossible.
      if (batch.length >= pageSize) await flush();
    } while (cursor);
    await flush();
  }
}

/**
 * A failure's closed code for failed_codes: an ObjectStoreError's `store_<code>`; an error whose message is itself a
 * code (`export_proof_mismatch`, `export_lock_lost`, a ledger code); else `internal`. Never a message, key or id.
 */
export function failureCode(error: unknown): string {
  if (isObjectStoreError(error)) return `store_${(error as { code: string }).code}`;
  if (error instanceof Error && /^[a-z][a-z0-9_]{0,39}$/u.test(error.message)) return error.message;
  const code = (error as { code?: unknown } | null)?.code;
  if (typeof code === "string" && /^[a-z][a-z0-9_]{0,39}$/u.test(code)) return code;
  return "internal";
}

async function readMarker(store: ObjectStore, key: string): Promise<{ doc: AcceptedMarker; version: ObjectVersion } | "invalid" | null> {
  try {
    const got = await store.getObject(objectKey(key));
    const bytes = await readAll(got.body);
    if (bytes.byteLength > 1024 * 1024) return "invalid";
    const doc = parseAcceptedMarker(decoder.decode(bytes));
    return doc ? { doc, version: got.meta.version } : "invalid";
  } catch (error) {
    if (isObjectStoreError(error, "not_found")) return null;
    if (error instanceof TypeError) return "invalid"; // not UTF-8
    throw error;
  }
}
