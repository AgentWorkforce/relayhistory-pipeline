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
import {
  ACCEPTED_SUFFIX, DRAINED_SUFFIX, SUPERSEDED_SUFFIX, acceptedCompleteKey, acquireExclusiveLock, assertDrainUnlocked, assertPeerUnlocked, drainLockKey, exportLockKey, parseAcceptedComplete, parseAcceptedMarker, parseStagedKey,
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
  /**
   * Path B (header): orgs whose absent control heads may be proven by a fresh no_head parity row alone. Every org must
   * also be in `orgs` (a scoped run); maxAgeSeconds in [1, NO_HEAD_PARITY_MAX_AGE_SECONDS]. Unset: off.
   */
  noHeadParity?: { orgs: string[]; maxAgeSeconds: number };
}

/**
 * Object-store attempts on `transient` per call (first included). A 50k-stage production export saw ~0.2% transient
 * failures on single attempts (failed_codes store_transient), which leaves every org incomplete; retried, they clear.
 */
export const EXPORT_TRANSIENT_ATTEMPTS = 5;
/** Backoff before retry n (0-based): 250 ms doubling, capped at 4 s. */
export const exportTransientBackoffMs = (n: number) => Math.min(4000, 250 * 2 ** n);

/**
 * `store` with every object read, list and write of the run (getObject, head, list, put) retried on ObjectStoreError
 * `transient`, at most `attempts` times in all, backing off between tries; any other error, and the last transient
 * one, is thrown as is. Not the lease's acquire, renew or release (its CAS must not be replayed), and not a response
 * body that fails mid-stream (only the call is retried). How a retried put whose first attempt landed settles:
 * - a create (ifNoneMatch) with identical content: the store answers created:false, an idempotent success (a proof
 *   then counts as proofs_existing; a sidecar create counts as written);
 * - a create with other content: already_exists. The proof reads back and accepts only a record naming this stage's
 *   bytes; the superseded record accepts any (it is there either way, and is then not counted in superseded);
 * - a CAS (ifMatch, the sidecar replacing an earlier verdict): precondition_failed. The sidecar reads back and
 *   accepts only exactly this verdict; anything else is the conflict it was.
 */
export function retryTransient(store: ObjectStore, attempts: number, sleep: (ms: number) => Promise<void>): ObjectStore {
  const retried = new Set<PropertyKey>(["getObject", "head", "list", "put"]);
  return new Proxy(store, {
    get(target, prop) {
      const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
      if (typeof value !== "function") return value;
      const fn = (value as (...a: unknown[]) => unknown).bind(target);
      if (!retried.has(prop)) return fn;
      return async (...args: unknown[]) => {
        for (let n = 0; ; n++) {
          try {
            return await fn(...args);
          } catch (error) {
            if (!isObjectStoreError(error, "transient") || n + 1 >= attempts) throw error;
            await sleep(exportTransientBackoffMs(n));
          }
        }
      };
    },
  });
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
  constructor(readonly code: "export_claim_sessions_gate_off") {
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
), judged AS (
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
          -- The reader's side-row identity, when its claim-sessions reader gate is on.
          AND (NOT st.v2 OR EXISTS (SELECT 1 FROM sessions.ingest_claim_sessions AS cs
                                     WHERE cs.claim_token = st.claim_token AND cs.source = rc.source AND cs.session_id = rc.session_id
                                       AND cs.org_id = st.org_id AND cs.workspace_id = st.workspace_id AND cs.user_id = st.user_id))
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

async function mapLimit<T>(items: readonly T[], limit: number, fn: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) await fn(items[next++]!);
  }));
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

type KeptRow = { group: number; ords: number[]; source: string; session: string };
const keptRowsOf = (r: Record<string, unknown>) => (Array.isArray(r.kept) ? r.kept : []) as KeptRow[];
/** SQL's verdict row -> its gate reason (closed per-user gate) and whether the stage is live (shared with the verifier). */
function verdictOf(r: Record<string, unknown>): { gate: GateReason | null; live: boolean; lines: number[][] | null } {
  const lines = keptLines(r.group_ordinals, keptRowsOf(r));
  const raw = typeof r.gate_reason === "string" ? r.gate_reason : null;
  const gate = raw === null ? null : (GATE_REASONS as readonly string[]).includes(raw) ? (raw as GateReason) : "parity_mismatch";
  return { gate, live: gate === null && r.stage_ok === true && lines !== null && lines.some((l) => l.length > 0), lines };
}
/** The fence view a live sidecar records: the user's S3 fence as read for this verdict. */
function fenceViewOf(r: Record<string, unknown>, fence: FenceDoc): NonNullable<AcceptedMarker["fence"]> {
  const epochs: Record<string, number> = {};
  for (const k of keptRowsOf(r)) {
    const sk = sessionKeyHash(k.source, k.session);
    epochs[sk] = fenceEpoch(fence, r.origin_id as string, sk);
  }
  return { instance: fence.instance, resets: fence.resets, resetsCompleted: fence.resetsCompleted, epochs };
}
/** The exact v2 sidecar the export writes for a verdict row (its bytes are encoder.encode(JSON.stringify(sidecar))). */
function sidecarOf(r: Record<string, unknown>, live: boolean, fence: AcceptedMarker["fence"]): AcceptedMarker {
  const { lines } = verdictOf(r);
  return { v: 2, kind: "buffered-accepted", stage_sha256: r.stage_sha256 as string, live, kept: live ? lines! : [], fence };
}

export async function exportAcceptedStages(opts: ExportOptions): Promise<ExportSummary> {
  const pageSize = opts.pageSize ?? 500;
  const concurrency = opts.concurrency ?? 8;
  const statementTimeoutMs = opts.statementTimeoutMs ?? 30_000;
  if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > 5_000) throw new Error("export_page_size_invalid");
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
  const sleep = opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const base: ObjectStore = opts.dryRun
    ? new Proxy(opts.store, {
        get(target, prop) {
          if (prop === "put" || prop === "delete") return async () => { throw new Error("export_dry_run_write_refused"); };
          const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
          return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
        },
      })
    : opts.store;
  // Every read and write of the run retries transients; the lease below uses `base` (a replayed CAS renewal could
  // find its own write and read as lost).
  const store = retryTransient(base, attempts, sleep);
  const io = s3LedgerObjects(store, opts.keyRoot);
  const summary: ExportSummary = {
    mode: opts.dryRun ? "dry_run" : "execute", rows: 0, live: 0, not_live: 0, fence_absent: 0,
    written: 0, updated: 0, already: 0, would_write: 0, invalid: 0, failed: 0, failed_codes: {}, gated: {}, fence_late: 0, superseded: 0, would_supersede: 0,
    orgs: { complete: 0, would_complete: 0, already_complete: 0, incomplete: 0 },
    ...(nhpOrgs ? { no_head_parity: { live: 0, proofs: 0, would_proof: 0, proofs_existing: 0 } } : {}),
  };
  const perOrg = new Map<string, { stages: number; bad: boolean }>();
  const { sql } = opts;

  /** One short, verified read-only transaction (finding 8's rule here too): never one long snapshot. */
  async function readOnly<T>(work: () => Promise<T>): Promise<T> {
    await sql.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    try {
      const ro = (await sql.query("SHOW transaction_read_only")).rows[0]?.transaction_read_only;
      if (ro !== "on") throw new Error("export_not_read_only");
      await sql.query(`SET LOCAL statement_timeout = ${statementTimeoutMs}`);
      if (orgScope) await sql.query("SET LOCAL plan_cache_mode = force_custom_plan");
      return await work();
    } finally {
      await sql.query("ROLLBACK").catch(() => {});
    }
  }

  // One export at a time (finding 9): the drain's fenced lease, under its own key. Never beside a drain (third
  // review): both modes refuse while the drain's lease is live (drain_peer_locked).
  let lease: DrainLease | undefined;
  if (opts.dryRun) {
    await assertDrainUnlocked(opts.store, opts.keyRoot, nowMs(), exportLockKey(opts.keyRoot));
    await assertPeerUnlocked(opts.store, drainLockKey(opts.keyRoot), nowMs());
  } else lease = await acquireExclusiveLock(base, opts.keyRoot, { holder: `export-${randomUUID()}`, ttlMs: opts.lockTtlMs ?? DRAIN_LOCK_TTL_MS, now: nowMs, key: exportLockKey(opts.keyRoot), peerKey: drainLockKey(opts.keyRoot) });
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
        await lease!.renew();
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
      if ((await sql.query(CLAIM_SESSIONS_GATE)).rows[0]?.v2 !== true) throw new ExportError("export_claim_sessions_gate_off");
      return (await sql.query(scopedExportSql(ORGS, orgScope !== null), [orgScope])).rows;
    });
    for (const r of orgRows)
      if (typeof r.org_id === "string") perOrg.set(r.org_id, { stages: 0, bad: !ORG.test(r.org_id) });
    // Lander P2-1 (#585): an execute run first REVOKES each org's completion, and writes it again only if this run ends
    // clean for the org. A rerun that fails for some stages, or dies part way, leaves the org refused by the drain
    // (stage_export_missing) instead of opening it on an earlier run's verdicts for the stages this run could not
    // refresh. Overwritten in place under the export lease (which excludes the drain and every other export).
    // P3-2: an org with a completion but no stage intent left in SQL (in --org, or, unscoped, any completion object) joins
    // the run too, so its stale sidecars are superseded and its completion is revoked and renewed like every other org's.
    for (const org of orgScope ?? (await completionOrgs())) {
      if (ORG.test(org) && !perOrg.has(org) && (await completionState(org)) !== "none") perOrg.set(org, { stages: 0, bad: false });
    }
    const hadCompletion = new Set<string>();
    if (!opts.dryRun) {
      for (const org of [...perOrg.keys()].filter((o) => ORG.test(o)).sort()) {
        // P3-3: a revocation left by an aborted run still means an earlier export completed the org.
        if ((await completionState(org)) !== "none") hadCompletion.add(org);
        await putCompletion(org, { v: 1, kind: "buffered-accepted-revoked", revokedAtMs: nowMs() });
      }
    }
    /** The user's S3 fence, once per page per user (the backfill wrote it; absent means not backfilled). */
    let fences = new Map<string, Promise<FenceDoc | null | "invalid">>();
    /** Why a user's fence read as "invalid" (its failure code), for failed_codes. */
    let fenceCauses = new Map<string, string>();
    const fenceOf = (org: string, ws: string, user: string) => {
      const k = JSON.stringify([org, ws, user]);
      if (!fences.has(k)) fences.set(k, (async () => {
        try {
          const read = await io.readFence(io.keysFor({ orgId: org, workspaceId: ws, userId: user }).fence);
          return read.state === "present" ? read.fence : null;
        } catch (error) {
          fenceCauses.set(k, failureCode(error));
          return "invalid" as const;
        }
      })());
      return fences.get(k)!;
    };
    const fenceCauseOf = (org: string, ws: string, user: string) => fenceCauses.get(JSON.stringify([org, ws, user])) ?? "internal";
    const fail = (code: string) => {
      summary.failed++;
      summary.failed_codes[code] = (summary.failed_codes[code] ?? 0) + 1;
    };
    const candidates = (await readOnly(() => sql.query(scopedExportSql(CANDIDATE_KEYS, orgScope !== null), [orgScope]))).rows;
    for (let at = 0; at < candidates.length; at += pageSize) {
      // Finding 6: the page's users and their S3 fences FIRST, then SQL's verdict over exactly these keys. A control
      // landing after the fence read moves the fence past what the sidecar records, so the drain refuses
      // (fence_moved_since_export); read the other way round, the sidecar could carry the post-control fence beside a
      // pre-control verdict.
      const page = candidates.slice(at, at + pageSize);
      fences = new Map();
      fenceCauses = new Map();
      const userKey = (r: Record<string, unknown>) => JSON.stringify([r.org_id, r.workspace_id, r.user_id]);
      const preRead = new Set<string>();
      await mapLimit([...new Map(page.map((r) => [userKey(r), r])).values()], concurrency, async (r) => {
        if (typeof r.org_id !== "string" || typeof r.workspace_id !== "string" || typeof r.user_id !== "string") return;
        preRead.add(userKey(r));
        await fenceOf(r.org_id, r.workspace_id, r.user_id);
      });
      const rows = (await readOnly(() => sql.query(scopedExportSql(VERDICT_PAGE, orgScope !== null), [orgScope, page.map((r) => String(r.stage_key)), nhpOrgs, nhpAge]))).rows;
      // The v2 gate turned off mid-export: stop before writing this page.
      if (rows.some((r) => r.v2 !== true)) throw new ExportError("export_claim_sessions_gate_off");
      await mapLimit(rows, concurrency, async (r) => {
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
        if (!preRead.has(userKey(r))) {
          summary.fence_late++;
          tally.bad = true;
          return;
        }
        // Finding 3: a closed per-user gate is not live (r.stage_ok is false then too), counted by reason.
        const { gate, live } = verdictOf(r);
        if (gate !== null) summary.gated[gate] = (summary.gated[gate] ?? 0) + 1;
        let fenceView: AcceptedMarker["fence"] = null;
        if (live) {
          const fence = await fenceOf(org, r.workspace_id as string, r.user_id as string);
          if (fence === "invalid") {
            fail(`fence_${fenceCauseOf(org, r.workspace_id as string, r.user_id as string)}`);
            tally.bad = true;
            return;
          }
          if (fence === null) {
            // Not backfilled yet: SQL's verdict is kept, with no fence view; the drain refuses the user until a fresh
            // export after the backfill records one (fence_absent, then fence_moved_since_export).
            summary.fence_absent++;
          } else fenceView = fenceViewOf(r, fence);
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
        const marker = sidecarOf(r, live, fenceView);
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
                text = decoder.decode(await readAll((await store.getObject(proofKey)).body));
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
                const put = await store.put(proofKey, encoder.encode(JSON.stringify(proof)), { ifNoneMatch: true, contentType: "application/json" });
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
          const existing = await readMarker(store, key);
          const same = existing !== null && existing !== "invalid" && JSON.stringify(existing.doc) === JSON.stringify(marker);
          if (same) { summary.already++; return; }
          if (opts.dryRun) { summary.would_write++; return; }
          if (!leaseOk()) throw new Error("export_lock_lost");
          // A verdict that changed since an earlier export replaces it (CAS): the drain acts on the latest.
          try {
            await store.put(objectKey(key), encoder.encode(JSON.stringify(marker)),
              existing && existing !== "invalid" ? { ifMatch: existing.version, contentType: "application/json" } : existing === "invalid" ? { contentType: "application/json" } : { ifNoneMatch: true, contentType: "application/json" });
          } catch (error) {
            // A retried create/CAS whose first attempt landed (a transient after the write): the sidecar is then exactly
            // this verdict. Anything else is the conflict it was.
            if (!isObjectStoreError(error, "already_exists") && !isObjectStoreError(error, "precondition_failed")) throw error;
            const now = await readMarker(store, key);
            if (now === null || now === "invalid" || JSON.stringify(now.doc) !== JSON.stringify(marker)) throw error;
          }
          if (existing) summary.updated++;
          else summary.written++;
        } catch (error) {
          fail(failureCode(error));
          tally.bad = true;
        }
      });
    }
    // Finding 7: an earlier export's LIVE sidecar whose stage is no longer a candidate (its outbox row erased or
    // replaced, its receipt or batch no longer accepted) gets a create-only superseded record, which the drain honours
    // over any sidecar (stage_superseded). Never deleted, never undone. Before the completion objects, so a failure
    // here leaves a first completion unwritten.
    // Every org SQL still names, and every org the operator scoped (one with no stage intent left in SQL included).
    for (const org of [...new Set([...perOrg.keys(), ...(orgScope ?? [])])].sort()) {
      if (!ORG.test(org)) continue;
      try {
        await supersedeStale(org);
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
        await putCompletion(org, doc);
        // A renewal of an earlier export's completion counts as already_complete.
        if (hadCompletion.has(org)) summary.orgs.already_complete++;
        else summary.orgs.complete++;
      } catch {
        summary.orgs.incomplete++;
      }
    }
  } finally {
    stopped = true;
    if (renew) clearInterval(renew);
    await inFlight;
    await lease?.release();
  }
  return summary;

  /** An org's completion object: a valid completion, a revocation (an execute run began and has not renewed it), or none. */
  async function completionState(org: string): Promise<"complete" | "revoked" | "none"> {
    const text = await store.getObject(objectKey(acceptedCompleteKey(opts.keyRoot, org))).then(async (g) => decoder.decode(await readAll(g.body)), () => null);
    if (text === null) return "none";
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
      const page = await store.list(objectKey(prefix.slice(0, -1)), cursor);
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
    await store.put(objectKey(acceptedCompleteKey(opts.keyRoot, org)), encoder.encode(JSON.stringify(doc)), { contentType: "application/json" });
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
      const live: { key: string; sha: string }[] = [];
      for (const k of keys) {
        const got = await readMarker(store, k + ACCEPTED_SUFFIX);
        if (got === "invalid") throw new Error("export_sidecar_invalid");
        if (got && got.doc.live) live.push({ key: k, sha: got.doc.stage_sha256 });
      }
      if (!live.length) return;
      const still = new Set((await readOnly(() => sql.query(CANDIDATES_IN, [live.map((l) => l.key)]))).rows.map((r) => String(r.stage_key)));
      for (const l of live) {
        if (still.has(l.key)) continue;
        if (opts.dryRun) {
          summary.would_supersede++;
          continue;
        }
        if (!leaseOk()) throw new Error("export_lock_lost");
        const doc: SupersededRecord = { v: 1, kind: "buffered-superseded", stage_sha256: l.sha };
        try {
          await store.put(objectKey(l.key + SUPERSEDED_SUFFIX), encoder.encode(JSON.stringify(doc)), { ifNoneMatch: true, contentType: "application/json" });
          summary.superseded++;
        } catch (error) {
          // Already superseded (an earlier run, or a lost response): it is there either way.
          if (!isObjectStoreError(error, "already_exists") && !isObjectStoreError(error, "precondition_failed")) throw error;
        }
      }
    };
    let cursor: string | undefined;
    do {
      const listed = await store.list(objectKey(prefix), cursor);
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

// ---- the hold pre-flight (docs/design/final-catchup-receipt.md section 5c; lander e69236c58794) ----
//
// An ADVISORY, read-only scan of one org, run by the installer BEFORE `_install` and before the org key (hold-dry and
// hold-install-execute call it identically). It refuses an org that already cannot complete wave 1, so no outage is
// taken for nothing:
//   preflight_erase_history_uncovered  062340's coverage has not started (or ended / was truncated since): the bind
//                                      after the seal would fail for the whole epoch.
//   preflight_erase_refusal            an acknowledged candidate stage whose object is gone (or replaced by a redaction
//                                      barrier, or not the acknowledged bytes) without a valid drain marker, or whose
//                                      marker is not a valid `buffered-drained` one: the marker step's erase_* refusal,
//                                      permanent for the epoch under current history (section 2.2).
//   preflight_evidence_unavailable     anything unreadable, unbindable or unexpected: fail closed.
// An intact undrained stage (no marker yet) passes: the final drain handles it. A pass satisfies neither enrollment nor
// the marker checks; it can be invalidated by later erasures, which the binding checks repeat.
// Every SQL input is read in ONE `REPEATABLE READ READ ONLY` transaction on the caller's dedicated connection (checked
// read-only, always ended by ROLLBACK). Nothing is written to SQL or the store, no lease is taken, and the result
// carries counts only: never an org, a key or a hash.

export const HOLD_PREFLIGHT_CODES = ["preflight_erase_refusal", "preflight_erase_history_uncovered", "preflight_evidence_unavailable"] as const;
export type HoldPreflightCode = (typeof HOLD_PREFLIGHT_CODES)[number];
export interface HoldPreflightCounts { acknowledged: number; drained: number; undrained: number }
export type HoldPreflightResult =
  | { ok: true; counts: HoldPreflightCounts }
  | { ok: false; code: HoldPreflightCode; counts: HoldPreflightCounts | null };
export interface HoldPreflightInput {
  /** The org id. */
  org: string;
  /**
   * The caller's DEDICATED read-only session (one connection, never a pool): the pre-flight owns its transaction. On
   * any preflight_evidence_unavailable result the session's state is unconfirmed: the caller DISCARDS it (closes the
   * connection) and never reuses it.
   */
  sql: (text: string, params: readonly unknown[]) => Promise<readonly Record<string, unknown>[]>;
  /** Read-only use only. */
  store: ObjectStore;
  keyRoot: string;
  /** Concurrent store reads (default 8, at most MAX_EXPORT_CONCURRENCY). */
  concurrency?: number;
}

/** The org's candidate stages, as the export defines them (CANDIDATE_FROM), with what `binds` needs. */
export const PREFLIGHT_STAGES = `
SELECT s.stage_key, s.stage_sha256, o.org_id, o.workspace_id, o.origin_id, s.user_id, o.digest, s.claim_token${CANDIDATE_FROM}
     AND o.org_id = $1
   ORDER BY s.stage_key`;
export const PREFLIGHT_COVERAGE = `SELECT sessions.ingest_org_erasure_history_coverage_start() IS NOT NULL AS covered`;
const DRAINED_OUTCOMES = new Set(["drained", "settled", "pre_reset"]);
const MARKER_MAX_BYTES = 1024 * 1024;

type StageState = "drained" | "undrained" | "erase" | "unavailable";

/**
 * One acknowledged stage. Its object must ALWAYS be the exact acknowledged bytes (lander 9c1a385b93d2): a candidate's
 * object is never removed legitimately (buffered GC swaps in a replacement stage and redacts the original, which then
 * leaves the candidate set), so gone, a redaction barrier or other bytes is not intact, whatever its marker says.
 * Then its drain marker decides: a valid buffered-drained one is drained, none is undrained, anything else refuses.
 */
async function preflightStage(store: ObjectStore, key: string, sha: string): Promise<StageState> {
  let packed: Uint8Array;
  try {
    packed = await readAll((await store.getObject(objectKey(key))).body);
  } catch (error) {
    return isObjectStoreError(error, "not_found") ? "erase" : "unavailable";
  }
  // stage_sha256 is over the stored bytes (buffered-drain.ts readStagedObject).
  if (sha256Bytes(packed) !== sha) return "erase";
  let marker: Uint8Array;
  try {
    marker = await readAll((await store.getObject(objectKey(key + DRAINED_SUFFIX))).body);
  } catch (error) {
    return isObjectStoreError(error, "not_found") ? "undrained" : "unavailable";
  }
  if (marker.byteLength > MARKER_MAX_BYTES) return "erase";
  let m: unknown;
  try { m = JSON.parse(decoder.decode(marker)); } catch { return "erase"; }
  const v = m as { kind?: unknown; outcome?: unknown; staged_sha256?: unknown };
  return m !== null && typeof m === "object" && !Array.isArray(m) && v.kind === "buffered-drained" && typeof v.outcome === "string" &&
    DRAINED_OUTCOMES.has(v.outcome) && v.staged_sha256 === sha ? "drained" : "erase";
}
const sha256Bytes = (b: Uint8Array) => createHash("sha256").update(b).digest("hex");

export async function holdPreflight(input: HoldPreflightInput): Promise<HoldPreflightResult> {
  const unavailable = (counts: HoldPreflightCounts | null = null): HoldPreflightResult => ({ ok: false, code: "preflight_evidence_unavailable", counts });
  try {
    if (!input || typeof input.org !== "string" || !ORG.test(input.org) || typeof input.keyRoot !== "string" || input.keyRoot === "" ||
        typeof input.sql !== "function" || !input.store) return unavailable();
    const want = input.concurrency ?? 8;
    if (!Number.isSafeInteger(want) || want < 1) return unavailable();
    const concurrency = Math.min(MAX_EXPORT_CONCURRENCY, want);
    let covered: unknown;
    let rows: readonly Record<string, unknown>[];
    // ONE fixed snapshot for every SQL input; read-only, always rolled back. A ROLLBACK that fails leaves the session's
    // state unconfirmed: the result is then unavailable, and the caller must discard that session (lander 9c1a385b93d2).
    let readOnlyOk = false;
    let rolledBack = false;
    await input.sql("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", []);
    try {
      const ro = await input.sql("SHOW transaction_read_only", []);
      if (ro.length === 1 && ro[0]!.transaction_read_only === "on") {
        readOnlyOk = true;
        const cov = await input.sql(PREFLIGHT_COVERAGE, []);
        covered = cov.length === 1 ? cov[0]!.covered : undefined;
        rows = await input.sql(PREFLIGHT_STAGES, [input.org]);
      } else rows = [];
    } finally {
      try {
        await input.sql("ROLLBACK", []);
        rolledBack = true;
      } catch {
        rolledBack = false;
      }
    }
    if (!rolledBack || !readOnlyOk) return unavailable();
    if (typeof covered !== "boolean") return unavailable();
    if (!Array.isArray(rows)) return unavailable();
    // Every row must bind (its key is exactly the one its tenant, batch, claim and bytes produce), and be of this org.
    for (const r of rows) if (r.org_id !== input.org || !binds(input.keyRoot, r as Record<string, unknown>)) return unavailable();
    const states: StageState[] = new Array(rows.length);
    await mapLimit(rows.map((r, i) => i), concurrency, async (i) => {
      states[i] = await preflightStage(input.store, rows[i]!.stage_key as string, rows[i]!.stage_sha256 as string);
    });
    // Every stage examined (a skipped one is never a pass), none unavailable.
    for (let i = 0; i < rows.length; i++) if (states[i] === undefined || states[i] === "unavailable") return unavailable();
    const counts: HoldPreflightCounts = {
      acknowledged: rows.length,
      drained: states.filter((st) => st === "drained").length,
      undrained: states.filter((st) => st === "undrained").length,
    };
    if (!covered) return { ok: false, code: "preflight_erase_history_uncovered", counts };
    if (states.some((st) => st === "erase")) return { ok: false, code: "preflight_erase_refusal", counts };
    return { ok: true, counts };
  } catch {
    return unavailable();
  }
}

// ---- the binding accepted-stage verifier (final-catchup-receipt.md sections 2.1 and 2.2, M3; lander e69236c58794) ----
//
// Read-only, under the CALLER's held exclusive drain lease (never taken, renewed, released or re-acquired here), after
// the hold's seal. ONE `REPEATABLE READ READ ONLY` transaction holds every SQL input (the snapshot, the hold, the
// registered drain-lease token, 062340 coverage and history, the org's candidate stages and SQL's verdict for each),
// so they come from one fixed snapshot; S3 reads happen while it is open. It re-derives every candidate stage's
// sidecar exactly as the export would (verdictOf / fenceViewOf / sidecarOf, shared with the export), compares it
// byte-for-byte with the stored sidecar in BOTH directions, reads each stage's object and drain marker, re-reads the
// org's completion object at the start and the end, and returns the receipt's inventory (counts, JCS digests and
// per-stage entries) or ONE closed refusal code. It writes nothing (the store is wrapped write-refusing) and never
// throws: any unreadable or unexpected input is verify_evidence_unavailable. On that result the session's state is
// unconfirmed: the caller discards it.
//
// The S3 fences are read after the snapshot is taken (not before it, as the export does). That can only make a
// derived sidecar differ from the stored one (refused), never make a mismatch match.

export const VERIFY_REFUSAL_CODES = [
  "verify_lease_not_current", "verify_snapshot_not_post_seal", "verify_coverage_incomplete", "verify_sidecar_mismatch",
  "verify_completion_invalid", "verify_completion_changed", "verify_marker_invalid", "verify_stage_nonterminal",
  "erase_history_gap", "erase_unexplained", "erase_scope_unattributable", "verify_path_b_ineligible", "verify_evidence_unavailable",
] as const;
export type VerifyRefusalCode = (typeof VERIFY_REFUSAL_CODES)[number];
export type AcceptedStageDisposition = "drained" | "settled" | "pre_reset" | "refused";
export interface AcceptedStageEntry {
  stageKey: string; sidecarSha256: string; objectSha256: string; disposition: AcceptedStageDisposition; markerSha256: string; evidenceSha256: string;
}
export type AcceptedStageVerification =
  | {
      v: 1; kind: "accepted-stage-verification"; result: "pass";
      verifySnapshot: string; completionSha256: string;
      stages: number; stagesSha256: string; superseded: number; supersededSha256: string; unacknowledged: number; unacknowledgedSha256: string;
      derivedSha256: string; entries: AcceptedStageEntry[];
    }
  | { v: 1; kind: "accepted-stage-verification"; result: "refused"; code: VerifyRefusalCode };
export interface VerifyInput {
  org: string;
  /** The caller's DEDICATED session (one connection, never a pool), as HoldPreflightInput's: the verifier owns its transaction. */
  sql: (text: string, params: readonly unknown[]) => Promise<readonly Record<string, unknown>[]>;
  store: ObjectStore;
  keyRoot: string;
  /** The caller's HELD exclusive drain lease, and the token the caller registered for it (062560 cutover_drain_leases). */
  lease: DrainLease;
  leaseToken: number;
  /** Verdict page size inside the one transaction (default 500). */
  pageSize?: number;
}

export const VERIFY_HOLD = `
SELECT h.state, (h.sealed_at IS NOT NULL AND h.sealed_at < transaction_timestamp()) AS post_seal
  FROM sessions.ingest_org_admission_holds AS h WHERE h.held_org = $1 AND h.state <> 'released'`;
export const VERIFY_TOKEN = `SELECT l.token::text AS token FROM sessions.cutover_drain_leases AS l WHERE l.effect_org = $1`;
export const VERIFY_SNAPSHOT = `SELECT pg_current_snapshot()::text AS snapshot`;
export const VERIFY_COVERAGE = `SELECT sessions.ingest_org_erasure_history_coverage_start() AS start`;
export const VERIFY_STAGES = `
SELECT s.stage_key, s.stage_sha256, o.org_id, o.workspace_id, o.origin_id, s.user_id, o.digest, s.claim_token, s.created_at${CANDIDATE_FROM}
     AND o.org_id = $1
   ORDER BY s.stage_key`;
/** Rows of the org's erasure history after a time (the erase_* classification). */
export const VERIFY_HISTORY_AFTER = `SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history AS h WHERE h.erased_org = $1 AND h.at > $2::timestamptz`;

/** RFC 8785 (JCS) for the values used here: strings, safe integers, arrays and objects with ASCII keys. */
export function jcs(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map(jcs).join(",")}]`;
  if (v !== null && typeof v === "object") {
    const keys = Object.keys(v as object).sort();
    return `{${keys.map((k) => `${JSON.stringify(k)}:${jcs((v as Record<string, unknown>)[k])}`).join(",")}}`;
  }
  if (typeof v === "string") return JSON.stringify(v);
  if (typeof v === "number" && Number.isSafeInteger(v)) return String(v);
  throw new Error("jcs_unsupported");
}
const jcsSha = (v: unknown) => sha256Bytes(encoder.encode(jcs(v)));
/** memcmp order over the UTF-8 bytes (receipt section 2.1). */
export function utf8Compare(a: string, b: string): number {
  const x = encoder.encode(a), y = encoder.encode(b);
  for (let i = 0; i < Math.min(x.length, y.length); i++) if (x[i] !== y[i]) return x[i]! - y[i]!;
  return x.length - y.length;
}

class Refused extends Error { constructor(readonly code: VerifyRefusalCode) { super(code); } }
const refuse = (code: VerifyRefusalCode): never => { throw new Refused(code); };

export async function verifyAcceptedStages(input: VerifyInput): Promise<AcceptedStageVerification> {
  const refused = (code: VerifyRefusalCode): AcceptedStageVerification => ({ v: 1, kind: "accepted-stage-verification", result: "refused", code });
  try {
    if (!input || typeof input.org !== "string" || !ORG.test(input.org) || typeof input.keyRoot !== "string" || !/^[a-z0-9][a-z0-9-]{0,62}$/.test(input.keyRoot) ||
        typeof input.sql !== "function" || !input.store || !input.lease || !Number.isSafeInteger(input.leaseToken) || input.leaseToken < 1) return refused("verify_evidence_unavailable");
    const pageSize = input.pageSize ?? 500;
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 5_000) return refused("verify_evidence_unavailable");
    const { org, keyRoot, sql, lease } = input;
    // Writes refused at the store (defence in depth: nothing here writes).
    const store: ObjectStore = new Proxy(input.store, {
      get(target, prop) {
        if (prop === "put" || prop === "delete" || prop === "deleteVersion") return async () => { throw new Error("verify_write_refused"); };
        const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
        return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });
    const leaseCurrent = () => lease.token === input.leaseToken && lease.alive();
    if (!leaseCurrent()) return refused("verify_lease_not_current");
    const getBytes = async (key: string): Promise<Uint8Array | null> => {
      try { return await readAll((await store.getObject(objectKey(key))).body); } catch (error) {
        if (isObjectStoreError(error, "not_found")) return null;
        throw error;
      }
    };
    const completionKey = acceptedCompleteKey(keyRoot, org);
    const completion1 = await getBytes(completionKey);
    const completionValid = (b: Uint8Array | null) => { if (!b) return false; try { return parseAcceptedComplete(decoder.decode(b)) !== null; } catch { return false; } };
    if (!completionValid(completion1)) return refused("verify_completion_invalid");

    // ---- ONE fixed snapshot: every SQL input, with the S3 reads done while it is open ----
    let rolledBack = false;
    let out: AcceptedStageVerification | undefined;
    await sql("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", []);
    try {
      const ro = await sql("SHOW transaction_read_only", []);
      if (ro.length !== 1 || ro[0]!.transaction_read_only !== "on") refuse("verify_evidence_unavailable");
      const snap = await sql(VERIFY_SNAPSHOT, []);
      const verifySnapshot = snap[0]?.snapshot;
      if (typeof verifySnapshot !== "string" || !verifySnapshot) refuse("verify_evidence_unavailable");
      const hold = await sql(VERIFY_HOLD, [org]);
      if (hold.length !== 1 || !["sealed", "marker_attempted"].includes(String(hold[0]!.state)) || hold[0]!.post_seal !== true) refuse("verify_snapshot_not_post_seal");
      const tok = await sql(VERIFY_TOKEN, [org]);
      if (tok.length !== 1 || tok[0]!.token !== String(input.leaseToken)) refuse("verify_lease_not_current");
      if ((await sql(CLAIM_SESSIONS_GATE, []))[0]?.v2 !== true) refuse("verify_evidence_unavailable");
      const cov = await sql(VERIFY_COVERAGE, []);
      const coverageStart = cov.length === 1 ? cov[0]!.start : undefined;
      const rows = await sql(VERIFY_STAGES, [org]);
      for (const r of rows) if (r.org_id !== org || !binds(keyRoot, r as Record<string, unknown>)) refuse("verify_evidence_unavailable");
      // SQL's verdict for every candidate, in pages, all in this snapshot (Path B off: an org verified here must not need it).
      const verdicts = new Map<string, Record<string, unknown>>();
      const keys = rows.map((r) => String(r.stage_key));
      for (let at = 0; at < keys.length; at += pageSize) {
        const page = await sql(scopedExportSql(VERDICT_PAGE, true), [[org], keys.slice(at, at + pageSize), null, null]);
        for (const v of page) {
          if (v.v2 !== true) refuse("verify_evidence_unavailable");
          if (typeof v.stage_key === "string") verdicts.set(v.stage_key, v as Record<string, unknown>);
        }
      }
      if (verdicts.size !== keys.length) refuse("verify_coverage_incomplete");

      // ---- storage: every object under the org's buffered prefix, so coverage is checked both ways ----
      // A key may not end with "/": list the prefix without it, then keep only keys strictly under it.
      const prefix = `${keyRoot}/${org}/buffered-batches`;
      const listed = new Set<string>();
      let cursor: string | undefined;
      do {
        const pageList = await store.list(objectKey(prefix), cursor);
        for (const item of pageList.items) if (String(item.key).startsWith(prefix + "/")) listed.add(String(item.key));
        cursor = pageList.nextCursor;
      } while (cursor);
      const stagedOn = [...listed].filter((k) => ![ACCEPTED_SUFFIX, DRAINED_SUFFIX, SUPERSEDED_SUFFIX].some((x) => k.endsWith(x)));
      const rel = (k: string) => k.slice(`${keyRoot}/${org}/`.length);
      const candidates = new Set(keys);
      const io = s3LedgerObjects(store, keyRoot);
      const fences = new Map<string, Promise<FenceDoc | null>>();
      const fenceOf = (ws: string, user: string) => {
        const k = JSON.stringify([ws, user]);
        if (!fences.has(k)) fences.set(k, io.readFence(io.keysFor({ orgId: org, workspaceId: ws, userId: user }).fence).then((r) => (r.state === "present" ? r.fence : null)));
        return fences.get(k)!;
      };

      const entries: AcceptedStageEntry[] = [];
      const derived: { stageKey: string; sidecarSha256: string }[] = [];
      const eraseCandidates: Record<string, unknown>[] = [];
      for (const r of rows) {
        const key = String(r.stage_key), sha = String(r.stage_sha256);
        const v = verdicts.get(key)!;
        // Path B (no_head_parity) is OFF here: a stage live only by its proof is INELIGIBLE for wave 1 until separately
        // qualified (lander ca5d14ba0fd0). Its proof record names it: refused explicitly, never as a generic mismatch.
        if (await getBytes(acceptedProofKey(keyRoot, org, key))) refuse("verify_path_b_ineligible");
        // The stored sidecar must exist (both-ways coverage) and equal the one re-derived now, byte for byte.
        const stored = await getBytes(key + ACCEPTED_SUFFIX);
        if (!stored) refuse("verify_coverage_incomplete");
        const { live } = verdictOf(v);
        let fenceView: AcceptedMarker["fence"] = null;
        if (live) {
          const fence = await fenceOf(String(r.workspace_id), String(r.user_id));
          fenceView = fence === null ? null : fenceViewOf(v, fence);
        }
        const derivedBytes = encoder.encode(JSON.stringify(sidecarOf(v, live, fenceView)));
        const sidecarSha256 = sha256Bytes(stored!), derivedSidecarSha256 = sha256Bytes(derivedBytes);
        if (sidecarSha256 !== derivedSidecarSha256) refuse("verify_sidecar_mismatch");
        derived.push({ stageKey: rel(key), sidecarSha256: derivedSidecarSha256 });
        // The object must be the exact acknowledged bytes.
        const object = await getBytes(key);
        const marker = await getBytes(key + DRAINED_SUFFIX);
        if (!object || sha256Bytes(object) !== sha) { eraseCandidates.push(r); continue; }
        if (!live) {
          // refused: SQL's verdict is not live; never drained, so no marker may exist.
          if (marker) refuse("verify_marker_invalid");
          entries.push({ stageKey: rel(key), sidecarSha256, objectSha256: sha, disposition: "refused", markerSha256: "", evidenceSha256: sidecarSha256 });
          continue;
        }
        if (!marker) refuse("verify_stage_nonterminal");
        let m: Record<string, unknown> | null = null;
        try { const p = JSON.parse(decoder.decode(marker!)); m = p !== null && typeof p === "object" && !Array.isArray(p) ? p : null; } catch { m = null; }
        if (!m || m.kind !== "buffered-drained" || typeof m.outcome !== "string" || !DRAINED_OUTCOMES.has(m.outcome) || m.staged_sha256 !== sha) { eraseCandidates.push(r); continue; }
        entries.push({ stageKey: rel(key), sidecarSha256, objectSha256: sha, disposition: m.outcome as AcceptedStageDisposition, markerSha256: sha256Bytes(marker!), evidenceSha256: "" });
      }
      // A candidate whose object is gone or changed, or whose marker is not a valid buffered-drained one: an erase_*
      // refusal, coded by the stage's position in the org's 062340 history (section 2.2). created_at precedes the ACK,
      // so it is a lower bound: it can move a case between two refusals, never to a pass.
      if (eraseCandidates.length) {
        const r = eraseCandidates[0]!;
        const after = r.created_at instanceof Date ? r.created_at.toISOString() : String(r.created_at);
        const startMs = coverageStart instanceof Date ? coverageStart.getTime() : typeof coverageStart === "string" ? Date.parse(coverageStart) : NaN;
        if (!Number.isFinite(startMs) || startMs > Date.parse(after)) refuse("erase_history_gap");
        const later = await sql(VERIFY_HISTORY_AFTER, [org, after]);
        refuse(Number(later[0]?.n ?? 0) > 0 ? "erase_scope_unattributable" : "erase_unexplained");
      }
      // Non-candidates on storage: superseded (a create-only record), or unacknowledged (no sidecar), or incomplete.
      const superseded: { stageKey: string; supersededSha256: string }[] = [];
      const unacknowledged: { stageKey: string; objectSha256: string }[] = [];
      for (const key of stagedOn) {
        if (candidates.has(key)) continue;
        if (!parseStagedKey(key)) continue; // not a staged object (another file under the prefix)
        const sup = listed.has(key + SUPERSEDED_SUFFIX) ? await getBytes(key + SUPERSEDED_SUFFIX) : null;
        if (sup) { superseded.push({ stageKey: rel(key), supersededSha256: sha256Bytes(sup) }); continue; }
        const side = listed.has(key + ACCEPTED_SUFFIX) ? await getBytes(key + ACCEPTED_SUFFIX) : null;
        if (side) {
          let liveSide = true;
          try { liveSide = parseAcceptedMarker(decoder.decode(side))?.live !== false; } catch { liveSide = true; }
          if (liveSide) refuse("verify_coverage_incomplete"); // a live sidecar the export would supersede
        }
        const obj = await getBytes(key);
        if (!obj) refuse("verify_evidence_unavailable");
        unacknowledged.push({ stageKey: rel(key), objectSha256: sha256Bytes(obj!) });
      }
      // A sidecar on storage for a stage that is neither listed nor staged: incomplete coverage the other way.
      for (const k of listed) if (k.endsWith(ACCEPTED_SUFFIX) && !listed.has(k.slice(0, -ACCEPTED_SUFFIX.length))) refuse("verify_coverage_incomplete");

      const byKey = <T extends { stageKey: string }>(a: T[]) => [...a].sort((x, y) => utf8Compare(x.stageKey, y.stageKey));
      const sortedEntries = byKey(entries), sortedDerived = byKey(derived);
      const inventoryProjection = sortedEntries.map((e) => ({ stageKey: e.stageKey, sidecarSha256: e.sidecarSha256 }));
      const derivedSha256 = jcsSha(sortedDerived);
      if (derivedSha256 !== jcsSha(inventoryProjection)) refuse("verify_sidecar_mismatch");
      // The completion again: still a valid completion, byte-identical.
      const completion2 = await getBytes(completionKey);
      if (!completionValid(completion2)) refuse("verify_completion_invalid");
      if (sha256Bytes(completion2!) !== sha256Bytes(completion1!)) refuse("verify_completion_changed");
      if (!leaseCurrent()) refuse("verify_lease_not_current");
      out = {
        v: 1, kind: "accepted-stage-verification", result: "pass",
        verifySnapshot: verifySnapshot as string, completionSha256: sha256Bytes(completion1!),
        stages: sortedEntries.length, stagesSha256: jcsSha(sortedEntries),
        superseded: superseded.length, supersededSha256: jcsSha(byKey(superseded)),
        unacknowledged: unacknowledged.length, unacknowledgedSha256: jcsSha(byKey(unacknowledged)),
        derivedSha256, entries: sortedEntries,
      };
    } catch (error) {
      out = error instanceof Refused ? refused(error.code) : refused("verify_evidence_unavailable");
    } finally {
      try { await sql("ROLLBACK", []); rolledBack = true; } catch { rolledBack = false; }
    }
    if (!rolledBack) return refused("verify_evidence_unavailable");
    if (out!.result !== "pass") return out!;
    // A higher registration committed DURING the storage IO is invisible to the fixed snapshot (lander ca5d14ba0fd0):
    // before returning pass, read the registered token again in a FRESH statement (after the rollback), then the held
    // lease again after that await.
    let fresh: readonly Record<string, unknown>[];
    try { fresh = await sql(VERIFY_TOKEN, [org]); } catch { return refused("verify_evidence_unavailable"); }
    if (fresh.length !== 1 || fresh[0]!.token !== String(input.leaseToken)) return refused("verify_lease_not_current");
    if (!leaseCurrent()) return refused("verify_lease_not_current");
    return out!;
  } catch {
    return refused("verify_evidence_unavailable");
  }
}
