/**
 * Admission quiet: a POINT-IN-TIME QUIET OBSERVATION of a scope of 1-64 orgs after its ingest-admission stop, before
 * the catch-up of the direct-S3 chain (backlog-ops mode admission-quiet-dry, scripts/admission-quiet.ts,
 * docs/backlog-ops-workflow.md "Admission quiet (admission-quiet-dry)"). It automates the manual queue-drained check.
 * It is NOT a cutover fence: no finite set of snapshots can prove that a writer on an older Worker version has
 * finished, and it does not fence one. The durable producer fence is the per-org fence-authority marker the chain
 * writes next (marker-dry/-execute) with marker-execute's own attestations. PASS means "quiet was observed over the
 * window", never "drained forever"; the summary says so (gate "quiet_observation", guarantee observed_*). That the
 * stop exists, covers the scope and stays in force is the credential step's (admission-stop.ts).
 *
 * Order of observations (stop_at is the stop deploy's live-readback createdOn, never typed):
 *   SQL 1    at T0 = max(now, stop_at + ADMISSION_QUIET_SETTLE_MS);   LIST 1   every scoped org's S3 admission inbox;
 *   ...      at least quiet seconds after SQL 1 COMPLETED (measured, recorded, refused if short);
 *   SQL 2;   LIST 2;   SQL 3;   LIST 3.
 * Every SQL read is the same full read (below); every LIST counts each org's pending inbox objects. What the order
 * covers: an async admission is an inbox object first, then a claim in SQL (an attempt row, a batch claim), and only
 * after its outcome a tombstone. An admission whose object existed before LIST 2 is either pending at LIST 2 (counted)
 * or, if already tombstoned, claimed before LIST 2 and so seen by SQL 3 as a change against SQL 1 and SQL 2. LIST 3
 * moves the boundary of the observation to the end of the run: anything still pending then fails. An admission whose
 * object appeared after LIST 2 and was claimed and tombstoned before LIST 3 is not observed: that is the limit of a
 * point-in-time observation, and the stop (admission-stop.ts) and the marker are what prevent it.
 *
 * Each SQL read is its own connection (bounded connect) and one transaction: BEGIN ISOLATION LEVEL REPEATABLE READ READ
 * ONLY, SHOW transaction_read_only must be `on`, SET LOCAL statement_timeout (bounded) and lock_timeout, the snapshot's
 * now(), per-org aggregates over sessions.ingest_batches, ingest_claim_attempts, ingest_buffer_outbox and
 * ingest_stage_intents (each by an org-leading index), ROLLBACK always. The inbox LIST (async-admission.ts
 * pendingAdmissions under `<root>/.admission-inbox/<org>/`) counts every untombstoned attempt object at ANY age (no
 * clock comparison). A listing error refuses the run (admission_quiet_inbox_<store code>); it is never skipped.
 *
 * Direct-path attempts. A direct upload becomes the same kind of attempt object (upload-admission.ts promoteUpload ->
 * enqueueAdmission). By DEFAULT every pending attempt counts, direct-path ones included, exactly as before: a pointer
 * from a status object proves where an attempt came from, not that nothing can claim it. Direct-path attempts are
 * credited (left out of `inbox`) only when the run is given trusted evidence that they cannot be claimed before the
 * marker: a direct-fence ATTESTATION on stdin (checkDirectFenceAttestation; built by the caller from a read-back of
 * the deployment's config, never typed). It must bind every claimer role (admission, replay, shepherd) to the S3
 * ledger with fenceAuthority "required" and the await-authority deferral on; name exactly the run's orgs; carry the
 * deployment's id and digest; and be fresh. Missing: nothing is credited. Invalid: the run refuses with a closed code
 * (admission_quiet_attest_shape / _claimers / _sql / _mixed / _unfenced / _scope / _stale). With a valid attestation
 * each LIST also reads the org's fence-authority marker and the deployment-wide one (ledger-s3.ts keys): a marker
 * present fails the org (fence_marker_present: the deferral no longer holds). The summary records the attested
 * deployment (direct_fence), and marker-execute re-checks it against the live deployment before the write
 * (backlog-ops.ts checkMarkerQuietReceipt), so a deployment change between quiet and the marker refuses.
 *
 * Classifying (attested runs only). An attempt is direct-path only when a `handed_off` upload status object
 * (`…/v1/ws=<ws>/m=srv_<uh>/u=<sha256>.json`) in the SAME workspace names exactly its key, and that key is the one
 * handOff wrote: `…/v1/ws=<ws>/m=srv_<32 hex>/r=<the status's receipt hex>/a=<the status's receivedAtMs>-<nonce>…`
 * (the status lives in the user's dir, the attempt in the user-and-origin machine dir, so the m= segments differ by
 * design). A status whose key fails that check, or that is not a valid status, is `inbox_unlinked` and fails the org
 * (inbox_direct_unlinked); a consistent status naming another (finished) attempt is neutral. Status objects are listed
 * AFTER the attempts (promoteUpload writes the status first), per workspace with a pending attempt, only those modified
 * no earlier than ADMISSION_QUIET_STATUS_MARGIN_MS before that workspace's own oldest pending attempt; each is at most
 * UPLOAD_STATUS_MAX_BYTES (larger refuses: admission_quiet_status_too_large; read incrementally and cancelled at the first byte past it), at most ADMISSION_QUIET_MAX_STATUS_KEYS kept across all workspaces, every workspace listed before any read (admission_quiet_status_cap; pending keys likewise, admission_quiet_pending_cap), read ADMISSION_QUIET_STATUS_CONCURRENCY at
 * a time, and the run's budget is checked on every page and read (admission_quiet_budget). A store error refuses
 * (admission_quiet_status_<code>, admission_quiet_marker_<code>). The reads use the read role's existing s3:GetObject
 * under the key root.
 *
 * A finisher is a batch claimed before stop_at whose commit, outbox row and stage intents all date from before
 * stop_at + ADMISSION_QUIET_SETTLE_MS. A batch is STALE when claimed before stop_at - 24 h (a fixed cutoff, so the
 * reads compare) and RECENT otherwise. Commit visibility is judged by the persisted committed SET across snapshots,
 * never by comparing committed_at (a transaction-start time) with a snapshot time.
 *
 * Per org, PASS iff (most serious first; the first failing rule is the org's `reason`):
 *   claim_after_stop      no batch claimed at or after stop_at (any read);
 *   commit_after_stop     every batch committed at or after stop_at was claimed before it;
 *   finisher_late         no batch claimed before stop_at committed at or after stop_at + settle;
 *   stale_batch_active    no stale batch shows activity after stop_at: a commit, an outbox row or stage intent created
 *                         after stop_at (any read), or a change in its claim-attempt set across the reads;
 *   commit_after_read1    the committed set is identical in all three reads;
 *   fence_marker_present  attested runs: no fence-authority marker (the org's or the deployment-wide) at any LIST;
 *   inbox_direct_unlinked attested runs: no inconsistent or invalid status object (header, "Classifying") at any LIST;
 *   inbox_pending         no pending admission inbox object at LIST 1, LIST 2 or LIST 3, except, in an attested run,
 *                         direct-path ones (reported as inbox_direct_r1..r3);
 *   batches_moved         the batch set (key, state, claimed_at, committed_at) is identical in all three reads;
 *   outbox_moved          the outbox row set (key, created_at) is identical in all three reads;
 *   stage_moved           the stage intent set (stage_token, created_at) is identical in all three reads;
 *   attempts_moved        the claim attempt set (claim_token) is identical in all three reads;
 *   activity_after_stop   no outbox row or stage intent created at or after stop_at, except a finisher's created before
 *                         stop_at + settle (any read);
 *   uncommitted_recent    no recent batch still uncommitted (SQL 3).
 * A stale uncommitted batch with no activity is reported (stale_uncommitted), never failed.
 *
 * What a PASS observed (`guarantee`, per org and for the run, the weakest wins): observed_quiet (no finisher, no stale
 * uncommitted batch), observed_quiet_settle (finishers, all inside the settle window: claim attempts carry no creation
 * time and a resume keeps the batch's first claimed_at, so a resume that started and finished inside those 60 s looks
 * the same as an in-flight finisher), observed_quiet_with_stale (stale uncommitted batches present, inactive while
 * observed), observed_quiet_direct_waiting (attested runs: direct-path attempts pending, waiting for the marker; quiet
 * observed for every other path; the weakest). finishers_multi_attempt counts finisher batches with more than one claim attempt.
 *
 * The output is counts, booleans, codes and epoch-ms times only: orgs are keyed org_1..org_n in the sorted scope order,
 * never by id; fingerprints are compared in-process and never emitted; no id, key or URL reaches stdout or a log. Exit 0
 * on pass, 1 on fail; any error is {"refused": <closed code>}, exit 1.
 */
import { presenceClientOptions } from "./session-presence.ts";
import { pendingAdmissions } from "./async-admission.ts";
import { isObjectStoreError, objectKey, type ObjectStore } from "../shared/vendor.ts";
import { UPLOAD_STATUS_KEY, UPLOAD_STATUS_MAX_BYTES, uploadStatusLink } from "./upload-admission.ts";
import { fenceAuthorityKey, orgFenceAuthorityKey } from "./ledger-s3.ts";

export interface QuietSql {
  query(text: string, params?: unknown[]): Promise<{ rows: Array<Record<string, unknown>> }>;
}
export type QuietClient = QuietSql & { end?: () => Promise<unknown> };

const ORG_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u;
const REGION = /^[a-z]{2}(-gov)?-[a-z]+-[0-9]$/u;
export const ADMISSION_QUIET_MAX_ORGS = 64;
export const ADMISSION_QUIET_MIN_SECONDS = 300;
export const ADMISSION_QUIET_MAX_SECONDS = 1800;
/** SQL 1 is never before stop_at plus this, and a finisher's activity must predate it. */
export const ADMISSION_QUIET_SETTLE_MS = 60_000;
export const ADMISSION_QUIET_MIN_TIMEOUT_MS = 1000;
export const ADMISSION_QUIET_MAX_TIMEOUT_MS = 600000;
export const ADMISSION_QUIET_LOCK_TIMEOUT_MS = 5000;
/** A connect that has not completed in this long refuses (admission_quiet_connect_timeout). */
export const ADMISSION_QUIET_CONNECT_TIMEOUT_MS = 30_000;
/** The whole run may take the settle wait plus the quiet window plus this (admission_quiet_budget). */
export const ADMISSION_QUIET_BUDGET_SLACK_MS = 15 * 60 * 1000;
/** A stop_at further in the future than this is refused (it cannot be a readback of a finished deploy). */
export const ADMISSION_QUIET_FUTURE_SKEW_MS = 10 * 60 * 1000;
/** A batch claimed before stop_at minus this is stale (reported unless active); one claimed later is recent. */
export const ADMISSION_QUIET_STALE_MS = 24 * 60 * 60 * 1000;
/** The inbox's key root (the Locker bucket's tenant root, as fence-authority-marker.ts MARKER_KEY_ROOT). */
export const ADMISSION_QUIET_KEY_ROOT = "96bulls";

const fail = (code: string): never => { throw new Error(code); };

/** epoch ms of a timestamptz expression, or null. */
const ms = (expr: string) => `floor(extract(epoch FROM ${expr}) * 1000)::bigint`;
/** One row per scoped org, in scope order: $1::text[] (sorted orgs), ord 1..n. */
const perOrg = (lateral: string) =>
  `SELECT o.ord::int AS ord, c.* FROM unnest($1::text[]) WITH ORDINALITY AS o(org_id, ord) CROSS JOIN LATERAL (${lateral}) AS c ORDER BY o.ord`;
/** An order-independent fingerprint of a row set: the sum of 64-bit hashes of each row's identity text, as text. */
const fp = (identity: string, filter = "") => `coalesce(sum(hashtextextended((${identity})::text, 0)::numeric)${filter}, 0)::text`;
/** A finisher's batch for a row created at or after stop_at ($2): claimed before stop_at, committed, the row before stop_at + settle ($3). */
const finisherRow = (alias: string) => `${alias}.created_at < $3::timestamptz AND EXISTS (SELECT 1 FROM sessions.ingest_batches AS f
      WHERE f.org_id = ${alias}.org_id AND f.workspace_id = ${alias}.workspace_id AND f.origin_id = ${alias}.origin_id AND f.batch_id = ${alias}.batch_id
        AND f.claimed_at < $2::timestamptz AND f.committed_at IS NOT NULL)`;

/** The snapshot's own time (the first statement after the SET LOCALs, so it is the snapshot's transaction). */
export const ADMISSION_QUIET_NOW_SQL = `SELECT ${ms("now()")} AS now_ms`;
/** A row of `alias`'s batch (stage intents and outbox share its key) created at or after stop_at ($2). */
const batchRowAfterStop = (table: string, alias: string) => `EXISTS (SELECT 1 FROM sessions.${table} AS r
      WHERE r.org_id = ${alias}.org_id AND r.workspace_id = ${alias}.workspace_id AND r.origin_id = ${alias}.origin_id AND r.batch_id = ${alias}.batch_id
        AND r.created_at >= $2::timestamptz)`;
/** The claim attempts of `alias`'s batch, fingerprinted (ingest_claim_attempts_batch_idx). */
const batchAttemptsFp = (alias: string) => `(SELECT coalesce(sum(hashtextextended(a.claim_token::text, 0)::numeric), 0) FROM sessions.ingest_claim_attempts AS a
      WHERE a.org_id = ${alias}.org_id AND a.workspace_id = ${alias}.workspace_id AND a.origin_id = ${alias}.origin_id AND a.batch_id = ${alias}.batch_id)`;
/** A stale batch ($4 = stop_at - 24 h) that is uncommitted or committed at or after stop_at: the only ones whose activity is checked. */
const STALE_OPEN = `x.claimed_at < $4::timestamptz AND (x.committed_at IS NULL OR x.committed_at >= $2::timestamptz)`;
/**
 * ingest_batches of each org (PK (org_id, workspace_id, origin_id, batch_id): the org's prefix range). $2 is stop_at,
 * $3 stop_at + settle, $4 the stale cutoff. committed_at IS NULL is the `pending` state. The correlated reads
 * (finishers_multi_attempt, stale_active, stale_attempts_fp) run only for the finisher or stale-open rows their FILTER
 * admits (the filter is evaluated before the aggregate's argument).
 */
export const ADMISSION_QUIET_BATCHES_SQL = perOrg(`
  SELECT (count(*) FILTER (WHERE x.claimed_at >= $2::timestamptz))::bigint AS claims_after_stop,
         (count(*) FILTER (WHERE x.committed_at >= $2::timestamptz))::bigint AS commits_after_stop,
         (count(*) FILTER (WHERE x.claimed_at < $2::timestamptz AND x.committed_at >= $2::timestamptz))::bigint AS inflight_finishers,
         (count(*) FILTER (WHERE x.claimed_at < $2::timestamptz AND x.committed_at >= $3::timestamptz))::bigint AS late_finishers,
         (count(*) FILTER (WHERE x.claimed_at < $2::timestamptz AND x.committed_at >= $2::timestamptz
            AND (SELECT count(*) FROM sessions.ingest_claim_attempts AS a WHERE a.org_id = x.org_id AND a.workspace_id = x.workspace_id
                   AND a.origin_id = x.origin_id AND a.batch_id = x.batch_id) > 1))::bigint AS finishers_multi_attempt,
         (count(*) FILTER (WHERE x.committed_at IS NULL AND x.claimed_at >= $4::timestamptz))::bigint AS uncommitted_recent,
         (count(*) FILTER (WHERE x.committed_at IS NULL AND x.claimed_at < $4::timestamptz))::bigint AS stale_uncommitted,
         (count(*) FILTER (WHERE ${STALE_OPEN} AND (x.committed_at IS NOT NULL
            OR ${batchRowAfterStop("ingest_stage_intents", "x")} OR ${batchRowAfterStop("ingest_buffer_outbox", "x")})))::bigint AS stale_active,
         coalesce(sum(${batchAttemptsFp("x")}) FILTER (WHERE x.committed_at IS NULL AND x.claimed_at < $4::timestamptz), 0)::text AS stale_attempts_fp,
         (count(*) FILTER (WHERE x.committed_at IS NOT NULL))::bigint AS committed,
         ${fp("x.workspace_id, x.origin_id, x.batch_id, x.state, x.committed_at", " FILTER (WHERE x.committed_at IS NOT NULL)")} AS committed_fp,
         ${fp("x.workspace_id, x.origin_id, x.batch_id, x.state, x.claimed_at, x.committed_at")} AS batches_fp,
         ${ms("greatest(max(x.claimed_at), max(x.committed_at))")} AS last_ms
    FROM sessions.ingest_batches AS x WHERE x.org_id = o.org_id`);
/** ingest_buffer_outbox rows of each org (PK org prefix): identity = PK and created_at. */
export const ADMISSION_QUIET_OUTBOX_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${ms("max(x.created_at)")} AS last_ms,
         ${fp("x.workspace_id, x.origin_id, x.batch_id, x.created_at")} AS fp,
         (count(*) FILTER (WHERE x.created_at >= $2::timestamptz AND NOT (${finisherRow("x")})))::bigint AS after_stop
    FROM sessions.ingest_buffer_outbox AS x WHERE x.org_id = o.org_id`);
/** ingest_stage_intents rows of each org (ingest_stage_intents_org_id_idx): identity = stage_token and created_at. */
export const ADMISSION_QUIET_STAGES_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${ms("max(x.created_at)")} AS last_ms,
         ${fp("x.stage_token, x.created_at")} AS fp,
         (count(*) FILTER (WHERE x.created_at >= $2::timestamptz AND NOT (${finisherRow("x")})))::bigint AS after_stop
    FROM sessions.ingest_stage_intents AS x WHERE x.org_id = o.org_id`);
/** ingest_claim_attempts of each org (ingest_claim_attempts_batch_idx org prefix): identity = claim_token. */
export const ADMISSION_QUIET_ATTEMPTS_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${fp("x.claim_token")} AS fp
    FROM sessions.ingest_claim_attempts AS x WHERE x.org_id = o.org_id`);

/** One org in one SQL read (and the LIST after it: `inbox`). */
export interface QuietOrgRead {
  claims_after_stop: number; commits_after_stop: number; inflight_finishers: number; late_finishers: number; finishers_multi_attempt: number;
  uncommitted_recent: number; stale_uncommitted: number; stale_active: number; stale_attempts_fp: string;
  committed: number; committed_fp: string; batches_fp: string; attempts: number; attempts_fp: string;
  outbox: number; outbox_fp: string; outbox_after_stop: number;
  stage: number; stage_fp: string; stage_after_stop: number;
  /**
   * The LIST after it (admissionQuietInbox): pending attempts that count, credited direct-path ones (attested runs
   * only), inconsistent status objects, and 1 when a fence-authority marker was present (attested runs only).
   */
  inbox: number; inbox_direct: number; inbox_unlinked: number; marker_present: number;
  last_activity_ms: number | null;
}
export interface QuietRead { nowMs: number; orgs: QuietOrgRead[] }

const count = (v: unknown): number => {
  const n = typeof v === "string" && /^[0-9]{1,16}$/u.test(v) ? Number(v) : v;
  if (typeof n !== "number" || !Number.isSafeInteger(n) || n < 0) fail("admission_quiet_count_shape");
  return n as number;
};
const time = (v: unknown): number | null => (v === null || v === undefined ? null : count(v));
const print = (v: unknown): string => {
  if (typeof v !== "string" || !/^-?[0-9]{1,40}$/u.test(v)) fail("admission_quiet_count_shape");
  return v as string;
};

/** One SQL read: one REPEATABLE READ READ ONLY transaction, always rolled back. Rows by org position (0-based); the inbox counts are 0 until the caller lists them. */
export async function admissionQuietRead(sql: QuietSql, orgs: readonly string[], stopAtMs: number, statementTimeoutMs: number): Promise<QuietRead> {
  const orgParam = [...orgs], stopParam = new Date(stopAtMs).toISOString(), settleParam = new Date(stopAtMs + ADMISSION_QUIET_SETTLE_MS).toISOString(),
    staleParam = new Date(stopAtMs - ADMISSION_QUIET_STALE_MS).toISOString();
  await sql.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  try {
    const ro = await sql.query("SHOW transaction_read_only");
    if (ro.rows[0]?.transaction_read_only !== "on") fail("admission_quiet_not_read_only");
    await sql.query(`SET LOCAL statement_timeout = ${statementTimeoutMs}`);
    await sql.query(`SET LOCAL lock_timeout = ${ADMISSION_QUIET_LOCK_TIMEOUT_MS}`);
    const nowMs = count((await sql.query(ADMISSION_QUIET_NOW_SQL)).rows[0]?.now_ms);
    const rows = async (text: string, params: unknown[]) => {
      const r = (await sql.query(text, params)).rows;
      if (r.length !== orgs.length || r.some((row, i) => Number(row.ord) !== i + 1)) fail("admission_quiet_row_shape");
      return r;
    };
    const timed = [orgParam, stopParam, settleParam];
    const batches = await rows(ADMISSION_QUIET_BATCHES_SQL, [...timed, staleParam]);
    const attempts = await rows(ADMISSION_QUIET_ATTEMPTS_SQL, [orgParam]);
    const outbox = await rows(ADMISSION_QUIET_OUTBOX_SQL, timed);
    const stages = await rows(ADMISSION_QUIET_STAGES_SQL, timed);
    return { nowMs, orgs: orgs.map((_, i): QuietOrgRead => {
      const b = batches[i]!, a = attempts[i]!, o = outbox[i]!, s = stages[i]!;
      const times = [time(b.last_ms), time(o.last_ms), time(s.last_ms)].filter((t): t is number => t !== null);
      return {
        claims_after_stop: count(b.claims_after_stop), commits_after_stop: count(b.commits_after_stop), inflight_finishers: count(b.inflight_finishers),
        late_finishers: count(b.late_finishers), finishers_multi_attempt: count(b.finishers_multi_attempt), uncommitted_recent: count(b.uncommitted_recent),
        stale_uncommitted: count(b.stale_uncommitted), stale_active: count(b.stale_active), stale_attempts_fp: print(b.stale_attempts_fp),
        committed: count(b.committed), committed_fp: print(b.committed_fp), batches_fp: print(b.batches_fp),
        attempts: count(a.n), attempts_fp: print(a.fp),
        outbox: count(o.n), outbox_fp: print(o.fp), outbox_after_stop: count(o.after_stop),
        stage: count(s.n), stage_fp: print(s.fp), stage_after_stop: count(s.after_stop), inbox: 0, inbox_direct: 0, inbox_unlinked: 0, marker_present: 0,
        last_activity_ms: times.length ? Math.max(...times) : null,
      };
    }) };
  } finally {
    await sql.query("ROLLBACK").catch(() => undefined);
  }
}

/** One org's pending admission inbox at one LIST (header, "Classifying"). */
export interface QuietInboxCount { inbox: number; inbox_direct: number; inbox_unlinked: number; marker_present: number }
export interface QuietInboxOptions {
  /** Attested runs only: classify direct-path attempts and read the fence-authority markers. Otherwise every attempt counts. */
  classify: boolean;
  /** The run's deadline (tool clock, epoch ms): checked on every page and read (admission_quiet_budget). */
  deadlineMs?: number;
  now?: () => number;
}

/** How far before a workspace's oldest pending attempt a status object may have been written (clock skew). */
export const ADMISSION_QUIET_STATUS_MARGIN_MS = 60 * 60 * 1000;
/** Status object reads in flight at once, per LIST. */
export const ADMISSION_QUIET_STATUS_CONCURRENCY = 8;
/** Attested runs: the most pending attempt keys kept for one org's LIST (more refuses: admission_quiet_pending_cap). */
export const ADMISSION_QUIET_MAX_PENDING_KEYS = 20_000;
/** Attested runs: the most status keys kept to read for one org's LIST (more refuses: admission_quiet_status_cap). */
export const ADMISSION_QUIET_MAX_STATUS_KEYS = 20_000;

/**
 * A body read incrementally, at most `max` bytes: at the first byte past it the stream is cancelled and the read
 * refuses (admission_quiet_status_too_large), so an oversized object is never buffered whole.
 */
export async function readCapped(body: ReadableStream<Uint8Array>, max: number): Promise<Uint8Array> {
  const reader = body.getReader(), parts: Uint8Array[] = [];
  let n = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      n += value.length;
      if (n > max) { await reader.cancel().catch(() => undefined); fail("admission_quiet_status_too_large"); }
      parts.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const out = new Uint8Array(n);
  let o = 0;
  for (const p of parts) { out.set(p, o); o += p.length; }
  return out;
}
const ATTEMPT_MS = /\/a=([0-9]{15})-[0-9a-f]{16}\.ndjson\.zst$/u;
const storeCode = (e: unknown) => String((e as { code: string }).code).replace(/[^a-z0-9_]/gu, "_").slice(0, 20);
const storeFail = (prefix: string, e: unknown): never => {
  if (isObjectStoreError(e)) fail(`admission_quiet_${prefix}_${storeCode(e)}`);
  throw e;
};

/**
 * Pending admission inbox objects of one org (async-admission.ts pendingAdmissions): every untombstoned attempt object
 * under `<root>/.admission-inbox/<org>/`, at ANY age: olderThanMs is -Infinity, so no lastModified (however far ahead of
 * this clock) is ever skipped. Unclassified (the default), every one counts in `inbox`. Classified (an attested run,
 * header): the markers are read, and `inbox_direct` counts the attempts a consistent `handed_off` status in the same
 * workspace names, `inbox` the rest, `inbox_unlinked` the inconsistent or invalid status objects. A store error refuses
 * with its closed code.
 */
export async function admissionQuietInbox(store: ObjectStore, org: string, opts: QuietInboxOptions = { classify: false }): Promise<QuietInboxCount> {
  if (!ORG_UUID.test(org)) fail("admission_quiet_args");
  const now = opts.now ?? Date.now;
  const budget = () => { if (opts.deadlineMs !== undefined && now() > opts.deadlineMs) fail("admission_quiet_budget"); };
  // Unattested: a streaming count, no key kept (as before). Attested: the keys, at most ADMISSION_QUIET_MAX_PENDING_KEYS.
  const pending: string[] = [];
  let total = 0;
  try {
    for await (const m of pendingAdmissions(store, ADMISSION_QUIET_KEY_ROOT, { nowMs: 0, olderThanMs: Number.NEGATIVE_INFINITY, orgId: org, onPage: budget })) {
      total++;
      if (!opts.classify) continue;
      if (pending.length >= ADMISSION_QUIET_MAX_PENDING_KEYS) fail("admission_quiet_pending_cap");
      pending.push(m.key);
    }
  } catch (e) {
    storeFail("inbox", e);
  }
  if (!opts.classify) return { inbox: total, inbox_direct: 0, inbox_unlinked: 0, marker_present: 0 };
  // The marker, the org's own or the deployment-wide one: either lets claims through, so the deferral no longer holds.
  let marker = 0;
  for (const key of [orgFenceAuthorityKey(ADMISSION_QUIET_KEY_ROOT, org), fenceAuthorityKey(ADMISSION_QUIET_KEY_ROOT)]) {
    budget();
    try { if ((await store.head(objectKey(key))) !== undefined) marker = 1; } catch (e) { storeFail("marker", e); }
  }
  if (pending.length === 0) return { inbox: 0, inbox_direct: 0, inbox_unlinked: 0, marker_present: marker };
  const orgPrefix = `${ADMISSION_QUIET_KEY_ROOT}/.admission-inbox/${org}/`;
  // Per workspace with a pending attempt: its own oldest received time (the attempt key's a=<ms>), never the org's.
  const oldest = new Map<string, number>();
  for (const key of pending) {
    const ws = /^v1\/(ws=[^/]+)\//u.exec(key.slice(orgPrefix.length));
    if (!ws) continue;
    const ms = ATTEMPT_MS.exec(key), t = ms ? Number(ms[1]) : Number.NEGATIVE_INFINITY;
    oldest.set(ws[1]!, Math.min(oldest.get(ws[1]!) ?? Number.POSITIVE_INFINITY, t));
  }
  const linked = new Set<string>();
  let unlinked = 0, retained = 0;
  // First every workspace's candidate status keys, the cap counted across them all; only then any read, so an
  // overflow in a later workspace refuses before a single GET.
  const work: Array<{ own: RegExp; keys: string[] }> = [];
  for (const [ws, first] of [...oldest].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
    const prefix = `${orgPrefix}v1/${ws}/`, since = first - ADMISSION_QUIET_STATUS_MARGIN_MS;
    const keys: string[] = [];
    let cursor: string | undefined;
    do {
      budget();
      let page;
      try { page = await store.list(objectKey(prefix.slice(0, -1)), cursor); } catch (e) { return storeFail("inbox", e); }
      for (const item of page.items) {
        const key = String(item.key);
        if (!key.startsWith(prefix) || !UPLOAD_STATUS_KEY.test(key) || item.lastModified.getTime() < since) continue;
        if (item.size > UPLOAD_STATUS_MAX_BYTES) fail("admission_quiet_status_too_large");
        if (++retained > ADMISSION_QUIET_MAX_STATUS_KEYS) fail("admission_quiet_status_cap");
        keys.push(key);
      }
      cursor = page.nextCursor;
    } while (cursor);
    // The attempt key handOff wrote for a status in THIS workspace: its machine dir, its receipt, its received time.
    work.push({ keys, own: new RegExp(`^${prefix.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&")}m=srv_[0-9a-f]{32}/r=([0-9a-f]{64})/a=([0-9]{15})-[0-9a-f]{16}\\.ndjson\\.zst$`, "u") });
  }
  for (const { own, keys: candidates } of work) {
    let next = 0;
    const worker = async () => {
      while (next < candidates.length) {
        const key = candidates[next++]!;
        budget();
        let raw: Uint8Array;
        try { raw = await readCapped((await store.getObject(objectKey(key))).body, UPLOAD_STATUS_MAX_BYTES); } catch (e) {
          // Gone since the listing: it names nothing now (an attempt it named stays counted, the safe side).
          if (isObjectStoreError(e, "not_found")) continue;
          return storeFail("status", e);
        }
        const link = uploadStatusLink(raw);
        if (link === null) { unlinked++; continue; }
        if (link.state !== "handed_off") continue;
        const m = own.exec(link.inboxKey);
        if (!m || m[1] !== link.receiptId.slice(4) || Number(m[2]) !== link.receivedAtMs) { unlinked++; continue; }
        linked.add(link.inboxKey);
      }
    };
    await Promise.all(Array.from({ length: Math.min(ADMISSION_QUIET_STATUS_CONCURRENCY, candidates.length) }, worker));
    budget();   // after the last read too: a slow final GET never passes the deadline unnoticed
  }
  const direct = pending.filter((k) => linked.has(k)).length;
  return { inbox: pending.length - direct, inbox_direct: direct, inbox_unlinked: unlinked, marker_present: marker };
}

/** The claimer roles a direct-fence attestation must bind, every one (header). */
export const DIRECT_FENCE_CLAIMER_ROLES = ["admission", "replay", "shepherd"] as const;
/** How old a direct-fence attestation may be when the run starts (and how far ahead: ADMISSION_QUIET_FUTURE_SKEW_MS). */
export const ADMISSION_QUIET_ATTEST_MAX_AGE_MS = 15 * 60 * 1000;
export interface DirectFenceAttestation {
  v: 1; kind: "direct_fence_attestation"; source: "deployment_readback"; read_at_ms: number;
  deployment: { id: string; digest: string };
  orgs: string[];
  claimers: Array<{ role: (typeof DIRECT_FENCE_CLAIMER_ROLES)[number]; ledger: "s3" | "sql"; fence_authority: "required" | "off"; await_authority: boolean }>;
}
const keysAre = (o: unknown, keys: string): o is Record<string, unknown> =>
  !!o && typeof o === "object" && !Array.isArray(o) && Object.keys(o).sort().join(",") === keys;

/**
 * A direct-fence attestation (header), checked against the run's sorted orgs at `nowMs`. Most basic first:
 * admission_quiet_attest_shape (not exactly the shape), _claimers (not exactly one of each role), _sql (every claimer on
 * the SQL ledger), _mixed (some on SQL, some on S3), _unfenced (on S3 without fenceAuthority required and the deferral
 * on), _scope (not exactly the run's orgs), _stale (older than ADMISSION_QUIET_ATTEST_MAX_AGE_MS, or ahead of the clock).
 */
export function checkDirectFenceAttestation(v: unknown, orgs: readonly string[], nowMs: number): DirectFenceAttestation {
  if (!keysAre(v, "claimers,deployment,kind,orgs,read_at_ms,source,v") || v.v !== 1 || v.kind !== "direct_fence_attestation" ||
      v.source !== "deployment_readback" || typeof v.read_at_ms !== "number" || !Number.isSafeInteger(v.read_at_ms) || v.read_at_ms <= 0 ||
      !keysAre(v.deployment, "digest,id") || typeof v.deployment.id !== "string" || !/^[a-z][a-z0-9_]{0,39}$/u.test(v.deployment.id) ||
      typeof v.deployment.digest !== "string" || !/^[0-9a-f]{64}$/u.test(v.deployment.digest) ||
      !Array.isArray(v.orgs) || v.orgs.length > ADMISSION_QUIET_MAX_ORGS || !v.orgs.every((o) => typeof o === "string" && ORG_UUID.test(o)) ||
      !Array.isArray(v.claimers) || v.claimers.length > 16 || !v.claimers.every((c) => keysAre(c, "await_authority,fence_authority,ledger,role") &&
        typeof c.role === "string" && (c.ledger === "s3" || c.ledger === "sql") && (c.fence_authority === "required" || c.fence_authority === "off") &&
        typeof c.await_authority === "boolean"))
    fail("admission_quiet_attest_shape");
  const a = v as unknown as DirectFenceAttestation;
  // Exactly one entry per role, each a member of the enum (never a combined, duplicate, unknown or missing role).
  const roles = a.claimers.map((c) => c.role);
  if (roles.length !== DIRECT_FENCE_CLAIMER_ROLES.length || new Set(roles).size !== roles.length ||
      !roles.every((r) => (DIRECT_FENCE_CLAIMER_ROLES as readonly string[]).includes(r)))
    fail("admission_quiet_attest_claimers");
  const sql = a.claimers.filter((c) => c.ledger === "sql").length;
  if (sql === a.claimers.length) fail("admission_quiet_attest_sql");
  if (sql !== 0) fail("admission_quiet_attest_mixed");
  if (a.claimers.some((c) => c.fence_authority !== "required" || c.await_authority !== true)) fail("admission_quiet_attest_unfenced");
  if ([...a.orgs].sort().join(",") !== [...orgs].join(",") || new Set(a.orgs).size !== a.orgs.length) fail("admission_quiet_attest_scope");
  if (nowMs - a.read_at_ms > ADMISSION_QUIET_ATTEST_MAX_AGE_MS || a.read_at_ms - nowMs > ADMISSION_QUIET_FUTURE_SKEW_MS) fail("admission_quiet_attest_stale");
  return a;
}

/** The first failing rule of an org, most serious first; `none` when it passes. */
export const ADMISSION_QUIET_REASONS = ["none", "claim_after_stop", "commit_after_stop", "finisher_late", "stale_batch_active", "commit_after_read1",
  "fence_marker_present", "inbox_direct_unlinked", "inbox_pending", "batches_moved", "outbox_moved", "stage_moved", "attempts_moved", "activity_after_stop", "uncommitted_recent"] as const;
export type AdmissionQuietReason = (typeof ADMISSION_QUIET_REASONS)[number];
/** What the summary is: an observation, never a fence (header). */
export const ADMISSION_QUIET_GATE = "quiet_observation";
/** What was observed (header), weakest last. */
export const ADMISSION_QUIET_GUARANTEES = ["observed_quiet", "observed_quiet_settle", "observed_quiet_with_stale", "observed_quiet_direct_waiting"] as const;
export type AdmissionQuietGuarantee = (typeof ADMISSION_QUIET_GUARANTEES)[number];

export interface AdmissionQuietOrgResult {
  verdict: "pass" | "fail"; reason: AdmissionQuietReason; guarantee: AdmissionQuietGuarantee;
  claims_after_stop: number; commits_after_stop: number; inflight_finishers: number; late_finishers: number; finishers_multi_attempt: number;
  committed_r1: number; committed_r2: number; committed_r3: number; committed_same: boolean; commits_after_read1: number; batches_same: boolean;
  inbox_r1: number; inbox_r2: number; inbox_r3: number;
  inbox_direct_r1: number; inbox_direct_r2: number; inbox_direct_r3: number; inbox_unlinked: number; marker_present: number;
  outbox_r1: number; outbox_r2: number; outbox_r3: number; outbox_same: boolean;
  stage_r1: number; stage_r2: number; stage_r3: number; stage_same: boolean;
  attempts_r1: number; attempts_r2: number; attempts_r3: number; attempts_same: boolean;
  activity_after_stop: number; stale_active: number; stale_attempts_same: boolean;
  uncommitted_recent: number; stale_uncommitted: number; last_activity_ms: number | null;
}

/** Every one of `rs` has the same `count` and `fp` (a row set unchanged across the reads). */
const sameSet = (rs: readonly QuietOrgRead[], count: keyof QuietOrgRead, fp: keyof QuietOrgRead) =>
  rs.every((r) => r[count] === rs[0]![count] && r[fp] === rs[0]![fp]);

/** The verdict of one org from SQL 1, SQL 2 and SQL 3 with their LISTs (pure; the rules in the header). */
export function admissionQuietOrgVerdict(r1: QuietOrgRead, r2: QuietOrgRead, r3: QuietOrgRead): AdmissionQuietOrgResult {
  const all = [r1, r2, r3], max = (k: keyof QuietOrgRead) => Math.max(...all.map((r) => r[k] as number));
  const claims = max("claims_after_stop"), late = max("late_finishers"), staleActive = max("stale_active");
  const staleAttemptsSame = all.every((r) => r.stale_attempts_fp === r1.stale_attempts_fp);
  const committedSame = sameSet(all, "committed", "committed_fp");
  const batchesSame = all.every((r) => r.batches_fp === r1.batches_fp);
  const outboxSame = sameSet(all, "outbox", "outbox_fp"), stageSame = sameSet(all, "stage", "stage_fp"), attemptsSame = sameSet(all, "attempts", "attempts_fp");
  const activity = Math.max(...all.map((r) => r.outbox_after_stop + r.stage_after_stop));
  const reason: AdmissionQuietReason = claims !== 0 ? "claim_after_stop"
    : all.some((r) => r.commits_after_stop !== r.inflight_finishers) ? "commit_after_stop"
    : late !== 0 ? "finisher_late"
    : staleActive !== 0 || !staleAttemptsSame ? "stale_batch_active"
    : !committedSame ? "commit_after_read1"
    : all.some((r) => r.marker_present !== 0) ? "fence_marker_present"
    : all.some((r) => r.inbox_unlinked !== 0) ? "inbox_direct_unlinked"
    : all.some((r) => r.inbox !== 0) ? "inbox_pending"
    : !batchesSame ? "batches_moved"
    : !outboxSame ? "outbox_moved"
    : !stageSame ? "stage_moved"
    : !attemptsSame ? "attempts_moved"
    : activity !== 0 ? "activity_after_stop"
    : r3.uncommitted_recent !== 0 ? "uncommitted_recent"
    : "none";
  const stale = max("stale_uncommitted"), finishers = max("inflight_finishers"), direct = max("inbox_direct");
  const last = all.map((r) => r.last_activity_ms).filter((t): t is number => t !== null);
  return {
    verdict: reason === "none" ? "pass" : "fail", reason,
    guarantee: direct !== 0 ? "observed_quiet_direct_waiting" : stale !== 0 ? "observed_quiet_with_stale" : finishers !== 0 ? "observed_quiet_settle" : "observed_quiet",
    claims_after_stop: claims, commits_after_stop: r3.commits_after_stop, inflight_finishers: r3.inflight_finishers, late_finishers: late,
    finishers_multi_attempt: max("finishers_multi_attempt"),
    committed_r1: r1.committed, committed_r2: r2.committed, committed_r3: r3.committed, committed_same: committedSame,
    commits_after_read1: Math.max(0, r2.committed - r1.committed, r3.committed - r1.committed), batches_same: batchesSame,
    inbox_r1: r1.inbox, inbox_r2: r2.inbox, inbox_r3: r3.inbox,
    inbox_direct_r1: r1.inbox_direct, inbox_direct_r2: r2.inbox_direct, inbox_direct_r3: r3.inbox_direct, inbox_unlinked: max("inbox_unlinked"), marker_present: max("marker_present"),
    outbox_r1: r1.outbox, outbox_r2: r2.outbox, outbox_r3: r3.outbox, outbox_same: outboxSame,
    stage_r1: r1.stage, stage_r2: r2.stage, stage_r3: r3.stage, stage_same: stageSame,
    attempts_r1: r1.attempts, attempts_r2: r2.attempts, attempts_r3: r3.attempts, attempts_same: attemptsSame,
    activity_after_stop: activity, stale_active: staleActive, stale_attempts_same: staleAttemptsSame,
    uncommitted_recent: r3.uncommitted_recent, stale_uncommitted: stale,
    last_activity_ms: last.length ? Math.max(...last) : null,
  };
}

const TOTAL_FIELDS = ["claims_after_stop", "commits_after_stop", "inflight_finishers", "late_finishers", "finishers_multi_attempt", "commits_after_read1",
  "inbox_r1", "inbox_r2", "inbox_r3", "inbox_direct_r1", "inbox_direct_r2", "inbox_direct_r3", "inbox_unlinked", "marker_present", "outbox_r1", "outbox_r2", "outbox_r3", "stage_r1", "stage_r2", "stage_r3", "attempts_r1", "attempts_r2", "attempts_r3",
  "activity_after_stop", "stale_active", "uncommitted_recent", "stale_uncommitted"] as const;

/** The measured times (tool clock, epoch ms): each SQL read's start (after its connect) and end. */
export interface QuietTimes { read1Start: number; read1End: number; read2Start: number; read2End: number; read3Start: number; read3End: number }

export interface DirectFenceSummary {
  attested: true; deployment_id: string; deployment_digest_a: string; deployment_digest_b: string; read_at_ms: number; claimers: number;
}
/** The summary's record of an attestation (counts and codes only). */
export const directFenceSummary = (a: DirectFenceAttestation): DirectFenceSummary => ({ attested: true, deployment_id: a.deployment.id,
  deployment_digest_a: "d" + a.deployment.digest.slice(0, 32), deployment_digest_b: "d" + a.deployment.digest.slice(32), read_at_ms: a.read_at_ms,
  claimers: a.claimers.length });

export interface AdmissionQuietSummary {
  mode: "dry_run"; gate: typeof ADMISSION_QUIET_GATE; verdict: "pass" | "fail"; guarantee: AdmissionQuietGuarantee;
  stop_at: number; settle_ms: number; quiet_seconds: number;
  read1_start: number; read1_end: number; read2_start: number; read2_end: number; read3_start: number; read3_end: number; gap_ms: number;
  orgs: number; org_results: Record<string, AdmissionQuietOrgResult>;
  /** Attested runs only: the deployment the attestation named (digest in two halves: receipt codes are <= 40 chars). */
  direct_fence?: DirectFenceSummary;
  totals: Record<(typeof TOTAL_FIELDS)[number] | "orgs_pass" | "orgs_fail", number> & { last_activity_ms: number | null };
}

/** The summary from the three reads (pure). Orgs keyed org_1..org_n by position, never by id. */
export function admissionQuietSummary(r1: readonly QuietOrgRead[], r2: readonly QuietOrgRead[], r3: readonly QuietOrgRead[],
  o: { stopAtMs: number; quietSeconds: number; attestation?: DirectFenceAttestation } & QuietTimes): AdmissionQuietSummary {
  if (r1.length !== r2.length || r2.length !== r3.length || r1.length === 0) fail("admission_quiet_row_shape");
  const results = r1.map((a, i) => admissionQuietOrgVerdict(a, r2[i]!, r3[i]!));
  const totals = Object.fromEntries(TOTAL_FIELDS.map((k) => [k, results.reduce((n, r) => n + r[k], 0)])) as AdmissionQuietSummary["totals"];
  totals.orgs_pass = results.filter((r) => r.verdict === "pass").length;
  totals.orgs_fail = results.length - totals.orgs_pass;
  const last = results.map((r) => r.last_activity_ms).filter((t): t is number => t !== null);
  totals.last_activity_ms = last.length ? Math.max(...last) : null;
  return {
    mode: "dry_run", gate: ADMISSION_QUIET_GATE, verdict: totals.orgs_fail === 0 ? "pass" : "fail",
    guarantee: ADMISSION_QUIET_GUARANTEES[Math.max(...results.map((r) => ADMISSION_QUIET_GUARANTEES.indexOf(r.guarantee)))]!,
    stop_at: o.stopAtMs, settle_ms: ADMISSION_QUIET_SETTLE_MS, quiet_seconds: o.quietSeconds,
    read1_start: o.read1Start, read1_end: o.read1End, read2_start: o.read2Start, read2_end: o.read2End, read3_start: o.read3Start, read3_end: o.read3End,
    gap_ms: o.read2Start - o.read1End,
    orgs: results.length, org_results: Object.fromEntries(results.map((r, i) => [`org_${i + 1}`, r])),
    ...(o.attestation ? { direct_fence: directFenceSummary(o.attestation) } : {}), totals,
  };
}

export interface AdmissionQuietArgs { orgs: string[]; bucket: string; region: string; stopAtMs: number; quietSeconds: number; statementTimeoutMs: number }

/**
 * The tool's argv: `--dry-run` (required; there is no execute), `--bucket <Locker bucket>`, `--region <r>`,
 * `--stop-at-ms <epoch ms>`, `--quiet-seconds <300..1800>`, `--statement-timeout-ms <1000..600000>`, and `--org <uuid>`
 * 1..64 times (distinct; sorted here).
 */
export function parseAdmissionQuietArgs(argv: readonly string[]): AdmissionQuietArgs {
  let dry = false, stopAt: number | null = null, quiet: number | null = null, timeout: number | null = null, bucket: string | null = null, region: string | null = null;
  const orgs: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!, v = argv[i + 1];
    if (a === "--dry-run" && !dry) { dry = true; continue; }
    if (a === "--bucket" && bucket === null && v !== undefined && BUCKET.test(v) && !v.includes("..")) { bucket = v; i++; continue; }
    if (a === "--region" && region === null && v !== undefined && REGION.test(v)) { region = v; i++; continue; }
    if (a === "--stop-at-ms" && stopAt === null && v !== undefined && /^[1-9][0-9]{0,15}$/u.test(v)) { stopAt = Number(v); i++; continue; }
    if (a === "--quiet-seconds" && quiet === null && v !== undefined && /^[1-9][0-9]{2,3}$/u.test(v)) { quiet = Number(v); i++; continue; }
    if (a === "--statement-timeout-ms" && timeout === null && v !== undefined && /^[1-9][0-9]{3,5}$/u.test(v)) { timeout = Number(v); i++; continue; }
    if (a === "--org" && v !== undefined && ORG_UUID.test(v) && !orgs.includes(v)) { orgs.push(v); i++; continue; }
    fail("admission_quiet_args");
  }
  if (!dry || bucket === null || region === null || stopAt === null || !Number.isSafeInteger(stopAt) || quiet === null || quiet < ADMISSION_QUIET_MIN_SECONDS ||
      quiet > ADMISSION_QUIET_MAX_SECONDS || timeout === null || timeout < ADMISSION_QUIET_MIN_TIMEOUT_MS ||
      timeout > ADMISSION_QUIET_MAX_TIMEOUT_MS || orgs.length === 0 || orgs.length > ADMISSION_QUIET_MAX_ORGS)
    fail("admission_quiet_args");
  return { orgs: orgs.sort(), bucket: bucket!, region: region!, stopAtMs: stopAt!, quietSeconds: quiet!, statementTimeoutMs: timeout! };
}

/** stdin: exactly {"dbUrl": "..."}, or with "directFenceAttestation" beside it (header), on one line (at most 64 KiB). */
export function parseAdmissionQuietInput(text: string): { dbUrl: string; directFenceAttestation?: unknown } {
  const line = text.split("\n")[0] ?? "";
  if (line.length > 64 * 1024) fail("admission_quiet_stdin_too_large");
  let parsed: unknown;
  try { parsed = JSON.parse(line); } catch { fail("admission_quiet_stdin_invalid"); }
  const p = parsed as { dbUrl?: unknown } | null;
  const keys = p && typeof p === "object" && !Array.isArray(p) ? Object.keys(p).sort().join(",") : "";
  if (keys !== "dbUrl" && keys !== "dbUrl,directFenceAttestation") fail("admission_quiet_stdin_invalid");
  if (typeof p!.dbUrl !== "string" || !p!.dbUrl) fail("admission_quiet_db_url_required");
  return { dbUrl: p!.dbUrl as string, ...(keys === "dbUrl" ? {} : { directFenceAttestation: (p as { directFenceAttestation?: unknown }).directFenceAttestation }) };
}

/**
 * A closed, redacted reason only (a pg or S3 error message can carry a host, a key or a tenant id): sqlstate_<code>,
 * a db_url_<code>, this tool's admission_quiet_* codes or a backlog_ops_* code; anything else is internal_error.
 */
const QUIET_REASON = /^(?:admission_quiet_[a-z0-9_]{1,24}|backlog_ops_[a-z0-9_]{1,28}|sqlstate_[0-9a-z]{5})$/u;
export const admissionQuietRedactedReason = (e: unknown): string => {
  const code = (e as { code?: unknown } | null)?.code;
  if (typeof code === "string" && /^[0-9A-Z]{5}$/u.test(code)) return "sqlstate_" + code.toLowerCase();
  if ((e as { name?: unknown })?.name === "OwnerUrlError" && typeof code === "string" && /^[a-z0-9_]{1,32}$/u.test(code)) return "db_url_" + code;
  const m = (e as Error)?.message;
  return typeof m === "string" && QUIET_REASON.test(m) ? m : "internal_error";
};

/** The client's pg `options`: the owner config's own, with default_transaction_read_only=on appended (as presence). */
export const admissionQuietClientOptions = presenceClientOptions;

export interface AdmissionQuietDeps {
  connect: (dbUrl: string) => Promise<QuietClient>;
  /** Pending inbox objects of one org (admissionQuietInbox on the Locker bucket, with these options); the CLI builds it from argv and AWS_*. */
  inbox: (args: AdmissionQuietArgs, org: string, opts: QuietInboxOptions) => Promise<QuietInboxCount>;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
  /** Tests only: the connect bound (default ADMISSION_QUIET_CONNECT_TIMEOUT_MS). */
  connectTimeoutMs?: number;
}

/** The three counts of a LIST, each checked (a bad count refuses: admission_quiet_count_shape). */
const quietInboxCount = (c: QuietInboxCount, classify: boolean): QuietInboxCount => {
  const r = { inbox: count(c?.inbox), inbox_direct: count(c?.inbox_direct), inbox_unlinked: count(c?.inbox_unlinked), marker_present: count(c?.marker_present) };
  // Unattested: nothing may be credited (header). An answer that credits anyway refuses rather than being trusted.
  if (!classify && (r.inbox_direct !== 0 || r.inbox_unlinked !== 0 || r.marker_present !== 0)) fail("admission_quiet_count_shape");
  if (r.marker_present > 1) fail("admission_quiet_count_shape");
  return r;
};

/** A connect bounded by `limit` ms (real timer): admission_quiet_connect_timeout. A late client is closed. */
async function boundedConnect(connect: () => Promise<QuietClient>, limit: number): Promise<QuietClient> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let timedOut = false;
  const attempt = connect();
  try {
    return await Promise.race([attempt, new Promise<never>((_, reject) => {
      timer = setTimeout(() => { timedOut = true; reject(new Error("admission_quiet_connect_timeout")); }, limit);
    })]);
  } finally {
    clearTimeout(timer);
    if (timedOut) attempt.then((c) => c.end?.(), () => undefined).catch(() => undefined);
  }
}

/**
 * The tool body, injectable for tests: parse argv and stdin, then SQL 1, LIST 1, the quiet window (from SQL 1's end),
 * SQL 2, LIST 2, SQL 3, LIST 3 (header), and return the one stdout line (the summary, or {"refused": <code>}) and the exit
 * code (0 pass, 1 fail or refused).
 */
export async function admissionQuietMain(argv: readonly string[], stdin: string, deps: AdmissionQuietDeps): Promise<{ line: string; code: number }> {
  const now = deps.now ?? Date.now, sleep = deps.sleep ?? ((t: number) => new Promise<void>((r) => setTimeout(r, t)));
  const until = async (t: number) => { const d = t - now(); if (d > 0) await sleep(d); };
  try {
    const args = parseAdmissionQuietArgs(argv);
    const input = parseAdmissionQuietInput(stdin);
    const start = now();
    const attestation = input.directFenceAttestation === undefined ? undefined : checkDirectFenceAttestation(input.directFenceAttestation, args.orgs, start);
    const classify = attestation !== undefined;
    if (args.stopAtMs > start + ADMISSION_QUIET_FUTURE_SKEW_MS) fail("admission_quiet_stop_at_future");
    const t0 = Math.max(start, args.stopAtMs + ADMISSION_QUIET_SETTLE_MS);
    const deadline = t0 + args.quietSeconds * 1000 + ADMISSION_QUIET_BUDGET_SLACK_MS;
    const budget = () => { if (now() > deadline) fail("admission_quiet_budget"); };
    /** One SQL read: a bounded connect, then the snapshot (timed from after the connect to after the rollback). */
    const read = async <T>(run: (c: QuietClient) => Promise<T>) => {
      const client = await boundedConnect(() => deps.connect(input.dbUrl), deps.connectTimeoutMs ?? ADMISSION_QUIET_CONNECT_TIMEOUT_MS);
      try {
        const begin = now();
        const r = await run(client);
        return { r, begin, end: now() };
      } finally { await client.end?.().catch(() => undefined); }
    };
    const list = async (r: QuietRead) => {
      for (let i = 0; i < args.orgs.length; i++)
        Object.assign(r.orgs[i]!, quietInboxCount(await deps.inbox(args, args.orgs[i]!, { classify, deadlineMs: deadline, now }), classify));
    };
    const full = (c: QuietClient) => admissionQuietRead(c, args.orgs, args.stopAtMs, args.statementTimeoutMs);
    await until(t0);
    const one = await read(full);
    await list(one.r);
    budget();
    // Quiet seconds measured from SQL 1's completed snapshot to SQL 2's start, never from T0.
    await until(one.end + args.quietSeconds * 1000);
    const two = await read(full);
    if (two.begin - one.end < args.quietSeconds * 1000) fail("admission_quiet_gap_short");
    // LIST 2 after SQL 2, then SQL 3 after LIST 2 (the handoff), then LIST 3: the end of the observation (header).
    await list(two.r);
    const three = await read(full);
    await list(three.r);
    budget();
    const summary = admissionQuietSummary(one.r.orgs, two.r.orgs, three.r.orgs, { stopAtMs: args.stopAtMs, quietSeconds: args.quietSeconds, ...(attestation ? { attestation } : {}),
      read1Start: one.begin, read1End: one.end, read2Start: two.begin, read2End: two.end, read3Start: three.begin, read3End: three.end });
    return { line: JSON.stringify(summary), code: summary.verdict === "pass" ? 0 : 1 };
  } catch (e) {
    return { line: JSON.stringify({ refused: admissionQuietRedactedReason(e) }), code: 1 };
  }
}
