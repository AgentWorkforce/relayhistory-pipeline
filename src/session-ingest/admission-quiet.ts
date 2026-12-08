/**
 * Admission quiet: the read-only proof that a scope of 1-64 orgs has drained after its ingest-admission stop, before
 * the catch-up of the direct-S3 chain (backlog-ops mode admission-quiet-dry, scripts/admission-quiet.ts,
 * docs/backlog-ops-workflow.md "Admission quiet (admission-quiet-dry)"). It replaces a manual database check. That the
 * stop exists, covers the scope and stays in force is the credential step's (admission-stop.ts); this tool proves
 * the drain.
 *
 * stop_at is the stop deploy's live-readback createdOn, derived by the credential step (backlog-ops.ts
 * backlogOpsStopAtFromReadback), never typed. Read 1 starts at T0 = max(now, stop_at + ADMISSION_QUIET_SETTLE_MS);
 * read 2 starts no earlier than quiet seconds after read 1's snapshot COMPLETED (a slow connect or read never eats
 * the window), and the measured gap (read 1's end to read 2's start) is recorded and refused if short. Each read is
 * its own connection (bounded connect) and one transaction: BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY, SHOW
 * transaction_read_only must be `on`, SET LOCAL statement_timeout (bounded) and lock_timeout, the snapshot's now(),
 * four per-org aggregates (sessions.ingest_batches, ingest_buffer_outbox, ingest_stage_intents,
 * ingest_claim_attempts; each by an org-leading index), ROLLBACK always. Right after each SQL read the tool lists each
 * org's S3 admission inbox (`<root>/.admission-inbox/<org>/`, async-admission.ts pendingAdmissions): a request admitted
 * into the INGEST_ADMISSION inbox is in S3 before any SQL claim, so SQL alone cannot see it. A listing error refuses
 * the run (admission_quiet_inbox_<store code>, access_denied when the role cannot list the prefix); it is never skipped.
 *
 * Per org, PASS iff (most serious first; the first failing rule is the org's `reason`):
 *   claim_after_stop      no batch claimed at or after stop_at (either read);
 *   commit_after_stop     every batch committed at or after stop_at was claimed before it (an in-flight finisher);
 *   commit_after_read1    no batch committed at or after read 1's snapshot (the finishers were done by read 1);
 *   inbox_pending         no pending (untombstoned) admission inbox object at either read;
 *   outbox_moved          the org's outbox row set is identical across the reads (count and a fingerprint of each
 *                         row's key and created_at: a deleted-and-reinserted row changes it);
 *   stage_moved           likewise for its stage intents (stage_token and created_at);
 *   attempts_moved        likewise for its claim attempts (claim_token);
 *   activity_after_stop   no outbox row or stage intent created at or after stop_at, except a finisher's (its batch
 *                         claimed before stop_at and committed before read 1's snapshot), at either read;
 *   uncommitted_recent    no batch claimed in the last 24 h (read 2's now()) still uncommitted.
 * stale_uncommitted (claimed more than 24 h ago, never committed) is reported and never fails. The verdict is PASS
 * only when every org passes.
 *
 * Claim attempts carry no creation time (ingest_claim_attempts has none), so an attempt made after the stop is seen
 * only through what it does: a batch claim (claim_after_stop), a stage intent or outbox row (activity_after_stop), a
 * commit (commit_after_read1, or the finisher rules), a still-open recent batch (uncommitted_recent), or a new
 * attempt row between the reads (attempts_moved). A resume that did none of these by read 2 admitted nothing.
 *
 * The output is counts, booleans and epoch-ms times only: orgs are keyed org_1..org_n in the sorted scope order, never
 * by id; fingerprints are compared in-process and never emitted; no id, key or URL reaches stdout or a log. Exit 0
 * on pass, 1 on fail; any error is {"refused": <closed code>}, exit 1.
 */
import { presenceClientOptions } from "./session-presence.ts";
import { pendingAdmissions } from "./async-admission.ts";
import { isObjectStoreError, type ObjectStore } from "../shared/vendor.ts";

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
/** Read 1 is never before stop_at plus this: the stopping version's in-flight requests and clock skew settle. */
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
/** The uncommitted-batch window: newer fails the org, older is reported as stale only. */
export const ADMISSION_QUIET_RECENT_INTERVAL = "24 hours";
/** The inbox's key root (the Locker bucket's tenant root, as fence-authority-marker.ts MARKER_KEY_ROOT). */
export const ADMISSION_QUIET_KEY_ROOT = "96bulls";

const fail = (code: string): never => { throw new Error(code); };

/** epoch ms of a timestamptz expression, or null. */
const ms = (expr: string) => `floor(extract(epoch FROM ${expr}) * 1000)::bigint`;
/** One row per scoped org, in scope order: $1::text[] (sorted orgs), ord 1..n. */
const perOrg = (lateral: string) =>
  `SELECT o.ord::int AS ord, c.* FROM unnest($1::text[]) WITH ORDINALITY AS o(org_id, ord) CROSS JOIN LATERAL (${lateral}) AS c ORDER BY o.ord`;
/** Read 1's snapshot time for read 2 ($3), or this read's own now() for read 1 ($3 null). */
const READ1 = "coalesce($3::timestamptz, now())";
/** An order-independent fingerprint of a row set: the sum of 64-bit hashes of each row's identity text, as text. */
const fp = (identity: string) => `coalesce(sum(hashtextextended((${identity})::text, 0)::numeric), 0)::text`;
/** A finisher's batch: claimed before stop_at ($2), committed before read 1's snapshot ($3). */
const finisher = (alias: string) => `EXISTS (SELECT 1 FROM sessions.ingest_batches AS f
      WHERE f.org_id = ${alias}.org_id AND f.workspace_id = ${alias}.workspace_id AND f.origin_id = ${alias}.origin_id AND f.batch_id = ${alias}.batch_id
        AND f.claimed_at < $2::timestamptz AND f.committed_at IS NOT NULL AND f.committed_at < ${READ1})`;

/** The snapshot's own time (the first statement after the SET LOCALs, so it is the snapshot's transaction). */
export const ADMISSION_QUIET_NOW_SQL = `SELECT ${ms("now()")} AS now_ms`;
/**
 * ingest_batches of each org (PK (org_id, workspace_id, origin_id, batch_id): the org's prefix range). $2 is stop_at,
 * $3 read 1's snapshot (null in read 1). committed_at IS NULL is the `pending` state.
 */
export const ADMISSION_QUIET_BATCHES_SQL = perOrg(`
  SELECT (count(*) FILTER (WHERE x.claimed_at >= $2::timestamptz))::bigint AS claims_after_stop,
         (count(*) FILTER (WHERE x.committed_at >= $2::timestamptz))::bigint AS commits_after_stop,
         (count(*) FILTER (WHERE x.claimed_at < $2::timestamptz AND x.committed_at >= $2::timestamptz))::bigint AS inflight_finishers,
         (count(*) FILTER (WHERE x.committed_at >= ${READ1}))::bigint AS commits_after_read1,
         (count(*) FILTER (WHERE x.committed_at IS NULL AND x.claimed_at >= now() - interval '${ADMISSION_QUIET_RECENT_INTERVAL}'))::bigint AS uncommitted_recent,
         (count(*) FILTER (WHERE x.committed_at IS NULL AND x.claimed_at < now() - interval '${ADMISSION_QUIET_RECENT_INTERVAL}'))::bigint AS stale_uncommitted,
         ${ms("greatest(max(x.claimed_at), max(x.committed_at))")} AS last_ms
    FROM sessions.ingest_batches AS x WHERE x.org_id = o.org_id`);
/** ingest_buffer_outbox rows of each org (PK org prefix): identity = PK and created_at. */
export const ADMISSION_QUIET_OUTBOX_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${ms("max(x.created_at)")} AS last_ms,
         ${fp("x.workspace_id, x.origin_id, x.batch_id, x.created_at")} AS fp,
         (count(*) FILTER (WHERE x.created_at >= $2::timestamptz AND NOT ${finisher("x")}))::bigint AS after_stop
    FROM sessions.ingest_buffer_outbox AS x WHERE x.org_id = o.org_id`);
/** ingest_stage_intents rows of each org (ingest_stage_intents_org_id_idx): identity = stage_token and created_at. */
export const ADMISSION_QUIET_STAGES_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${ms("max(x.created_at)")} AS last_ms,
         ${fp("x.stage_token, x.created_at")} AS fp,
         (count(*) FILTER (WHERE x.created_at >= $2::timestamptz AND NOT ${finisher("x")}))::bigint AS after_stop
    FROM sessions.ingest_stage_intents AS x WHERE x.org_id = o.org_id`);
/** ingest_claim_attempts of each org (ingest_claim_attempts_batch_idx org prefix): identity = claim_token. */
export const ADMISSION_QUIET_ATTEMPTS_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${fp("x.claim_token")} AS fp
    FROM sessions.ingest_claim_attempts AS x WHERE x.org_id = o.org_id`);

export interface QuietOrgRead {
  claims_after_stop: number; commits_after_stop: number; inflight_finishers: number; commits_after_read1: number;
  uncommitted_recent: number; stale_uncommitted: number;
  outbox: number; outbox_fp: string; outbox_after_stop: number;
  stage: number; stage_fp: string; stage_after_stop: number;
  attempts: number; attempts_fp: string;
  /** Pending admission inbox objects (filled by the inbox listing after the SQL read). */
  inbox: number;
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

/**
 * One read: one REPEATABLE READ READ ONLY transaction, always rolled back. `read1Ms` is read 1's snapshot time (null
 * for read 1 itself). Rows by org position (0-based); `inbox` is 0 until the caller lists it.
 */
export async function admissionQuietRead(sql: QuietSql, orgs: readonly string[], stopAtMs: number, statementTimeoutMs: number,
  read1Ms: number | null = null): Promise<QuietRead> {
  const orgParam = [...orgs], stopParam = new Date(stopAtMs).toISOString(), read1Param = read1Ms === null ? null : new Date(read1Ms).toISOString();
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
    const timed = [orgParam, stopParam, read1Param];
    const batches = await rows(ADMISSION_QUIET_BATCHES_SQL, timed);
    const outbox = await rows(ADMISSION_QUIET_OUTBOX_SQL, timed);
    const stages = await rows(ADMISSION_QUIET_STAGES_SQL, timed);
    const attempts = await rows(ADMISSION_QUIET_ATTEMPTS_SQL, [orgParam]);
    return { nowMs, orgs: orgs.map((_, i) => {
      const b = batches[i]!, o = outbox[i]!, s = stages[i]!, a = attempts[i]!;
      const times = [time(b.last_ms), time(o.last_ms), time(s.last_ms)].filter((t): t is number => t !== null);
      return {
        claims_after_stop: count(b.claims_after_stop), commits_after_stop: count(b.commits_after_stop),
        inflight_finishers: count(b.inflight_finishers), commits_after_read1: count(b.commits_after_read1),
        uncommitted_recent: count(b.uncommitted_recent), stale_uncommitted: count(b.stale_uncommitted),
        outbox: count(o.n), outbox_fp: print(o.fp), outbox_after_stop: count(o.after_stop),
        stage: count(s.n), stage_fp: print(s.fp), stage_after_stop: count(s.after_stop),
        attempts: count(a.n), attempts_fp: print(a.fp), inbox: 0,
        last_activity_ms: times.length ? Math.max(...times) : null,
      };
    }) };
  } finally {
    await sql.query("ROLLBACK").catch(() => undefined);
  }
}

/**
 * Pending admission inbox objects of one org (async-admission.ts pendingAdmissions, every age): untombstoned attempt
 * objects under `<root>/.admission-inbox/<org>/`. A store error refuses with its closed code.
 */
export async function admissionQuietInbox(store: ObjectStore, org: string, nowMs: number): Promise<number> {
  if (!ORG_UUID.test(org)) fail("admission_quiet_args");
  let n = 0;
  try {
    for await (const _ of pendingAdmissions(store, ADMISSION_QUIET_KEY_ROOT, { nowMs, olderThanMs: 0, orgId: org })) n++;
  } catch (e) {
    if (isObjectStoreError(e)) fail(`admission_quiet_inbox_${String((e as { code: string }).code).replace(/[^a-z0-9_]/gu, "_").slice(0, 20)}`);
    throw e;
  }
  return n;
}

/** The first failing rule of an org, most serious first; `none` when it passes. */
export const ADMISSION_QUIET_REASONS = ["none", "claim_after_stop", "commit_after_stop", "commit_after_read1", "inbox_pending", "outbox_moved",
  "stage_moved", "attempts_moved", "activity_after_stop", "uncommitted_recent"] as const;
export type AdmissionQuietReason = (typeof ADMISSION_QUIET_REASONS)[number];

export interface AdmissionQuietOrgResult {
  verdict: "pass" | "fail"; reason: AdmissionQuietReason;
  claims_after_stop: number; commits_after_stop: number; inflight_finishers: number; commits_after_read1: number;
  inbox_r1: number; inbox_r2: number;
  outbox_r1: number; outbox_r2: number; outbox_same: boolean;
  stage_r1: number; stage_r2: number; stage_same: boolean;
  attempts_r1: number; attempts_r2: number; attempts_same: boolean;
  activity_after_stop: number;
  uncommitted_recent: number; stale_uncommitted: number; last_activity_ms: number | null;
}

/** The verdict of one org from its two reads (pure; the rules in the header). */
export function admissionQuietOrgVerdict(r1: QuietOrgRead, r2: QuietOrgRead): AdmissionQuietOrgResult {
  const claims = Math.max(r1.claims_after_stop, r2.claims_after_stop);
  const outboxSame = r1.outbox === r2.outbox && r1.outbox_fp === r2.outbox_fp;
  const stageSame = r1.stage === r2.stage && r1.stage_fp === r2.stage_fp;
  const attemptsSame = r1.attempts === r2.attempts && r1.attempts_fp === r2.attempts_fp;
  const activity = Math.max(r1.outbox_after_stop + r1.stage_after_stop, r2.outbox_after_stop + r2.stage_after_stop);
  const reason: AdmissionQuietReason = claims !== 0 ? "claim_after_stop"
    : r2.commits_after_stop !== r2.inflight_finishers ? "commit_after_stop"
    : r2.commits_after_read1 !== 0 ? "commit_after_read1"
    : r1.inbox !== 0 || r2.inbox !== 0 ? "inbox_pending"
    : !outboxSame ? "outbox_moved"
    : !stageSame ? "stage_moved"
    : !attemptsSame ? "attempts_moved"
    : activity !== 0 ? "activity_after_stop"
    : r2.uncommitted_recent !== 0 ? "uncommitted_recent"
    : "none";
  const last = [r1.last_activity_ms, r2.last_activity_ms].filter((t): t is number => t !== null);
  return {
    verdict: reason === "none" ? "pass" : "fail", reason,
    claims_after_stop: claims, commits_after_stop: r2.commits_after_stop, inflight_finishers: r2.inflight_finishers,
    commits_after_read1: r2.commits_after_read1, inbox_r1: r1.inbox, inbox_r2: r2.inbox,
    outbox_r1: r1.outbox, outbox_r2: r2.outbox, outbox_same: outboxSame, stage_r1: r1.stage, stage_r2: r2.stage, stage_same: stageSame,
    attempts_r1: r1.attempts, attempts_r2: r2.attempts, attempts_same: attemptsSame, activity_after_stop: activity,
    uncommitted_recent: r2.uncommitted_recent, stale_uncommitted: r2.stale_uncommitted,
    last_activity_ms: last.length ? Math.max(...last) : null,
  };
}

const TOTAL_FIELDS = ["claims_after_stop", "commits_after_stop", "inflight_finishers", "commits_after_read1", "inbox_r1", "inbox_r2", "outbox_r1",
  "outbox_r2", "stage_r1", "stage_r2", "attempts_r1", "attempts_r2", "activity_after_stop", "uncommitted_recent", "stale_uncommitted"] as const;

/** The measured times of the two reads (tool clock, epoch ms): each read's start (after connect) and end. */
export interface QuietTimes { read1Start: number; read1End: number; read2Start: number; read2End: number }

export interface AdmissionQuietSummary {
  mode: "dry_run"; verdict: "pass" | "fail"; stop_at: number; quiet_seconds: number;
  read1_start: number; read1_end: number; read2_start: number; read2_end: number; gap_ms: number;
  orgs: number; org_results: Record<string, AdmissionQuietOrgResult>;
  totals: Record<(typeof TOTAL_FIELDS)[number] | "orgs_pass" | "orgs_fail", number> & { last_activity_ms: number | null };
}

/** The summary from the two reads (pure). Orgs keyed org_1..org_n by position, never by id. */
export function admissionQuietSummary(r1: readonly QuietOrgRead[], r2: readonly QuietOrgRead[], o: { stopAtMs: number; quietSeconds: number } & QuietTimes): AdmissionQuietSummary {
  if (r1.length !== r2.length || r1.length === 0) fail("admission_quiet_row_shape");
  const results = r1.map((a, i) => admissionQuietOrgVerdict(a, r2[i]!));
  const totals = Object.fromEntries(TOTAL_FIELDS.map((k) => [k, results.reduce((n, r) => n + r[k], 0)])) as AdmissionQuietSummary["totals"];
  totals.orgs_pass = results.filter((r) => r.verdict === "pass").length;
  totals.orgs_fail = results.length - totals.orgs_pass;
  const last = results.map((r) => r.last_activity_ms).filter((t): t is number => t !== null);
  totals.last_activity_ms = last.length ? Math.max(...last) : null;
  return {
    mode: "dry_run", verdict: totals.orgs_fail === 0 ? "pass" : "fail", stop_at: o.stopAtMs, quiet_seconds: o.quietSeconds,
    read1_start: o.read1Start, read1_end: o.read1End, read2_start: o.read2Start, read2_end: o.read2End, gap_ms: o.read2Start - o.read1End,
    orgs: results.length, org_results: Object.fromEntries(results.map((r, i) => [`org_${i + 1}`, r])), totals,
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

/** stdin: exactly {"dbUrl": "..."} on one line (at most 64 KiB). */
export function parseAdmissionQuietInput(text: string): { dbUrl: string } {
  const line = text.split("\n")[0] ?? "";
  if (line.length > 64 * 1024) fail("admission_quiet_stdin_too_large");
  let parsed: unknown;
  try { parsed = JSON.parse(line); } catch { fail("admission_quiet_stdin_invalid"); }
  const p = parsed as { dbUrl?: unknown } | null;
  if (!p || typeof p !== "object" || Array.isArray(p) || Object.keys(p).join(",") !== "dbUrl") fail("admission_quiet_stdin_invalid");
  if (typeof p!.dbUrl !== "string" || !p!.dbUrl) fail("admission_quiet_db_url_required");
  return { dbUrl: p!.dbUrl as string };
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
  /** Pending inbox objects of one org (admissionQuietInbox on the Locker bucket); the CLI builds it from argv and AWS_*. */
  inbox: (args: AdmissionQuietArgs, org: string, nowMs: number) => Promise<number>;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
  /** Tests only: the connect bound (default ADMISSION_QUIET_CONNECT_TIMEOUT_MS). */
  connectTimeoutMs?: number;
}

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
 * The tool body, injectable for tests: parse argv and stdin, wait for T0, read 1 (SQL, then the inbox), wait until
 * quiet seconds after read 1's SQL snapshot completed, read 2, and return the one stdout line (the summary, or
 * {"refused": <code>}) and the exit code (0 pass, 1 fail or refused).
 */
export async function admissionQuietMain(argv: readonly string[], stdin: string, deps: AdmissionQuietDeps): Promise<{ line: string; code: number }> {
  const now = deps.now ?? Date.now, sleep = deps.sleep ?? ((t: number) => new Promise<void>((r) => setTimeout(r, t)));
  const until = async (t: number) => { const d = t - now(); if (d > 0) await sleep(d); };
  try {
    const args = parseAdmissionQuietArgs(argv);
    const input = parseAdmissionQuietInput(stdin);
    const start = now();
    if (args.stopAtMs > start + ADMISSION_QUIET_FUTURE_SKEW_MS) fail("admission_quiet_stop_at_future");
    const t0 = Math.max(start, args.stopAtMs + ADMISSION_QUIET_SETTLE_MS);
    const deadline = t0 + args.quietSeconds * 1000 + ADMISSION_QUIET_BUDGET_SLACK_MS;
    const budget = () => { if (now() > deadline) fail("admission_quiet_budget"); };
    /** One read: a bounded connect, then the SQL snapshot (timed from after the connect to after the rollback). */
    const read = async (read1Ms: number | null) => {
      const client = await boundedConnect(() => deps.connect(input.dbUrl), deps.connectTimeoutMs ?? ADMISSION_QUIET_CONNECT_TIMEOUT_MS);
      try {
        const begin = now();
        const r = await admissionQuietRead(client, args.orgs, args.stopAtMs, args.statementTimeoutMs, read1Ms);
        return { r, begin, end: now() };
      } finally { await client.end?.().catch(() => undefined); }
    };
    const inbox = async (r: QuietRead) => {
      for (let i = 0; i < args.orgs.length; i++) r.orgs[i]!.inbox = await deps.inbox(args, args.orgs[i]!, now());
    };
    await until(t0);
    const one = await read(null);
    await inbox(one.r);
    budget();
    // Quiet seconds measured from read 1's completed snapshot to read 2's start, never from T0.
    await until(one.end + args.quietSeconds * 1000);
    const two = await read(one.r.nowMs);
    if (two.begin - one.end < args.quietSeconds * 1000) fail("admission_quiet_gap_short");
    await inbox(two.r);
    budget();
    const summary = admissionQuietSummary(one.r.orgs, two.r.orgs, { stopAtMs: args.stopAtMs, quietSeconds: args.quietSeconds,
      read1Start: one.begin, read1End: one.end, read2Start: two.begin, read2End: two.end });
    return { line: JSON.stringify(summary), code: summary.verdict === "pass" ? 0 : 1 };
  } catch (e) {
    return { line: JSON.stringify({ refused: admissionQuietRedactedReason(e) }), code: 1 };
  }
}
