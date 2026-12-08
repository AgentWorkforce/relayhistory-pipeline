/**
 * Admission quiet: the read-only proof that a scope of 1-64 orgs has drained after its ingest-admission stop, before
 * the catch-up of the direct-S3 chain (backlog-ops mode admission-quiet-dry, scripts/admission-quiet.ts,
 * docs/backlog-ops-workflow.md "Admission quiet (admission-quiet-dry)"). It replaces a manual database check.
 *
 * stop_at is the stop deploy's live-readback createdOn, derived by the credential step (backlog-ops.ts
 * backlogOpsStopAtFromReadback), never typed. The tool reads twice: read 1 at T0 = max(now, stop_at +
 * ADMISSION_QUIET_SETTLE_MS), read 2 at T0 + quiet seconds. Each read is its own connection and one transaction:
 * BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY, SHOW transaction_read_only must be `on`, SET LOCAL
 * statement_timeout (bounded) and lock_timeout, three per-org aggregate statements (sessions.ingest_batches,
 * sessions.ingest_buffer_outbox, sessions.ingest_stage_intents; each org's rows by the org-leading primary key or
 * ingest_stage_intents_org_id_idx), and ROLLBACK always. No connection is held across the quiet window.
 *
 * Per org, PASS iff:
 *   claims_after_stop == 0           batches claimed at or after stop_at (the larger of the two reads);
 *   commits_after_stop == inflight_finishers
 *                                    every batch committed at or after stop_at was claimed before it (read 2);
 *   outbox_r1 == outbox_r2           ingest_buffer_outbox rows of the org, equal across the two reads;
 *   stage_r1 == stage_r2             ingest_stage_intents rows of the org, equal across the two reads;
 *   uncommitted_recent == 0          claimed within the last 24 h (the read's now()) and committed_at IS NULL (read 2).
 * stale_uncommitted (claimed more than 24 h ago, never committed) is reported and never fails. The verdict is PASS
 * only when every org passes.
 *
 * The output is counts and epoch-ms times only: orgs are keyed org_1..org_n in the sorted scope order, never by id;
 * no id, key or URL reaches stdout or a log. Exit 0 on pass, 1 on fail; any error is {"refused": <closed code>}, exit 1.
 */
import { presenceClientOptions } from "./session-presence.ts";

export interface QuietSql {
  query(text: string, params?: unknown[]): Promise<{ rows: Array<Record<string, unknown>> }>;
}
export type QuietClient = QuietSql & { end?: () => Promise<unknown> };

const ORG_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
export const ADMISSION_QUIET_MAX_ORGS = 64;
export const ADMISSION_QUIET_MIN_SECONDS = 300;
export const ADMISSION_QUIET_MAX_SECONDS = 1800;
/** Read 1 is never before stop_at plus this: the stopping version's in-flight requests and clock skew settle. */
export const ADMISSION_QUIET_SETTLE_MS = 60_000;
export const ADMISSION_QUIET_MIN_TIMEOUT_MS = 1000;
export const ADMISSION_QUIET_MAX_TIMEOUT_MS = 600000;
export const ADMISSION_QUIET_LOCK_TIMEOUT_MS = 5000;
/** A stop_at further in the future than this is refused (it cannot be a readback of a finished deploy). */
export const ADMISSION_QUIET_FUTURE_SKEW_MS = 10 * 60 * 1000;
/** The uncommitted-batch window: newer fails the org, older is reported as stale only. */
export const ADMISSION_QUIET_RECENT_INTERVAL = "24 hours";

const fail = (code: string): never => { throw new Error(code); };

/** epoch ms of a timestamptz aggregate, or null. */
const ms = (expr: string) => `floor(extract(epoch FROM ${expr}) * 1000)::bigint`;
/** One row per scoped org, in scope order: $1::text[] (sorted orgs), ord 1..n. */
const perOrg = (lateral: string) =>
  `SELECT o.ord::int AS ord, c.* FROM unnest($1::text[]) WITH ORDINALITY AS o(org_id, ord) CROSS JOIN LATERAL (${lateral}) AS c ORDER BY o.ord`;

/**
 * ingest_batches of each org (PK (org_id, workspace_id, origin_id, batch_id): the org's prefix range). $2 is stop_at.
 * committed_at IS NULL is the `pending` state (CHECK (state = 'committed') = (committed_at IS NOT NULL)).
 */
export const ADMISSION_QUIET_BATCHES_SQL = perOrg(`
  SELECT (count(*) FILTER (WHERE x.claimed_at >= $2::timestamptz))::bigint AS claims_after_stop,
         (count(*) FILTER (WHERE x.committed_at >= $2::timestamptz))::bigint AS commits_after_stop,
         (count(*) FILTER (WHERE x.claimed_at < $2::timestamptz AND x.committed_at >= $2::timestamptz))::bigint AS inflight_finishers,
         (count(*) FILTER (WHERE x.committed_at IS NULL AND x.claimed_at >= now() - interval '${ADMISSION_QUIET_RECENT_INTERVAL}'))::bigint AS uncommitted_recent,
         (count(*) FILTER (WHERE x.committed_at IS NULL AND x.claimed_at < now() - interval '${ADMISSION_QUIET_RECENT_INTERVAL}'))::bigint AS stale_uncommitted,
         ${ms("greatest(max(x.claimed_at), max(x.committed_at))")} AS last_ms
    FROM sessions.ingest_batches AS x WHERE x.org_id = o.org_id`);
/** ingest_buffer_outbox rows of each org (PK org prefix). */
export const ADMISSION_QUIET_OUTBOX_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${ms("max(x.created_at)")} AS last_ms
    FROM sessions.ingest_buffer_outbox AS x WHERE x.org_id = o.org_id`);
/** ingest_stage_intents rows of each org (ingest_stage_intents_org_id_idx (org_id, workspace_id, user_id)). */
export const ADMISSION_QUIET_STAGES_SQL = perOrg(`
  SELECT count(*)::bigint AS n, ${ms("max(x.created_at)")} AS last_ms
    FROM sessions.ingest_stage_intents AS x WHERE x.org_id = o.org_id`);

export interface QuietOrgRead {
  claims_after_stop: number; commits_after_stop: number; inflight_finishers: number;
  uncommitted_recent: number; stale_uncommitted: number; outbox: number; stage: number; last_activity_ms: number | null;
}

const count = (v: unknown): number => {
  const n = typeof v === "string" && /^[0-9]{1,16}$/u.test(v) ? Number(v) : v;
  if (typeof n !== "number" || !Number.isSafeInteger(n) || n < 0) fail("admission_quiet_count_shape");
  return n as number;
};
const time = (v: unknown): number | null => (v === null || v === undefined ? null : count(v));

/** One read: one REPEATABLE READ READ ONLY transaction, always rolled back. Rows by org position (0-based). */
export async function admissionQuietRead(sql: QuietSql, orgs: readonly string[], stopAtMs: number, statementTimeoutMs: number): Promise<QuietOrgRead[]> {
  // The batches statement takes the orgs and stop_at; the outbox and stage statements the orgs only.
  const orgParam = [...orgs], stopParam = new Date(stopAtMs).toISOString();
  await sql.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  try {
    const ro = await sql.query("SHOW transaction_read_only");
    if (ro.rows[0]?.transaction_read_only !== "on") fail("admission_quiet_not_read_only");
    await sql.query(`SET LOCAL statement_timeout = ${statementTimeoutMs}`);
    await sql.query(`SET LOCAL lock_timeout = ${ADMISSION_QUIET_LOCK_TIMEOUT_MS}`);
    const rows = async (text: string, params: unknown[]) => {
      const r = (await sql.query(text, params)).rows;
      if (r.length !== orgs.length || r.some((row, i) => Number(row.ord) !== i + 1)) fail("admission_quiet_row_shape");
      return r;
    };
    const batches = await rows(ADMISSION_QUIET_BATCHES_SQL, [orgParam, stopParam]);
    const outbox = await rows(ADMISSION_QUIET_OUTBOX_SQL, [orgParam]);
    const stages = await rows(ADMISSION_QUIET_STAGES_SQL, [orgParam]);
    return orgs.map((_, i) => {
      const b = batches[i]!, o = outbox[i]!, s = stages[i]!;
      const times = [time(b.last_ms), time(o.last_ms), time(s.last_ms)].filter((t): t is number => t !== null);
      return {
        claims_after_stop: count(b.claims_after_stop), commits_after_stop: count(b.commits_after_stop),
        inflight_finishers: count(b.inflight_finishers), uncommitted_recent: count(b.uncommitted_recent),
        stale_uncommitted: count(b.stale_uncommitted), outbox: count(o.n), stage: count(s.n),
        last_activity_ms: times.length ? Math.max(...times) : null,
      };
    });
  } finally {
    await sql.query("ROLLBACK").catch(() => undefined);
  }
}

/** The first failing rule of an org, most serious first; `none` when it passes. */
export const ADMISSION_QUIET_REASONS = ["none", "claim_after_stop", "commit_after_stop", "outbox_moved", "stage_moved", "uncommitted_recent"] as const;
export type AdmissionQuietReason = (typeof ADMISSION_QUIET_REASONS)[number];

export interface AdmissionQuietOrgResult {
  verdict: "pass" | "fail"; reason: AdmissionQuietReason;
  claims_after_stop: number; commits_after_stop: number; inflight_finishers: number;
  outbox_r1: number; outbox_r2: number; stage_r1: number; stage_r2: number;
  uncommitted_recent: number; stale_uncommitted: number; last_activity_ms: number | null;
}

/** The verdict of one org from its two reads (pure; the rules in the header). */
export function admissionQuietOrgVerdict(r1: QuietOrgRead, r2: QuietOrgRead): AdmissionQuietOrgResult {
  const claims = Math.max(r1.claims_after_stop, r2.claims_after_stop);
  const reason: AdmissionQuietReason = claims !== 0 ? "claim_after_stop"
    : r2.commits_after_stop !== r2.inflight_finishers ? "commit_after_stop"
    : r1.outbox !== r2.outbox ? "outbox_moved"
    : r1.stage !== r2.stage ? "stage_moved"
    : r2.uncommitted_recent !== 0 ? "uncommitted_recent"
    : "none";
  const last = [r1.last_activity_ms, r2.last_activity_ms].filter((t): t is number => t !== null);
  return {
    verdict: reason === "none" ? "pass" : "fail", reason,
    claims_after_stop: claims, commits_after_stop: r2.commits_after_stop, inflight_finishers: r2.inflight_finishers,
    outbox_r1: r1.outbox, outbox_r2: r2.outbox, stage_r1: r1.stage, stage_r2: r2.stage,
    uncommitted_recent: r2.uncommitted_recent, stale_uncommitted: r2.stale_uncommitted,
    last_activity_ms: last.length ? Math.max(...last) : null,
  };
}

const TOTAL_FIELDS = ["claims_after_stop", "commits_after_stop", "inflight_finishers", "outbox_r1", "outbox_r2", "stage_r1", "stage_r2",
  "uncommitted_recent", "stale_uncommitted"] as const;

export interface AdmissionQuietSummary {
  mode: "dry_run"; verdict: "pass" | "fail"; stop_at: number; quiet_seconds: number; read1_at: number; read2_at: number;
  orgs: number; org_results: Record<string, AdmissionQuietOrgResult>;
  totals: Record<(typeof TOTAL_FIELDS)[number] | "orgs_pass" | "orgs_fail", number> & { last_activity_ms: number | null };
}

/** The summary from the two reads (pure). Orgs keyed org_1..org_n by position, never by id. */
export function admissionQuietSummary(r1: readonly QuietOrgRead[], r2: readonly QuietOrgRead[], o: { stopAtMs: number; quietSeconds: number; read1At: number; read2At: number }): AdmissionQuietSummary {
  if (r1.length !== r2.length || r1.length === 0) fail("admission_quiet_row_shape");
  const results = r1.map((a, i) => admissionQuietOrgVerdict(a, r2[i]!));
  const totals = Object.fromEntries(TOTAL_FIELDS.map((k) => [k, results.reduce((n, r) => n + r[k], 0)])) as AdmissionQuietSummary["totals"];
  totals.orgs_pass = results.filter((r) => r.verdict === "pass").length;
  totals.orgs_fail = results.length - totals.orgs_pass;
  const last = results.map((r) => r.last_activity_ms).filter((t): t is number => t !== null);
  totals.last_activity_ms = last.length ? Math.max(...last) : null;
  return {
    mode: "dry_run", verdict: totals.orgs_fail === 0 ? "pass" : "fail", stop_at: o.stopAtMs, quiet_seconds: o.quietSeconds,
    read1_at: o.read1At, read2_at: o.read2At, orgs: results.length,
    org_results: Object.fromEntries(results.map((r, i) => [`org_${i + 1}`, r])), totals,
  };
}

export interface AdmissionQuietArgs { orgs: string[]; stopAtMs: number; quietSeconds: number; statementTimeoutMs: number }

/**
 * The tool's argv: `--dry-run` (required; there is no execute), `--stop-at-ms <epoch ms>`, `--quiet-seconds
 * <300..1800>`, `--statement-timeout-ms <1000..600000>`, and `--org <uuid>` 1..64 times (distinct; sorted here).
 */
export function parseAdmissionQuietArgs(argv: readonly string[]): AdmissionQuietArgs {
  let dry = false, stopAt: number | null = null, quiet: number | null = null, timeout: number | null = null;
  const orgs: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!, v = argv[i + 1];
    if (a === "--dry-run" && !dry) { dry = true; continue; }
    if (a === "--stop-at-ms" && stopAt === null && v !== undefined && /^[1-9][0-9]{0,15}$/u.test(v)) { stopAt = Number(v); i++; continue; }
    if (a === "--quiet-seconds" && quiet === null && v !== undefined && /^[1-9][0-9]{2,3}$/u.test(v)) { quiet = Number(v); i++; continue; }
    if (a === "--statement-timeout-ms" && timeout === null && v !== undefined && /^[1-9][0-9]{3,5}$/u.test(v)) { timeout = Number(v); i++; continue; }
    if (a === "--org" && v !== undefined && ORG_UUID.test(v) && !orgs.includes(v)) { orgs.push(v); i++; continue; }
    fail("admission_quiet_args");
  }
  if (!dry || stopAt === null || !Number.isSafeInteger(stopAt) || quiet === null || quiet < ADMISSION_QUIET_MIN_SECONDS ||
      quiet > ADMISSION_QUIET_MAX_SECONDS || timeout === null || timeout < ADMISSION_QUIET_MIN_TIMEOUT_MS ||
      timeout > ADMISSION_QUIET_MAX_TIMEOUT_MS || orgs.length === 0 || orgs.length > ADMISSION_QUIET_MAX_ORGS)
    fail("admission_quiet_args");
  return { orgs: orgs.sort(), stopAtMs: stopAt!, quietSeconds: quiet!, statementTimeoutMs: timeout! };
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
 * A closed, redacted reason only (a pg error message can carry a host, a value or a tenant id): sqlstate_<code>, a
 * db_url_<code>, this tool's admission_quiet_* codes or a backlog_ops_* code; anything else is internal_error.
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
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
}

/**
 * The tool body, injectable for tests: parse argv and stdin, wait for T0, read, wait for T0 + quiet, read, and return
 * the one stdout line (the summary, or {"refused": <code>}) and the exit code (0 pass, 1 fail or refused).
 */
export async function admissionQuietMain(argv: readonly string[], stdin: string, deps: AdmissionQuietDeps): Promise<{ line: string; code: number }> {
  const now = deps.now ?? Date.now, sleep = deps.sleep ?? ((t: number) => new Promise<void>((r) => setTimeout(r, t)));
  const until = async (t: number) => { const d = t - now(); if (d > 0) await sleep(d); };
  try {
    const args = parseAdmissionQuietArgs(argv);
    const input = parseAdmissionQuietInput(stdin);
    if (args.stopAtMs > now() + ADMISSION_QUIET_FUTURE_SKEW_MS) fail("admission_quiet_stop_at_future");
    const read = async () => {
      const client = await deps.connect(input.dbUrl);
      try { return await admissionQuietRead(client, args.orgs, args.stopAtMs, args.statementTimeoutMs); }
      finally { await client.end?.().catch(() => undefined); }
    };
    const t0 = Math.max(now(), args.stopAtMs + ADMISSION_QUIET_SETTLE_MS);
    await until(t0);
    const read1At = now();
    const r1 = await read();
    await until(t0 + args.quietSeconds * 1000);
    const read2At = now();
    const r2 = await read();
    const summary = admissionQuietSummary(r1, r2, { stopAtMs: args.stopAtMs, quietSeconds: args.quietSeconds, read1At, read2At });
    return { line: JSON.stringify(summary), code: summary.verdict === "pass" ? 0 : 1 };
  } catch (e) {
    return { line: JSON.stringify({ refused: admissionQuietRedactedReason(e) }), code: 1 };
  }
}
