/**
 * The BOUND READER for sql-quiet-marked.ts (E11-M): a DRAFT, not wired into any workflow, tool or gate. It reads
 * nothing on import and writes nothing ever.
 *
 * Two reads, both shaped exactly as the evaluator's input contract requires:
 *
 *   sqlQuietMarkedSample   one SQL sample for the exact ordered scope, read with stop_at = the boundary. It reuses
 *                          admission-quiet.ts's four reviewed per-org statements unchanged except for ONE added output
 *                          column: the org key the statement's own `unnest(...) WITH ORDINALITY` row was computed for
 *                          (`o.org_id AS org_key`). Each row's `key` is taken from that column, never assigned by
 *                          expected position (the evaluator's READER CONTRACT), and all four statements must agree on
 *                          it row for row. The rewrite is checked to have applied exactly once per statement, so a
 *                          change to admission-quiet.ts's perOrg() shape refuses (`sql_quiet_read_sql_shape`) instead of
 *                          silently reading without keys. Same transaction discipline as admissionQuietRead: one
 *                          REPEATABLE READ READ ONLY transaction, verified read-only, bounded statement and lock
 *                          timeouts, always rolled back, and a sample is returned only after a CONFIRMED ROLLBACK. The
 *                          client must provide end() (refused up front otherwise): a failed ROLLBACK discards the
 *                          connection and refuses. Failure is tracked by a flag, so a rejection with null or
 *                          undefined can never become an empty success. startMs/endMs are this process's
 *                          clock bracketing the whole transaction (start before BEGIN, end after ROLLBACK); a clock
 *                          that goes backwards, or a non-integer clock value, refuses rather than being clamped.
 *
 *   sqlQuietPreStopBacklog per org, the still-pending admission-inbox attempts whose receivedAt is AT OR BEFORE the
 *                          boundary (sqlQuietPreStopCounted: inclusive, fail closed). receivedAt is the one embedded in
 *                          the attempt KEY (async-admission.ts inboxKey: `a=<15-digit ms>-<nonce>`), so no body is read.
 *                          Enumeration is pendingAdmissions at ANY age (olderThanMs -Infinity), slash-bounded per org.
 *                          A key whose receivedAt cannot be parsed counts (fail closed).
 *
 * Scope: org keys must be lowercase UUIDs (as admission-quiet), dense, non-empty, unique, at most
 * ADMISSION_QUIET_MAX_ORGS. Errors are closed codes and never carry an org id.
 */
import { ADMISSION_QUIET_BATCHES_SQL, ADMISSION_QUIET_ATTEMPTS_SQL, ADMISSION_QUIET_KEY_ROOT, ADMISSION_QUIET_LOCK_TIMEOUT_MS,
  ADMISSION_QUIET_MAX_ORGS, ADMISSION_QUIET_MAX_TIMEOUT_MS, ADMISSION_QUIET_MIN_TIMEOUT_MS, ADMISSION_QUIET_NOW_SQL, ADMISSION_QUIET_OUTBOX_SQL,
  ADMISSION_QUIET_SETTLE_MS, ADMISSION_QUIET_STAGES_SQL, ADMISSION_QUIET_STALE_MS, type QuietSql } from "./admission-quiet.ts";
import { pendingAdmissions } from "./async-admission.ts";
import { sqlQuietPreStopCounted, type SqlQuietMarkedCoverage, type SqlQuietRow, type SqlQuietSample } from "./sql-quiet-marked.ts";
import { isObjectStoreError, type ObjectStore } from "../shared/vendor.ts";

const fail = (code: string): never => { throw new Error(code); };
const ORG_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;

/** The exact projection perOrg() emits; the reader adds the key column right after it. */
const PER_ORG_HEAD = "SELECT o.ord::int AS ord, c.* FROM unnest($1::text[]) WITH ORDINALITY AS o(org_id, ord)";
const PER_ORG_KEYED = "SELECT o.ord::int AS ord, o.org_id AS org_key, c.* FROM unnest($1::text[]) WITH ORDINALITY AS o(org_id, ord)";
/** admission-quiet's statement with the source key column added; refuses unless the head occurs exactly once. */
export function keyedStatement(text: string): string {
  const at = text.indexOf(PER_ORG_HEAD);
  if (at < 0 || text.indexOf(PER_ORG_HEAD, at + 1) >= 0) fail("sql_quiet_read_sql_shape");
  // A function replacer: the replacement holds "$1", which a string replacement would treat as a pattern.
  return text.replace(PER_ORG_HEAD, () => PER_ORG_KEYED);
}
export const SQL_QUIET_READ_BATCHES_SQL = keyedStatement(ADMISSION_QUIET_BATCHES_SQL);
export const SQL_QUIET_READ_ATTEMPTS_SQL = keyedStatement(ADMISSION_QUIET_ATTEMPTS_SQL);
export const SQL_QUIET_READ_OUTBOX_SQL = keyedStatement(ADMISSION_QUIET_OUTBOX_SQL);
export const SQL_QUIET_READ_STAGES_SQL = keyedStatement(ADMISSION_QUIET_STAGES_SQL);

/** Shaping exactly as admission-quiet.ts's reader (count / time / print), so the evaluator's isRow accepts the same values. */
const count = (v: unknown): number => {
  const n = typeof v === "string" && /^[0-9]{1,16}$/u.test(v) ? Number(v) : v;
  if (typeof n !== "number" || !Number.isSafeInteger(n) || n < 0) fail("sql_quiet_read_count_shape");
  return n as number;
};
const time = (v: unknown): number | null => (v === null || v === undefined ? null : count(v));
const print = (v: unknown): string => {
  if (typeof v !== "string" || !/^-?[0-9]{1,40}$/u.test(v)) fail("sql_quiet_read_count_shape");
  return v as string;
};

function checkScope(scope: readonly string[]): string[] {
  if (!Array.isArray(scope) || scope.length === 0 || scope.length > ADMISSION_QUIET_MAX_ORGS) fail("sql_quiet_read_scope");
  const out: string[] = [];
  for (let i = 0; i < scope.length; i++) {
    if (!Object.prototype.hasOwnProperty.call(scope, i) || typeof scope[i] !== "string" || !ORG_UUID.test(scope[i]!)) fail("sql_quiet_read_scope");
    out.push(scope[i]!);
  }
  if (new Set(out).size !== out.length) fail("sql_quiet_read_scope");
  return out;
}
/** The bracketing clock must give positive safe-integer epoch ms; anything else refuses. */
const readClock = (clock: () => number): number => {
  const t = clock();
  if (!Number.isSafeInteger(t) || t <= 0) fail("sql_quiet_read_clock_invalid");
  return t;
};
/** A client the reader can DISPOSE of: `end` is required, so a failed ROLLBACK can always discard the connection. */
export type SqlQuietReadClient = QuietSql & { end: () => Promise<unknown> };
const checkBoundary = (b: number) => { if (!Number.isSafeInteger(b) || b <= 0) fail("sql_quiet_read_boundary"); };

/**
 * One bound SQL sample. `boundaryMs` is the stop boundary from the PRE marker snapshot (the evaluator refuses a sample
 * whose stopAtMs differs from it). `clock` is injectable for tests; it must be the same clock the caller uses for the
 * PRE/POST snapshots and the backlog recheck.
 */
export async function sqlQuietMarkedSample(sql: SqlQuietReadClient, scope: readonly string[], boundaryMs: number, statementTimeoutMs: number,
  clock: () => number = Date.now): Promise<SqlQuietSample> {
  // Disposal must be available before anything is sent: without it a failed ROLLBACK could not be resolved.
  if (sql === null || typeof sql !== "object" || typeof sql.query !== "function" || typeof sql.end !== "function") fail("sql_quiet_read_no_disposal");
  const orgs = checkScope(scope);
  checkBoundary(boundaryMs);
  if (!Number.isSafeInteger(statementTimeoutMs) || statementTimeoutMs < ADMISSION_QUIET_MIN_TIMEOUT_MS || statementTimeoutMs > ADMISSION_QUIET_MAX_TIMEOUT_MS) fail("sql_quiet_read_timeout");
  const stop = new Date(boundaryMs).toISOString(), settle = new Date(boundaryMs + ADMISSION_QUIET_SETTLE_MS).toISOString(),
    stale = new Date(boundaryMs - ADMISSION_QUIET_STALE_MS).toISOString();
  const startMs = readClock(clock);
  let rows: SqlQuietRow[] = [];
  // Failure is tracked by a FLAG, never by the thrown value: a rejection with null or undefined is still a failure.
  let readFailed = false, readError: unknown;
  try {
    await sql.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    const ro = await sql.query("SHOW transaction_read_only");
    if (ro.rows[0]?.transaction_read_only !== "on") fail("sql_quiet_read_not_read_only");
    await sql.query(`SET LOCAL statement_timeout = ${statementTimeoutMs}`);
    await sql.query(`SET LOCAL lock_timeout = ${ADMISSION_QUIET_LOCK_TIMEOUT_MS}`);
    count((await sql.query(ADMISSION_QUIET_NOW_SQL)).rows[0]?.now_ms);
    /** Rows in ordinality order; each carries the key its statement computed it for (taken from the row, checked below). */
    const read = async (text: string, params: unknown[]) => {
      const r = (await sql.query(text, params)).rows;
      if (r.length !== orgs.length || r.some((row, i) => Number(row.ord) !== i + 1 || typeof row.org_key !== "string")) fail("sql_quiet_read_row_shape");
      return r;
    };
    const timed = [orgs, stop, settle];
    const b = await read(SQL_QUIET_READ_BATCHES_SQL, [...timed, stale]);
    const a = await read(SQL_QUIET_READ_ATTEMPTS_SQL, [orgs]);
    const o = await read(SQL_QUIET_READ_OUTBOX_SQL, timed);
    const s = await read(SQL_QUIET_READ_STAGES_SQL, timed);
    rows = b.map((bi, i): SqlQuietRow => {
      const key = bi.org_key as string, ai = a[i]!, oi = o[i]!, si = s[i]!;
      // The four statements must agree on which org each row is: a disagreement is a reader fault, never attributed.
      if (ai.org_key !== key || oi.org_key !== key || si.org_key !== key) fail("sql_quiet_read_key_mismatch");
      const times = [time(bi.last_ms), time(oi.last_ms), time(si.last_ms)].filter((t): t is number => t !== null);
      return {
        key,
        claims_after_stop: count(bi.claims_after_stop), commits_after_stop: count(bi.commits_after_stop), inflight_finishers: count(bi.inflight_finishers),
        late_finishers: count(bi.late_finishers), finishers_multi_attempt: count(bi.finishers_multi_attempt), uncommitted_recent: count(bi.uncommitted_recent),
        stale_uncommitted: count(bi.stale_uncommitted), stale_active: count(bi.stale_active), stale_attempts_fp: print(bi.stale_attempts_fp),
        committed: count(bi.committed), committed_fp: print(bi.committed_fp), batches_fp: print(bi.batches_fp),
        attempts: count(ai.n), attempts_fp: print(ai.fp),
        outbox: count(oi.n), outbox_fp: print(oi.fp), outbox_after_stop: count(oi.after_stop),
        stage: count(si.n), stage_fp: print(si.fp), stage_after_stop: count(si.after_stop), inbox: 0,
        last_activity_ms: times.length ? Math.max(...times) : null,
      };
    });
  } catch (e) {
    readFailed = true;
    readError = e;
  }
  // Disposal: a sample is returned only when its transaction is CONFIRMED rolled back. A failed ROLLBACK leaves the
  // transaction unresolved, so the connection is discarded with end() (required) and the call refuses; if end() also
  // fails, the refusal says disposal failed. A failed read always refuses: with its own error, or, when it rejected with
  // a non-Error value (null, undefined, a string), with sql_quiet_read_failed. No path returns rows after a failure.
  let rolledBack = true;
  try { await sql.query("ROLLBACK"); } catch { rolledBack = false; }
  let disposed = true;
  if (!rolledBack) { try { await sql.end(); } catch { disposed = false; } }
  if (readFailed) {
    if (readError instanceof Error) throw readError;
    fail("sql_quiet_read_failed");
  }
  if (!rolledBack) fail(disposed ? "sql_quiet_read_rollback_failed" : "sql_quiet_read_disposal_failed");
  const endMs = readClock(clock);
  // No clamping: a clock that went backwards cannot bracket the transaction, so the sample is refused.
  if (endMs < startMs) fail("sql_quiet_read_clock_regressed");
  return { scope: [...orgs], stopAtMs: boundaryMs, startMs, endMs, rows };
}

/** receivedAt embedded in an inbox attempt key (`.../a=<15 digits>-<16 hex>.ndjson.zst`); NaN when it cannot be read. */
export function inboxKeyReceivedAt(key: string): number {
  const m = /\/a=(\d{15})-[0-9a-f]{16}\.ndjson\.zst$/u.exec(key);
  return m ? Number(m[1]) : Number.NaN;
}

/**
 * The pre-stop backlog, per org in scope order: pending attempts with receivedAt AT OR BEFORE the boundary. Shaped as
 * the evaluator's `preStop`; pass `readAtMs` (taken by the caller with the same clock, before the first LIST) to shape
 * it as `preStopRecheck` instead.
 */
export async function sqlQuietPreStopBacklog(store: ObjectStore, scope: readonly string[], boundaryMs: number): Promise<NonNullable<SqlQuietMarkedCoverage["preStop"]>> {
  const orgs = checkScope(scope);
  checkBoundary(boundaryMs);
  const perOrg: number[] = [];
  for (const org of orgs) {
    let n = 0;
    try {
      for await (const m of pendingAdmissions(store, ADMISSION_QUIET_KEY_ROOT, { nowMs: 0, olderThanMs: Number.NEGATIVE_INFINITY, orgId: org })) {
        if (sqlQuietPreStopCounted(inboxKeyReceivedAt(m.key), boundaryMs)) n++;
      }
    } catch (e) {
      if (isObjectStoreError(e)) fail(`sql_quiet_read_inbox_${String((e as { code: string }).code).replace(/[^a-z0-9_]/gu, "_").slice(0, 20)}`);
      throw e;
    }
    perOrg.push(n);
  }
  return { scope: [...orgs], boundaryMs, inclusive: true, perOrg };
}
