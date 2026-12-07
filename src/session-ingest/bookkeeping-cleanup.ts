/** Operator-only driver for the ingest bookkeeping cleanup (docs/design/ingest-bookkeeping-cleanup.md).
 *
 * Each page is ONE short transaction: BEGIN; SET LOCAL statement_timeout (1..5000 ms, which the SQL
 * also requires); one sessions.ingest_bookkeeping_cleanup_<phase>(...) call; COMMIT. Between pages it
 * sleeps pauseMs, so cleanup IO never piles onto the ingest ACK path. Dry run is the default. --execute
 * stays a refusal (55000) until the owner has also enabled the phase in SQL. Two switches, both required.
 * A busy phase lock stops the run: it never waits for another cleaner. Any malformed result, or a
 * cursor that does not strictly advance, stops the run before the next page.
 * Skips are never lost: SQL counts rows it could not take (SKIP LOCKED, or a claim whose Babysitter
 * registration was in flight). `done` is true ONLY when the keyset was exhausted with zero skips over the
 * whole run. Otherwise `incomplete` says why and `resumeFrom` is the cursor of the earliest page that
 * skipped something (null = from the start), so a rerun with --after revisits every skipped row.
 * Output is counts and the resume cursor only. No row content is ever returned or logged.
 */
export type CleanupPhase = "decisions" | "seats" | "custody" | "frozen";
export type CleanupQuery = (sql: string, params: unknown[]) => Promise<{ rows: Record<string, unknown>[] }>;
export interface CleanupSql { transaction<T>(work: (query: CleanupQuery) => Promise<T>): Promise<T> }
export interface CleanupOptions {
  sql: CleanupSql; phase: CleanupPhase; limit: number; maxPages: number; execute: boolean;
  pauseMs: number; statementTimeoutMs: number; after?: unknown;
  maxRows?: number; budgetMs?: number; now?: () => number; sleep?: (ms: number) => Promise<void>;
}
export interface CleanupReport {
  phase: CleanupPhase; mode: "dry-run" | "execute" | "census"; pages: number; scannedRows: number; eligibleRows: number;
  deleted: number; skipped: number; busy: boolean; done: boolean;
  incomplete: null | "locked" | "busy" | "max_pages" | "row_cap" | "time_cap" | "sql_retry";
  busyReason: null | "cleanup_lock" | "erase_lock" | "privacy_lock" | "user_erase_active";
  retrySqlstate: string | null;
  next: unknown; resumeFrom: unknown; blocked: Record<string, number>;
  skippedReasons: { registration: number; rowLock: number }; lagSeconds: number;
}
export class BookkeepingCleanupError extends Error { constructor(readonly code: string) { super("bookkeeping cleanup refused: " + code); } }
const no = (code: string): never => { throw new BookkeepingCleanupError(code); };
const FN: Record<CleanupPhase, string> = { decisions: "decisions", seats: "seats", custody: "custody", frozen: "frozen_census" };
const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/, SEAT = /^(0|[1-9][0-9]{0,18})$/, HEX = /^[0-9a-f]{64}$/;

/** The cursor each phase accepts. Shape-checked here as well as in SQL. */
export function assertCursor(phase: CleanupPhase, v: unknown): void {
  if (v === null || v === undefined) return;
  if (phase === "decisions" && (typeof v !== "string" || !UUID.test(v))) no("cursor");
  if (phase === "seats" && (typeof v !== "string" || !SEAT.test(v) || BigInt(v) > 9223372036854775807n)) no("cursor");
  if (phase === "custody" && (typeof v !== "string" || !HEX.test(v))) no("cursor");
  if (phase === "frozen" && (!Array.isArray(v) || v.length !== 4 || v.some((x) => typeof x !== "string"))) no("cursor");
}
/** Strict advance in the SQL keyset order (uuid and hex: byte order; seat: numeric; frozen: SQL tuple order, checked only for change). */
function advanced(phase: CleanupPhase, prev: unknown, next: unknown): boolean {
  if (prev === null || prev === undefined) return true;
  if (phase === "seats") return BigInt(next as string) > BigInt(prev as string);
  if (phase === "frozen") return JSON.stringify(next) !== JSON.stringify(prev);
  return (next as string) > (prev as string);
}
function body(o: CleanupOptions, after: unknown, limit: number): Record<string, unknown> {
  const a = after === undefined ? null : after;
  if (o.phase === "decisions") return { after: a, rowBudget: limit, execute: o.execute };
  if (o.phase === "frozen") return { after: a, limit };
  return { after: a, limit, execute: o.execute };
}
const nat = (v: unknown) => typeof v === "number" && Number.isSafeInteger(v) && v >= 0;

export async function runBookkeepingCleanup(o: CleanupOptions): Promise<CleanupReport> {
  const minRows = o.phase === "decisions" ? 500 : 1;
  const maxPageRows = o.phase === "seats" || o.phase === "custody" ? 1000 : 5000;
  if (!Object.hasOwn(FN, o.phase) || !Number.isInteger(o.limit) || o.limit < minRows || o.limit > maxPageRows
    || !Number.isInteger(o.maxPages) || o.maxPages < 1 || o.maxPages > 100000
    || !Number.isInteger(o.pauseMs) || o.pauseMs < 0 || o.pauseMs > 60000
    || !Number.isInteger(o.statementTimeoutMs) || o.statementTimeoutMs < 1 || o.statementTimeoutMs > 5000
    || (o.maxRows !== undefined && (!Number.isSafeInteger(o.maxRows) || o.maxRows < minRows))
    || (o.budgetMs !== undefined && (!Number.isSafeInteger(o.budgetMs) || o.budgetMs < 1))
    || (o.phase === "frozen" && o.execute)) no("options");
  assertCursor(o.phase, o.after);
  const sleep = o.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const now = o.now ?? (() => performance.now());
  const deadline = now() + (o.budgetMs ?? Infinity);
  const report: CleanupReport = {
    phase: o.phase, mode: o.phase === "frozen" ? "census" : o.execute ? "execute" : "dry-run", pages: 0, scannedRows: 0,
    eligibleRows: 0, deleted: 0, skipped: 0, busy: false, done: false, incomplete: null, busyReason: null, retrySqlstate: null,
    next: o.after ?? null, resumeFrom: null, blocked: {}, skippedReasons: { registration: 0, rowLock: 0 }, lagSeconds: 0,
  };
  let skippedAt: { cursor: unknown } | null = null;
  let reachedEnd = false;
  for (let i = 0; i < o.maxPages; i++) {
    const limit = Math.min(o.limit, (o.maxRows ?? Infinity) - report.scannedRows);
    if (limit < minRows) {
      report.incomplete = "row_cap";
      break;
    }
    const pause = i > 0 ? o.pauseMs : 0;
    if (Math.floor(deadline - now()) <= pause) {
      report.incomplete = "time_cap";
      break;
    }
    if (pause > 0) await sleep(pause);
    const timeout = Math.min(o.statementTimeoutMs, Math.floor(deadline - now()));
    if (timeout < 1) {
      report.incomplete = "time_cap";
      break;
    }
    let r: Record<string, unknown> | undefined;
    try {
      r = await o.sql.transaction(async (q) => {
        await q(`SET LOCAL statement_timeout=${timeout}`, []);
        return (await q(`SELECT sessions.ingest_bookkeeping_cleanup_${FN[o.phase]}($1::jsonb) AS r`,
          [JSON.stringify(body(o, report.next, limit))])).rows[0]?.r;
      }) as Record<string, unknown> | undefined;
    } catch (e) {
      const code = (e as { code?: string } | null)?.code;
      if (code !== "55P03" && code !== "57014" && code !== "40001" && code !== "40P01") throw e;
      report.incomplete = "sql_retry";
      report.retrySqlstate = code;
      break;
    }
    if (!r || r.phase !== o.phase) return no("result_shape");
    if (r.busy === true) {
      const reason = r.reason ?? "cleanup_lock";
      if (reason !== "cleanup_lock" && reason !== "erase_lock" && reason !== "privacy_lock" && reason !== "user_erase_active") {
        return no("result_shape");
      }
      report.busy = true;
      report.busyReason = reason;
      report.incomplete = "busy";
      break;
    }
    if (r.busy !== undefined && r.busy !== false) no("result_shape");
    if (r.mode !== report.mode || !nat(r.scannedRows) || Number(r.scannedRows) > limit
      || typeof r.done !== "boolean" || typeof r.end !== "boolean" || !nat(r.skipped)
      || r.done !== (r.end && r.skipped === 0) || (!o.execute && r.skipped !== 0)) no("result_shape");
    const eligible = o.phase === "frozen" ? r.bothConditions : r.eligibleRows;
    const deleted = o.phase === "frozen" ? 0 : r.deleted;
    const lag = r.lagSeconds ?? 0;
    if (!nat(eligible) || !nat(deleted) || !nat(lag) || (!o.execute && deleted !== 0)
      || Number(deleted) > Number(eligible) || Number(eligible) > Number(r.scannedRows)) no("result_counts");
    if (r.next === undefined) no("result_shape");
    if (r.next !== null) {
      assertCursor(o.phase, r.next);
      if (!advanced(o.phase, report.next, r.next)) no("cursor_order");
    }
    if (Number(r.skipped) > 0 && skippedAt === null) skippedAt = { cursor: report.next };
    report.pages++;
    report.scannedRows += Number(r.scannedRows);
    report.eligibleRows += Number(eligible);
    report.deleted += Number(deleted);
    report.skipped += Number(r.skipped);
    report.lagSeconds = Math.max(report.lagSeconds, Number(lag));
    const blocked = o.phase === "frozen" ? { slotInitialized: r.slotInitialized, ownedCovered: r.ownedCovered } : r.blocked;
    for (const [k, v] of Object.entries(blocked ?? {})) {
      if (!nat(v) || !/^[a-z][A-Za-z]+$/.test(k) || Object.hasOwn(Object.prototype, k)) no("result_counts");
      report.blocked[k] = (report.blocked[k] ?? 0) + Number(v);
    }
    const reasons = r.skippedReasons as { registration?: unknown; rowLock?: unknown } | undefined;
    const registration = reasons?.registration ?? 0;
    const rowLock = reasons?.rowLock ?? r.skipped;
    if (!nat(registration) || !nat(rowLock) || Number(registration) + Number(rowLock) !== r.skipped) no("result_counts");
    report.skippedReasons.registration += Number(registration);
    report.skippedReasons.rowLock += Number(rowLock);
    if (r.next === null && !r.end) no("result_shape");
    if (r.end) {
      reachedEnd = true;
      report.next = null;
      break;
    }
    report.next = r.next;
  }
  if (report.incomplete === null) {
    report.incomplete = skippedAt ? "locked" : reachedEnd ? null : "max_pages";
  }
  report.done = report.incomplete === null;
  if (!report.done) report.resumeFrom = skippedAt ? skippedAt.cursor : report.next;
  return report;
}

/** Strict CLI parsing: known flags only, each value-taking flag needs a real value (never another --flag,
 * so `--after --execute` is refused rather than reading "--execute" as the cursor), no repeats. */
export interface CleanupArgs { phase: CleanupPhase; limit: number; maxPages: number; pauseMs: number; statementTimeoutMs: number; after: unknown; execute: boolean }
export function parseCleanupArgs(argv: string[]): CleanupArgs {
  const valued = new Set(["phase", "limit", "max-pages", "pause-ms", "timeout-ms", "after"]), got = new Map<string, string>();
  let execute = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (a === "--execute") { if (execute) no("args_repeat"); execute = true; continue; }
    if (!a.startsWith("--") || !valued.has(a.slice(2))) no("args_unknown");
    const k = a.slice(2), v = argv[i + 1];
    if (got.has(k)) no("args_repeat");
    if (v === undefined || v.startsWith("--")) no("args_value");
    got.set(k, v!); i++;
  }
  const phase = got.get("phase") as CleanupPhase | undefined;
  if (!phase || !Object.hasOwn(FN, phase)) no("args_phase");
  const int = (k: string, d: string) => { const v = got.get(k) ?? d; if (!/^[0-9]{1,6}$/.test(v)) no("args_" + k); return Number(v); };
  let after: unknown = null;
  if (got.has("after")) { try { after = JSON.parse(got.get("after")!); } catch { no("args_after"); } assertCursor(phase!, after); }
  return { phase: phase!, limit: int("limit", phase === "decisions" ? "2000" : "1000"), maxPages: int("max-pages", "1"), pauseMs: int("pause-ms", "500"),
    statementTimeoutMs: int("timeout-ms", "3000"), after, execute };
}
/** A closed, redacted reason for any failure: a SQLSTATE, or our own refusal code. Never a message or stack. */
export function redactedReason(e: unknown): string {
  const code = (e as { code?: unknown } | null)?.code;
  if (typeof code === "string" && /^[0-9A-Z]{5}$/.test(code)) return "sqlstate_" + code;
  if ((e instanceof BookkeepingCleanupError) || (e as { name?: unknown })?.name === "OwnerUrlError") return String(code);
  return "internal_error";
}
