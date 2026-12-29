/**
 * sql-quiet-marked-read.ts: the bound reader for the SQL-only quiet evaluator. Mock SQL and a fake store only; nothing
 * real is read. Covers: the keyed statements (exactly one added column, refusal on shape drift), the transaction
 * discipline, keys taken from the source rows (a swap is surfaced to the evaluator, not masked), four-statement key
 * agreement, shaping, scope/boundary/timeout refusals, the bracketing clock, and the inclusive pre-stop backlog read
 * from inbox keys. End to end: three reader samples plus backlog reads feed sqlQuietMarkedSummary to sampled_quiet.
 */
import { expect, test } from "bun:test";
import { ADMISSION_QUIET_BATCHES_SQL, ADMISSION_QUIET_SETTLE_MS } from "../admission-quiet.ts";
import { inboxKeyReceivedAt, keyedStatement, type SqlQuietReadClient, sqlQuietMarkedSample, sqlQuietPreStopBacklog, SQL_QUIET_READ_ATTEMPTS_SQL,
  SQL_QUIET_READ_BATCHES_SQL, SQL_QUIET_READ_OUTBOX_SQL, SQL_QUIET_READ_STAGES_SQL } from "../sql-quiet-marked-read.ts";
import { sqlQuietMarkedSummary } from "../sql-quiet-marked.ts";
import { ObjectStoreError, objectKey, type ObjectStore } from "../../shared/vendor.ts";

const ORG_A = "00000000-0000-4000-8000-0000000000a1", ORG_B = "00000000-0000-4000-8000-0000000000b2";
const STOP = Date.parse("2026-12-26T10:00:00Z");
const err = (p: Promise<unknown>) => p.then(() => null, (e) => (e as Error).message);

/** A mock client answering the four keyed per-org statements from `answer(text, params)`. */
function mockClient(answer: (text: string, orgs: string[]) => Array<Record<string, unknown>>, ro = "on") {
  const log: string[] = [];
  let ended = 0;
  const sql: SqlQuietReadClient & { ended: () => number } = {
    ended: () => ended,
    end: async () => { ended++; },
    query: async (text, params) => {
      const wants = Math.max(0, ...[...text.matchAll(/\$([0-9]+)/gu)].map((m) => Number(m[1])));
      if ((params?.length ?? 0) !== wants) throw new Error(`bind ${params?.length ?? 0} != ${wants}`);
      log.push(/^(BEGIN|SET|ROLLBACK)/u.test(text) ? text : text.includes("unnest(") ? (text.match(/FROM sessions\.([a-z_]+) AS x/u)?.[1] ?? "?") : text.trim().split(/\s+/u).slice(0, 2).join(" "));
      if (text === "SHOW transaction_read_only") return { rows: [{ transaction_read_only: ro }] };
      if (text.includes("AS now_ms")) return { rows: [{ now_ms: String(STOP + 120_000) }] };
      if (text.includes("unnest($1::text[])")) return { rows: answer(text, params![0] as string[]) };
      return { rows: [] };
    },
  };
  return { sql, log };
}
/** Rows as a real server would return them: one per org in ordinality order, keyed by the org it was computed for. */
const keyedRows = (over: (text: string, i: number) => Record<string, unknown> = () => ({})) => (text: string, orgs: string[]) =>
  orgs.map((org, i) => ({ ord: i + 1, org_key: org, claims_after_stop: "0", commits_after_stop: "0", inflight_finishers: "0", late_finishers: "0",
    finishers_multi_attempt: "0", uncommitted_recent: "0", stale_uncommitted: "0", stale_active: "0", stale_attempts_fp: "0", committed: "3",
    committed_fp: "33", batches_fp: "44", n: "7", fp: "-42", after_stop: "0", last_ms: String(STOP - 1000), ...over(text, i) }));
const ticking = (start: number) => { let t = start; return () => (t += 1000); };

test("keyed statements: admission-quiet's four statements with exactly one added source column; shape drift refuses", () => {
  for (const s of [SQL_QUIET_READ_BATCHES_SQL, SQL_QUIET_READ_ATTEMPTS_SQL, SQL_QUIET_READ_OUTBOX_SQL, SQL_QUIET_READ_STAGES_SQL]) {
    expect(s.match(/o\.org_id AS org_key/gu)?.length).toBe(1);
    expect(s).toContain("WITH ORDINALITY AS o(org_id, ord)");
  }
  expect(SQL_QUIET_READ_BATCHES_SQL.replace("o.org_id AS org_key, ", "")).toBe(ADMISSION_QUIET_BATCHES_SQL);
  expect(() => keyedStatement("SELECT 1")).toThrow("sql_quiet_read_sql_shape");
  expect(() => keyedStatement(ADMISSION_QUIET_BATCHES_SQL + ADMISSION_QUIET_BATCHES_SQL)).toThrow("sql_quiet_read_sql_shape");
});

test("sample: one read-only transaction, the four keyed statements, always rolled back; keys from the rows; bracketing clock", async () => {
  const { sql, log } = mockClient(keyedRows());
  const s = await sqlQuietMarkedSample(sql, [ORG_A, ORG_B], STOP, 60000, ticking(STOP + 100_000));
  expect(log).toEqual(["BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "SHOW transaction_read_only", "SET LOCAL statement_timeout = 60000",
    "SET LOCAL lock_timeout = 5000", "SELECT floor(extract(epoch", "ingest_batches", "ingest_claim_attempts", "ingest_buffer_outbox", "ingest_stage_intents", "ROLLBACK"]);
  expect(s.scope).toEqual([ORG_A, ORG_B]);
  expect(s.stopAtMs).toBe(STOP);
  expect([s.startMs, s.endMs]).toEqual([STOP + 101_000, STOP + 102_000]);
  expect(s.rows.map((r) => [r.key, r.committed, r.committed_fp, r.attempts, r.attempts_fp, r.inbox, r.last_activity_ms]))
    .toEqual([[ORG_A, 3, "33", 7, "-42", 0, STOP - 1000], [ORG_B, 3, "33", 7, "-42", 0, STOP - 1000]]);
  const off = mockClient(keyedRows(), "off");
  expect(await err(sqlQuietMarkedSample(off.sql, [ORG_A], STOP, 60000))).toBe("sql_quiet_read_not_read_only");
  expect(off.log.at(-1)).toBe("ROLLBACK");
});

test("sample: returned only after a confirmed ROLLBACK; a failed ROLLBACK discards the connection and refuses; a read error wins", async () => {
  let ended = 0;
  const failRollback = (base: ReturnType<typeof mockClient>, endFails = false): SqlQuietReadClient => ({ query: async (text: string, params?: unknown[]) => {
    if (text === "ROLLBACK") { await base.sql.query(text, params); throw new Error("connection reset"); }
    return base.sql.query(text, params);
  }, end: async () => { ended++; if (endFails) throw new Error("end failed"); } });
  const ok = mockClient(keyedRows());
  expect(await err(sqlQuietMarkedSample(failRollback(ok), [ORG_A], STOP, 60000))).toBe("sql_quiet_read_rollback_failed");
  expect(ended).toBe(1);
  expect(await err(sqlQuietMarkedSample(failRollback(ok, true), [ORG_A], STOP, 60000))).toBe("sql_quiet_read_disposal_failed");
  expect(ended).toBe(2);
  const bad = mockClient(keyedRows(() => ({ committed: "-1" })));
  expect(await err(sqlQuietMarkedSample(failRollback(bad), [ORG_A], STOP, 60000))).toBe("sql_quiet_read_count_shape");
  expect(ended).toBe(3);
  // A successful ROLLBACK never disposes: the connection stays usable.
  await sqlQuietMarkedSample(ok.sql, [ORG_A], STOP, 60000);
  expect(ok.sql.ended()).toBe(0);
});

test("sample: a rejection with null, undefined or a string is still a failure, never an empty success", async () => {
  for (const value of [null, undefined, "x"]) {
    const base = mockClient(keyedRows());
    const rejecting: SqlQuietReadClient = { end: base.sql.end, query: async (text: string, params?: unknown[]) => {
      if (text.includes("ingest_claim_attempts AS x")) return Promise.reject(value);
      return base.sql.query(text, params);
    } };
    expect(await err(sqlQuietMarkedSample(rejecting, [ORG_A], STOP, 60000))).toBe("sql_quiet_read_failed");
    expect(base.log.at(-1)).toBe("ROLLBACK");
  }
});

test("sample: a client without end() is refused before any statement (disposal must be guaranteed)", async () => {
  const { sql, log } = mockClient(keyedRows());
  const noEnd = { query: sql.query } as unknown as SqlQuietReadClient;
  expect(await err(sqlQuietMarkedSample(noEnd, [ORG_A], STOP, 60000))).toBe("sql_quiet_read_no_disposal");
  expect(await err(sqlQuietMarkedSample(null as unknown as SqlQuietReadClient, [ORG_A], STOP, 60000))).toBe("sql_quiet_read_no_disposal");
  expect(log).toEqual([]);
});

test("sample: the bracketing clock is never clamped: a regression or a non-integer value refuses", async () => {
  const { sql } = mockClient(keyedRows());
  const seq = (...v: number[]) => { let i = 0; return () => v[i++]!; };
  expect(await err(sqlQuietMarkedSample(sql, [ORG_A], STOP, 60000, seq(STOP + 5000, STOP + 4000)))).toBe("sql_quiet_read_clock_regressed");
  expect(await err(sqlQuietMarkedSample(sql, [ORG_A], STOP, 60000, seq(Number.NaN)))).toBe("sql_quiet_read_clock_invalid");
  expect(await err(sqlQuietMarkedSample(sql, [ORG_A], STOP, 60000, seq(STOP + 1000, STOP + 1000.5)))).toBe("sql_quiet_read_clock_invalid");
  const same = await sqlQuietMarkedSample(sql, [ORG_A], STOP, 60000, seq(STOP + 7000, STOP + 7000));
  expect([same.startMs, same.endMs]).toEqual([STOP + 7000, STOP + 7000]);
});

test("sample: a swapped source row is passed through with ITS key, so the evaluator refuses the sample instead of attributing it", async () => {
  const swapped = mockClient((text, orgs) => keyedRows()(text, orgs).map((r, i) => ({ ...r, org_key: orgs[orgs.length - 1 - i] })));
  const s = await sqlQuietMarkedSample(swapped.sql, [ORG_A, ORG_B], STOP, 60000);
  expect(s.rows.map((r) => r.key)).toEqual([ORG_B, ORG_A]);
  const summary = sqlQuietMarkedSummary([ORG_A, ORG_B], [s], { pre: { boundaryMs: STOP, scope: [ORG_A, ORG_B] }, post: null, deploys: null,
    quietSeconds: 300, preStop: null, preStopRecheck: null });
  expect(summary.coverage.samples_matched).toBe(0);
  expect(summary.gaps).toContain("sample_unmatched");
});

test("sample: the four statements must agree on each row's key; missing keys, wrong row counts and bad shapes refuse", async () => {
  const disagree = mockClient((text, orgs) => keyedRows()(text, orgs).map((r) => (text.includes("ingest_buffer_outbox") ? { ...r, org_key: ORG_B } : r)));
  expect(await err(sqlQuietMarkedSample(disagree.sql, [ORG_A, ORG_B], STOP, 60000))).toBe("sql_quiet_read_key_mismatch");
  expect(disagree.log.at(-1)).toBe("ROLLBACK");
  const noKey = mockClient((text, orgs) => keyedRows()(text, orgs).map(({ org_key: _k, ...r }) => r));
  expect(await err(sqlQuietMarkedSample(noKey.sql, [ORG_A], STOP, 60000))).toBe("sql_quiet_read_row_shape");
  const short = mockClient((text, orgs) => keyedRows()(text, orgs).slice(0, 1));
  expect(await err(sqlQuietMarkedSample(short.sql, [ORG_A, ORG_B], STOP, 60000))).toBe("sql_quiet_read_row_shape");
  const badFp = mockClient(keyedRows(() => ({ committed_fp: "1.5" })));
  expect(await err(sqlQuietMarkedSample(badFp.sql, [ORG_A], STOP, 60000))).toBe("sql_quiet_read_count_shape");
  const negative = mockClient(keyedRows(() => ({ committed: "-1" })));
  expect(await err(sqlQuietMarkedSample(negative.sql, [ORG_A], STOP, 60000))).toBe("sql_quiet_read_count_shape");
});

test("sample: scope, boundary and timeout refusals happen before any statement", async () => {
  const { sql, log } = mockClient(keyedRows());
  const bad: Array<[readonly string[], number, number, string]> = [
    [[], STOP, 60000, "sql_quiet_read_scope"], [[ORG_A, ORG_A], STOP, 60000, "sql_quiet_read_scope"], [[ORG_A.toUpperCase()], STOP, 60000, "sql_quiet_read_scope"],
    [Array.from({ length: 65 }, (_, i) => `${String(i).padStart(8, "0")}-0000-4000-8000-000000000000`), STOP, 60000, "sql_quiet_read_scope"],
    // eslint-disable-next-line no-sparse-arrays
    [[ORG_A, , ORG_B] as unknown as string[], STOP, 60000, "sql_quiet_read_scope"],
    [[ORG_A], 0, 60000, "sql_quiet_read_boundary"], [[ORG_A], 1.5, 60000, "sql_quiet_read_boundary"], [[ORG_A], STOP, 999, "sql_quiet_read_timeout"],
  ];
  for (const [scope, b, t, code] of bad) expect(await err(sqlQuietMarkedSample(sql, scope, b, t))).toBe(code);
  expect(log).toEqual([]);
});

/** A fake store over `items` (key, size, lastModified), listing by prefix. */
const fakeStore = (items: Array<{ key: string; size: number }>, prefixes: string[] = []) => ({
  list: async (prefix: unknown) => { prefixes.push(String(prefix)); return { items: items.filter((i) => i.key.startsWith(String(prefix)))
    .map((i) => ({ key: objectKey(i.key), size: i.size, lastModified: new Date(STOP) })) }; },
}) as unknown as ObjectStore;
const root = "96bulls/.admission-inbox", receipt = "r=" + "a".repeat(64);
const attemptKey = (org: string, receivedAt: number) => `${root}/${org}/v1/ws=w/m=srv_1/${receipt}/a=${String(receivedAt).padStart(15, "0")}-0123456789abcdef.ndjson.zst`;

test("inbox key: receivedAt parsed from the attempt key; anything else is NaN", () => {
  expect(inboxKeyReceivedAt(attemptKey(ORG_A, STOP))).toBe(STOP);
  expect(Number.isNaN(inboxKeyReceivedAt(`${root}/${ORG_A}/v1/x/outcome-admitted.json`))).toBe(true);
});

test("backlog: per org, pending attempts AT OR BEFORE the boundary (inclusive), tombstones and other orgs excluded, store errors refuse", async () => {
  const items = [
    { key: attemptKey(ORG_A, STOP - 5000), size: 4096 },     // pre-stop: counts
    { key: attemptKey(ORG_A, STOP), size: 4096 },            // exactly at the boundary: counts (inclusive)
    { key: attemptKey(ORG_A, STOP + 1), size: 4096 },        // after: direct lane, not counted
    { key: attemptKey(ORG_A, STOP - 9000), size: 40 },       // tombstoned: not pending
    { key: `${root}/${ORG_A}x/v1/ws=w/m=srv_1/${receipt}/a=000000000000003-0123456789abcdef.ndjson.zst`, size: 4096 },
    { key: attemptKey(ORG_B, STOP + 60_000), size: 4096 },
  ];
  const prefixes: string[] = [];
  const r = await sqlQuietPreStopBacklog(fakeStore(items, prefixes), [ORG_A, ORG_B], STOP);
  expect(r).toEqual({ scope: [ORG_A, ORG_B], boundaryMs: STOP, inclusive: true, perOrg: [2, 0] });
  expect(prefixes).toEqual([`${root}/${ORG_A}`, `${root}/${ORG_B}`]);
  const denied = { list: async () => { throw new ObjectStoreError("unauthorized", "s3", "AccessDenied"); } } as unknown as ObjectStore;
  expect(await err(sqlQuietPreStopBacklog(denied, [ORG_A], STOP))).toBe("sql_quiet_read_inbox_unauthorized");
  expect(await err(sqlQuietPreStopBacklog(fakeStore([]), [ORG_A], 0))).toBe("sql_quiet_read_boundary");
});

test("end to end: three reader samples plus the backlog reads give the evaluator a sampled_quiet; a changed read gives activity", async () => {
  const scope = [ORG_A, ORG_B];
  const { sql } = mockClient(keyedRows());
  const clock = ticking(STOP + ADMISSION_QUIET_SETTLE_MS);
  const s1 = await sqlQuietMarkedSample(sql, scope, STOP, 60000, clock);
  const later = (by: number) => { let t = s1.endMs + by; return () => (t += 1000); };
  const s2 = await sqlQuietMarkedSample(sql, scope, STOP, 60000, later(300_000));
  const s3 = await sqlQuietMarkedSample(sql, scope, STOP, 60000, later(400_000));
  const store = fakeStore([]);
  const preStop = await sqlQuietPreStopBacklog(store, scope, STOP);
  const recheck = { ...(await sqlQuietPreStopBacklog(store, scope, STOP)), readAtMs: s3.endMs + 1000 };
  const coverage = { pre: { boundaryMs: STOP, scope }, post: { held: true, scope, readAtMs: s3.endMs + 2000 },
    deploys: { complete: true, unchanged: true, overlap: false, fromMs: STOP - 1, toMs: s3.endMs + 3000 }, quietSeconds: 300, preStop, preStopRecheck: recheck };
  const quiet = sqlQuietMarkedSummary(scope, [s1, s2, s3], coverage);
  expect([quiet.result, quiet.evidence, quiet.gaps]).toEqual(["sampled_quiet", "sampled_three_reads", []]);
  const moved = mockClient(keyedRows((text) => (text.includes("ingest_batches") ? { committed: "4", committed_fp: "34" } : {})));
  const s3b = await sqlQuietMarkedSample(moved.sql, scope, STOP, 60000, later(400_000));
  expect(sqlQuietMarkedSummary(scope, [s1, s2, s3b], coverage).result).toBe("activity");
});
