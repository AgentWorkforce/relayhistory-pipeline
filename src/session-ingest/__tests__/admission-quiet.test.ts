/**
 * admission-quiet-dry's tool (src/session-ingest/admission-quiet.ts): the per-org verdict rules, argv and stdin, the
 * read timing (fake clock, no sleep), the read transaction's shape, and that no org id reaches the output. No
 * database: the SQL is mocked here and run for real in admission-quiet.pglite.test.ts.
 */
import { expect, test } from "bun:test";
import { countsOnly } from "../backlog-ops.ts";
import {
  ADMISSION_QUIET_SETTLE_MS,
  admissionQuietMain,
  admissionQuietOrgVerdict,
  admissionQuietRead,
  admissionQuietRedactedReason,
  admissionQuietSummary,
  parseAdmissionQuietArgs,
  parseAdmissionQuietInput,
  type QuietOrgRead,
  type QuietSql,
} from "../admission-quiet.ts";

// Test fixtures only.
const ORG_A = "00000000-0000-4000-8000-0000000000a1", ORG_B = "00000000-0000-4000-8000-0000000000b2";
const STOP = Date.parse("2026-12-08T10:00:00.000Z");
const fail = (fn: () => unknown) => { try { fn(); return null; } catch (e) { return (e as Error).message; } };

const read = (over: Partial<QuietOrgRead> = {}): QuietOrgRead => ({
  claims_after_stop: 0, commits_after_stop: 0, inflight_finishers: 0, uncommitted_recent: 0, stale_uncommitted: 0, outbox: 10, stage: 12,
  last_activity_ms: STOP - 5000, ...over,
});

test("verdict: a quiet org passes; an in-flight finisher (claimed before, committed after the stop) is allowed", () => {
  expect(admissionQuietOrgVerdict(read(), read())).toMatchObject({ verdict: "pass", reason: "none" });
  // Two batches claimed before the stop finished after it: commits_after_stop == inflight_finishers.
  const r = admissionQuietOrgVerdict(read({ commits_after_stop: 1, inflight_finishers: 1, uncommitted_recent: 1 }),
    read({ commits_after_stop: 2, inflight_finishers: 2 }));
  expect(r).toEqual({ verdict: "pass", reason: "none", claims_after_stop: 0, commits_after_stop: 2, inflight_finishers: 2, outbox_r1: 10, outbox_r2: 10,
    stage_r1: 12, stage_r2: 12, uncommitted_recent: 0, stale_uncommitted: 0, last_activity_ms: STOP - 5000 });
});

test("verdict: a claim after the stop fails (in either read); a commit of a post-stop claim fails", () => {
  expect(admissionQuietOrgVerdict(read(), read({ claims_after_stop: 1 }))).toMatchObject({ verdict: "fail", reason: "claim_after_stop", claims_after_stop: 1 });
  // A claim seen by read 1 and gone by read 2 (a deleted batch) still fails.
  expect(admissionQuietOrgVerdict(read({ claims_after_stop: 2 }), read())).toMatchObject({ verdict: "fail", reason: "claim_after_stop", claims_after_stop: 2 });
  expect(admissionQuietOrgVerdict(read(), read({ commits_after_stop: 3, inflight_finishers: 2 }))).toMatchObject({ verdict: "fail", reason: "commit_after_stop" });
});

test("verdict: outbox or stage-intent drift between the reads fails, in either direction", () => {
  expect(admissionQuietOrgVerdict(read(), read({ outbox: 11 }))).toMatchObject({ verdict: "fail", reason: "outbox_moved", outbox_r1: 10, outbox_r2: 11 });
  expect(admissionQuietOrgVerdict(read(), read({ outbox: 9 }))).toMatchObject({ verdict: "fail", reason: "outbox_moved" });
  expect(admissionQuietOrgVerdict(read(), read({ stage: 13 }))).toMatchObject({ verdict: "fail", reason: "stage_moved", stage_r1: 12, stage_r2: 13 });
});

test("verdict: a recent uncommitted batch fails; a stale one (over 24 h) is reported only", () => {
  expect(admissionQuietOrgVerdict(read(), read({ uncommitted_recent: 1 }))).toMatchObject({ verdict: "fail", reason: "uncommitted_recent", uncommitted_recent: 1 });
  expect(admissionQuietOrgVerdict(read({ stale_uncommitted: 4 }), read({ stale_uncommitted: 4 }))).toMatchObject({ verdict: "pass", reason: "none", stale_uncommitted: 4 });
  // The most serious reason wins.
  expect(admissionQuietOrgVerdict(read(), read({ claims_after_stop: 1, outbox: 11, uncommitted_recent: 1 })).reason).toBe("claim_after_stop");
});

test("summary: PASS only when every org passes; orgs keyed org_1..org_n; totals sum; counts only", () => {
  const s = admissionQuietSummary([read(), read({ stale_uncommitted: 1 })], [read({ commits_after_stop: 1, inflight_finishers: 1 }), read({ stale_uncommitted: 1, last_activity_ms: null })],
    { stopAtMs: STOP, quietSeconds: 600, read1At: STOP + 60_000, read2At: STOP + 660_000 });
  expect(s.verdict).toBe("pass");
  expect(Object.keys(s.org_results)).toEqual(["org_1", "org_2"]);
  expect(s.totals).toMatchObject({ commits_after_stop: 1, inflight_finishers: 1, stale_uncommitted: 1, outbox_r1: 20, outbox_r2: 20, orgs_pass: 2, orgs_fail: 0 });
  expect(countsOnly(JSON.parse(JSON.stringify(s)))).toEqual(JSON.parse(JSON.stringify(s)));
  const f = admissionQuietSummary([read(), read()], [read(), read({ outbox: 11 })], { stopAtMs: STOP, quietSeconds: 600, read1At: 1, read2At: 2 });
  expect([f.verdict, f.org_results.org_2!.reason, f.totals.orgs_fail]).toEqual(["fail", "outbox_moved", 1]);
  expect(fail(() => admissionQuietSummary([], [], { stopAtMs: STOP, quietSeconds: 600, read1At: 1, read2At: 2 }))).toBe("admission_quiet_row_shape");
});

test("argv: --dry-run, --stop-at-ms, --quiet-seconds 300..1800, --statement-timeout-ms, 1..64 distinct orgs (sorted); nothing else", () => {
  const ok = ["--dry-run", "--stop-at-ms", String(STOP), "--quiet-seconds", "600", "--statement-timeout-ms", "120000", "--org", ORG_B, "--org", ORG_A];
  expect(parseAdmissionQuietArgs(ok)).toEqual({ orgs: [ORG_A, ORG_B], stopAtMs: STOP, quietSeconds: 600, statementTimeoutMs: 120000 });
  const bad: string[][] = [
    ok.filter((a) => a !== "--dry-run"), ["--execute", ...ok.slice(1)], ok.slice(0, 7),
    ok.map((a) => (a === "600" ? "299" : a)), ok.map((a) => (a === "600" ? "1801" : a)),
    ok.map((a) => (a === String(STOP) ? "2026-12-08T10:00:00Z" : a)), ok.map((a) => (a === String(STOP) ? "-1" : a)),
    ok.map((a) => (a === "120000" ? "999" : a)), ok.map((a) => (a === ORG_A ? ORG_A.toUpperCase() : a)), [...ok, "--org", ORG_A],
    [...ok, "--checkpoint-file", "x"], [...ok, "--stop-at-ms", String(STOP)],
    [...ok.slice(0, 7), ...Array.from({ length: 65 }, (_, i) => ["--org", `${String(i).padStart(8, "0")}-0000-4000-8000-000000000000`]).flat()],
  ];
  for (const argv of bad) expect(fail(() => parseAdmissionQuietArgs(argv))).toBe("admission_quiet_args");
});

test("stdin: exactly {dbUrl} on one line", () => {
  expect(parseAdmissionQuietInput(JSON.stringify({ dbUrl: "postgresql://x" }) + "\n")).toEqual({ dbUrl: "postgresql://x" });
  for (const bad of ["", "x", "[]", JSON.stringify({ dbUrl: "postgresql://x", session: "s" }), JSON.stringify({ db: "x" })])
    expect(fail(() => parseAdmissionQuietInput(bad))).toBe("admission_quiet_stdin_invalid");
  expect(fail(() => parseAdmissionQuietInput(JSON.stringify({ dbUrl: "" })))).toBe("admission_quiet_db_url_required");
});

/** A mock client: records every statement, answers the three per-org reads from `answer`. */
function mockClient(answer: (text: string, call: number) => Array<Record<string, unknown>>, ro = "on") {
  const log: string[] = [];
  let calls = 0;
  const sql: QuietSql & { end: () => Promise<void> } = {
    query: async (text, params) => {
      // As a real server: the bind must supply exactly the placeholders the statement uses.
      const wants = Math.max(0, ...[...text.matchAll(/\$([0-9]+)/gu)].map((m) => Number(m[1])));
      if ((params?.length ?? 0) !== wants) throw new Error(`bind ${params?.length ?? 0} != ${wants}`);
      // The BEGIN and SET statements in full (isolation, READ ONLY, the timeouts); the reads by their head.
      log.push(/^(BEGIN|SET) /u.test(text) ? text : text.trim().split(/\s+/u).slice(0, 3).join(" "));
      if (text === "SHOW transaction_read_only") return { rows: [{ transaction_read_only: ro }] };
      if (text.includes("unnest($1::text[])")) return { rows: answer(text, calls++) };
      return { rows: [] };
    },
    end: async () => { log.push("END"); },
  };
  return { sql, log };
}
const rowsFor = (n: number, over: (text: string, i: number) => Record<string, unknown> = () => ({})) => (text: string) =>
  Array.from({ length: n }, (_, i) => ({ ord: i + 1, claims_after_stop: "0", commits_after_stop: "0", inflight_finishers: "0", uncommitted_recent: "0", stale_uncommitted: "0",
    n: "7", last_ms: String(STOP - 1000), ...over(text, i) }));

test("read: one REPEATABLE READ READ ONLY transaction, checked read-only, bounded timeouts, three per-org statements, always rolled back", async () => {
  const { sql, log } = mockClient(rowsFor(2));
  const r = await admissionQuietRead(sql, [ORG_A, ORG_B], STOP, 120000);
  expect(r.map((x) => [x.outbox, x.stage, x.last_activity_ms])).toEqual([[7, 7, STOP - 1000], [7, 7, STOP - 1000]]);
  expect(log).toEqual(["BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "SHOW transaction_read_only", "SET LOCAL statement_timeout = 120000", "SET LOCAL lock_timeout = 5000",
    "SELECT o.ord::int AS", "SELECT o.ord::int AS", "SELECT o.ord::int AS", "ROLLBACK"]);
  // Not read-only: refused, and still rolled back.
  const off = mockClient(rowsFor(2), "off");
  expect(await admissionQuietRead(off.sql, [ORG_A, ORG_B], STOP, 120000).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_not_read_only");
  expect(off.log.at(-1)).toBe("ROLLBACK");
  // A row missing, out of order or misshapen refuses.
  for (const answer of [rowsFor(1), (t: string) => rowsFor(2)(t).reverse(), rowsFor(2, () => ({ n: "-1" })), rowsFor(2, () => ({ claims_after_stop: "x" }))]) {
    const m = mockClient(answer);
    expect(await admissionQuietRead(m.sql, [ORG_A, ORG_B], STOP, 120000).then(() => null, (e) => (e as Error).message)).toMatch(/^admission_quiet_(row|count)_shape$/u);
  }
});

test("main: read 1 at max(now, stop_at + 60 s), read 2 quiet seconds later, a fresh connection each; exit 0 pass, 1 fail; no org id in the line", async () => {
  const argv = (stopAt: number, quiet = 600) => ["--dry-run", "--stop-at-ms", String(stopAt), "--quiet-seconds", String(quiet), "--statement-timeout-ms", "120000", "--org", ORG_A, "--org", ORG_B];
  const stdin = JSON.stringify({ dbUrl: "postgresql://u:p@h/d" });
  const run = async (stopAt: number, start: number, answer = rowsFor(2), quiet = 600) => {
    let clock = start;
    const sleeps: number[] = [], reads: number[] = [], connects: string[] = [];
    const out = await admissionQuietMain(argv(stopAt, quiet), stdin, {
      now: () => clock, sleep: async (ms) => { sleeps.push(ms); clock += ms; },
      connect: async (url) => { connects.push(url); reads.push(clock); return mockClient(answer).sql; },
    });
    return { ...out, sleeps, reads, connects };
  };
  // Just after the stop: waits for stop_at + 60 s, then the quiet window.
  const early = await run(STOP, STOP + 10_000);
  expect(early.reads).toEqual([STOP + ADMISSION_QUIET_SETTLE_MS, STOP + ADMISSION_QUIET_SETTLE_MS + 600_000]);
  expect(early.sleeps).toEqual([50_000, 600_000]);
  expect(early.connects.length).toBe(2);
  expect(early.code).toBe(0);
  const s = JSON.parse(early.line);
  expect([s.mode, s.verdict, s.stop_at, s.quiet_seconds, s.read1_at, s.read2_at, s.orgs]).toEqual(["dry_run", "pass", STOP, 600, STOP + 60_000, STOP + 660_000, 2]);
  for (const id of [ORG_A, ORG_B, "0000000000a1", "0000000000b2", "postgresql"]) expect(early.line).not.toContain(id);
  // Long after the stop: read 1 at once.
  const late = await run(STOP, STOP + 3600_000, rowsFor(2), 300);
  expect(late.reads).toEqual([STOP + 3600_000, STOP + 3600_000 + 300_000]);
  // Outbox drift between the reads: fail, exit 1.
  let reads = 0;
  const drift = await run(STOP, STOP + 3600_000, (text) => { if (text.includes("ingest_buffer_outbox")) reads++; return rowsFor(2, (t, i) => (t.includes("ingest_buffer_outbox") && reads === 2 && i === 1 ? { n: "8" } : {}))(text); });
  expect([drift.code, JSON.parse(drift.line).verdict, JSON.parse(drift.line).org_results.org_2.reason]).toEqual([1, "fail", "outbox_moved"]);
  // A stop_at in the future (beyond skew) is refused before any connection.
  const future = await run(STOP + 3600_000, STOP);
  expect([future.code, future.line, future.connects.length]).toEqual([1, JSON.stringify({ refused: "admission_quiet_stop_at_future" }), 0]);
});

test("main: every error is a closed code, never a message (a pg error can carry a host or an org id)", async () => {
  const argv = ["--dry-run", "--stop-at-ms", String(STOP), "--quiet-seconds", "600", "--statement-timeout-ms", "120000", "--org", ORG_A];
  const boom = (e: unknown) => admissionQuietMain(argv, JSON.stringify({ dbUrl: "x" }), { now: () => STOP + 3600_000, sleep: async () => {}, connect: async () => { throw e; } });
  expect((await boom(Object.assign(new Error(`no tenant ${ORG_A}`), { code: "XX000" }))).line).toBe(JSON.stringify({ refused: "sqlstate_xx000" }));
  expect((await boom(new Error(`could not reach host db.example ${ORG_A}`))).line).toBe(JSON.stringify({ refused: "internal_error" }));
  expect((await boom(Object.assign(new Error("x"), { name: "OwnerUrlError", code: "url" }))).line).toBe(JSON.stringify({ refused: "db_url_url" }));
  expect((await boom(Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014" }))).code).toBe(1);
  expect(admissionQuietRedactedReason(new Error("admission_quiet_not_read_only"))).toBe("admission_quiet_not_read_only");
  expect((await admissionQuietMain(["--dry-run"], "", { connect: async () => { throw new Error("unreached"); } })).line).toBe(JSON.stringify({ refused: "admission_quiet_args" }));
});
