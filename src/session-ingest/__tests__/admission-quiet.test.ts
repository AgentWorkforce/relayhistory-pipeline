/**
 * admission-quiet-dry's tool (src/session-ingest/admission-quiet.ts): the per-org verdict rules, argv and stdin, the
 * read timing (fake clock, no sleep: the gap is measured from read 1's end), the connect bound and the run budget,
 * the admission inbox listing, the read transaction's shape, and that no org id reaches the output. No database: the
 * SQL is mocked here (binds checked as a server would) and run for real in admission-quiet.pglite.test.ts.
 */
import { expect, test } from "bun:test";
import { countsOnly } from "../backlog-ops.ts";
import { ObjectStoreError, objectKey, type ObjectStore } from "../../shared/vendor.ts";
import {
  ADMISSION_QUIET_SETTLE_MS,
  admissionQuietInbox,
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
const BUCKET_ARGS = ["--bucket", "test-locker-bucket", "--region", "us-east-1"];

const read = (over: Partial<QuietOrgRead> = {}): QuietOrgRead => ({
  claims_after_stop: 0, commits_after_stop: 0, inflight_finishers: 0, commits_after_read1: 0, uncommitted_recent: 0, stale_uncommitted: 0,
  outbox: 10, outbox_fp: "123", outbox_after_stop: 0, stage: 12, stage_fp: "-456", stage_after_stop: 0, attempts: 9, attempts_fp: "789", inbox: 0,
  last_activity_ms: STOP - 5000, ...over,
});
const times = { read1Start: 1, read1End: 2, read2Start: 600_002, read2End: 600_003 };

test("verdict: a quiet org passes; an in-flight finisher (claimed before, committed after the stop, before read 1) is allowed", () => {
  expect(admissionQuietOrgVerdict(read(), read())).toMatchObject({ verdict: "pass", reason: "none", outbox_same: true, stage_same: true, attempts_same: true });
  const r = admissionQuietOrgVerdict(read({ commits_after_stop: 2, inflight_finishers: 2 }), read({ commits_after_stop: 2, inflight_finishers: 2 }));
  expect(r).toEqual({ verdict: "pass", reason: "none", claims_after_stop: 0, commits_after_stop: 2, inflight_finishers: 2, commits_after_read1: 0, inbox_r1: 0, inbox_r2: 0,
    outbox_r1: 10, outbox_r2: 10, outbox_same: true, stage_r1: 12, stage_r2: 12, stage_same: true, attempts_r1: 9, attempts_r2: 9, attempts_same: true,
    activity_after_stop: 0, uncommitted_recent: 0, stale_uncommitted: 0, last_activity_ms: STOP - 5000 });
});

test("verdict: a claim after the stop fails (in either read); a commit of a post-stop claim fails; a commit after read 1 fails", () => {
  expect(admissionQuietOrgVerdict(read(), read({ claims_after_stop: 1 }))).toMatchObject({ verdict: "fail", reason: "claim_after_stop", claims_after_stop: 1 });
  expect(admissionQuietOrgVerdict(read({ claims_after_stop: 2 }), read())).toMatchObject({ verdict: "fail", reason: "claim_after_stop", claims_after_stop: 2 });
  expect(admissionQuietOrgVerdict(read(), read({ commits_after_stop: 3, inflight_finishers: 2 }))).toMatchObject({ verdict: "fail", reason: "commit_after_stop" });
  // A batch claimed before the stop but finished only after read 1 (a resumed attempt still running) is not drained.
  expect(admissionQuietOrgVerdict(read(), read({ commits_after_stop: 1, inflight_finishers: 1, commits_after_read1: 1 }))).toMatchObject({ verdict: "fail", reason: "commit_after_read1" });
});

test("verdict: a pending admission inbox object at either read fails", () => {
  expect(admissionQuietOrgVerdict(read({ inbox: 1 }), read())).toMatchObject({ verdict: "fail", reason: "inbox_pending", inbox_r1: 1, inbox_r2: 0 });
  expect(admissionQuietOrgVerdict(read(), read({ inbox: 3 }))).toMatchObject({ verdict: "fail", reason: "inbox_pending", inbox_r2: 3 });
});

test("verdict: outbox, stage or attempt drift fails, a REPLACED row (same count, other fingerprint) included", () => {
  expect(admissionQuietOrgVerdict(read(), read({ outbox: 11 }))).toMatchObject({ verdict: "fail", reason: "outbox_moved", outbox_same: false });
  expect(admissionQuietOrgVerdict(read(), read({ outbox_fp: "124" }))).toMatchObject({ verdict: "fail", reason: "outbox_moved", outbox_r1: 10, outbox_r2: 10, outbox_same: false });
  expect(admissionQuietOrgVerdict(read(), read({ stage_fp: "-455" }))).toMatchObject({ verdict: "fail", reason: "stage_moved", stage_r1: 12, stage_r2: 12, stage_same: false });
  expect(admissionQuietOrgVerdict(read(), read({ attempts: 10, attempts_fp: "790" }))).toMatchObject({ verdict: "fail", reason: "attempts_moved", attempts_same: false });
  expect(admissionQuietOrgVerdict(read(), read({ attempts_fp: "790" }))).toMatchObject({ verdict: "fail", reason: "attempts_moved" });
});

test("verdict: an outbox row or stage intent created after the stop that is not a finisher's fails; a recent uncommitted batch fails; a stale one is reported only", () => {
  expect(admissionQuietOrgVerdict(read({ stage_after_stop: 1 }), read({ stage_after_stop: 1 }))).toMatchObject({ verdict: "fail", reason: "activity_after_stop", activity_after_stop: 1 });
  expect(admissionQuietOrgVerdict(read({ outbox_after_stop: 1 }), read())).toMatchObject({ verdict: "fail", reason: "activity_after_stop" });
  expect(admissionQuietOrgVerdict(read(), read({ uncommitted_recent: 1 }))).toMatchObject({ verdict: "fail", reason: "uncommitted_recent", uncommitted_recent: 1 });
  expect(admissionQuietOrgVerdict(read({ stale_uncommitted: 4 }), read({ stale_uncommitted: 4 }))).toMatchObject({ verdict: "pass", reason: "none", stale_uncommitted: 4 });
  expect(admissionQuietOrgVerdict(read(), read({ claims_after_stop: 1, outbox: 11, uncommitted_recent: 1 })).reason).toBe("claim_after_stop");
});

test("summary: PASS only when every org passes; orgs keyed org_1..org_n; totals sum; the measured times and gap; counts only, no fingerprint", () => {
  const s = admissionQuietSummary([read(), read({ stale_uncommitted: 1 })], [read({ commits_after_stop: 1, inflight_finishers: 1 }), read({ stale_uncommitted: 1, last_activity_ms: null })],
    { stopAtMs: STOP, quietSeconds: 600, ...times });
  expect(s.verdict).toBe("pass");
  expect([s.read1_start, s.read1_end, s.read2_start, s.read2_end, s.gap_ms]).toEqual([1, 2, 600_002, 600_003, 600_000]);
  expect(Object.keys(s.org_results)).toEqual(["org_1", "org_2"]);
  expect(s.totals).toMatchObject({ commits_after_stop: 1, inflight_finishers: 1, stale_uncommitted: 1, outbox_r1: 20, outbox_r2: 20, attempts_r1: 18, orgs_pass: 2, orgs_fail: 0 });
  const json = JSON.parse(JSON.stringify(s));
  expect(countsOnly(json)).toEqual(json);
  for (const fp of ["123", "-456", "789"]) expect(JSON.stringify(s)).not.toContain(`"${fp}"`);
  const f = admissionQuietSummary([read(), read()], [read(), read({ outbox_fp: "999" })], { stopAtMs: STOP, quietSeconds: 600, ...times });
  expect([f.verdict, f.org_results.org_2!.reason, f.totals.orgs_fail]).toEqual(["fail", "outbox_moved", 1]);
  expect(fail(() => admissionQuietSummary([], [], { stopAtMs: STOP, quietSeconds: 600, ...times }))).toBe("admission_quiet_row_shape");
});

test("argv: --dry-run, --bucket, --region, --stop-at-ms, --quiet-seconds 300..1800, --statement-timeout-ms, 1..64 distinct orgs (sorted); nothing else", () => {
  const ok = ["--dry-run", ...BUCKET_ARGS, "--stop-at-ms", String(STOP), "--quiet-seconds", "600", "--statement-timeout-ms", "90000", "--org", ORG_B, "--org", ORG_A];
  expect(parseAdmissionQuietArgs(ok)).toEqual({ orgs: [ORG_A, ORG_B], bucket: "test-locker-bucket", region: "us-east-1", stopAtMs: STOP, quietSeconds: 600, statementTimeoutMs: 90000 });
  const bad: string[][] = [
    ok.filter((a) => a !== "--dry-run"), ["--execute", ...ok.slice(1)], ok.slice(0, 11),
    ok.filter((a, i) => i !== 1 && i !== 2), ok.map((a) => (a === "test-locker-bucket" ? "Bad_Bucket" : a)), ok.map((a) => (a === "us-east-1" ? "mars" : a)),
    ok.map((a) => (a === "600" ? "299" : a)), ok.map((a) => (a === "600" ? "1801" : a)),
    ok.map((a) => (a === String(STOP) ? "2026-12-08T10:00:00Z" : a)), ok.map((a) => (a === String(STOP) ? "-1" : a)),
    ok.map((a) => (a === "90000" ? "999" : a)), ok.map((a) => (a === ORG_A ? ORG_A.toUpperCase() : a)), [...ok, "--org", ORG_A],
    [...ok, "--checkpoint-file", "x"], [...ok, "--stop-at-ms", String(STOP)],
    [...ok.slice(0, 11), ...Array.from({ length: 65 }, (_, i) => ["--org", `${String(i).padStart(8, "0")}-0000-4000-8000-000000000000`]).flat()],
  ];
  for (const argv of bad) expect(fail(() => parseAdmissionQuietArgs(argv))).toBe("admission_quiet_args");
});

test("stdin: exactly {dbUrl} on one line", () => {
  expect(parseAdmissionQuietInput(JSON.stringify({ dbUrl: "postgresql://x" }) + "\n")).toEqual({ dbUrl: "postgresql://x" });
  for (const bad of ["", "x", "[]", JSON.stringify({ dbUrl: "postgresql://x", session: "s" }), JSON.stringify({ db: "x" })])
    expect(fail(() => parseAdmissionQuietInput(bad))).toBe("admission_quiet_stdin_invalid");
  expect(fail(() => parseAdmissionQuietInput(JSON.stringify({ dbUrl: "" })))).toBe("admission_quiet_db_url_required");
});

/** A mock client: records every statement, answers the snapshot time and the four per-org reads from `answer`. */
function mockClient(answer: (text: string) => Array<Record<string, unknown>>, ro = "on", nowMs = STOP + 120_000) {
  const log: string[] = [];
  const sql: QuietSql & { end: () => Promise<void> } = {
    query: async (text, params) => {
      // As a real server: the bind must supply exactly the placeholders the statement uses.
      const wants = Math.max(0, ...[...text.matchAll(/\$([0-9]+)/gu)].map((m) => Number(m[1])));
      if ((params?.length ?? 0) !== wants) throw new Error(`bind ${params?.length ?? 0} != ${wants}`);
      // The BEGIN and SET statements in full (isolation, READ ONLY, the timeouts); the reads by their head.
      log.push(/^(BEGIN|SET) /u.test(text) ? text : text.trim().split(/\s+/u).slice(0, 3).join(" "));
      if (text === "SHOW transaction_read_only") return { rows: [{ transaction_read_only: ro }] };
      if (text.includes("AS now_ms")) return { rows: [{ now_ms: String(nowMs) }] };
      if (text.includes("unnest($1::text[])")) return { rows: answer(text) };
      return { rows: [] };
    },
    end: async () => { log.push("END"); },
  };
  return { sql, log };
}
const rowsFor = (n: number, over: (text: string, i: number) => Record<string, unknown> = () => ({})) => (text: string) =>
  Array.from({ length: n }, (_, i) => ({ ord: i + 1, claims_after_stop: "0", commits_after_stop: "0", inflight_finishers: "0", commits_after_read1: "0",
    uncommitted_recent: "0", stale_uncommitted: "0", n: "7", fp: "-42", after_stop: "0", last_ms: String(STOP - 1000), ...over(text, i) }));

test("read: one REPEATABLE READ READ ONLY transaction, checked read-only, bounded timeouts, the snapshot time, four per-org statements, always rolled back", async () => {
  const { sql, log } = mockClient(rowsFor(2));
  const r = await admissionQuietRead(sql, [ORG_A, ORG_B], STOP, 90000);
  expect(r.nowMs).toBe(STOP + 120_000);
  expect(r.orgs.map((x) => [x.outbox, x.stage, x.attempts, x.outbox_fp, x.last_activity_ms])).toEqual([[7, 7, 7, "-42", STOP - 1000], [7, 7, 7, "-42", STOP - 1000]]);
  expect(log).toEqual(["BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "SHOW transaction_read_only", "SET LOCAL statement_timeout = 90000", "SET LOCAL lock_timeout = 5000",
    "SELECT floor(extract(epoch FROM", "SELECT o.ord::int AS", "SELECT o.ord::int AS", "SELECT o.ord::int AS", "SELECT o.ord::int AS", "ROLLBACK"]);
  const off = mockClient(rowsFor(2), "off");
  expect(await admissionQuietRead(off.sql, [ORG_A, ORG_B], STOP, 90000).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_not_read_only");
  expect(off.log.at(-1)).toBe("ROLLBACK");
  for (const answer of [rowsFor(1), (t: string) => rowsFor(2)(t).reverse(), rowsFor(2, () => ({ n: "-1" })), rowsFor(2, () => ({ claims_after_stop: "x" })),
    rowsFor(2, () => ({ fp: "abc" }))]) {
    const m = mockClient(answer);
    expect(await admissionQuietRead(m.sql, [ORG_A, ORG_B], STOP, 90000).then(() => null, (e) => (e as Error).message)).toMatch(/^admission_quiet_(row|count)_shape$/u);
  }
});

test("inbox: counts every untombstoned attempt object under the org's own inbox prefix; a listing error refuses with the store's code", async () => {
  const root = "96bulls/.admission-inbox";
  const receipt = "r=" + "a".repeat(64), attempt = (ms: number) => `a=${String(ms).padStart(15, "0")}-${"0123456789abcdef"}.ndjson.zst`;
  const items = [
    { key: `${root}/${ORG_A}/v1/ws=w/m=srv_1/${receipt}/${attempt(1)}`, size: 4096 },          // pending
    { key: `${root}/${ORG_A}/v1/ws=w/m=srv_1/${receipt}/${attempt(2)}`, size: 40 },            // tombstoned
    { key: `${root}/${ORG_A}/v1/ws=w/m=srv_1/${receipt}/outcome-admitted.json`, size: 900 },   // a marker
    { key: `${root}/${ORG_A}/v1/ws=w/m=srv_2/privacy-journal.json`, size: 900 },               // the journal
    { key: `${root}/${ORG_A}x/v1/ws=w/m=srv_1/${receipt}/${attempt(3)}`, size: 4096 },         // another org's prefix
  ];
  const prefixes: string[] = [];
  const store = { list: async (prefix: unknown) => { prefixes.push(String(prefix)); return { items: items.filter((i) => i.key.startsWith(String(prefix)))
    .map((i) => ({ ...i, key: objectKey(i.key), lastModified: new Date(STOP) })) }; } } as unknown as ObjectStore;
  expect(await admissionQuietInbox(store, ORG_A, STOP)).toBe(1);
  expect(prefixes).toEqual([`${root}/${ORG_A}`]);
  expect(await admissionQuietInbox(store, ORG_B, STOP)).toBe(0);
  const denied = { list: async () => { throw new ObjectStoreError("unauthorized", "s3", "AccessDenied on 96bulls/.admission-inbox/x"); } } as unknown as ObjectStore;
  expect(await admissionQuietInbox(denied, ORG_A, STOP).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_inbox_unauthorized");
  const down = { list: async () => { throw new ObjectStoreError("transient", "s3", "503"); } } as unknown as ObjectStore;
  expect(await admissionQuietInbox(down, ORG_A, STOP).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_inbox_transient");
});

const argvFor = (stopAt: number, quiet = 600) => ["--dry-run", ...BUCKET_ARGS, "--stop-at-ms", String(stopAt), "--quiet-seconds", String(quiet), "--statement-timeout-ms", "90000",
  "--org", ORG_A, "--org", ORG_B];
const stdin = JSON.stringify({ dbUrl: "postgresql://u:p@h/d" });
/** The tool on a fake clock: `connectMs` per connect (read index 0, 1), `readMs` per SQL read, `sleepFactor` how much of each sleep the clock advances. */
async function runMain(o: { stopAt: number; start: number; answer?: (t: string) => Array<Record<string, unknown>>; quiet?: number; connectMs?: number[];
  readMs?: number; sleepFactor?: number; inbox?: number[] }) {
  let clock = o.start, connects = 0;
  const sleeps: number[] = [], beginsAt: number[] = [];
  const out = await admissionQuietMain(argvFor(o.stopAt, o.quiet), stdin, {
    now: () => clock, sleep: async (ms) => { sleeps.push(ms); clock += Math.floor(ms * (o.sleepFactor ?? 1)); },
    connect: async () => {
      clock += o.connectMs?.[connects] ?? 0;
      connects++;
      const m = mockClient(o.answer ?? rowsFor(2));
      return { ...m.sql, query: async (text: string, params?: unknown[]) => {
        if (text.startsWith("BEGIN")) beginsAt.push(clock);
        const r = await m.sql.query(text, params);
        if (text === "ROLLBACK") clock += o.readMs ?? 0;
        return r;
      } };
    },
    inbox: async (_args, org) => o.inbox?.[org === ORG_A ? 0 : 1] ?? 0,
  });
  return { ...out, s: JSON.parse(out.line), sleeps, beginsAt, connects };
}

test("main: read 1 at max(now, stop_at + 60 s); read 2 quiet seconds after read 1 COMPLETED; both times recorded; exit 0 pass, 1 fail; no org id in the line", async () => {
  const early = await runMain({ stopAt: STOP, start: STOP + 10_000, readMs: 4000 });
  expect(early.code).toBe(0);
  expect(early.beginsAt).toEqual([STOP + ADMISSION_QUIET_SETTLE_MS, STOP + ADMISSION_QUIET_SETTLE_MS + 4000 + 600_000]);
  expect([early.s.read1_start, early.s.read1_end, early.s.read2_start, early.s.gap_ms]).toEqual([STOP + 60_000, STOP + 64_000, STOP + 664_000, 600_000]);
  for (const id of [ORG_A, ORG_B, "0000000000a1", "0000000000b2", "postgresql", "test-locker-bucket"]) expect(early.line).not.toContain(id);
  // Long after the stop: read 1 at once.
  const late = await runMain({ stopAt: STOP, start: STOP + 3600_000, quiet: 300 });
  expect(late.beginsAt).toEqual([STOP + 3600_000, STOP + 3600_000 + 300_000]);
  // A pending inbox object: fail, exit 1.
  const inbox = await runMain({ stopAt: STOP, start: STOP + 3600_000, inbox: [0, 2] });
  expect([inbox.code, inbox.s.org_results.org_2.reason, inbox.s.org_results.org_2.inbox_r2]).toEqual([1, "inbox_pending", 2]);
  // A replaced outbox row between the reads (same count, new fingerprint): fail.
  let outboxReads = 0;
  const replaced = await runMain({ stopAt: STOP, start: STOP + 3600_000, answer: (t) => {
    if (t.includes("ingest_buffer_outbox")) outboxReads++;
    return rowsFor(2, (tt, i) => (tt.includes("ingest_buffer_outbox") && outboxReads === 2 && i === 0 ? { fp: "43" } : {}))(t);
  } });
  expect([replaced.code, replaced.s.org_results.org_1.reason, replaced.s.org_results.org_1.outbox_r1, replaced.s.org_results.org_1.outbox_r2]).toEqual([1, "outbox_moved", 7, 7]);
  // A stop_at in the future (beyond skew) is refused before any connection.
  const future = await runMain({ stopAt: STOP + 3600_000, start: STOP });
  expect([future.code, future.line, future.connects]).toEqual([1, JSON.stringify({ refused: "admission_quiet_stop_at_future" }), 0]);
});

test("main: a delayed first connect never inflates the quiet gap; a short gap refuses; a slow connect times out; the run budget holds", async () => {
  // The first connect takes 90 s: read 1's snapshot starts and ends later, and read 2 still waits the full window from its end.
  const slow = await runMain({ stopAt: STOP, start: STOP + 3600_000, connectMs: [90_000, 0], readMs: 2000 });
  expect(slow.code).toBe(0);
  expect(slow.s.read1_start).toBe(STOP + 3600_000 + 90_000);
  expect(slow.s.read2_start - slow.s.read1_end).toBe(600_000);
  expect(slow.s.gap_ms).toBe(600_000);
  // A clock that runs short of the window (sleep returns early): refused, never a pass on a shorter window.
  const short = await runMain({ stopAt: STOP, start: STOP + 3600_000, sleepFactor: 0.5 });
  expect([short.code, short.line]).toEqual([1, JSON.stringify({ refused: "admission_quiet_gap_short" })]);
  // A connect that never completes: refused at the bound.
  const hung = await admissionQuietMain(argvFor(STOP), stdin, { now: () => STOP + 3600_000, sleep: async () => {}, connectTimeoutMs: 20,
    connect: () => new Promise(() => {}), inbox: async () => 0 });
  expect(hung.line).toBe(JSON.stringify({ refused: "admission_quiet_connect_timeout" }));
  // A read 2 that runs past settle + quiet + 15 min: refused.
  const over = await runMain({ stopAt: STOP, start: STOP + 3600_000, connectMs: [0, 16 * 60_000] });
  expect(over.line).toBe(JSON.stringify({ refused: "admission_quiet_budget" }));
});

test("main: every error is a closed code, never a message (a pg or S3 error can carry a host, a key or an org id)", async () => {
  const argv = argvFor(STOP);
  const boom = (e: unknown) => admissionQuietMain(argv, JSON.stringify({ dbUrl: "x" }), { now: () => STOP + 3600_000, sleep: async () => {}, connect: async () => { throw e; }, inbox: async () => 0 });
  expect((await boom(Object.assign(new Error(`no tenant ${ORG_A}`), { code: "XX000" }))).line).toBe(JSON.stringify({ refused: "sqlstate_xx000" }));
  expect((await boom(new Error(`could not reach host db.example ${ORG_A}`))).line).toBe(JSON.stringify({ refused: "internal_error" }));
  expect((await boom(Object.assign(new Error("x"), { name: "OwnerUrlError", code: "url" }))).line).toBe(JSON.stringify({ refused: "db_url_url" }));
  expect((await boom(Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014" }))).code).toBe(1);
  expect(admissionQuietRedactedReason(new Error("admission_quiet_not_read_only"))).toBe("admission_quiet_not_read_only");
  const denied = await admissionQuietMain(argv, stdin, { now: () => STOP + 3600_000, sleep: async () => {}, connect: async () => mockClient(rowsFor(2)).sql,
    inbox: async () => { throw new Error("admission_quiet_inbox_unauthorized"); } });
  expect(denied.line).toBe(JSON.stringify({ refused: "admission_quiet_inbox_unauthorized" }));
  expect((await admissionQuietMain(["--dry-run"], "", { connect: async () => { throw new Error("unreached"); }, inbox: async () => 0 })).line).toBe(JSON.stringify({ refused: "admission_quiet_args" }));
});
