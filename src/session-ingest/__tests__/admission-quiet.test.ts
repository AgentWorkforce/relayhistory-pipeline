/**
 * admission-quiet-dry's tool (src/session-ingest/admission-quiet.ts): the per-org verdict rules over SQL 1, SQL 2 and
 * SQL 3, argv and stdin, the observation order (SQL 1, LIST 1, window, SQL 2, LIST 2, SQL 3), the read timing (fake
 * clock: the gap is measured from SQL 1's end), the connect bound and the run budget, the admission inbox listing at
 * any age, the read transaction's shape, and that no org id reaches the output. No database: the SQL is mocked here
 * (binds checked as a server would) and run for real in admission-quiet.pglite.test.ts.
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
  type QuietInboxCount,
  type QuietOrgRead,
  type QuietSql,
} from "../admission-quiet.ts";

// Test fixtures only.
const ORG_A = "00000000-0000-4000-8000-0000000000a1", ORG_B = "00000000-0000-4000-8000-0000000000b2";
const STOP = Date.parse("2026-12-08T10:00:00.000Z");
const fail = (fn: () => unknown) => { try { fn(); return null; } catch (e) { return (e as Error).message; } };
const BUCKET_ARGS = ["--bucket", "test-locker-bucket", "--region", "us-east-1"];
/** A LIST's counts: `n` HTTP-path pending attempts and nothing else. */
const http = (n: number): QuietInboxCount => ({ inbox: n, inbox_direct: 0, inbox_unlinked: 0 });

const read = (over: Partial<QuietOrgRead> = {}): QuietOrgRead => ({
  claims_after_stop: 0, commits_after_stop: 0, inflight_finishers: 0, late_finishers: 0, finishers_multi_attempt: 0, uncommitted_recent: 0,
  stale_uncommitted: 0, stale_active: 0, stale_attempts_fp: "0", committed: 5, committed_fp: "55", batches_fp: "66", attempts: 9, attempts_fp: "789",
  outbox: 10, outbox_fp: "123", outbox_after_stop: 0, stage: 12, stage_fp: "-456", stage_after_stop: 0, inbox: 0, inbox_direct: 0, inbox_unlinked: 0, last_activity_ms: STOP - 5000, ...over,
});
/** SQL 3 (a full read, like the others). */
const batch = read;
const times = { read1Start: 1, read1End: 2, read2Start: 600_002, read2End: 600_003, read3Start: 600_010, read3End: 600_011 };

test("verdict: a quiet org passes as observed_quiet; finishers inside the settle window pass as observed_quiet_settle; a stale inactive batch as observed_quiet_with_stale", () => {
  expect(admissionQuietOrgVerdict(read(), read(), read())).toMatchObject({ verdict: "pass", reason: "none", guarantee: "observed_quiet",
    committed_same: true, batches_same: true, outbox_same: true, stage_same: true, attempts_same: true, stale_attempts_same: true });
  const fin = { commits_after_stop: 2, inflight_finishers: 2, finishers_multi_attempt: 1 };
  const r = admissionQuietOrgVerdict(read(fin), read(fin), read(fin));
  expect(r).toEqual({ verdict: "pass", reason: "none", guarantee: "observed_quiet_settle", claims_after_stop: 0, commits_after_stop: 2, inflight_finishers: 2,
    late_finishers: 0, finishers_multi_attempt: 1, committed_r1: 5, committed_r2: 5, committed_r3: 5, committed_same: true, commits_after_read1: 0,
    batches_same: true, inbox_r1: 0, inbox_r2: 0, inbox_r3: 0, inbox_direct_r1: 0, inbox_direct_r2: 0, inbox_direct_r3: 0, inbox_unlinked: 0, outbox_r1: 10, outbox_r2: 10, outbox_r3: 10, outbox_same: true, stage_r1: 12, stage_r2: 12,
    stage_r3: 12, stage_same: true, attempts_r1: 9, attempts_r2: 9, attempts_r3: 9, attempts_same: true, activity_after_stop: 0, stale_active: 0,
    stale_attempts_same: true, uncommitted_recent: 0, stale_uncommitted: 0, last_activity_ms: STOP - 5000 });
  const stale = { stale_uncommitted: 1, stale_attempts_fp: "7" };
  expect(admissionQuietOrgVerdict(read({ ...stale, ...fin }), read({ ...stale, ...fin }), read({ ...stale, ...fin })))
    .toMatchObject({ verdict: "pass", guarantee: "observed_quiet_with_stale", stale_uncommitted: 1 });
});

test("verdict: a claim after the stop in ANY read fails; a post-stop claim's commit fails; a finisher committing after the settle window fails", () => {
  expect(admissionQuietOrgVerdict(read(), read(), read({ claims_after_stop: 1 }))).toMatchObject({ verdict: "fail", reason: "claim_after_stop", claims_after_stop: 1 });
  expect(admissionQuietOrgVerdict(read({ claims_after_stop: 2 }), read(), read())).toMatchObject({ reason: "claim_after_stop", claims_after_stop: 2 });
  expect(admissionQuietOrgVerdict(read(), read({ commits_after_stop: 3, inflight_finishers: 2 }), read())).toMatchObject({ reason: "commit_after_stop" });
  expect(admissionQuietOrgVerdict(read(), read({ commits_after_stop: 1, inflight_finishers: 1, late_finishers: 1 }), read({ commits_after_stop: 1, inflight_finishers: 1 })))
    .toMatchObject({ reason: "finisher_late", late_finishers: 1 });
});

test("the lander's control: a stale batch with any activity after the stop fails stale_batch_active; an inactive one is only reported", () => {
  const stale = { stale_uncommitted: 1, stale_attempts_fp: "7" };
  // A post-stop stage, outbox row or commit on it (in any read).
  expect(admissionQuietOrgVerdict(read(stale), read(stale), read({ ...stale, stale_active: 1, stage: 13, stage_fp: "1" })))
    .toMatchObject({ verdict: "fail", reason: "stale_batch_active", stale_active: 1 });
  // A resume: its attempt set changes across the reads, with nothing else moving.
  expect(admissionQuietOrgVerdict(read(stale), read({ ...stale, stale_attempts_fp: "8" }), read({ ...stale, stale_attempts_fp: "8" })))
    .toMatchObject({ reason: "stale_batch_active", stale_attempts_same: false });
  expect(admissionQuietOrgVerdict(read(stale), read(stale), read(stale))).toMatchObject({ verdict: "pass", reason: "none", stale_active: 0 });
});

test("the lander's control: a commit visible only after SQL 1, whatever its (older) committed_at, fails on the committed set", () => {
  const before = read({ committed: 5, committed_fp: "55" }), after = { committed: 6, committed_fp: "61", commits_after_stop: 1, inflight_finishers: 1 };
  expect(admissionQuietOrgVerdict(before, read(after), read(after))).toMatchObject({ verdict: "fail", reason: "commit_after_read1",
    committed_r1: 5, committed_r2: 6, committed_same: false, commits_after_read1: 1 });
  expect(admissionQuietOrgVerdict(read(), read(), read({ committed: 6, committed_fp: "61" }))).toMatchObject({ reason: "commit_after_read1" });
  expect(admissionQuietOrgVerdict(read(), read({ committed_fp: "56" }), read({ committed_fp: "56" }))).toMatchObject({ reason: "commit_after_read1", commits_after_read1: 0 });
});

test("verdict: a pending inbox object at ANY of the three LISTs fails; any batch, outbox, stage or attempt set change in any read fails, a replaced row included", () => {
  expect(admissionQuietOrgVerdict(read({ inbox: 1 }), read(), read())).toMatchObject({ reason: "inbox_pending", inbox_r1: 1 });
  expect(admissionQuietOrgVerdict(read(), read({ inbox: 3 }), read())).toMatchObject({ reason: "inbox_pending", inbox_r2: 3 });
  expect(admissionQuietOrgVerdict(read(), read(), read({ inbox: 1 }))).toMatchObject({ reason: "inbox_pending", inbox_r3: 1 });
  expect(admissionQuietOrgVerdict(read(), read(), read({ batches_fp: "67" }))).toMatchObject({ reason: "batches_moved", batches_same: false });
  expect(admissionQuietOrgVerdict(read(), read({ outbox_fp: "124" }), read({ outbox_fp: "124" }))).toMatchObject({ reason: "outbox_moved", outbox_same: false });
  expect(admissionQuietOrgVerdict(read(), read(), read({ outbox_fp: "124" }))).toMatchObject({ reason: "outbox_moved", outbox_r3: 10 });
  expect(admissionQuietOrgVerdict(read(), read(), read({ stage_fp: "-455" }))).toMatchObject({ reason: "stage_moved", stage_r3: 12, stage_same: false });
  expect(admissionQuietOrgVerdict(read(), read(), read({ attempts: 10, attempts_fp: "790" }))).toMatchObject({ reason: "attempts_moved", attempts_r3: 10 });
});

test("verdict: activity after the stop that is not a finisher's fails (any read); a recent uncommitted batch fails", () => {
  expect(admissionQuietOrgVerdict(read(), read(), read({ stage_after_stop: 1 }))).toMatchObject({ reason: "activity_after_stop", activity_after_stop: 1 });
  expect(admissionQuietOrgVerdict(read(), read(), read({ uncommitted_recent: 1 }))).toMatchObject({ reason: "uncommitted_recent" });
});

test("receipt labels: gate quiet_observation, the weakest observed guarantee for the run, the three reads' times; counts only; no fingerprint and no 'strict' claim", () => {
  const s = admissionQuietSummary([read(), read()], [read(), read()], [read(), read()], { stopAtMs: STOP, quietSeconds: 600, ...times });
  expect([s.gate, s.verdict, s.guarantee, s.settle_ms]).toEqual(["quiet_observation", "pass", "observed_quiet", ADMISSION_QUIET_SETTLE_MS]);
  expect([s.read1_start, s.read1_end, s.read2_start, s.read2_end, s.read3_start, s.read3_end, s.gap_ms]).toEqual([1, 2, 600_002, 600_003, 600_010, 600_011, 600_000]);
  expect(Object.keys(s.org_results)).toEqual(["org_1", "org_2"]);
  const json = JSON.parse(JSON.stringify(s));
  expect(countsOnly(json)).toEqual(json);
  for (const fp of ["123", "-456", "789", "55", "66"]) expect(JSON.stringify(s)).not.toContain(`"${fp}"`);
  const fin = { commits_after_stop: 1, inflight_finishers: 1 };
  const g = admissionQuietSummary([read(fin), read()], [read(fin), read()], [read(fin), read()], { stopAtMs: STOP, quietSeconds: 600, ...times });
  expect([g.guarantee, g.org_results.org_1!.guarantee, g.org_results.org_2!.guarantee]).toEqual(["observed_quiet_settle", "observed_quiet_settle", "observed_quiet"]);
  const st = { stale_uncommitted: 2 };
  const w = admissionQuietSummary([read(fin), read(st)], [read(fin), read(st)], [read(fin), read(st)], { stopAtMs: STOP, quietSeconds: 600, ...times });
  expect([w.verdict, w.guarantee]).toEqual(["pass", "observed_quiet_with_stale"]);
  for (const x of [s, g, w]) expect(JSON.stringify(x)).not.toMatch(/strict/u);
  expect(fail(() => admissionQuietSummary([read()], [read()], [], { stopAtMs: STOP, quietSeconds: 600, ...times }))).toBe("admission_quiet_row_shape");
});

test("argv: --dry-run, --bucket, --region, --stop-at-ms, --quiet-seconds 300..1800, --statement-timeout-ms, 1..64 distinct orgs (sorted); nothing else", () => {
  const ok = ["--dry-run", ...BUCKET_ARGS, "--stop-at-ms", String(STOP), "--quiet-seconds", "600", "--statement-timeout-ms", "60000", "--org", ORG_B, "--org", ORG_A];
  expect(parseAdmissionQuietArgs(ok)).toEqual({ orgs: [ORG_A, ORG_B], bucket: "test-locker-bucket", region: "us-east-1", stopAtMs: STOP, quietSeconds: 600, statementTimeoutMs: 60000 });
  const bad: string[][] = [
    ok.filter((a) => a !== "--dry-run"), ["--execute", ...ok.slice(1)], ok.slice(0, 11),
    ok.filter((a, i) => i !== 1 && i !== 2), ok.map((a) => (a === "test-locker-bucket" ? "Bad_Bucket" : a)), ok.map((a) => (a === "us-east-1" ? "mars" : a)),
    ok.map((a) => (a === "600" ? "299" : a)), ok.map((a) => (a === "600" ? "1801" : a)),
    ok.map((a) => (a === String(STOP) ? "2026-12-08T10:00:00Z" : a)), ok.map((a) => (a === String(STOP) ? "-1" : a)),
    ok.map((a) => (a === "60000" ? "999" : a)), ok.map((a) => (a === ORG_A ? ORG_A.toUpperCase() : a)), [...ok, "--org", ORG_A],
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

/** A mock client: records every statement, answers the snapshot time and the per-org reads from `answer`. */
function mockClient(answer: (text: string) => Array<Record<string, unknown>>, ro = "on", nowMs = STOP + 120_000) {
  const log: string[] = [];
  const sql: QuietSql & { end: () => Promise<void> } = {
    query: async (text, params) => {
      // As a real server: the bind must supply exactly the placeholders the statement uses.
      const wants = Math.max(0, ...[...text.matchAll(/\$([0-9]+)/gu)].map((m) => Number(m[1])));
      if ((params?.length ?? 0) !== wants) throw new Error(`bind ${params?.length ?? 0} != ${wants}`);
      log.push(/^(BEGIN|SET) /u.test(text) ? text : text.includes("unnest(") ? (text.match(/FROM sessions\.([a-z_]+) AS x/u)?.[1] ?? "?") : text.trim().split(/\s+/u).slice(0, 3).join(" "));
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
  Array.from({ length: n }, (_, i) => ({ ord: i + 1, claims_after_stop: "0", commits_after_stop: "0", inflight_finishers: "0", late_finishers: "0",
    finishers_multi_attempt: "0", uncommitted_recent: "0", stale_uncommitted: "0", stale_active: "0", stale_attempts_fp: "0", committed: "3", committed_fp: "33", batches_fp: "44",
    n: "7", fp: "-42", after_stop: "0", last_ms: String(STOP - 1000), ...over(text, i) }));

test("read: one REPEATABLE READ READ ONLY transaction, checked read-only, bounded timeouts, the snapshot time, the four per-org statements, always rolled back", async () => {
  const { sql, log } = mockClient(rowsFor(2));
  const r = await admissionQuietRead(sql, [ORG_A, ORG_B], STOP, 60000);
  expect(r.nowMs).toBe(STOP + 120_000);
  expect(r.orgs.map((x) => [x.committed, x.committed_fp, x.outbox, x.stage, x.attempts, x.last_activity_ms])).toEqual([[3, "33", 7, 7, 7, STOP - 1000], [3, "33", 7, 7, 7, STOP - 1000]]);
  expect(log).toEqual(["BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "SHOW transaction_read_only", "SET LOCAL statement_timeout = 60000", "SET LOCAL lock_timeout = 5000",
    "SELECT floor(extract(epoch FROM", "ingest_batches", "ingest_claim_attempts", "ingest_buffer_outbox", "ingest_stage_intents", "ROLLBACK"]);
  const off = mockClient(rowsFor(2), "off");
  expect(await admissionQuietRead(off.sql, [ORG_A, ORG_B], STOP, 60000).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_not_read_only");
  expect(off.log.at(-1)).toBe("ROLLBACK");
  for (const answer of [rowsFor(1), (t: string) => rowsFor(2)(t).reverse(), rowsFor(2, () => ({ n: "-1" })), rowsFor(2, () => ({ claims_after_stop: "x" })),
    rowsFor(2, () => ({ fp: "abc" })), rowsFor(2, () => ({ committed_fp: null }))]) {
    const m = mockClient(answer);
    expect(await admissionQuietRead(m.sql, [ORG_A, ORG_B], STOP, 60000).then(() => null, (e) => (e as Error).message)).toMatch(/^admission_quiet_(row|count)_shape$/u);
  }
});

/** A fake store over `items` (key, size, lastModified). */
const fakeStore = (items: Array<{ key: string; size: number; lastModified: number }>, prefixes: string[] = []) => ({
  list: async (prefix: unknown) => { prefixes.push(String(prefix)); return { items: items.filter((i) => i.key.startsWith(String(prefix)))
    .map((i) => ({ key: objectKey(i.key), size: i.size, lastModified: new Date(i.lastModified) })) }; },
}) as unknown as ObjectStore;
const root = "96bulls/.admission-inbox", receipt = "r=" + "a".repeat(64);
const attemptKey = (org: string, n: number) => `${root}/${org}/v1/ws=w/m=srv_1/${receipt}/a=${String(n).padStart(15, "0")}-0123456789abcdef.ndjson.zst`;

test("inbox: counts every untombstoned attempt object under the org's own prefix; a listing error refuses with the store's code", async () => {
  const items = [
    { key: attemptKey(ORG_A, 1), size: 4096, lastModified: STOP },                                    // pending
    { key: attemptKey(ORG_A, 2), size: 40, lastModified: STOP },                                      // tombstoned
    { key: `${root}/${ORG_A}/v1/ws=w/m=srv_1/${receipt}/outcome-admitted.json`, size: 900, lastModified: STOP },
    { key: `${root}/${ORG_A}/v1/ws=w/m=srv_2/privacy-journal.json`, size: 900, lastModified: STOP },
    { key: `${root}/${ORG_A}x/v1/ws=w/m=srv_1/${receipt}/a=000000000000003-0123456789abcdef.ndjson.zst`, size: 4096, lastModified: STOP },
  ];
  const prefixes: string[] = [];
  expect(await admissionQuietInbox(fakeStore(items, prefixes), ORG_A)).toEqual(http(1));
  // The attempts first, then (one pending) the status objects of its workspace only.
  expect(prefixes).toEqual([`${root}/${ORG_A}`, `${root}/${ORG_A}/v1/ws=w`]);
  const none: string[] = [];
  expect(await admissionQuietInbox(fakeStore(items, none), ORG_B)).toEqual(http(0));
  expect(none).toEqual([`${root}/${ORG_B}`]);
  const denied = { list: async () => { throw new ObjectStoreError("unauthorized", "s3", "AccessDenied on 96bulls/.admission-inbox/x"); } } as unknown as ObjectStore;
  expect(await admissionQuietInbox(denied, ORG_A).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_inbox_unauthorized");
  const down = { list: async () => { throw new ObjectStoreError("transient", "s3", "503"); } } as unknown as ObjectStore;
  expect(await admissionQuietInbox(down, ORG_A).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_inbox_transient");
});

test("the lander's control: a pending inbox object stamped 1 s (or a day) ahead of this clock still counts; so does a very old one", async () => {
  const now = Date.now();
  for (const lastModified of [now + 1000, now + 86_400_000, 0, now - 365 * 86_400_000])
    expect(await admissionQuietInbox(fakeStore([{ key: attemptKey(ORG_A, 7), size: 4096, lastModified }]), ORG_A)).toEqual(http(1));
});

/** A fake store whose objects also have bodies (getObject); `gets` logs every key read. */
const bodyStore = (items: Array<{ key: string; size?: number; lastModified: number; body?: string }>, gets: string[] = [], getError?: Error) => ({
  list: async (prefix: unknown) => ({ items: items.filter((i) => i.key.startsWith(String(prefix)))
    .map((i) => ({ key: objectKey(i.key), size: i.size ?? (i.body ?? "").length, lastModified: new Date(i.lastModified) })) }),
  getObject: async (key: unknown) => {
    gets.push(String(key));
    if (getError) throw getError;
    const i = items.find((x) => x.key === String(key));
    if (!i) throw new ObjectStoreError("not_found", "s3", "NoSuchKey");
    const bytes = new TextEncoder().encode(i.body ?? "");
    return { body: new ReadableStream({ start(c) { c.enqueue(bytes); c.close(); } }), meta: { lastModified: new Date(i.lastModified) } };
  },
}) as unknown as ObjectStore;
const statusKey = (org: string, n: number, ws = "w") => `${root}/${org}/v1/ws=${ws}/m=srv_u1/u=${String(n).padStart(64, "0")}.json`;
const handedOff = (inboxKey: string) => JSON.stringify({ v: 1, kind: "upload-admission-status", state: "handed_off", originId: "o1",
  receiptId: "rhr_" + "b".repeat(64), inboxKey, receivedAtMs: 1 });
/** A direct upload's attempt (received at `ms`) and the status naming it, written just before it. */
const direct = (org: string, n: number, ms: number) => [
  { key: statusKey(org, n), lastModified: ms, body: handedOff(attemptKey(org, ms)) },
  { key: attemptKey(org, ms), size: 4096, lastModified: ms },
];
const T = STOP + 3_600_000;

test("inbox, direct path: an attempt a handed_off status names exactly is direct-path, never pending; the verdict passes as observed_quiet_direct_waiting", async () => {
  expect(await admissionQuietInbox(bodyStore(direct(ORG_A, 1, T)), ORG_A)).toEqual({ inbox: 0, inbox_direct: 1, inbox_unlinked: 0 });
  const r = admissionQuietOrgVerdict(read({ inbox_direct: 1 }), read({ inbox_direct: 2 }), read({ inbox_direct: 2 }));
  expect(r).toMatchObject({ verdict: "pass", reason: "none", guarantee: "observed_quiet_direct_waiting", inbox_r3: 0, inbox_direct_r1: 1, inbox_direct_r3: 2, inbox_unlinked: 0 });
  // Weakest of all: a stale batch beside it does not hide it, at the org or the run.
  const both = admissionQuietOrgVerdict(read({ inbox_direct: 1, stale_uncommitted: 1 }), read({ stale_uncommitted: 1 }), read({ stale_uncommitted: 1 }));
  expect(both.guarantee).toBe("observed_quiet_direct_waiting");
  const s = admissionQuietSummary([read(), read({ inbox_direct: 1 })], [read(), read()], [read(), read()], { stopAtMs: STOP, quietSeconds: 600, ...times });
  expect([s.verdict, s.guarantee, s.totals.inbox_direct_r1, s.totals.inbox_r1]).toEqual(["pass", "observed_quiet_direct_waiting", 1, 0]);
});

test("inbox, direct path: a mixed org still fails inbox_pending on its HTTP-path attempt; an attempt no status names, or one whose status names another key, is HTTP-path", async () => {
  const mixed = [...direct(ORG_A, 1, T), { key: attemptKey(ORG_A, T + 5), size: 4096, lastModified: T + 5 }];
  expect(await admissionQuietInbox(bodyStore(mixed), ORG_A)).toEqual({ inbox: 1, inbox_direct: 1, inbox_unlinked: 0 });
  expect(admissionQuietOrgVerdict(read({ inbox: 1, inbox_direct: 1 }), read(), read())).toMatchObject({ verdict: "fail", reason: "inbox_pending", inbox_r1: 1, inbox_direct_r1: 1 });
  // The status names a different (finished) attempt: it links nothing pending.
  const other = [{ key: statusKey(ORG_A, 1), lastModified: T, body: handedOff(attemptKey(ORG_A, T - 99)) }, { key: attemptKey(ORG_A, T), size: 4096, lastModified: T }];
  expect(await admissionQuietInbox(bodyStore(other), ORG_A)).toEqual({ inbox: 1, inbox_direct: 0, inbox_unlinked: 0 });
  // A refused status links nothing either.
  const refused = [{ key: statusKey(ORG_A, 1), lastModified: T, body: JSON.stringify({ v: 1, kind: "upload-admission-status", state: "refused",
    code: "upload_key_invalid", receivedAtMs: 1, decidedAtMs: 2 }) }, { key: attemptKey(ORG_A, T), size: 4096, lastModified: T }];
  expect((await admissionQuietInbox(bodyStore(refused), ORG_A)).inbox).toBe(1);
  // A status in another workspace, or written over an hour before the oldest pending attempt, is never read.
  const gets: string[] = [];
  const far = [{ key: statusKey(ORG_A, 1, "w2"), lastModified: T, body: handedOff(attemptKey(ORG_A, T)) },
    { key: statusKey(ORG_A, 2), lastModified: T - 3_600_001, body: handedOff(attemptKey(ORG_A, T)) }, { key: attemptKey(ORG_A, T), size: 4096, lastModified: T }];
  expect(await admissionQuietInbox(bodyStore(far, gets), ORG_A)).toEqual({ inbox: 1, inbox_direct: 0, inbox_unlinked: 0 });
  expect(gets).toEqual([]);
});

test("inbox, direct path: a status that is not a valid status, or names a key outside the org, fails inbox_direct_unlinked; a store error reading one refuses", async () => {
  const attempt = { key: attemptKey(ORG_A, T), size: 4096, lastModified: T };
  for (const body of ["{", "null", JSON.stringify({ v: 1, kind: "upload-admission-status", state: "handed_off" }), handedOff(attemptKey(ORG_B, T))])
    expect(await admissionQuietInbox(bodyStore([{ key: statusKey(ORG_A, 1), lastModified: T, body }, attempt]), ORG_A)).toEqual({ inbox: 1, inbox_direct: 0, inbox_unlinked: 1 });
  // Unlinked outranks pending: it is the first rule of the two.
  expect(admissionQuietOrgVerdict(read(), read({ inbox: 1, inbox_unlinked: 1 }), read())).toMatchObject({ verdict: "fail", reason: "inbox_direct_unlinked", inbox_unlinked: 1 });
  expect(admissionQuietOrgVerdict(read(), read(), read({ inbox_direct: 1, inbox_unlinked: 1 }))).toMatchObject({ verdict: "fail", reason: "inbox_direct_unlinked" });
  // Gone between the listing and the read: links nothing (the attempt stays HTTP-path).
  const gone = { ...bodyStore([attempt]), list: bodyStore([{ key: statusKey(ORG_A, 1), lastModified: T, body: "x" }, attempt]).list } as ObjectStore;
  expect(await admissionQuietInbox(gone, ORG_A)).toEqual({ inbox: 1, inbox_direct: 0, inbox_unlinked: 0 });
  const denied = bodyStore(direct(ORG_A, 1, T), [], new ObjectStoreError("unauthorized", "s3", "AccessDenied on 96bulls/.admission-inbox/x"));
  expect(await admissionQuietInbox(denied, ORG_A).then(() => null, (e) => (e as Error).message)).toBe("admission_quiet_status_unauthorized");
  expect(admissionQuietRedactedReason(new Error("admission_quiet_status_unauthorized"))).toBe("admission_quiet_status_unauthorized");
});

test("main: a LIST answer that is not three counts refuses (admission_quiet_count_shape)", async () => {
  const r = await runMain({ stopAt: STOP, start: STOP + 3600_000, inbox: () => ({ inbox: 0, inbox_direct: -1, inbox_unlinked: 0 }) });
  expect(r.s).toEqual({ refused: "admission_quiet_count_shape" });
});

const argvFor = (stopAt: number, quiet = 600) => ["--dry-run", ...BUCKET_ARGS, "--stop-at-ms", String(stopAt), "--quiet-seconds", String(quiet), "--statement-timeout-ms", "60000",
  "--org", ORG_A, "--org", ORG_B];
const stdin = JSON.stringify({ dbUrl: "postgresql://u:p@h/d" });
/**
 * The tool on a fake clock: `connectMs` per connect (by read index), `readMs` per SQL read, `sleepFactor` how much of
 * each sleep the clock advances; `answer(text, read)` per read (0, 1, 2); `inbox(org, list)` per LIST (0, 1). Every
 * SQL statement and LIST is logged in order.
 */
async function runMain(o: { stopAt: number; start: number; answer?: (t: string, read: number) => Array<Record<string, unknown>>; quiet?: number; connectMs?: number[];
  readMs?: number; sleepFactor?: number; inbox?: (org: string, list: number) => Promise<number | QuietInboxCount> | number | QuietInboxCount }) {
  let clock = o.start, connects = 0, lists = 0;
  const sleeps: number[] = [], beginsAt: number[] = [], events: string[] = [];
  const out = await admissionQuietMain(argvFor(o.stopAt, o.quiet), stdin, {
    now: () => clock, sleep: async (ms) => { sleeps.push(ms); clock += Math.floor(ms * (o.sleepFactor ?? 1)); },
    connect: async () => {
      clock += o.connectMs?.[connects] ?? 0;
      const index = connects++;
      const m = mockClient((t) => (o.answer ?? ((tt) => rowsFor(2)(tt)))(t, index));
      return { ...m.sql, query: async (text: string, params?: unknown[]) => {
        if (text.startsWith("BEGIN")) { beginsAt.push(clock); events.push(`SQL${index + 1}`); }
        const r = await m.sql.query(text, params);
        if (text === "ROLLBACK") clock += o.readMs ?? 0;
        return r;
      } };
    },
    inbox: async (_args, org) => {
      if (org === ORG_A) events.push(`LIST${Math.floor(lists / 2) + 1}`);  // 2 orgs per LIST
      const n = await (o.inbox?.(org, Math.floor(lists / 2)) ?? 0);
      lists++;
      return typeof n === "number" ? http(n) : n;
    },
  });
  return { ...out, s: JSON.parse(out.line), sleeps, beginsAt, connects, events };
}

test("main: SQL 1, LIST 1, the window from SQL 1's end, SQL 2, LIST 2, SQL 3, LIST 3; the times recorded; exit 0 pass, 1 fail; no org id in the line", async () => {
  const early = await runMain({ stopAt: STOP, start: STOP + 10_000, readMs: 4000 });
  expect(early.code).toBe(0);
  expect(early.events).toEqual(["SQL1", "LIST1", "SQL2", "LIST2", "SQL3", "LIST3"]);
  expect(early.beginsAt.slice(0, 2)).toEqual([STOP + ADMISSION_QUIET_SETTLE_MS, STOP + ADMISSION_QUIET_SETTLE_MS + 4000 + 600_000]);
  expect([early.s.read1_start, early.s.read1_end, early.s.read2_start, early.s.gap_ms, early.s.gate, early.s.guarantee]).toEqual(
    [STOP + 60_000, STOP + 64_000, STOP + 664_000, 600_000, "quiet_observation", "observed_quiet"]);
  expect(early.s.read3_start).toBeGreaterThanOrEqual(early.s.read2_end);
  for (const id of [ORG_A, ORG_B, "0000000000a1", "0000000000b2", "postgresql", "test-locker-bucket"]) expect(early.line).not.toContain(id);
  const late = await runMain({ stopAt: STOP, start: STOP + 3600_000, quiet: 300 });
  expect(late.beginsAt.slice(0, 2)).toEqual([STOP + 3600_000, STOP + 3600_000 + 300_000]);
  const inbox = await runMain({ stopAt: STOP, start: STOP + 3600_000, inbox: (org, list) => (org === ORG_B && list === 1 ? 2 : 0) });
  expect([inbox.code, inbox.s.org_results.org_2.reason, inbox.s.org_results.org_2.inbox_r2]).toEqual([1, "inbox_pending", 2]);
  const future = await runMain({ stopAt: STOP + 3600_000, start: STOP });
  expect([future.code, future.line, future.connects]).toEqual([1, JSON.stringify({ refused: "admission_quiet_stop_at_future" }), 0]);
});

test("the lander's control: an admission pending during SQL 2 that claims and is tombstoned before the last LIST is caught by SQL 3", async () => {
  // Inbox state: the object arrives after LIST 1 and is pending through SQL 2; just before LIST 2 it claims (a new
  // batch after the stop, a new attempt) and is tombstoned, so LIST 2 sees nothing.
  let claimed = false;
  const answer = (t: string, read: number) => rowsFor(2, (tt, i) => (read === 2 && claimed && i === 0
    ? (tt.includes("ingest_batches") ? { claims_after_stop: "1", batches_fp: "45" } : { n: "8", fp: "-41" }) : {}))(t);
  const handoff = await runMain({ stopAt: STOP, start: STOP + 3600_000, answer, inbox: (org, list) => {
    if (list === 1 && org === ORG_A) claimed = true;   // the consumer claims and tombstones right before LIST 2 reads ORG_A
    return 0;
  } });
  expect(handoff.events).toEqual(["SQL1", "LIST1", "SQL2", "LIST2", "SQL3", "LIST3"]);
  expect([handoff.code, handoff.s.org_results.org_1.reason, handoff.s.org_results.org_1.claims_after_stop, handoff.s.org_results.org_1.inbox_r2]).toEqual([1, "claim_after_stop", 1, 0]);
  // The same handoff as a resume of a pre-stop batch (no new batch claim): its attempt row moves the set.
  claimed = false;
  const resume = await runMain({ stopAt: STOP, start: STOP + 3600_000, answer: (t, read) => rowsFor(2, (tt, i) => (read === 2 && claimed && i === 0 && tt.includes("ingest_claim_attempts")
    ? { n: "8", fp: "-41" } : {}))(t), inbox: (org, list) => { if (list === 1 && org === ORG_A) claimed = true; return 0; } });
  expect([resume.code, resume.s.org_results.org_1.reason, resume.s.org_results.org_1.attempts_r3]).toEqual([1, "attempts_moved", 8]);
  // Still pending at LIST 2: counted there.
  const pending = await runMain({ stopAt: STOP, start: STOP + 3600_000, inbox: (org, list) => (list === 1 && org === ORG_A ? 1 : 0) });
  expect([pending.code, pending.s.org_results.org_1.reason]).toEqual([1, "inbox_pending"]);
});

test("the lander's control: an inbox object placed after LIST 2 and before SQL 3, still pending at the end, fails at LIST 3", async () => {
  let placed = false;
  const r = await runMain({ stopAt: STOP, start: STOP + 3600_000, inbox: (org, list) => {
    if (list === 1 && org === ORG_B) placed = true;     // after LIST 2 has read both orgs, before SQL 3
    return list === 2 && placed && org === ORG_A ? 1 : 0;
  } });
  const o = r.s.org_results.org_1;
  expect(r.events).toEqual(["SQL1", "LIST1", "SQL2", "LIST2", "SQL3", "LIST3"]);
  expect([r.code, o.reason, o.inbox_r1, o.inbox_r2, o.inbox_r3, o.claims_after_stop]).toEqual([1, "inbox_pending", 0, 0, 1, 0]);
});

test("main: a delayed first connect never inflates the quiet gap; a short gap refuses; a slow connect times out; the run budget holds", async () => {
  const slow = await runMain({ stopAt: STOP, start: STOP + 3600_000, connectMs: [90_000, 0, 0], readMs: 2000 });
  expect(slow.code).toBe(0);
  expect(slow.s.read1_start).toBe(STOP + 3600_000 + 90_000);
  expect(slow.s.read2_start - slow.s.read1_end).toBe(600_000);
  expect(slow.s.gap_ms).toBe(600_000);
  const short = await runMain({ stopAt: STOP, start: STOP + 3600_000, sleepFactor: 0.5 });
  expect([short.code, short.line]).toEqual([1, JSON.stringify({ refused: "admission_quiet_gap_short" })]);
  const hung = await admissionQuietMain(argvFor(STOP), stdin, { now: () => STOP + 3600_000, sleep: async () => {}, connectTimeoutMs: 20,
    connect: () => new Promise(() => {}), inbox: async () => http(0) });
  expect(hung.line).toBe(JSON.stringify({ refused: "admission_quiet_connect_timeout" }));
  const over = await runMain({ stopAt: STOP, start: STOP + 3600_000, connectMs: [0, 0, 16 * 60_000] });
  expect(over.line).toBe(JSON.stringify({ refused: "admission_quiet_budget" }));
});

test("main: every error is a closed code, never a message (a pg or S3 error can carry a host, a key or an org id)", async () => {
  const argv = argvFor(STOP);
  const boom = (e: unknown) => admissionQuietMain(argv, JSON.stringify({ dbUrl: "x" }), { now: () => STOP + 3600_000, sleep: async () => {}, connect: async () => { throw e; }, inbox: async () => http(0) });
  expect((await boom(Object.assign(new Error(`no tenant ${ORG_A}`), { code: "XX000" }))).line).toBe(JSON.stringify({ refused: "sqlstate_xx000" }));
  expect((await boom(new Error(`could not reach host db.example ${ORG_A}`))).line).toBe(JSON.stringify({ refused: "internal_error" }));
  expect((await boom(Object.assign(new Error("x"), { name: "OwnerUrlError", code: "url" }))).line).toBe(JSON.stringify({ refused: "db_url_url" }));
  expect((await boom(Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014" }))).code).toBe(1);
  expect(admissionQuietRedactedReason(new Error("admission_quiet_not_read_only"))).toBe("admission_quiet_not_read_only");
  const denied = await admissionQuietMain(argv, stdin, { now: () => STOP + 3600_000, sleep: async () => {}, connect: async () => mockClient(rowsFor(2)).sql,
    inbox: async () => { throw new Error("admission_quiet_inbox_unauthorized"); } });
  expect(denied.line).toBe(JSON.stringify({ refused: "admission_quiet_inbox_unauthorized" }));
  expect((await admissionQuietMain(["--dry-run"], "", { connect: async () => { throw new Error("unreached"); }, inbox: async () => http(0) })).line).toBe(JSON.stringify({ refused: "admission_quiet_args" }));
});
