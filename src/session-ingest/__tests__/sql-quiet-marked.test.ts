import { expect, test } from "bun:test";
import { admissionQuietOrgVerdict, type QuietOrgRead } from "../admission-quiet.ts";
import { SQL_QUIET_MARKED_GAPS, sqlQuietMarkedSummary, sqlQuietPreStopCounted, type SqlQuietMarkedCoverage, type SqlQuietRow, type SqlQuietSample } from "../sql-quiet-marked.ts";

const STOP = 1_800_000_000_000;
const read = (over: Partial<QuietOrgRead> = {}): QuietOrgRead => ({
  claims_after_stop: 0, commits_after_stop: 0, inflight_finishers: 0, late_finishers: 0, finishers_multi_attempt: 0, uncommitted_recent: 0,
  stale_uncommitted: 0, stale_active: 0, stale_attempts_fp: "0", committed: 5, committed_fp: "55", batches_fp: "66", attempts: 9, attempts_fp: "789",
  outbox: 10, outbox_fp: "123", outbox_after_stop: 0, stage: 12, stage_fp: "-456", stage_after_stop: 0, inbox: 0, last_activity_ms: STOP - 5000, ...over,
});
const SCOPE = ["k-a", "k-b"];
const FAR = STOP + 10_000_000;
const full: SqlQuietMarkedCoverage = { pre: { boundaryMs: STOP, scope: ["k-a", "k-b"] }, post: { held: true, scope: ["k-a", "k-b"], readAtMs: FAR },
  deploys: { complete: true, unchanged: true, overlap: false, fromMs: STOP - 1, toMs: FAR },
  quietSeconds: 300, preStop: { scope: ["k-a", "k-b"], boundaryMs: STOP, inclusive: true, perOrg: [0, 0] },
  preStopRecheck: { scope: ["k-a", "k-b"], boundaryMs: STOP, inclusive: true, perOrg: [0, 0], readAtMs: STOP + 10_000_000 } };
/** Sample i (0-based) of a well-formed run: started after the boundary, SQL 2 a full quiet window after SQL 1. */
const at = [STOP + 60_000, STOP + 60_000 + 300_000 + 1000, STOP + 60_000 + 300_000 + 5000];
/** Rows are keyed by the org at their position (as a reader would); non-objects and holes are left as given. */
const keyed = (rows: readonly QuietOrgRead[]): SqlQuietRow[] =>
  rows.map((r, j) => (typeof r === "object" && r !== null && !Array.isArray(r) ? { key: SCOPE[j] ?? `k-${j}`, ...r } : r) as SqlQuietRow);
const sample = (i: number, rows: QuietOrgRead[] = [read(), read()], over: Partial<SqlQuietSample> = {}): SqlQuietSample =>
  ({ scope: SCOPE, stopAtMs: STOP, startMs: at[i]!, endMs: at[i]! + 500, rows: keyed(rows), ...over });
const run = (samples: SqlQuietSample[], cov: Partial<SqlQuietMarkedCoverage> = {}) => sqlQuietMarkedSummary(SCOPE, samples, { ...full, ...cov });
const ok3 = () => [sample(0), sample(1), sample(2)];

test("complete, bound, ordered coverage and no SQL activity: sampled_quiet over three reads, continuity not proven, SQL ledger only", () => {
  const s = run(ok3());
  expect([s.result, s.gate, s.evidence, s.continuity, s.scope, s.direct_lane, s.gaps, s.coverage, s.orgs]).toEqual(["sampled_quiet",
    "sql_quiet_sampled", "sampled_three_reads", "not_proven", "sql_ledger_only", "not_observed", [], { samples_given: 3, samples_matched: 3,
    movement_evaluated: true }, 2]);
  expect(Object.keys(s.org_results)).toEqual(["org_1", "org_2"]);
  expect(JSON.stringify(s)).not.toMatch(/k-a|k-b/u);
});

test("pending direct-lane inbox objects do not fail it (admission-quiet would say inbox_pending), and no inbox count is reported", () => {
  const busy = read({ inbox: 46 });
  expect(admissionQuietOrgVerdict(busy, busy, busy).reason).toBe("inbox_pending");
  const s = run([sample(0, [busy, busy]), sample(1, [busy, busy]), sample(2, [busy, busy])]);
  expect(s.result).toBe("sampled_quiet");
  expect(JSON.stringify(s)).not.toContain("inbox_r");
});

test("PARTIAL POSITIVE: two reads with a claim after the stop stay definitive activity, labelled single-read, with actual coverage", () => {
  const s = run([sample(0, [read(), read({ claims_after_stop: 1 })]), sample(1)]);
  expect([s.result, s.evidence, s.coverage, s.org_results.org_2!.result, s.org_results.org_2!.reason, s.org_results.org_2!.fired_by,
    s.org_results.org_2!.sample, s.org_results.org_1!.result]).toEqual(["activity", "single_read_only",
    { samples_given: 2, samples_matched: 2, movement_evaluated: false }, "activity", "claim_after_stop", "single_read", 1, "inconclusive"]);
  expect(s.gaps).toContain("reads_missing");
  // Even a single read with every other proof missing keeps the decisive observation.
  const lone = sqlQuietMarkedSummary(SCOPE, [sample(0, [read({ outbox_after_stop: 2 }), read()])],
    { pre: { boundaryMs: STOP, scope: SCOPE }, post: null, deploys: null, quietSeconds: 300, preStop: null, preStopRecheck: null });
  expect([lone.result, lone.org_results.org_1!.reason]).toEqual(["activity", "activity_after_stop"]);
});

test("REORDERED or OMITTED org: the sample is unmatched, ignored, and no movement is inferred across it", () => {
  for (const bad of [sample(1, [read(), read()], { scope: ["k-b", "k-a"] }), sample(1, [read()], { scope: ["k-a"] }),
    sample(1, [read(), read(), read()], { scope: ["k-a", "k-b", "k-c"] }), sample(1, [read()], { scope: SCOPE })]) {
    // The unmatched middle sample carries a row change that would be "outbox_moved" if it were attributed.
    const s = run([sample(0), { ...bad, rows: bad.rows.map(() => read({ outbox: 99, outbox_fp: "999" })) }, sample(2)]);
    expect([s.result, s.coverage.samples_matched, s.coverage.movement_evaluated]).toEqual(["inconclusive", 2, false]);
    expect(s.gaps).toEqual(expect.arrayContaining(["sample_unmatched", "reads_missing"]));
    expect(Object.values(s.org_results).every((r) => r.result === "inconclusive" && r.movement === null)).toBe(true);
  }
  // A duplicated or empty expected scope binds nothing.
  for (const scope of [[], ["k-a", "k-a"]]) {
    const s = sqlQuietMarkedSummary(scope, ok3(), full);
    expect([s.result, s.orgs, s.coverage.samples_matched]).toEqual(["inconclusive", 0, 0]);
    expect(s.gaps).toEqual(expect.arrayContaining(["scope_unbound", "sample_unmatched"]));
  }
});

test("PRE-BOUNDARY sample: excluded from movement (inconclusive), but its decisive single-read activity still counts", () => {
  const early = sample(0, [read(), read()], { startMs: STOP - 10_000, endMs: STOP - 9_000 });
  const s = run([early, sample(1), sample(2)]);
  expect([s.result, s.coverage.movement_evaluated]).toEqual(["inconclusive", false]);
  expect(s.gaps).toEqual(expect.arrayContaining(["pre_boundary_sample", "reads_missing"]));
  const hot = run([sample(0, [read({ claims_after_stop: 1 }), read()], { startMs: STOP - 10_000, endMs: STOP - 9_000 }), sample(1), sample(2)]);
  expect([hot.result, hot.org_results.org_1!.fired_by]).toEqual(["activity", "single_read"]);
});

test("a sample read with a different stop_at, bad times, or no boundary at all is unmatched", () => {
  for (const over of [{ stopAtMs: STOP + 1 }, { startMs: Number.NaN }, { startMs: at[1]! + 10, endMs: at[1]! }]) {
    const s = run([sample(0), sample(1, [read(), read()], over), sample(2)]);
    expect([s.result, s.coverage.samples_matched]).toEqual(["inconclusive", 2]);
    expect(s.gaps).toContain("sample_unmatched");
  }
  const s = run(ok3(), { pre: null });
  expect([s.result, s.coverage.samples_matched]).toEqual(["inconclusive", 0]);
  expect(s.gaps).toEqual(expect.arrayContaining(["pre_missing", "sample_unmatched", "reads_missing"]));
});

test("out-of-order or overlapping reads, and a short measured gap, are inconclusive", () => {
  const swapped = run([sample(1), sample(0), sample(2)]);
  expect([swapped.result, swapped.coverage.movement_evaluated]).toEqual(["inconclusive", false]);
  expect(swapped.gaps).toContain("reads_out_of_order");
  const short = run([sample(0), sample(1, [read(), read()], { startMs: at[0]! + 500 + 299_999, endMs: at[0]! + 500 + 299_999 + 10 }), sample(2)]);
  expect([short.result, short.gaps]).toEqual(["inconclusive", ["gap_short"]]);
});

test("SQL activity is definitive: movement between reads, or a single-read rule, even with every coverage gap present", () => {
  const moved = run([sample(0), sample(1, [read({ outbox: 11, outbox_fp: "124" }), read()]), sample(2, [read({ outbox: 11, outbox_fp: "124" }), read()])]);
  expect([moved.result, moved.org_results.org_1!.reason, moved.org_results.org_1!.fired_by]).toEqual(["activity", "outbox_moved", "movement"]);
  const s = run([sample(0, [read({ stage_after_stop: 1 }), read()]), sample(1), sample(2)],
    { post: null, deploys: null, preStop: null, preStopRecheck: null });
  expect([s.result, s.org_results.org_1!.reason]).toEqual(["activity", "activity_after_stop"]);
});

test("each missing proof alone makes a quiet run inconclusive; gaps are reported in a fixed order", () => {
  const cases: Array<[Partial<SqlQuietMarkedCoverage>, string]> = [
    [{ post: null }, "post_missing"], [{ post: { held: false, scope: SCOPE, readAtMs: FAR } }, "post_not_held"],
    [{ deploys: null }, "deploy_gap"], [{ deploys: { complete: false, unchanged: true, overlap: false, fromMs: STOP - 1, toMs: FAR } }, "deploy_gap"],
    [{ deploys: { complete: true, unchanged: false, overlap: false, fromMs: STOP - 1, toMs: FAR } }, "deploy_gap"],
    [{ deploys: { complete: true, unchanged: true, overlap: true, fromMs: STOP - 1, toMs: FAR } }, "deploy_gap"],
    [{ preStop: null }, "pre_stop_backlog_unknown"], [{ preStop: { scope: SCOPE, boundaryMs: STOP, inclusive: true, perOrg: [0, -1] } }, "pre_stop_backlog_unknown"],
    [{ preStop: { scope: SCOPE, boundaryMs: STOP, inclusive: true, perOrg: [0, 0.5] } }, "pre_stop_backlog_unknown"],
    [{ preStop: { scope: SCOPE, boundaryMs: STOP, inclusive: true, perOrg: [0, 3] } }, "pre_stop_backlog_pending"],
  ];
  for (const [over, gap] of cases) {
    const s = run(ok3(), over);
    expect([s.result, s.gaps, s.org_results.org_1!.result]).toEqual(["inconclusive", [gap], "inconclusive"]);
  }
  expect([...SQL_QUIET_MARKED_GAPS]).toEqual(["pre_missing", "post_missing", "post_not_held", "deploy_gap", "coverage_unbound", "scope_unbound",
    "sample_unmatched", "pre_boundary_sample", "reads_out_of_order", "reads_missing", "quiet_seconds_invalid", "settle_missing", "gap_short",
    "pre_stop_backlog_unknown", "pre_stop_backlog_pending", "pre_stop_recheck_missing", "pre_stop_backlog_late"]);
});

test("uncommitted_recent keeps the parent's FINAL-READ meaning: early-only passes, final-only is movement activity, partial is not decisive", () => {
  const uc = (n: number) => [read({ uncommitted_recent: n }), read()];
  // Early only (SQL 1 positive, cleared by SQL 3): the parent passes, and so does this.
  const r1 = read({ uncommitted_recent: 1 });
  expect(admissionQuietOrgVerdict(r1, read(), read()).verdict).toBe("pass");
  const early = run([sample(0, uc(1)), sample(1), sample(2)]);
  expect([early.result, early.org_results.org_1!.result]).toEqual(["sampled_quiet", "sampled_quiet"]);
  // Final read positive: the parent fails with uncommitted_recent, and here it is movement activity.
  const final = run([sample(0), sample(1), sample(2, uc(1))]);
  expect([final.result, final.org_results.org_1!.reason, final.org_results.org_1!.fired_by]).toEqual(["activity", "uncommitted_recent", "movement"]);
  // Partial input: a recent uncommitted batch in either of two reads is not decisive (no final read exists).
  for (const reads of [[sample(0, uc(1)), sample(1)], [sample(0), sample(1, uc(2))]]) {
    const s = run(reads);
    expect([s.result, s.org_results.org_1!.result, s.evidence]).toEqual(["inconclusive", "inconclusive", "single_read_only"]);
  }
});

test("movement_evaluated is the actual evaluation: true with a single-read hit too (movement still computed), false with none matched", () => {
  const hit = run([sample(0, [read({ claims_after_stop: 1 }), read()]), sample(1), sample(2)]);
  expect([hit.result, hit.coverage.movement_evaluated, hit.evidence, hit.org_results.org_1!.fired_by, hit.org_results.org_1!.movement !== null])
    .toEqual(["activity", true, "sampled_three_reads", "single_read", true]);
  const none = run(ok3(), { pre: null });
  expect([none.evidence, none.coverage]).toEqual(["none", { samples_given: 3, samples_matched: 0, movement_evaluated: false }]);
  const empty = run([]);
  expect([empty.result, empty.evidence, empty.coverage.samples_given]).toEqual(["inconclusive", "none", 0]);
});

test("a short gap still evaluates movement: positive movement on a short gap stays activity; a quiet short gap is inconclusive", () => {
  const shortAt = { startMs: at[0]! + 500 + 1000, endMs: at[0]! + 500 + 1010 };
  const moved = run([sample(0), sample(1, [read({ outbox: 11, outbox_fp: "124" }), read()], shortAt), sample(2, [read({ outbox: 11, outbox_fp: "124" }), read()])]);
  expect([moved.result, moved.coverage.movement_evaluated, moved.org_results.org_1!.reason, moved.org_results.org_1!.fired_by])
    .toEqual(["activity", true, "outbox_moved", "movement"]);
  expect(moved.gaps).toContain("gap_short");
  const quiet = run([sample(0), sample(1, [read(), read()], shortAt), sample(2)]);
  expect([quiet.result, quiet.coverage.movement_evaluated, quiet.gaps]).toEqual(["inconclusive", true, ["gap_short"]]);
});

test("expected direct-lane inbox activity is reported per org, separately, and never changes any result", () => {
  const quiet = run(ok3(), { inbox: { scope: SCOPE, perOrg: [33, 0] } });
  expect([quiet.result, quiet.direct_lane, quiet.org_results.org_1!.expected_inbox_activity, quiet.org_results.org_2!.expected_inbox_activity])
    .toEqual(["sampled_quiet", "reported_not_evaluated", 33, 0]);
  const hot = run([sample(0, [read({ claims_after_stop: 1 }), read()]), sample(1), sample(2)], { inbox: { scope: SCOPE, perOrg: [5, 7] } });
  expect([hot.result, hot.org_results.org_1!.result, hot.org_results.org_1!.expected_inbox_activity]).toEqual(["activity", "activity", 5]);
  const hole = new Array<number>(2); hole[0] = 1;
  for (const inbox of [null, undefined, { scope: SCOPE, perOrg: [1] }, { scope: SCOPE, perOrg: [1, -1] }, { scope: SCOPE, perOrg: [1, 0.5] },
    { scope: SCOPE, perOrg: hole }, { scope: ["k-b", "k-a"], perOrg: [1, 2] }, { scope: ["k-a", "k-x"], perOrg: [1, 2] }]) {
    const s = run(ok3(), { inbox });
    expect([s.result, s.direct_lane, s.org_results.org_1!.expected_inbox_activity]).toEqual(["sampled_quiet", "not_observed", null]);
  }
});

test("quiet_seconds below the procedure floor (or above its ceiling, or fractional) is inconclusive; activity stays decisive", () => {
  for (const q of [1, 299, 1801, 300.5, Number.NaN]) {
    const s = run(ok3(), { quietSeconds: q });
    expect([s.result, s.gaps]).toEqual(["inconclusive", ["quiet_seconds_invalid"]]);
  }
  const hot = run([sample(0), sample(1, [read({ outbox: 11, outbox_fp: "124" }), read()]), sample(2, [read({ outbox: 11, outbox_fp: "124" }), read()])], { quietSeconds: 1 });
  expect([hot.result, hot.org_results.org_1!.fired_by]).toEqual(["activity", "movement"]);
});

test("a sample before boundary + settle is inconclusive (settle_missing) while its decisive activity still counts", () => {
  const early = (rows?: QuietOrgRead[]) => sample(0, rows, { startMs: STOP + 59_999, endMs: STOP + 60_400 });
  const quiet = run([early(), sample(1), sample(2)]);
  expect([quiet.result, quiet.gaps]).toEqual(["inconclusive", ["settle_missing"]]);
  const atSettle = run([sample(0, undefined, { startMs: STOP + 60_000, endMs: STOP + 60_400 }), sample(1), sample(2)]);
  expect(atSettle.result).toBe("sampled_quiet");
  const hot = run([early([read({ claims_after_stop: 1 }), read()]), sample(1), sample(2)]);
  expect([hot.result, hot.org_results.org_1!.reason]).toEqual(["activity", "claim_after_stop"]);
});

test("SPARSE scope or rows (holes) never match, even with the right length; a sparse expected scope binds nothing", () => {
  const holeScope = new Array<string>(2); holeScope[1] = "k-b";
  const holeRows = new Array<QuietOrgRead>(2); holeRows[0] = read();
  for (const bad of [sample(1, [read(), read()], { scope: holeScope }), sample(1, holeRows), sample(1, [read(), null as unknown as QuietOrgRead])]) {
    const s = run([sample(0), bad, sample(2)]);
    expect([s.result, s.coverage.samples_matched]).toEqual(["inconclusive", 2]);
    expect(s.gaps).toContain("sample_unmatched");
  }
  const sparse = new Array<string>(2); sparse[0] = "k-a";
  const s = sqlQuietMarkedSummary(sparse, ok3(), full);
  expect([s.result, s.orgs, s.gaps.includes("scope_unbound")]).toEqual(["inconclusive", 0, true]);
});

test("pre-stop backlog: bound to the boundary, inclusive, per org (never a sum), and rechecked after the last sample for late arrivals", () => {
  const P = (over: object) => ({ scope: SCOPE, boundaryMs: STOP, inclusive: true as const, perOrg: [0, 0], ...over });
  const cases: Array<[Partial<SqlQuietMarkedCoverage>, string]> = [
    [{ preStop: P({ boundaryMs: STOP + 1 }) }, "pre_stop_backlog_unknown"],              // read at another boundary
    [{ preStop: P({ inclusive: false }) as never }, "pre_stop_backlog_unknown"],         // strict-before reader
    [{ preStop: P({ perOrg: [0] }) }, "pre_stop_backlog_unknown"],                       // an org omitted (or a sum)
    [{ preStop: P({ perOrg: [0, 1] }) }, "pre_stop_backlog_pending"],                    // one org pending
    [{ preStopRecheck: null }, "pre_stop_recheck_missing"],
    [{ preStopRecheck: { ...P({}), readAtMs: at[2]! + 499 } }, "pre_stop_recheck_missing"], // before the last sample ended
    [{ preStopRecheck: { ...P({ perOrg: [0] }), readAtMs: STOP + 10_000_000 } }, "pre_stop_recheck_missing"],
    [{ preStopRecheck: { ...P({ perOrg: [2, 0] }), readAtMs: STOP + 10_000_000 } }, "pre_stop_backlog_late"],
  ];
  for (const [over, gap] of cases) {
    const s = run(ok3(), over);
    expect([s.result, s.gaps]).toEqual(["inconclusive", [gap]]);
  }
  const atEnd = run(ok3(), { preStopRecheck: { ...P({}), readAtMs: at[2]! + 500 } });
  expect(atEnd.result).toBe("sampled_quiet");
  const hot = run([sample(0, [read({ claims_after_stop: 1 }), read()]), sample(1), sample(2)], { preStop: P({ perOrg: [5, 5] }), preStopRecheck: null });
  expect(hot.result).toBe("activity");
});

test("backlog counts are bound to the EXACT ordered scope: another same-sized cohort, another order, or a sparse scope is refused", () => {
  const P = (scope: string[]) => ({ scope, boundaryMs: STOP, inclusive: true as const, perOrg: [0, 0] });
  const sparse = new Array<string>(2); sparse[0] = "k-a";
  for (const scope of [["k-x", "k-y"], ["k-b", "k-a"], ["k-a", "k-x"], sparse]) {
    const a = run(ok3(), { preStop: P(scope) });
    expect([a.result, a.gaps]).toEqual(["inconclusive", ["pre_stop_backlog_unknown"]]);
    const b = run(ok3(), { preStopRecheck: { ...P(scope), readAtMs: STOP + 10_000_000 } });
    expect([b.result, b.gaps]).toEqual(["inconclusive", ["pre_stop_recheck_missing"]]);
  }
});

test("rows are verified field by field before attribution: {}, arrays, partial or mistyped rows make the sample unmatched", () => {
  const { stage_fp: _drop, ...partial } = read();
  for (const bad of [{}, [], partial, read({ outbox: -1 }), read({ committed_fp: 55 as unknown as string }),
    read({ last_activity_ms: Number.NaN }), read({ claims_after_stop: 1.5 })]) {
    const s = run([sample(0), sample(1, [read(), bad as QuietOrgRead]), sample(2)]);
    expect([s.result, s.coverage.samples_matched, s.gaps.includes("sample_unmatched")]).toEqual(["inconclusive", 2, true]);
  }
  expect(run(ok3()).result).toBe("sampled_quiet");
  expect(run([sample(0, [read({ last_activity_ms: null }), read()]), sample(1), sample(2)]).result).toBe("sampled_quiet");
});

test("SWAPPED rows (right scope, right length, rows in another org's slot) never match: rows are keyed by the reader", () => {
  const a = read({ outbox: 77, outbox_fp: "777" }), b = read();
  const swapped: SqlQuietSample = { ...sample(1), rows: [{ key: "k-b", ...b }, { key: "k-a", ...a }] };
  const s = run([sample(0, [a, b]), swapped, sample(2, [a, b])]);
  expect([s.result, s.coverage.samples_matched, s.gaps.includes("sample_unmatched")]).toEqual(["inconclusive", 2, true]);
  const unkeyed: SqlQuietSample = { ...sample(1), rows: [read(), read()] as unknown as SqlQuietRow[] };
  expect(run([sample(0), unkeyed, sample(2)]).coverage.samples_matched).toBe(2);
});

test("a hole in the samples array is a missing sample, never skipped; blank keys are refused", () => {
  const holey = new Array<SqlQuietSample>(3); holey[0] = sample(0); holey[2] = sample(2);
  const s = run(holey);
  expect([s.result, s.coverage.samples_given, s.coverage.samples_matched]).toEqual(["inconclusive", 3, 2]);
  expect(s.gaps).toEqual(expect.arrayContaining(["sample_unmatched", "reads_missing"]));
  const blank = sqlQuietMarkedSummary(["k-a", ""], ok3(), full);
  expect([blank.result, blank.orgs, blank.gaps.includes("scope_unbound")]).toEqual(["inconclusive", 0, true]);
});

test("coverage is bound to the same scope and window: PRE for another scope, POST early or for another scope, deploys not covering", () => {
  const pre = run(ok3(), { pre: { boundaryMs: STOP, scope: ["k-x", "k-y"] } });
  expect([pre.result, pre.coverage.samples_matched, pre.gaps.includes("pre_missing")]).toEqual(["inconclusive", 0, true]);
  const cases: Array<Partial<SqlQuietMarkedCoverage>> = [
    { post: { held: true, scope: ["k-b", "k-a"], readAtMs: FAR } },
    { post: { held: true, scope: SCOPE, readAtMs: at[2]! + 499 } },
    { deploys: { complete: true, unchanged: true, overlap: false, fromMs: STOP + 1, toMs: FAR } },
    { deploys: { complete: true, unchanged: true, overlap: false, fromMs: STOP - 1, toMs: at[2]! + 499 } },
  ];
  for (const over of cases) {
    const s = run(ok3(), over);
    expect([s.result, s.gaps]).toEqual(["inconclusive", ["coverage_unbound"]]);
  }
  const hot = run([sample(0, [read({ claims_after_stop: 1 }), read()]), sample(1), sample(2)], cases[0]);
  expect(hot.result).toBe("activity");
});

test("a row key must be the row's OWN property: an inherited key (prototype) is refused", () => {
  const proto = Object.create({ key: "k-a" }) as SqlQuietRow; Object.assign(proto, read());
  const s = run([sample(0), { ...sample(1), rows: [proto, { key: "k-b", ...read() }] }, sample(2)]);
  expect([s.result, s.coverage.samples_matched, s.gaps.includes("sample_unmatched")]).toEqual(["inconclusive", 2, true]);
});

test("reader contract, inclusive: just before and EQUAL to the boundary count as pre-stop; just after does not; a late arrival after A5 is caught by the recheck", () => {
  expect([STOP - 1, STOP, STOP + 1].map((r) => sqlQuietPreStopCounted(r, STOP))).toEqual([true, true, false]);
  expect(sqlQuietPreStopCounted(Number.NaN, STOP)).toBe(true); // unplaceable: counted (fail closed)
  // A pending attempt received exactly at the boundary, counted by a reader using the contract, keeps the run inconclusive.
  const counted = [STOP].filter((r) => sqlQuietPreStopCounted(r, STOP)).length;
  const eq = run(ok3(), { preStop: { scope: SCOPE, boundaryMs: STOP, inclusive: true, perOrg: [counted, 0] } });
  expect([eq.result, eq.gaps]).toEqual(["inconclusive", ["pre_stop_backlog_pending"]]);
  // One received just after the boundary is not pre-stop backlog.
  const after = [STOP + 1].filter((r) => sqlQuietPreStopCounted(r, STOP)).length;
  expect(run(ok3(), { preStop: { scope: SCOPE, boundaryMs: STOP, inclusive: true, perOrg: [after, 0] } }).result).toBe("sampled_quiet");
  // Late arrival: zero at the first read, one pre-stop attempt visible only at the recheck after the last sample (A5).
  const late = run(ok3(), { preStopRecheck: { scope: SCOPE, boundaryMs: STOP, inclusive: true, perOrg: [0, 1], readAtMs: at[2]! + 500 } });
  expect([late.result, late.gaps]).toEqual(["inconclusive", ["pre_stop_backlog_late"]]);
});

test("reader contract precondition: an invalid boundary counts every attempt (fail closed)", () => {
  for (const b of [Number.NaN, 0, -1, 1.5, Number.POSITIVE_INFINITY]) expect(sqlQuietPreStopCounted(STOP + 1, b)).toBe(true);
});

test("fingerprints must be signed decimals of 1-40 digits: blank, non-numeric or overlong in any read leaves that sample unmatched", () => {
  const fps = ["stale_attempts_fp", "committed_fp", "batches_fp", "attempts_fp", "outbox_fp", "stage_fp"] as const;
  for (const k of fps) for (const bad of ["", "abc", "12a", "1".repeat(41), "--1", " 1"]) for (const i of [0, 1, 2]) {
    const samples = ok3(); samples[i] = sample(i, [read({ [k]: bad } as Partial<QuietOrgRead>), read()]);
    const s = run(samples);
    expect([s.result, s.coverage.samples_matched, s.gaps.includes("sample_unmatched")]).toEqual(["inconclusive", 2, true]);
  }
  // The lander's case: batches_fp "" throughout no longer passes as quiet.
  const blank = [0, 1, 2].map((i) => sample(i, [read({ batches_fp: "" }), read({ batches_fp: "" })]));
  expect([run(blank).result, run(blank).coverage.samples_matched]).toEqual(["inconclusive", 0]);
  expect(run([0, 1, 2].map((i) => sample(i, [read({ stage_fp: "-" + "9".repeat(40) }), read()]))).result).toBe("sampled_quiet");
});

test("movement needs exactly three SUPPLIED samples: four inputs with an invalid second and a changed final fingerprint are not movement", () => {
  const moved = read({ outbox: 11, outbox_fp: "124" });
  const at4 = at[2]! + 600_000;
  const four = [sample(0), sample(1, [read(), read()], { stopAtMs: STOP + 1 }), sample(2), sample(2, [moved, read()], { startMs: at4, endMs: at4 + 500 })];
  const s = run(four);
  expect([s.result, s.coverage.samples_given, s.coverage.samples_matched, s.coverage.movement_evaluated, s.evidence])
    .toEqual(["inconclusive", 4, 3, false, "single_read_only"]);
  expect(s.gaps).toEqual(expect.arrayContaining(["sample_unmatched", "reads_missing"]));
  // A decisive single read on a matched sample still counts in the same four-input run.
  const hot = run([sample(0, [read({ claims_after_stop: 1 }), read()]), four[1]!, four[2]!, four[3]!]);
  expect([hot.result, hot.org_results.org_1!.fired_by]).toEqual(["activity", "single_read"]);
});
