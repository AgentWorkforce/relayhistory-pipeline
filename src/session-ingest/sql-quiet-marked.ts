/**
 * SQL-only quiet evaluation for ALREADY-MARKED orgs: a DRAFT, pure, not wired into any workflow, tool or gate.
 *
 * Why it exists. admission-quiet.ts is a pre-marker observation: its `inbox_pending` rule fails on any untombstoned
 * admission-inbox attempt, from either lane. Once an org carries its fence-authority marker, the direct-upload lane is
 * open BY DESIGN (decision 0005 prod step 4; upload-admission-hosted.ts requires the marker to admit), so pending inbox
 * objects are expected and that rule cannot test the safety objective. The safety objective is narrower: no SQL
 * admission after the stop, so that nothing the drain moves is missing from the S3 index and owner stubs.
 *
 * Inputs are BOUND, never assumed. The caller passes the expected scope (opaque org keys, in order) and each SQL sample
 * with the scope it read (same keys, same order), the stop_at it was read with, and its measured start and end. A sample
 * is MATCHED only if its scope is DENSE and equals the expected scope element for element (no holes: a sparse array's
 * missing index is not skipped), it has exactly one present, WELL-FORMED row per org (dense, not merely the right length;
 * each row a non-array object with every QuietOrgRead field as an own property of its type: counts are non-negative safe integers,
 * fingerprints signed decimals of 1-40 digits as admission-quiet's reader shapes them, last_activity_ms a finite number or null; `{}`, arrays and partial rows are refused),
 * its stop_at equals the boundary (from the PRE marker snapshot), and its times are finite with start <= end. The
 * expected scope must itself be dense non-empty strings with no duplicate. Each row also carries the `key` of the org the
 * reader read it for, as an OWN property (an inherited key is refused), which must equal the scope key at its position:
 * parallel lengths alone cannot detect swapped rows. READER CONTRACT: the reader must take each row's key from the
 * source row itself (the org column it selected), never assign it by expected position, which would mask a swap.
 * The samples array itself must be dense (a missing sample is unmatched, never silently skipped). Coverage is bound to
 * the same scope and window: the PRE snapshot names the scope it was taken for; the POST snapshot names it too and was
 * taken at or after the last matched sample ended; deploy visibility covers [boundary, last matched end] at least. An unmatched sample
 * contributes nothing: no row of it is attributed to any org, and no movement is inferred across it.
 *
 * Two kinds of observation, kept apart:
 *   - SINGLE-READ (decisive on any matched sample, whatever else is missing): admissionQuietOrgVerdict's per-read rules,
 *     i.e. a claim after the stop, a commit after the stop that is not an in-flight finisher, a late finisher, an active
 *     stale batch, outbox or stage rows after the stop. Any of these is `activity`. NOT the parent's `uncommitted_recent`
 *     rule: the parent applies it to SQL 3 only (a batch still uncommitted at the END of the observation), and an early
 *     read's recent uncommitted batch that has committed or gone by SQL 3 is not activity. It is zeroed for single-read
 *     evaluation and keeps its final-read meaning inside the movement evaluation.
 *   - MOVEMENT (only when exactly three samples are SUPPLIED and all three match, in order, each started at or after the boundary): the same
 *     rules plus the between-read rules (a committed, batch, outbox, stage or claim-attempt set that changed). A change
 *     is `activity`. A short SQL 1 -> SQL 2 gap (below quiet_seconds) does NOT prevent the evaluation, and positive
 *     movement on a short gap stays `activity`; the short gap only prevents `sampled_quiet` (gap `gap_short`).
 * The inbox never enters either (forced to 0 for the shared rule). When the caller passes the inbox counts it listed for
 * the run (`inbox`: its own scope, which must equal the expected scope element for element, and one count per org,
 * both dense), they are REPORTED per org as `expected_inbox_activity`, separate from
 * every SQL result and never affecting one (`direct_lane: "reported_not_evaluated"`); without them `direct_lane` is
 * `"not_observed"`. Pending direct-lane objects are expected by design for a confirmed marked org.
 *
 * Results, per org and for the run:
 *   - `activity`: a decisive observation fired. Coverage gaps do not soften it. The run is `activity` if any org is.
 *   - `inconclusive`: nothing fired, but some proof below is missing. Never a pass.
 *   - `sampled_quiet`: nothing fired and coverage is complete: counts and fingerprints unchanged at THREE SAMPLED READS.
 *     It is NOT proof of continuous quiet (a SQL admission claimed, committed and gone from every counted set between
 *     reads is not observed), and it says nothing about writers staying stopped (`continuity: "not_proven"`).
 * `coverage` reports what was actually evaluated: samples given, matched, and whether movement was evaluated (it is
 * computed for every org whenever three bound samples allow it, even if a single-read rule already fired, so the flag is
 * the evaluation, not eligibility). `evidence` is `sampled_three_reads` when movement was evaluated, `single_read_only`
 * with one or more matched samples but no movement, and `none` with no matched sample.
 *
 * Gaps (each makes a non-activity result `inconclusive`; reported in this fixed order, all that apply):
 *   pre_missing               no PRE marker snapshot for exactly this scope, so no boundary to bind samples to;
 *   post_missing              no POST marker snapshot;
 *   post_not_held             the POST snapshot shows the marker or binding changed (E11 checkMarkerStopHeld refused);
 *   deploy_gap                deploy visibility missing, incomplete, changed during the run, or overlapping the boundary;
 *   coverage_unbound          the POST snapshot is for another scope or was taken before the last matched sample ended,
 *                             or deploy visibility does not cover the boundary through the last matched sample;
 *   scope_unbound             the expected scope is empty or has a duplicate key;
 *   sample_unmatched          a sample's scope, row count, stop_at or times do not match (it was ignored);
 *   pre_boundary_sample       a matched sample started before the boundary (excluded from movement);
 *   reads_out_of_order        the matched samples' times overlap or go backwards;
 *   reads_missing             fewer than three matched, post-boundary, ordered samples;
 *   quiet_seconds_invalid     quiet_seconds is not an integer within the procedure's 300..1800 (admission-quiet's floor);
 *   settle_missing            a matched sample started before boundary + ADMISSION_QUIET_SETTLE_MS (the parent's SQL 1 is
 *                             at max(now, stop_at + settle)); its decisive observations still count;
 *   gap_short                 SQL 2 started less than quiet_seconds after SQL 1 ended (measured from the samples);
 *   pre_stop_backlog_unknown  no valid backlog count: it must carry the exact ordered scope it read (equal to the expected
 *                             scope element for element, dense; another cohort of the same size is refused), be read AT
 *                             the boundary (its boundaryMs equal to it), count
 *                             attempts with embedded receivedAt AT OR BEFORE the boundary (inclusive, declared), and give
 *                             one count for EVERY org in scope order (dense; never a sum);
 *   pre_stop_backlog_pending  any org's count is above 0;
 *   pre_stop_recheck_missing  no valid late-arrival recheck: the same count, same exact scope, same boundary, every org, read after the last
 *                             matched sample ended;
 *   pre_stop_backlog_late     the recheck shows any org above 0 (a pre-boundary attempt that arrived late).
 * Why the backlog items: dropping the inbox rule also drops what it guarded on the SQL lane, an HTTP attempt ACKed
 * before the stop and still pending, which the SQL consumer may admit after SQL 3. Before the marker the direct lane
 * cannot admit (it requires the marker, written after the stop), so a still-pending attempt whose embedded receivedAt is
 * before the boundary can only be an SQL-lane attempt. The count is the caller's: this module reads nothing.
 */
import { ADMISSION_QUIET_MAX_SECONDS, ADMISSION_QUIET_MIN_SECONDS, ADMISSION_QUIET_SETTLE_MS, admissionQuietOrgVerdict, type AdmissionQuietOrgResult, type AdmissionQuietReason, type QuietOrgRead } from "./admission-quiet.ts";

export const SQL_QUIET_MARKED_GATE = "sql_quiet_sampled";
export const SQL_QUIET_MARKED_GAPS = ["pre_missing", "post_missing", "post_not_held", "deploy_gap", "coverage_unbound", "scope_unbound", "sample_unmatched",
  "pre_boundary_sample", "reads_out_of_order", "reads_missing", "quiet_seconds_invalid", "settle_missing", "gap_short", "pre_stop_backlog_unknown", "pre_stop_backlog_pending",
  "pre_stop_recheck_missing", "pre_stop_backlog_late"] as const;
export type SqlQuietMarkedGap = (typeof SQL_QUIET_MARKED_GAPS)[number];

/** One SQL sample, bound to what it read: the scope (opaque keys, in order), the stop_at it used, and its measured times. */
/** One org's SQL read, keyed by the org the reader read it for (an opaque key; never reported). */
export type SqlQuietRow = QuietOrgRead & { key: string };
export interface SqlQuietSample { scope: readonly string[]; stopAtMs: number; startMs: number; endMs: number; rows: readonly SqlQuietRow[] }

/** What the run knows about its own coverage. `null` means the evidence is absent, never assumed. */
export interface SqlQuietMarkedCoverage {
  /** PRE marker snapshot taken and the stop boundary derived from it (E11 markerStopBoundary succeeded). */
  pre: { boundaryMs: number; scope: readonly string[] } | null;
  /** POST marker snapshot taken (for `scope`, at `readAtMs`); `held` is E11 checkMarkerStopHeld's outcome. */
  post: { held: boolean; scope: readonly string[]; readAtMs: number } | null;
  /** Deploy-attempt visibility over [fromMs, toMs]: complete and unchanged, and whether an attempt overlapped the boundary. */
  deploys: { complete: boolean; unchanged: boolean; overlap: boolean; fromMs: number; toMs: number } | null;
  quietSeconds: number;
  /**
   * Still-pending admission-inbox attempts whose embedded receivedAt is AT OR BEFORE the boundary, one count per org in
   * scope order, read with `boundaryMs` (must equal the boundary). `inclusive: true` declares the reader's comparison.
   */
  preStop: { scope: readonly string[]; boundaryMs: number; inclusive: true; perOrg: readonly number[] } | null;
  /** The same count re-read after the last sample (late arrivals), `readAtMs` its start. */
  preStopRecheck: { scope: readonly string[]; boundaryMs: number; inclusive: true; perOrg: readonly number[]; readAtMs: number } | null;
  /** Optional: the pending inbox objects listed for each org, bound to the scope it listed; reported only, never evaluated. */
  inbox?: { scope: readonly string[]; perOrg: readonly number[] } | null;
}

type Result = "activity" | "inconclusive" | "sampled_quiet";
export interface SqlQuietMarkedOrgResult {
  result: Result;
  /** The first decisive rule that fired (admission-quiet's reason codes), or "none". */
  reason: AdmissionQuietReason;
  /** Which observation fired it: a single read (and which matched sample, 1-based), or movement over three reads. */
  fired_by: "none" | "single_read" | "movement";
  sample: number | null;
  /** The movement evaluation's full per-org fields, present only when movement was evaluated. */
  movement: Omit<AdmissionQuietOrgResult, "verdict" | "inbox_r1" | "inbox_r2" | "inbox_r3"> | null;
  /** The caller's listed inbox count for this org, reported separately; null when not supplied. Never affects `result`. */
  expected_inbox_activity: number | null;
}

export interface SqlQuietMarkedSummary {
  mode: "dry_run"; gate: typeof SQL_QUIET_MARKED_GATE; result: Result;
  evidence: "sampled_three_reads" | "single_read_only" | "none"; continuity: "not_proven"; scope: "sql_ledger_only"; direct_lane: "not_observed" | "reported_not_evaluated";
  coverage: { samples_given: number; samples_matched: number; movement_evaluated: boolean };
  gaps: SqlQuietMarkedGap[]; orgs: number; org_results: Record<string, SqlQuietMarkedOrgResult>;
}

const noInbox = (r: QuietOrgRead): QuietOrgRead => ({ ...r, inbox: 0 });
/** One read on its own: the inbox not observed, and the parent's SQL 3-only uncommitted_recent rule not applied. */
const singleRead = (r: QuietOrgRead): QuietOrgRead => ({ ...r, inbox: 0, uncommitted_recent: 0 });
const posInt = (n: unknown): n is number => Number.isSafeInteger(n) && (n as number) > 0;
/**
 * The reader contract for the pre-stop backlog, as one pure predicate so the reader and this evaluator cannot disagree:
 * an attempt counts as PRE-STOP when its embedded receivedAt is AT OR BEFORE the boundary (inclusive). Not finite = not
 * classifiable, so it is counted (fail closed: a pending attempt the reader cannot place keeps the backlog non-zero).
 * Precondition: the boundary must be a positive safe integer (as the summary requires of PRE); an invalid boundary
 * counts every attempt (fail closed), since a comparison with NaN would otherwise answer false.
 */
export function sqlQuietPreStopCounted(receivedAtMs: number, boundaryMs: number): boolean {
  if (!posInt(boundaryMs)) return true;
  return !Number.isFinite(receivedAtMs) || receivedAtMs <= boundaryMs;
}

/** Dense: every index 0..n-1 present (a sparse array's hole fails, where Array.prototype.every would skip it). */
const dense = <T>(a: unknown, n: number, ok: (x: unknown) => x is T): a is readonly T[] => {
  if (!Array.isArray(a) || a.length !== n) return false;
  for (let j = 0; j < n; j++) if (!Object.prototype.hasOwnProperty.call(a, j) || !ok(a[j])) return false;
  return true;
};
const isKey = (x: unknown): x is string => typeof x === "string" && x.length > 0;
const isCount = (x: unknown): x is number => Number.isSafeInteger(x) && (x as number) >= 0;
/** A fingerprint as admission-quiet's reader shapes it (admission-quiet.ts `print`): a signed decimal of 1-40 digits. */
const isFp = (x: unknown): x is string => typeof x === "string" && /^-?[0-9]{1,40}$/u.test(x);
const ROW_COUNTS = ["claims_after_stop", "commits_after_stop", "inflight_finishers", "late_finishers", "finishers_multi_attempt",
  "uncommitted_recent", "stale_uncommitted", "stale_active", "committed", "attempts", "outbox", "outbox_after_stop", "stage",
  "stage_after_stop", "inbox"] as const satisfies readonly (keyof QuietOrgRead)[];
const ROW_FPS = ["stale_attempts_fp", "committed_fp", "batches_fp", "attempts_fp", "outbox_fp", "stage_fp"] as const satisfies readonly (keyof QuietOrgRead)[];
/** A well-formed SQL row: a non-array object with every QuietOrgRead field as an own property of its type (checked before any attribution). */
const isRow = (x: unknown): x is QuietOrgRead => {
  if (typeof x !== "object" || x === null || Array.isArray(x)) return false;
  const r = x as Record<string, unknown>, own = (k: string) => Object.prototype.hasOwnProperty.call(r, k);
  return ROW_COUNTS.every((k) => own(k) && isCount(r[k])) && ROW_FPS.every((k) => own(k) && isFp(r[k]))
    && own("last_activity_ms") && (r.last_activity_ms === null || Number.isFinite(r.last_activity_ms));
};

/**
 * The evaluation (pure). `expectedScope` is the ordered scope; `samples` are SQL 1..n as taken, in the order taken.
 * Org results are keyed org_1..org_n by position in `expectedScope`, never by key.
 */
export function sqlQuietMarkedSummary(expectedScope: readonly string[], samples: readonly SqlQuietSample[],
  coverage: SqlQuietMarkedCoverage): SqlQuietMarkedSummary {
  const gaps = new Set<SqlQuietMarkedGap>();
  /** The exact expected scope, dense, element for element (a same-sized other cohort, or another order, is refused). */
  const sameScope = (sc: unknown): boolean => dense(sc, expectedScope.length, isKey) && sc.every((k, j) => k === expectedScope[j]);
  const boundary = coverage.pre !== null && posInt(coverage.pre.boundaryMs) && sameScope(coverage.pre.scope) ? coverage.pre.boundaryMs : null;
  if (boundary === null) gaps.add("pre_missing");
  if (coverage.post === null) gaps.add("post_missing");
  else if (coverage.post.held !== true) gaps.add("post_not_held");
  const d = coverage.deploys;
  if (d === null || d.complete !== true || d.unchanged !== true || d.overlap !== false) gaps.add("deploy_gap");
  const scopeOk = Array.isArray(expectedScope) && expectedScope.length > 0 && dense(expectedScope, expectedScope.length, isKey)
    && new Set(expectedScope).size === expectedScope.length;
  if (!scopeOk) gaps.add("scope_unbound");

  // Bind each sample. Without a boundary no sample can be bound (its stop_at cannot be checked), so none is matched.
  // An index loop, not forEach: a hole in the samples array is a missing sample (unmatched), never skipped.
  const matched: Array<{ s: SqlQuietSample; index: number }> = [];
  const sampleList: readonly SqlQuietSample[] = Array.isArray(samples) ? samples : [];
  for (let i = 0; i < sampleList.length; i++) {
    const s = Object.prototype.hasOwnProperty.call(sampleList, i) ? sampleList[i] : undefined;
    const ok = s !== undefined && s !== null && typeof s === "object" && scopeOk && boundary !== null && sameScope(s.scope)
      && dense(s.rows, expectedScope.length, isRow) && s.rows.every((r, j) => Object.prototype.hasOwnProperty.call(r, "key") && r.key === expectedScope[j]) && s.stopAtMs === boundary
      && Number.isFinite(s.startMs) && Number.isFinite(s.endMs) && s.startMs <= s.endMs;
    if (ok) matched.push({ s: s!, index: i + 1 }); else gaps.add("sample_unmatched");
  }

  // Movement needs exactly three matched samples, all started at or after the boundary, strictly ordered in time.
  const postBoundary = matched.filter((m) => m.s.startMs >= boundary!);
  if (postBoundary.length !== matched.length) gaps.add("pre_boundary_sample");
  const ordered = matched.every((m, i) => i === 0 || matched[i - 1]!.s.endMs <= m.s.startMs);
  if (!ordered) gaps.add("reads_out_of_order");
  // Exactly three SUPPLIED and three matched: movement is never inferred across an unmatched sample, even when three
  // others match (decisive single reads on any matched sample still count).
  const movementOk = sampleList.length === 3 && postBoundary.length === 3 && matched.length === 3 && ordered;
  if (!movementOk) gaps.add("reads_missing");
  const q = coverage.quietSeconds;
  const quietOk = Number.isSafeInteger(q) && q >= ADMISSION_QUIET_MIN_SECONDS && q <= ADMISSION_QUIET_MAX_SECONDS;
  if (!quietOk) gaps.add("quiet_seconds_invalid");
  if (boundary !== null && matched.some((m) => m.s.startMs < boundary + ADMISSION_QUIET_SETTLE_MS)) gaps.add("settle_missing");
  // The gap is measured from the samples themselves, never supplied; without movement there is no SQL 1/SQL 2 pair.
  if (movementOk && quietOk && matched[1]!.s.startMs - matched[0]!.s.endMs < q * 1000) gaps.add("gap_short");
  const nOrgs = scopeOk ? expectedScope.length : -1;
  const bound = (c: { scope: readonly string[]; boundaryMs: number; inclusive: true; perOrg: readonly number[] } | null) =>
    c !== null && scopeOk && sameScope(c.scope) && boundary !== null && c.boundaryMs === boundary && c.inclusive === true && dense(c.perOrg, nOrgs, isCount);
  const pre = coverage.preStop;
  if (!bound(pre)) gaps.add("pre_stop_backlog_unknown");
  else if (pre!.perOrg.some((x) => x > 0)) gaps.add("pre_stop_backlog_pending");
  const re = coverage.preStopRecheck, lastEnd = matched.length ? Math.max(...matched.map((m) => m.s.endMs)) : null;
  // Coverage bound to the same scope and window (only checkable when the evidence is present at all).
  const po = coverage.post;
  if (po !== null && (!sameScope(po.scope) || lastEnd === null || !Number.isFinite(po.readAtMs) || po.readAtMs < lastEnd)) gaps.add("coverage_unbound");
  if (d !== null && (boundary === null || lastEnd === null || !Number.isFinite(d.fromMs) || !Number.isFinite(d.toMs)
    || d.fromMs > boundary || d.toMs < lastEnd)) gaps.add("coverage_unbound");
  if (!bound(re) || lastEnd === null || !Number.isFinite(re!.readAtMs) || re!.readAtMs < lastEnd) gaps.add("pre_stop_recheck_missing");
  else if (re!.perOrg.some((x) => x > 0)) gaps.add("pre_stop_backlog_late");

  const gapList = SQL_QUIET_MARKED_GAPS.filter((g) => gaps.has(g));
  const n = scopeOk ? expectedScope.length : 0;
  const ib = coverage.inbox;
  const inbox = ib && scopeOk && sameScope(ib.scope) && dense(ib.perOrg, n, isCount) ? ib.perOrg : null;
  const orgResults: SqlQuietMarkedOrgResult[] = Array.from({ length: n }, (_, j) => ({ ...evaluate(j), expected_inbox_activity: inbox ? inbox[j]! : null }));
  function evaluate(j: number): Omit<SqlQuietMarkedOrgResult, "expected_inbox_activity"> {
    // Movement first, for every org whenever it is possible (so movement_evaluated is the evaluation, not eligibility).
    let movement: SqlQuietMarkedOrgResult["movement"] = null, moved = false;
    if (movementOk) {
      const { verdict, inbox_r1: _a, inbox_r2: _b, inbox_r3: _c, ...m } =
        admissionQuietOrgVerdict(noInbox(matched[0]!.s.rows[j]!), noInbox(matched[1]!.s.rows[j]!), noInbox(matched[2]!.s.rows[j]!));
      movement = m; moved = verdict === "fail";
    }
    // Single-read: every matched sample on its own (a repeated read makes every between-read rule vacuous).
    for (const m of matched) {
      const r = singleRead(m.s.rows[j]!), v = admissionQuietOrgVerdict(r, r, r);
      if (v.verdict === "fail") return { result: "activity", reason: v.reason, fired_by: "single_read", sample: m.index, movement };
    }
    if (moved) return { result: "activity", reason: movement!.reason, fired_by: "movement", sample: null, movement };
    return { result: movementOk && !gapList.length ? "sampled_quiet" : "inconclusive", reason: "none", fired_by: "none", sample: null, movement };
  }
  const result: Result = orgResults.some((r) => r.result === "activity") ? "activity"
    : gapList.length || orgResults.length === 0 ? "inconclusive" : "sampled_quiet";
  return {
    mode: "dry_run", gate: SQL_QUIET_MARKED_GATE, result,
    evidence: movementOk && orgResults.length ? "sampled_three_reads" : matched.length ? "single_read_only" : "none",
    continuity: "not_proven", scope: "sql_ledger_only", direct_lane: inbox ? "reported_not_evaluated" : "not_observed",
    coverage: { samples_given: samples.length, samples_matched: matched.length, movement_evaluated: movementOk && orgResults.length > 0 },
    gaps: gapList, orgs: orgResults.length, org_results: Object.fromEntries(orgResults.map((r, i) => [`org_${i + 1}`, r])),
  };
}
