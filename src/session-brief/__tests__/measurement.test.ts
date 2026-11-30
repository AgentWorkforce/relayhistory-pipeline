/**
 * C6 summary measurement, synthetic only (no database, no model, no sink): deduplication,
 * origins, demand vs attempts, the generation milestone, the creation-relative verdicts and
 * their polling bounds, read binding, tenant isolation and the exported label set.
 */
import { describe, expect, test } from "bun:test";
import {
  DEADLINES,
  DENIAL_REASONS,
  EXCLUDED_REASONS,
  INTERVAL_BUCKETS,
  MEASURED_RESULTS,
  UNKNOWN_REASONS,
  VERDICTS,
  WAKEUP_ORIGINS,
  WRITE_OUTCOMES,
  SummaryMeasurement,
  observe,
  type Probe,
  type QualifiedReadBinding,
  type SummaryMeasurementPort,
} from "../measurement.ts";

const A = { orgId: "org-secret-a", workspaceId: "ws-secret-a", harness: "claude", sessionId: "sess-secret-1" };
const B = { ...A, orgId: "org-secret-b", workspaceId: "ws-secret-b" };
const R1 = { "machine-secret-1": 1 };
const R2 = { "machine-secret-1": 2 };
const INC = "incarnation-secret-1";
const T0 = 1_800_000_000_000;
const s = (seconds: number) => T0 + seconds * 1000;

const inc = (incarnation = INC) => ({ qualified: "incarnation" as const, incarnation });
const creation = (m: SummaryMeasurement, key = A, at = T0, incarnation = INC) =>
  m.creation(key, { qualified: "native_creation", incarnation, createdAtMs: at });
const probe = (outcome: Probe["outcome"], startSec: number, endSec: number, authorized = true): Probe =>
  ({ authorized, outcome, startedAtMs: s(startSec), completedAtMs: s(endSec) });
const bind = (returned = R1, requested = returned, incarnation = INC): QualifiedReadBinding =>
  ({ qualified: "read_binding", incarnation, returnedRevision: returned, requestedRevision: requested });

/** The verdict and unknown reason of the only (or given) deadline over all subjects. */
const verdicts = (m: SummaryMeasurement, deadline: (typeof DEADLINES)[number]) => {
  const snap = m.snapshot();
  const nonzero = <T extends Record<string, number>>(o: T) => Object.fromEntries(Object.entries(o).filter(([, v]) => v > 0));
  return { verdict: nonzero(snap.deadlines[deadline]), reason: nonzero(snap.unknown_reasons[deadline]) };
};

describe("worker counts: duplicates never inflate demand, denials or attempts", () => {
  test("duplicate wakeups (same generation) count once; new generations for the same revision are one demand", () => {
    const m = new SummaryMeasurement();
    m.wakeup(A, "7");
    m.wakeup(A, "7");
    m.wakeup(A, "8");
    for (let i = 0; i < 3; i++) m.demand(A, R1);
    // Two claims of the same demand refused by the cap: one distinct denial.
    m.denial(A, R1, "capped");
    m.denial(A, { ...R1 }, "capped");
    const snap = m.snapshot();
    expect(snap.wakeups).toEqual({ live: 0, backfill: 0, unknown: 2 });
    expect(snap.eligible_demand).toBe(1);
    expect(snap.denials).toEqual({ capped: 1, budget: 0, global: 0 });
    expect(snap.model_attempts).toBe(0);
    expect(snap.duplicates_suppressed).toMatchObject({ wakeup: 1, demand: 2, denial: 1 });
  });

  test("a re-claim of the same generation is one wakeup until an acknowledged delete ends the row", () => {
    const m = new SummaryMeasurement();
    m.wakeup(A, "1");
    m.result(A, "lease-1", "throttled"); // rescheduled: the same wakeup row and generation
    m.wakeup(A, "1");
    m.result(A, "lease-2", "generated"); // a finishing RESULT alone proves nothing
    m.wakeup(A, "1");
    expect(m.snapshot().wakeups.unknown).toBe(1);
    m.wakeupEnded(A, "lease-2", false); // released (rearmed meanwhile): the row lives on
    m.wakeup(A, "1");
    expect(m.snapshot().wakeups.unknown).toBe(1);
    m.wakeupEnded(A, "lease-2", true); // finishWakeup's acknowledged delete
    m.wakeupEnded(A, "lease-2", true); // reported twice: still one lifetime
    m.wakeup(A, "1"); // a new arm restarts at generation 1: a new wakeup
    m.wakeup(A, "1");
    m.wakeup(B, "1");
    expect(m.snapshot().wakeups.unknown).toBe(3);
    expect(m.snapshot().duplicates_suppressed.wakeup).toBe(4);
  });

  test("model attempts are counted per claim, separately from distinct admitted demand", () => {
    const m = new SummaryMeasurement();
    m.demand(A, R1);
    m.attempt(A, R1, "lease-1");
    m.attempt(A, R1, "lease-1"); // the same claim reported twice
    m.attempt(A, R1, "lease-2"); // a second real admit() of the same demand (a retry)
    m.demand(A, R2);
    m.denial(A, R2, "budget");
    const snap = m.snapshot();
    expect(snap.model_attempts).toBe(2);
    expect(snap.demand_admitted).toBe(1);
    expect(snap.eligible_demand).toBe(2);
    expect(snap.denials.budget).toBe(1);
    expect(snap.duplicates_suppressed.attempt).toBe(1);
  });

  test("concurrent cap refusals of one demand are one denial; other demands stay distinct", async () => {
    const m = new SummaryMeasurement();
    const worker = async (n: number) => {
      await Promise.resolve();
      m.wakeup(A, String(n));
      m.demand(A, R1);
      await new Promise((r) => setTimeout(r, n % 3));
      m.denial(A, R1, "capped");
      m.denial(B, R1, n % 2 ? "global" : "capped");
      m.result(A, `lease-${n}`, "rate_limited");
    };
    await Promise.all(Array.from({ length: 12 }, (_, n) => worker(n)));
    const snap = m.snapshot();
    expect(snap.denials).toEqual({ capped: 2, budget: 0, global: 1 });
    expect(snap.eligible_demand).toBe(1);
    expect(snap.wakeups.unknown).toBe(12);
    expect(snap.results.rate_limited).toBe(12);
    expect(snap.model_attempts).toBe(0);
  });

  test("mixed and unknown origins: only a qualified origin is live or backfill", () => {
    const m = new SummaryMeasurement();
    m.wakeup(A, "1", { qualified: "wakeup_origin", incarnation: INC, origin: "live" });
    m.wakeup(B, "1", { qualified: "wakeup_origin", incarnation: "inc-b", origin: "backfill" });
    m.wakeup(A, "2");
    // Plausible-looking but unqualified: never trusted, never inferred.
    m.wakeup(A, "3", { origin: "live", evidence_at: T0, created_at: T0 } as never);
    m.wakeup(A, "4", { qualified: "wakeup_origin", origin: "live" } as never); // no incarnation
    const snap = m.snapshot();
    expect(snap.wakeups).toEqual({ live: 1, backfill: 1, unknown: 3 });
    expect(snap.excluded.unqualified_evidence).toBe(2);
  });

  test("the generation milestone is a committed ready/reused write only, once per demand", () => {
    const m = new SummaryMeasurement();
    m.demand(A, R1);
    m.write(A, R1, "ready", "rolled_back");
    m.write(A, R1, "ready", "refused");
    m.write(A, R1, "ready", "unknown"); // COMMIT sent, acknowledgement lost: maybe applied, never a milestone
    expect(m.snapshot().generation_milestones).toEqual({ generated: 0, reused: 0 });
    m.write(A, R1, "ready", "committed");
    m.write(A, R1, "ready", "committed");
    m.write(A, R1, "rate_limited", "committed");
    // Reused summary: a milestone without a model attempt or a denial.
    m.demand(A, R2);
    m.write(A, R2, "reused", "committed");
    const snap = m.snapshot();
    expect(snap.generation_milestones).toEqual({ generated: 1, reused: 1 });
    expect(snap.writes).toEqual({ committed: 4, refused: 1, rolled_back: 1, unknown: 1 });
    expect(snap.model_attempts).toBe(0);
    expect(snap.denials).toEqual({ capped: 0, budget: 0, global: 0 });
    expect(snap.duplicates_suppressed.generation).toBe(1);
  });
});

describe("creation-relative SLOs: T0 only from qualified native creation evidence", () => {
  test("wakeup evidence_at, manifest created_at and session.started_at are not creation evidence", () => {
    const m = new SummaryMeasurement();
    const plausible = { evidence_at: T0, created_at: new Date(T0).toISOString(), started_at: new Date(T0).toISOString() };
    m.wakeup(A, "1", plausible as never);
    m.creation(A, plausible as never);
    m.creation(A, { ...plausible, qualified: "native_creation", createdAtMs: T0 } as never); // no incarnation
    m.demand(A, R1);
    const snap = m.snapshot();
    expect(snap.wakeups).toEqual({ live: 0, backfill: 0, unknown: 1 });
    for (const d of DEADLINES) {
      expect(snap.deadlines[d]).toEqual({ pass: 0, miss: 0, unknown: 1 });
      expect(snap.unknown_reasons[d].incarnation_unproven).toBe(1);
    }
    expect(snap.excluded.unqualified_evidence).toBe(3);
  });

  test("a proven incarnation without creation evidence is unknown, even with fast milestones", () => {
    const m = new SummaryMeasurement();
    m.upload(A, s(1), inc());
    m.readable(A, probe("positive", 1, 2), inc());
    m.summaryRead(A, probe("positive", 2, 3), bind());
    for (const d of DEADLINES) expect(verdicts(m, d)).toEqual({ verdict: { unknown: 1 }, reason: { no_creation_evidence: 1 } });
  });

  test("upload is an exactly timed milestone: strict < 30 s, exactly 30 s is a miss", () => {
    const at = (sec: number) => {
      const m = new SummaryMeasurement();
      creation(m);
      m.upload(A, s(sec), inc());
      return verdicts(m, "upload").verdict;
    };
    expect(at(29.999)).toEqual({ pass: 1 });
    expect(at(30)).toEqual({ miss: 1 });
    expect(at(31)).toEqual({ miss: 1 });
  });

  test("delayed upload with fast downstream processing still misses: the clock starts at creation", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.upload(A, s(45), inc());
    m.readable(A, probe("negative", 44, 44.1), inc());
    m.readable(A, probe("positive", 45.5, 45.6), inc());
    m.summaryRead(A, probe("negative", 61, 61.2), bind());
    m.summaryRead(A, probe("positive", 62, 62.3), bind()); // 17 s after upload: fast
    expect(verdicts(m, "upload").verdict).toEqual({ miss: 1 });
    expect(verdicts(m, "summary_revision").verdict).toEqual({ miss: 1 });
    // Session level (pass or unknown only): late negatives never prove the session missed, because
    // readability could have existed, unobserved, and been withdrawn before them.
    expect(verdicts(m, "first_readable")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
    expect(verdicts(m, "first_summary")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
    // A former attestation field is inert: it cannot produce a session-level miss.
    m.summaryRead(A, probe("negative", 61.5, 61.6), { ...bind(), soleRevisionSinceCreation: true } as never);
    expect(verdicts(m, "first_summary")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
  });

  const table: Array<[string, (typeof DEADLINES)[number], Array<[Probe["outcome"], number, number]>, string, string?]> = [
    // [case, deadline, probes (outcome, start s, completion s), verdict, unknown reason]
    ["readable pass: positive completes before 30 s", "first_readable", [["negative", 10, 11], ["positive", 20, 29.9]], "pass"],
    ["readable straddle: negative 25 s, positive completes 35 s", "first_readable", [["negative", 25, 26], ["positive", 34, 35]], "unknown", "ambiguous"],
    // first_readable is session level: a late negative is never a proven miss (withdrawal hole).
    ["readable late negative at 31 s: unknown, not miss", "first_readable", [["negative", 31, 32], ["positive", 34, 35]], "unknown", "ambiguous"],
    ["readable equality: positive completes exactly 30 s, lower below", "first_readable", [["negative", 20, 21], ["positive", 29, 30]], "unknown", "ambiguous"],
    ["readable equality: negative starts exactly 30 s: unknown, not miss", "first_readable", [["negative", 30, 30.5], ["positive", 34, 35]], "unknown", "ambiguous"],
    ["readable: no negative at all, positive at 40 s", "first_readable", [["positive", 39, 40]], "unknown", "ambiguous"],
    ["readable: negatives only, all before 30 s", "first_readable", [["negative", 5, 6], ["negative", 29, 29.5]], "unknown", "ambiguous"],
    ["summary pass: positive completes 59.9 s", "summary_revision", [["negative", 40, 41], ["positive", 55, 59.9]], "pass"],
    ["summary straddle: negative 50 s, positive completes 70 s", "summary_revision", [["negative", 50, 51], ["positive", 69, 70]], "unknown", "ambiguous"],
    ["summary miss: negative starts 61 s", "summary_revision", [["negative", 61, 62], ["positive", 69, 70]], "miss"],
    ["summary equality: positive completes exactly 60 s, lower below", "summary_revision", [["negative", 50, 51], ["positive", 59, 60]], "unknown", "ambiguous"],
    ["summary equality: negative starts exactly 60 s", "summary_revision", [["negative", 60, 61], ["positive", 69, 70]], "miss"],
    ["summary: a negative starting after the first positive completed is not a lower bound", "summary_revision", [["negative", 40, 41], ["positive", 50, 65], ["negative", 66, 67]], "unknown", "ambiguous"],
    ["summary: negatives only, one past 60 s", "summary_revision", [["negative", 30, 31], ["negative", 61, 62]], "miss"],
  ];
  for (const [name, deadline, probes, verdict, reason] of table) {
    test(`polling bounds: ${name}`, () => {
      const m = new SummaryMeasurement();
      creation(m);
      for (const [outcome, a, b] of probes)
        deadline === "summary_revision" ? m.summaryRead(A, probe(outcome, a, b), bind()) : m.readable(A, probe(outcome, a, b), inc());
      expect(verdicts(m, deadline)).toEqual({ verdict: { [verdict]: 1 }, reason: reason ? { [reason]: 1 } : {} });
    });
  }

  test("auth errors, stale-revision responses and missing samples never set the lower bound", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.summaryRead(A, probe("negative", 50, 51), bind());
    m.summaryRead(A, probe("auth_error", 61, 61.1), bind());
    m.summaryRead(A, probe("negative", 62, 62.1, false), bind()); // not an authorized decision
    m.summaryRead(A, probe("no_response", 63, 68), bind());
    m.summaryRead(A, probe("positive", 64, 64.5), bind(R1, R2)); // stale: returned R1, requested R2
    m.summaryRead(A, probe("positive", 69, 70), bind());
    expect(verdicts(m, "summary_revision")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
    expect(m.snapshot().excluded).toMatchObject({ unauthorized: 2, no_response: 1, stale_revision: 1 });
    // A genuine authorized negative past 60 s does set it.
    m.summaryRead(A, probe("negative", 61, 61.5), bind());
    expect(verdicts(m, "summary_revision").verdict).toEqual({ miss: 1 });
  });

  test("missing and delayed samples stay explicit: unsampled, then ambiguous", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.readable(A, probe("no_response", 1, 40), inc());
    m.summaryRead(A, probe("no_response", 1, 70), bind());
    expect(verdicts(m, "upload")).toEqual({ verdict: { unknown: 1 }, reason: { unsampled: 1 } });
    expect(verdicts(m, "first_readable")).toEqual({ verdict: { unknown: 1 }, reason: { unsampled: 1 } });
    expect(verdicts(m, "summary_revision")).toEqual({ verdict: { unknown: 1 }, reason: { unsampled: 1 } });
    // A delayed first sample: a positive completing late with nothing before it is not a miss.
    m.summaryRead(A, probe("positive", 90, 91), bind());
    expect(verdicts(m, "summary_revision")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
  });

  test("conflicting creation evidence or a positive before T0 is unknown, never a pick", () => {
    const conflict = new SummaryMeasurement();
    creation(conflict, A, T0);
    creation(conflict, A, T0 + 5_000);
    conflict.upload(A, s(1), inc());
    expect(verdicts(conflict, "upload")).toEqual({ verdict: { unknown: 1 }, reason: { creation_conflict: 1 } });
    const skew = new SummaryMeasurement();
    creation(skew);
    skew.upload(A, s(-1), inc());
    skew.readable(A, probe("positive", -3, -2), inc());
    expect(verdicts(skew, "upload")).toEqual({ verdict: { unknown: 1 }, reason: { clock_inconsistent: 1 } });
    expect(verdicts(skew, "first_readable")).toEqual({ verdict: { unknown: 1 }, reason: { clock_inconsistent: 1 } });
  });
});

describe("read evidence: only a binding from the same authorized read decision counts", () => {
  test("an unbound authorized read records no interval and leaves the summary verdict unknown", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.summaryRead(A, probe("negative", 10, 11));
    m.summaryRead(A, probe("positive", 20, 21));
    const snap = m.snapshot();
    expect(snap.excluded.unbound).toBe(2);
    expect(snap.intervals.summary_revision).toEqual(Object.fromEntries(INTERVAL_BUCKETS.map((b) => [b, 0])));
    // The proven incarnation: read_unbound; the unbound reads' own subject: incarnation unproven.
    expect(snap.unknown_reasons.summary_revision).toMatchObject({ read_unbound: 1, incarnation_unproven: 1 });
    expect(snap.deadlines.summary_revision.pass).toBe(0);
  });

  test("race: an older summary returned, then a later lookup sees the requested revision: no match, no interval", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.summaryRead(A, probe("negative", 5, 6), bind(R2));
    // The authorized read returns the R1 summary while R2 is requested: stale.
    m.summaryRead(A, probe("positive", 10, 11), bind(R1, R2));
    // A later, separate lookup sees R2 but carries no read decision: there is no way to join it.
    m.demand(A, R2, inc());
    m.write(A, R2, "ready", "committed", inc());
    const snap = m.snapshot();
    expect(snap.excluded.stale_revision).toBe(1);
    expect(snap.deadlines.summary_revision).toEqual({ pass: 0, miss: 0, unknown: 1 });
    expect(snap.unknown_reasons.summary_revision.ambiguous).toBe(1);
    expect(snap.intervals.summary_revision).toEqual(Object.fromEntries(INTERVAL_BUCKETS.map((b) => [b, 0])));
    // Without any matching read at all the stale read alone is revision_mismatch.
    const only = new SummaryMeasurement();
    creation(only);
    only.summaryRead(A, probe("positive", 10, 11), bind(R1, R2));
    expect(verdicts(only, "summary_revision")).toEqual({ verdict: { unknown: 1 }, reason: { revision_mismatch: 1 } });
  });

  test("a negative of another revision is never joined to a positive (no stale-revision join)", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.summaryRead(A, probe("negative", 61, 62), bind(R1)); // R1 had no summary at 61 s
    m.summaryRead(A, probe("positive", 69, 70), bind(R2)); // R2 matched at 70 s
    // Per revision: R1 is a proven miss, R2 has no lower bound of its own. Never joined.
    expect(verdicts(m, "summary_revision")).toEqual({ verdict: { miss: 1, unknown: 1 }, reason: { ambiguous: 1 } });
    expect(verdicts(m, "first_summary")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
    expect(Object.values(m.snapshot().intervals.summary_revision).reduce((a, b) => a + b, 0)).toBe(0);
  });

  test("first summary: revisions A then B, a late negative for B, A never observed: B misses, the session is unknown", () => {
    const m = new SummaryMeasurement();
    creation(m);
    // A (R1) may have been readable between polls before 60 s; it was never observed.
    m.summaryRead(A, probe("negative", 61, 62), bind(R2));
    m.summaryRead(A, probe("negative", 80, 81), bind(R2));
    expect(verdicts(m, "summary_revision").verdict).toEqual({ miss: 1 });
    expect(verdicts(m, "first_summary")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
  });

  test("first summary withdrawal: early readability no poll saw, then short_summary cleared, then a late negative: unknown, never miss", () => {
    const m = new SummaryMeasurement();
    creation(m);
    // The brief for R1 commits at 20 s (a generation milestone, never read evidence) and is
    // readable until a quarantine clears short_summary at 40 s; no poll ran in between.
    m.demand(A, R1, inc());
    m.write(A, R1, "ready", "committed", inc());
    m.write(A, R1, "quarantined", "committed", inc());
    // Same revision, a late authorized negative, even one carrying the old attestation field.
    m.summaryRead(A, probe("negative", 61, 62), { ...bind(R1), soleRevisionSinceCreation: true } as never);
    m.summaryRead(A, probe("negative", 90, 91), bind(R1));
    expect(verdicts(m, "first_summary")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
    // The revision-specific metric is unchanged by this fix.
    expect(verdicts(m, "summary_revision").verdict).toEqual({ miss: 1 });
    // first_readable likewise: readable early, erased, a late negative: unknown.
    m.readable(A, probe("negative", 31, 32), inc());
    expect(verdicts(m, "first_readable")).toEqual({ verdict: { unknown: 1 }, reason: { ambiguous: 1 } });
  });

  test("session-level verdicts keep a fixed `miss` label that is always 0", () => {
    const m = new SummaryMeasurement();
    for (let i = 0; i < 4; i++) {
      const key = { ...A, sessionId: `s-${i}` };
      creation(m, key);
      m.readable(key, probe("negative", 31 + i, 32 + i), inc());
      m.readable(key, probe("negative", 300, 301), inc());
      m.summaryRead(key, probe("negative", 61 + i, 62 + i), bind(i % 2 ? R1 : R2));
      m.summaryRead(key, probe("negative", 600, 601), bind(R2));
    }
    const snap = m.snapshot();
    expect(snap.deadlines.first_readable).toEqual({ pass: 0, miss: 0, unknown: 4 });
    expect(snap.deadlines.first_summary).toEqual({ pass: 0, miss: 0, unknown: 4 });
    expect(snap.deadlines.summary_revision.miss).toBeGreaterThan(0);
  });

  test("first summary positive control: A matched before 60 s stands; later B observations never undo it", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.summaryRead(A, probe("negative", 20, 21), bind(R1));
    m.summaryRead(A, probe("positive", 50, 55), bind(R1));
    m.summaryRead(A, probe("negative", 61, 62), bind(R2));
    m.summaryRead(A, probe("negative", 90, 91), bind(R2));
    m.summaryRead(A, probe("positive", 95, 99), bind(R2));
    expect(verdicts(m, "first_summary").verdict).toEqual({ pass: 1 });
    // Per revision: A passes, B misses; both are reported, neither changes the other.
    expect(verdicts(m, "summary_revision").verdict).toEqual({ pass: 1, miss: 1 });
  });

  test("a matching pair records one bounded interval: start of the last negative to completion of the first positive", () => {
    const m = new SummaryMeasurement();
    creation(m);
    m.summaryRead(A, probe("negative", 10, 10.5), bind());
    m.summaryRead(A, probe("negative", 20, 20.5), bind());
    m.summaryRead(A, probe("positive", 22, 23), bind());
    m.summaryRead(A, probe("positive", 30, 31), bind());
    const snap = m.snapshot();
    expect(snap.intervals.summary_revision.lt_5s).toBe(1);
    expect(snap.deadlines.summary_revision.pass).toBe(1);
  });

  test("no cross-tenant join: the same incarnation and session id in another tenant never meet", () => {
    const m = new SummaryMeasurement();
    creation(m, A);
    m.summaryRead(B, probe("negative", 1, 2), bind());
    m.summaryRead(B, probe("positive", 3, 4), bind());
    m.readable(B, probe("positive", 3, 4), inc());
    m.upload(B, s(2), inc());
    const snap = m.snapshot();
    // A: creation only -> unsampled; B: reads only -> no creation evidence.
    expect(snap.unknown_reasons.summary_revision).toMatchObject({ unsampled: 1, no_creation_evidence: 1 });
    expect(snap.unknown_reasons.upload).toMatchObject({ unsampled: 1, no_creation_evidence: 1 });
    expect(snap.deadlines.summary_revision.pass + snap.deadlines.upload.pass).toBe(0);
  });

  test("tenant keys cannot collide through separators", () => {
    const m = new SummaryMeasurement();
    m.creation({ orgId: "o:x", workspaceId: "w", harness: "claude", sessionId: "s" }, { qualified: "native_creation", incarnation: INC, createdAtMs: T0 });
    m.upload({ orgId: "o", workspaceId: "x:w", harness: "claude", sessionId: "s" }, s(1), inc());
    expect(m.snapshot().deadlines.upload).toEqual({ pass: 0, miss: 0, unknown: 2 });
  });
});

describe("bounds, failure isolation and the exported label set", () => {
  test("memory is bounded: past maxKeys and maxSubjects observations are counted untracked", () => {
    const m = new SummaryMeasurement({ maxKeys: 2, maxSubjects: 1 });
    m.wakeup(A, "1");
    m.wakeup(A, "2");
    m.wakeup(A, "3");
    m.creation(B, { qualified: "native_creation", incarnation: INC, createdAtMs: T0 });
    const snap = m.snapshot();
    expect(snap.wakeups.unknown).toBe(2);
    expect(snap.untracked).toBe(2);
  });

  test("malformed input is counted invalid and never throws", () => {
    const m = new SummaryMeasurement();
    m.wakeup({ ...A, orgId: "" }, "1");
    m.demand(A, {});
    m.demand(A, { m: -1 });
    m.demand(A, { m: 1.5 });
    m.readable(A, { authorized: true, outcome: "positive", startedAtMs: s(2), completedAtMs: s(1) }, inc());
    m.denial(A, R1, "other" as never);
    expect(m.snapshot().excluded.invalid).toBe(6);
  });

  test("observe() swallows a throwing recorder", () => {
    const port = new Proxy({}, { get: () => () => { throw new Error("boom"); } }) as SummaryMeasurementPort;
    expect(() => observe(port, (p) => p.wakeup(A, "1"))).not.toThrow();
    expect(() => observe(undefined, (p) => p.wakeup(A, "1"))).not.toThrow();
  });

  test("the snapshot is closed labels and clamped counts only: no tenant, session, user, path or revision", () => {
    const m = new SummaryMeasurement();
    const paths = { ...A, sessionId: "/Users/someone/project/secret-path" };
    m.wakeup(paths, "gen-secret", { qualified: "wakeup_origin", incarnation: INC, origin: "live" });
    m.demand(paths, { "machine-secret-1": 987654321 }, inc());
    m.attempt(paths, { "machine-secret-1": 987654321 }, "lease-secret-uuid", inc());
    m.write(paths, { "machine-secret-1": 987654321 }, "ready", "committed", inc());
    m.result(paths, "lease-secret-uuid", "generated");
    creation(m, paths);
    m.upload(paths, s(3), inc());
    m.readable(paths, probe("negative", 1, 2), inc());
    m.readable(paths, probe("positive", 3, 4), inc());
    m.summaryRead(paths, probe("positive", 5, 6), bind({ "machine-secret-1": 987654321 }));
    m.summaryRead(B, probe("positive", 5, 6));
    const snap = m.snapshot();
    const json = JSON.stringify(snap);
    for (const secret of ["secret", "org-", "ws-", "sess", "machine", "lease", "incarnation-", "987654321", "/Users", "gen-"])
      expect(json).not.toContain(secret);
    const counts = (keys: readonly string[]) => keys.map(String).sort();
    const shape = {
      version: [],
      wakeups: counts(WAKEUP_ORIGINS),
      eligible_demand: [],
      demand_admitted: [],
      model_attempts: [],
      denials: counts(DENIAL_REASONS),
      writes: counts(WRITE_OUTCOMES),
      generation_milestones: ["generated", "reused"],
      results: counts(MEASURED_RESULTS),
      duplicates_suppressed: ["attempt", "demand", "denial", "generation", "result", "wakeup"],
      deadlines: counts(DEADLINES),
      unknown_reasons: counts(DEADLINES),
      intervals: ["first_readable", "summary_revision"],
      excluded: counts(EXCLUDED_REASONS),
      untracked: [],
    } as Record<string, string[]>;
    expect(Object.keys(snap).sort()).toEqual(Object.keys(shape).sort());
    for (const [k, v] of Object.entries(snap)) {
      if (typeof v === "number") {
        expect(shape[k]).toEqual([]);
        continue;
      }
      expect(Object.keys(v).sort()).toEqual(shape[k]!);
      for (const [inner, leaf] of Object.entries(v as Record<string, unknown>)) {
        const expected = k === "deadlines" ? counts(VERDICTS) : k === "unknown_reasons" ? counts(UNKNOWN_REASONS) : k === "intervals" ? counts(INTERVAL_BUCKETS) : null;
        if (expected) expect(Object.keys(leaf as object).sort()).toEqual(expected);
        const leaves = expected ? Object.values(leaf as object) : [leaf];
        for (const n of leaves) {
          expect(Number.isSafeInteger(n)).toBe(true);
          expect(n as number).toBeGreaterThanOrEqual(0);
          expect(n as number).toBeLessThanOrEqual(1_000_000);
        }
        void inner;
      }
    }
    expect(snap.deadlines.upload.pass).toBe(1);
    expect(snap.wakeups.live).toBe(1);
  });
});

describe("no server code produces qualified evidence (production yields unknown today)", () => {
  test("only tests construct a qualified creation, origin, incarnation or read binding", async () => {
    const { Glob } = await import("bun");
    const { readFileSync } = await import("node:fs");
    const { join } = await import("node:path");
    const root = join(import.meta.dir, "../../..");
    const pattern = /qualified\s*:\s*["'](native_creation|wakeup_origin|incarnation|read_binding)["']/;
    const offenders: string[] = [];
    for (const dir of ["src", "packages", "scripts", "e2e"]) {
      for (const file of new Glob(`${dir}/**/*.{ts,mts,mjs,js}`).scanSync({ cwd: root })) {
        if (file.includes("__tests__") || file.includes("/test/") || file.includes("node_modules") || file.endsWith("session-brief/measurement.ts")) continue;
        if (pattern.test(readFileSync(join(root, file), "utf8"))) offenders.push(file);
      }
    }
    expect(offenders).toEqual([]);
  });

  test("an overflowed probe list is ambiguous and records no interval; unbound tenants are bounded", () => {
    const m = new SummaryMeasurement({ maxSubjects: 3 });
    creation(m);
    for (let i = 0; i < 300; i++) m.readable(A, probe("negative", i / 100, i / 100 + 0.01), inc());
    m.readable(A, probe("positive", 4, 5), inc());
    for (let i = 0; i < 5; i++) m.summaryRead({ ...A, sessionId: `s-${i}` }, probe("positive", 1, 2));
    const snap = m.snapshot();
    expect(snap.unknown_reasons.first_readable.ambiguous).toBe(1);
    expect(Object.values(snap.intervals.first_readable).reduce((a, b) => a + b, 0)).toBe(0);
    expect(snap.untracked).toBeGreaterThan(0);
  });
});
