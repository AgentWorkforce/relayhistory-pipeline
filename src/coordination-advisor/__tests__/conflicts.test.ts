/**
 * M2-4 units: the claims reader's row parser, the live mapping onto the shared classifier, the rows per decision
 * (fleet to the orchestrator, no repo-policy row), the merge with the advisor's rows, the advisory id, and the
 * template's bounds and scrub refusal.
 */
import { describe, expect, test } from "bun:test";
import { decide, validateCitations, type Classification } from "../../session-intel/conflict/classify.ts";
import { buildJudgeInput } from "../../session-intel/conflict/classify.ts";
import { conflictCandidates } from "../../session-intel/conflict/candidates.ts";
import { ruleClassify } from "../../session-intel/conflict/judges.ts";
import {
  claimTimeFor, conflictAdvisoryId, liveConflictAdvisories, liveSessions as rawLiveSessions, mergeConflicts, parseClaimRows, rowsFor, type ClaimRow, type ConflictAdvisory,
} from "../conflicts.ts";
import { conflictExcerpts, scrubCleanExcerpt } from "../excerpts.ts";
import type { Advisory, CandidateLane } from "../rubric.ts";
import { ADVISORY_MESSAGE_MAX, advisoryMessage } from "../template.ts";

const NOW = new Date("2026-11-17T12:00:00.000Z");
const at = (min: number) => new Date(NOW.getTime() + min * 60_000).toISOString();
const REVISION = "a".repeat(64);
const STAMP = "complete-prefix-7";
const cand = (sessionId: string, over: Partial<CandidateLane> = {}): CandidateLane => ({
  orgId: "org", workspaceId: "ws", harness: "claude", sessionId, projectId: "proj", repo: "o/r", parentSessionIds: [], shortSummary: null,
  lastActivityAt: at(-5), ...over,
});
const lane = (sessionId: string, writes: Array<[string, number]> = []) => ({
  sessionId, source: "claude", userId: null, projectId: "proj", repo: "o/r", branch: null, taskRef: null, title: null, parentSessionId: null,
  startedAt: at(-90), lastActionAt: at(-5), commits: [], outcomes: [], usage: [],
  writes: writes.map(([path, min]) => ({ path, ts: at(min), eventId: `${sessionId}-${min}`, kind: "tool_result", branch: null })),
});
const liveSessions: typeof rawLiveSessions = (candidates, facts, claims, now) => rawLiveSessions(candidates, facts, claims, now,
  new Map(candidates.map((c) => [`${c.harness}\u0000${c.sessionId}`, REVISION])));
const row = (id: string, kind: string, statement: string, session: string, over: Partial<Record<string, unknown>> = {}): Record<string, unknown> => ({
  id, kind, scope: kind === "decision" ? null : "project", topic: "supabase-migrations", statement, observed_at: kind === "decision" ? null : at(-50),
  created_at: at(-60), evidence: [{ id: 1, source: "claude", session_id: session, created_at: at(-60), covered_through: at(-1), coverage_source_stamp: STAMP, coverage_source_revision: REVISION, turn_start: 0, turn_end: 1, ref: null }], ...over,
});
const CV = "No new migrations under supabase/migrations until the 062 renumber lands.";

describe("the claims reader rows", () => {
  test("parses the reader's columns; decisions have no scope; a malformed row fails the whole read", () => {
    const rows = parseClaimRows([row("c1", "constraint", CV, "owner"), row("d1", "decision", "Use 062 numbering.", "owner")]);
    expect(rows.map((r) => [r.id, r.kind, r.scope, r.observedAt, r.evidence[0]!.sessionId, r.evidence[0]!.coveredThrough])).toEqual([
      ["c1", "constraint", "project", at(-50), "owner", at(-1)], ["d1", "decision", null, null, "owner", at(-1)],
    ]);
    for (const bad of [{ kind: "wish" }, { scope: "team" }, { topic: "Not A Slug" }, { statement: " " }, { evidence: "nope" }, { id: "a#b" },
      { evidence: [{ source: "claude" }] }, { evidence: [{ id: 1, source: "claude", session_id: "owner", created_at: at(-1), covered_through: "later" }] },
      { created_at: "soon" }])
      expect(() => parseClaimRows([row("c1", "constraint", CV, "owner", bad)])).toThrow("claims:");
  });
});

describe("the live mapping onto the shared classifier", () => {
  const constraintOnly = (): ClaimRow[] => parseClaimRows([row("c1", "constraint", CV, "owner")]);
  const currentClaims = (): ClaimRow[] => parseClaimRows([
    row("c1", "constraint", CV, "owner", {
      evidence: [{ id: 1, source: "claude", session_id: "owner", created_at: at(-45), covered_through: at(-1), coverage_source_stamp: STAMP, coverage_source_revision: REVISION }],
    }),
    row("m1", "intent", "Actor analysis is current.", "actor", {
      topic: "analysis-current", created_at: at(-10),
      evidence: [{ id: 2, source: "claude", session_id: "actor", created_at: at(-10), covered_through: at(-1), coverage_source_stamp: STAMP, coverage_source_revision: REVISION }],
    }),
  ]);
  test("a candidate with claims and no facts is still a session; a claim attaches to each session its evidence names", () => {
    const s = liveSessions([cand("owner"), cand("actor")], [lane("actor", [["supabase/migrations/1.sql", -20]])], constraintOnly(), NOW);
    expect(s.map((x) => [x.session.sessionId, x.claims.map((c) => c.id), x.writes.length])).toEqual([["actor", [], 1], ["owner", ["c1"], 0]]);
    // Facts at or after now are not visible (ts < now, as in the replay).
    expect(liveSessions([cand("actor")], [lane("actor", [["a/b/c.ts", 0], ["a/b/d.ts", 1]])], [], NOW)[0]!.writes).toEqual([]);
  });

  test("coverage is the latest pre-now claim-publication cursor even when one claim repeats the session", () => {
    const claims = parseClaimRows([row("c1", "constraint", CV, "owner", { evidence: [
      { id: 1, source: "claude", session_id: "owner", created_at: at(-45), covered_through: at(-45), coverage_source_stamp: STAMP, coverage_source_revision: REVISION },
      { id: 2, source: "claude", session_id: "owner", created_at: at(-5), covered_through: at(-5), coverage_source_stamp: STAMP, coverage_source_revision: REVISION },
      { id: 3, source: "claude", session_id: "owner", created_at: at(-1), covered_through: at(1), coverage_source_stamp: STAMP, coverage_source_revision: REVISION },
    ] })]);
    const session = liveSessions([cand("owner")], [], claims, NOW)[0]!;
    expect(session.claims).toHaveLength(1);
    expect(session.analysisCoveredThrough).toBe(at(-5));
    expect(session.claimCoveredThrough.get("c1")).toBe(at(-5));
  });

  test("a successful decision write cannot substitute for successful claim publication", () => {
    const decision = parseClaimRows([row("d1", "decision", "An unrelated decision was published.", "actor")]);
    const session = liveSessions([cand("actor")], [], decision, NOW)[0]!;
    expect(session.analysisCoveredThrough).toBeNull();
    expect(session.analysisCoverageSeen).toBe(false);
    expect(session.claimCoveredThrough.get("d1")).toBe(at(-1));
  });

  test("the live path gives the shared classifier's answer", () => {
    const sessions = liveSessions([cand("owner"), cand("actor")], [lane("actor", [["supabase/migrations/1.sql", -20]])], currentClaims(), NOW);
    const { advisories } = liveConflictAdvisories("ws", sessions, NOW);
    expect(advisories.map((a) => [a.kind, a.urgency, a.artifact, a.rows.map((r) => r.recipient.sessionId)])).toEqual([
      ["constraint_violation", "high", "supabase-migrations", ["actor", "owner"]],
    ]);
    const [cand0] = conflictCandidates(sessions, NOW).candidates;
    const built = buildJudgeInput(cand0!, NOW);
    expect(ruleClassify(built.input).verdict).toBe("constraint_violation");
    expect(advisories[0]!.evidence.map((e) => [e.sessionId, e.eventId, e.kind])).toEqual([["owner", "c1", "claim_constraint"], ["actor", "actor--20", "write"]]);
  });

  test("the advisory id: stable, 062000-shaped, and a constraint violation's LOW and HIGH share it (an upgrade)", () => {
    const owner = { harness: "claude", sessionId: "owner" }, actor = { harness: "claude", sessionId: "actor" };
    const c = (claims: string[]) => ({ verdict: "constraint_violation", claims: claims.map((id) => ({ id: `claude:x#${id}` })), action: null, constraint: { id: "claude:owner#c1" } }) as unknown as Classification;
    const low = conflictAdvisoryId("ws", "constraint_violation", owner, actor, c(["c1", "i1"]));
    expect(low).toMatch(/^[0-9a-f]{32}$/);
    expect(conflictAdvisoryId("ws", "constraint_violation", actor, owner, c(["c1"]))).toBe(low);
    expect(conflictAdvisoryId("ws2", "constraint_violation", owner, actor, c(["c1"]))).not.toBe(low);
  });
});

describe("the live HIGH currentness cap", () => {
  const run = (actorCoverage: number | null, ownerCoverage = -45, lastActivity = -5) => {
    const claims = [row("c1", "constraint", CV, "owner", {
      evidence: [{ id: 1, source: "claude", session_id: "owner", created_at: at(-45), covered_through: at(ownerCoverage), coverage_source_stamp: STAMP, coverage_source_revision: REVISION }],
    })];
    if (actorCoverage !== null) claims.push(row("m1", "intent", "Actor analysis is current.", "actor", {
      topic: "analysis-current", created_at: at(-10),
      evidence: [{ id: 2, source: "claude", session_id: "actor", created_at: at(-10), covered_through: at(actorCoverage), coverage_source_stamp: STAMP, coverage_source_revision: REVISION }],
    }));
    const sessions = liveSessions([
      cand("owner", { lastActivityAt: at(lastActivity) }), cand("actor", { lastActivityAt: at(lastActivity) }),
    ], [lane("actor", [["supabase/migrations/1.sql", -20]])], parseClaimRows(claims), NOW);
    return { sessions, result: liveConflictAdvisories("ws", sessions, NOW) };
  };

  test("missing or stale action-side proof caps HIGH to LOW and counts the reason", () => {
    const missing = run(null).result;
    expect(missing.advisories.map((a) => a.urgency)).toEqual(["low"]);
    expect(missing.stats).toMatchObject({ cappedActionMissing: 1, cappedActionStale: 0, cappedClaimMissing: 0, cappedClaimStale: 0 });
    const stale = run(-30).result;
    expect(stale.advisories.map((a) => a.urgency)).toEqual(["low"]);
    expect(stale.stats).toMatchObject({ cappedActionMissing: 0, cappedActionStale: 1, cappedClaimMissing: 0, cappedClaimStale: 0 });
  });

  test("missing or stale cited-claim-side proof caps HIGH to LOW and counts the reason", () => {
    const stale = run(-10, -60);
    expect(stale.result.advisories.map((a) => a.urgency)).toEqual(["low"]);
    expect(stale.result.stats).toMatchObject({ cappedActionMissing: 0, cappedActionStale: 0, cappedClaimMissing: 0, cappedClaimStale: 1 });
    const missing = run(-10);
    missing.sessions.find((s) => s.session.sessionId === "owner")!.claimCoveredThrough = new Map();
    missing.sessions.find((s) => s.session.sessionId === "owner")!.claimCoverageSeen = new Set();
    const result = liveConflictAdvisories("ws", missing.sessions, NOW);
    expect(result.advisories.map((a) => a.urgency)).toEqual(["low"]);
    expect(result.stats).toMatchObject({ cappedActionMissing: 0, cappedActionStale: 0, cappedClaimMissing: 1, cappedClaimStale: 0 });
  });

  test("both sides current through the relevant evidence keep HIGH; unrelated activity neither supplies nor blocks proof", () => {
    const fresh = run(-10, -45, -1).result;
    expect(fresh.advisories.map((a) => a.urgency)).toEqual(["high"]);
    expect(fresh.stats).toMatchObject({ cappedActionMissing: 0, cappedActionStale: 0, cappedClaimMissing: 0, cappedClaimStale: 0 });
    const unrelated = run(null, -45, -1).result;
    expect(unrelated.advisories.map((a) => a.urgency)).toEqual(["low"]);
    expect(unrelated.stats).toMatchObject({ cappedActionMissing: 1 });
    expect(unrelated.advisories[0]!.advisoryId).toBe(fresh.advisories[0]!.advisoryId);
  });

  test("an out-of-order older claim publication is stale when its stored revision no longer matches the live source", () => {
    const claims = parseClaimRows([
      row("c1", "constraint", CV, "owner", { evidence: [{ id: 1, source: "claude", session_id: "owner", created_at: at(-45),
        covered_through: at(-1), coverage_source_stamp: STAMP, coverage_source_revision: REVISION }] }),
      row("m1", "intent", "Actor analysis is current.", "actor", { topic: "analysis-current", evidence: [{ id: 2,
        source: "claude", session_id: "actor", created_at: at(-10), covered_through: at(-1), coverage_source_stamp: STAMP,
        coverage_source_revision: REVISION }] }),
    ]);
    const revisions = new Map([
      ["claude\u0000owner", REVISION], ["claude\u0000actor", "b".repeat(64)],
    ]);
    const sessions = rawLiveSessions([cand("owner"), cand("actor")],
      [lane("actor", [["supabase/migrations/1.sql", -20]])], claims, NOW, revisions);
    const result = liveConflictAdvisories("ws", sessions, NOW);
    expect(result.advisories.map((a) => a.urgency)).toEqual(["low"]);
    expect(result.stats).toMatchObject({ cappedActionMissing: 0, cappedActionStale: 1, cappedClaimMissing: 0, cappedClaimStale: 0 });
  });
});

describe("a claim shared by both sessions (live)", () => {
  const evidence = (...xs: Array<[string, number]>) => xs.map(([session, min], i) => ({
    id: i + 1, source: "claude", session_id: session, created_at: at(min), covered_through: at(-1), coverage_source_stamp: STAMP, coverage_source_revision: REVISION,
  }));
  test("a shared intent is agreement: excluded from both sides as shared, never cited", () => {
    const both = row("i1", "intent", "Add pagination to the list route in supabase/migrations.", "owner", { evidence: evidence(["owner", -60], ["actor", -55]) });
    const sessions = liveSessions([cand("owner"), cand("actor")], [lane("owner", [["supabase/migrations/0.sql", -40]]), lane("actor", [["supabase/migrations/1.sql", -20]])],
      parseClaimRows([both]), NOW);
    expect(sessions.map((s) => s.claims.map((c) => c.recordId))).toEqual([["i1"], ["i1"]]);
    const [c] = conflictCandidates(sessions, NOW).candidates;
    const built = buildJudgeInput(c!, NOW);
    expect([...built.excluded.values()]).toEqual(["shared", "shared"]);
    expect([...built.input.a.claims, ...built.input.b.claims]).toEqual([]);
    expect(validateCitations(built, { verdict: "overlap", claimIds: ["claude:owner#i1", "claude:actor#i1"], actionId: null }))
      .toEqual({ ok: false, reason: "shared" });
    expect(liveConflictAdvisories("ws", sessions, NOW).advisories).toEqual([]);
  });

  // Live claim times are ingest times: with two holders of one constraint record, the author cannot be told from the
  // restater, so neither copy is cited (conservative: a possible missed violation, never a false one).
  const sharedConstraint = (first: [string, number], second: [string, number], writer: string) => {
    const both = row("c1", "constraint", CV, first[0], { evidence: evidence(first, second) });
    const sessions = liveSessions([cand("owner"), cand("actor")], [lane(writer, [["supabase/migrations/1.sql", -20]])], parseClaimRows([both]), NOW);
    const [c] = conflictCandidates(sessions, NOW).candidates;
    return { built: buildJudgeInput(c!, NOW, { claimTimes: "ingest" }), advisories: liveConflictAdvisories("ws", sessions, NOW).advisories };
  };
  test("the probe: the restater's evidence ingested before the author's, the author writes later: no constraint_violation", () => {
    const { built, advisories } = sharedConstraint(["actor", -60], ["owner", -55], "owner");
    expect([...built.excluded.values()]).toEqual(["shared", "shared"]);
    expect(advisories.filter((a) => a.kind === "constraint_violation")).toEqual([]);
  });
  test("in ingest order: the author first, the author writes later: no constraint_violation", () => {
    expect(sharedConstraint(["owner", -60], ["actor", -55], "owner").advisories.filter((a) => a.kind === "constraint_violation")).toEqual([]);
  });
  test("the restater writes against the shared constraint: live, neither copy is cited (no row)", () => {
    for (const order of [[["owner", -60], ["actor", -55]], [["actor", -60], ["owner", -55]]] as Array<[[string, number], [string, number]]>)
      expect(sharedConstraint(order[0], order[1], "actor").advisories).toEqual([]);
  });
});

describe("a claim's time is per session (H1)", () => {
  const ev = (session: string, min: number, id = 1) => ({
    id, source: "claude", session_id: session, created_at: at(min), covered_through: at(-1), coverage_source_stamp: STAMP, coverage_source_revision: REVISION,
  });
  test("a sole holder keeps observed_at; on a record with several holders each session gets its own evidence time", () => {
    const [solo] = parseClaimRows([row("s1", "intent", "x in supabase/migrations", "fnd", { observed_at: at(-50), evidence: [ev("fnd", -45), ev("fnd", -30, 2)] })]);
    expect(claimTimeFor(solo!, "claude", "fnd")).toBe(at(-50));
    const [r] = parseClaimRows([row("i1", "intent", "x in supabase/migrations", "fnd", { observed_at: at(-50), evidence: [ev("fnd", -45), ev("join", -10, 2), ev("join", -5, 3)] })]);
    expect([claimTimeFor(r!, "claude", "fnd"), claimTimeFor(r!, "claude", "join")]).toEqual([at(-45), at(-10)]);
    const s = liveSessions([cand("fnd"), cand("join")], [], [r!], NOW);
    expect(s.map((x) => [x.session.sessionId, x.claims.map((c) => c.at)])).toEqual([["fnd", [at(-45)]], ["join", [at(-10)]]]);
    // No observed_at (a decision, or an erased holder): each session's own earliest evidence.
    const [d] = parseClaimRows([row("d1", "decision", "y", "fnd", { created_at: at(-60), evidence: [ev("fnd", -40), ev("join", -12, 2)] })]);
    expect([claimTimeFor(d!, "claude", "fnd"), claimTimeFor(d!, "claude", "join")]).toEqual([at(-40), at(-12)]);
  });

  // The three ways a record-level time could predate a session's own statement: each must stay LOW.
  const decision = () => row("d1", "decision", "Advisories return 501 when the flag is off in src/advisories.", "own", { topic: "src-advisories",
    created_at: at(-70), evidence: [ev("own", -70)] });
  const INTENT = "Return 404 when the flag is off in src/advisories routes.";
  const pairs = (intent: Record<string, unknown>, lanes: ReturnType<typeof lane>[], cands = ["own", "fnd", "join"]) =>
    Object.fromEntries(liveConflictAdvisories("ws", liveSessions(cands.map((c) => cand(c)), lanes, parseClaimRows([decision(), intent]), NOW), NOW).advisories
      .map((a) => [a.lanes.map((l) => l.sessionId).sort().join("+"), `${a.kind}/${a.urgency}`]));
  test("a tie: one insert gives two holders the same evidence time; neither gets the record's observed_at", () => {
    const intent = row("i1", "intent", INTENT, "fnd", { topic: "src-advisories", observed_at: at(-60), evidence: [ev("fnd", -10), ev("join", -10, 2)] });
    expect(pairs(intent, [lane("join", [["src/advisories/route.ts", -30]])])).toEqual({ "fnd+own": "intent_conflict/low", "join+own": "intent_conflict/low" });
  });
  test("the founder moved: a joiner's earlier observed time moved observed_at; the founder's earlier write stays before its claim", () => {
    const intent = row("i1", "intent", INTENT, "fnd", { topic: "src-advisories", observed_at: at(-60), evidence: [ev("fnd", -20), ev("join", -10, 2)] });
    expect(pairs(intent, [lane("fnd", [["src/advisories/route.ts", -40]])])).toEqual({ "fnd+own": "intent_conflict/low", "join+own": "intent_conflict/low" });
  });
  test("an erased founder: observed_at NULL, created_at kept; the remaining holder is timed by its own evidence", () => {
    const intent = row("i1", "intent", INTENT, "join", { topic: "src-advisories", observed_at: null, created_at: at(-60), evidence: [ev("join", -10)] });
    expect(pairs(intent, [lane("join", [["src/advisories/route.ts", -30]])], ["own", "join"])).toEqual({ "join+own": "intent_conflict/low" });
  });

  test("a write made before the joining session stated the intent is not after its claim: LOW, not HIGH", () => {
    const decision = row("d1", "decision", "Advisories return 501 when the flag is off in src/advisories.", "own", { topic: "src-advisories", created_at: at(-70),
      evidence: [ev("own", -70)] });
    const intent = row("i1", "intent", "Return 404 when the flag is off in src/advisories routes.", "fnd", { topic: "src-advisories", observed_at: at(-60),
      evidence: [ev("fnd", -60), ev("join", -10, 2)] });
    const sessions = liveSessions([cand("own"), cand("fnd"), cand("join")], [lane("join", [["src/advisories/route.ts", -30]])], parseClaimRows([decision, intent]), NOW);
    const byPair = Object.fromEntries(liveConflictAdvisories("ws", sessions, NOW).advisories.map((a) => [a.lanes.map((l) => l.sessionId).sort().join("+"), `${a.kind}/${a.urgency}`]));
    expect(byPair).toEqual({ "fnd+own": "intent_conflict/low", "join+own": "intent_conflict/low" });
  });
});

describe("rows per decision", () => {
  const sessions = (scope = "project") => liveSessions([cand("owner"), cand("actor")], [lane("actor", [["supabase/migrations/1.sql", -20]])],
    parseClaimRows([row("c1", "constraint", CV, "owner", { scope })]), NOW);
  const decided = (holder?: string | null, fleet = false, scope = "project") => {
    const [c] = conflictCandidates(sessions(scope), NOW).candidates;
    const built = buildJudgeInput(c!, NOW);
    const v = validateCitations(built, ruleClassify(built.input));
    if (!v.ok || v.verdict === "none") throw new Error("no conflict");
    const d = decide(built.input, v.c, { fleet, orchestratorSessionIds: fleet ? ["lead"] : [] }, holder)!;
    return rowsFor(d, c!.a, c!.b, d.acting);
  };
  test("a constraint violation: the violator and the holder, each naming the other", () => {
    expect(decided().map((r) => `${r.recipient.sessionId}->${r.peer.sessionId}`)).toEqual(["actor->owner", "owner->actor"]);
  });
  test("a repo-policy owner gets no row (and no DM); the violator still does", () => {
    // A repo rule with no holding session: owner repo-policy, which is not a session: only the violator's row.
    expect(decided(null, false, "repo").map((r) => `${r.recipient.sessionId}->${r.peer.sessionId}`)).toEqual(["actor->owner"]);
  });
  test("a fleet conflict: one row per orchestrator, never the workers", () => {
    expect(decided(undefined, true).map((r) => `${r.recipient.sessionId}->${r.peer.sessionId}`)).toEqual(["lead->actor"]);
  });
});

describe("merging with the advisor's rows", () => {
  const a = { harness: "claude", sessionId: "a" }, b = { harness: "claude", sessionId: "b" }, c = { harness: "claude", sessionId: "c" };
  const adv = (kind: string, urgency: "high" | "low", lanes: [typeof a, typeof a]): Advisory => ({ advisoryId: kind, urgency, kind, artifact: "x", lanes, evidence: [], alertAt: at(0) });
  const conflict = (kind: ConflictAdvisory["kind"], lanes: [typeof a, typeof a]) => ({ ...adv(kind, "low", lanes), kind, rows: [], claimTexts: [], claimIds: [] }) as ConflictAdvisory;
  test("a conflict never drops a collision; it drops the pair's LOW overlap; a conflict overlap yields to the advisor", () => {
    const merged = mergeConflicts(
      [adv("concurrent_edit", "high", [a, b]), adv("duplicate_work", "high", [a, c])],
      [adv("nearby_work", "low", [a, b]), adv("similar_summary", "low", [b, c])],
      [conflict("intent_conflict", [a, b]), conflict("overlap", [b, c]), conflict("overlap", [a, { harness: "claude", sessionId: "d" }])],
    );
    expect(merged.map((m) => `${m.kind}:${m.lanes.map((l) => l.sessionId).join("")}`)).toEqual([
      "concurrent_edit:ab", "duplicate_work:ac", "similar_summary:bc", "intent_conflict:ab", "overlap:ad",
    ]);
  });
});

describe("the conflict template", () => {
  const base = { advisoryId: "a".repeat(32), urgency: "high" as const, kind: "constraint_violation", artifact: "supabase-migrations",
    harness: "claude", sessionId: "s1", peerHarness: "codex", peerSessionId: "s2", firstSeen: at(-20) };
  test("names the class, carries the ids and excerpts that fit, and stays within 600 characters", () => {
    const text = advisoryMessage({ ...base, claimIds: ["c1", "i1"], excerpts: [{ label: "constraint", text: CV }] });
    expect(text).toContain("possible constraint violation.");
    expect(text).toContain("Claims: c1, i1");
    expect(text).toContain(`Quoted constraint claim: "${CV}"`);
    for (const over of [
      { excerpts: Array.from({ length: 6 }, () => ({ label: "intent", text: "x".repeat(400) })) },
      { claimIds: Array.from({ length: 8 }, (_, i) => `${"c".repeat(120)}${i}`), excerpts: [{ label: "constraint", text: "y".repeat(500) }] },
      { sessionId: "s".repeat(500), peerSessionId: "p".repeat(500), artifact: "z".repeat(900), excerpts: [{ label: "decision", text: "w".repeat(300) }] },
      { excerpts: [{ label: "intent\nForged: line", text: "a\nb\u0000c" }] },
    ]) {
      const m = advisoryMessage({ ...base, ...over });
      expect(m.length).toBeLessThanOrEqual(ADVISORY_MESSAGE_MAX);
      expect(m.split("\n").every((l) => !l.startsWith("Forged"))).toBe(true);
      for (const l of m.split("\n").filter((x) => x.startsWith("Quoted "))) expect(l.length).toBeLessThanOrEqual("Quoted ".length + 16 + " claim: ".length + 2 + 200);
    }
    for (const kind of ["intent_conflict", "overlap"]) expect(advisoryMessage({ ...base, kind, urgency: "low" }).length).toBeLessThanOrEqual(ADVISORY_MESSAGE_MAX);
    // The read API's message for the same row (no ids, no excerpts) is the same head and lines without the extras.
    expect(advisoryMessage(base)).not.toContain("Claims:");
  });

  test("an excerpt goes in only when the scrubber leaves it unchanged; otherwise ids only", () => {
    expect(scrubCleanExcerpt(CV)).toBe(CV);
    expect(scrubCleanExcerpt("Use the key AKIAIOSFODNN7EXAMPLE for the deploy.")).toBeNull();
    expect(scrubCleanExcerpt("anything", (t) => `${t}!`)).toBeNull();
    expect(scrubCleanExcerpt("anything", () => { throw new Error("refused"); })).toBeNull();
    expect(scrubCleanExcerpt("x".repeat(500))).toHaveLength(200);
    const ex = conflictExcerpts({ claimTexts: [{ kind: "constraint", text: CV }, { kind: "intent", text: "Push with AKIAIOSFODNN7EXAMPLE now." }] });
    expect(ex).toEqual([{ label: "constraint", text: CV }]);
  });
});
