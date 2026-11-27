import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import {
  CONSUMER_INVOCATION, MAX_CITATIONS, MAX_PAGE_LIMIT, MAX_TEXT_CHARS, RECEIPT_SCHEMA, SUMMARY, SYNTHETIC,
  POST_REVOKE, SyntheticProjectSummaryFeed, commitLink17, applyPage, assertContent, buildPhase1, buildPhase2, buildPhase3, commit17, consume, handoffSession,
  leaks, newConsumer, pr17, runFixture, supportedClaims, visible, type PageEntry, type SummaryContent,
} from "../project-summary-fixture.ts";

const pid = SYNTHETIC.project.projectId;
const member = SYNTHETIC.callers.member;
const seeded = () => { const f = new SyntheticProjectSummaryFeed(); buildPhase1(f); return f; };
const pageOf = (f: SyntheticProjectSummaryFeed, callerId: string, cursor: string | null, limit: number) => {
  const r = f.read({ callerId, projectId: pid, cursor, limit });
  if (!r.ok) throw new Error(r.error);
  return r.page;
};
const allPages = (f: SyntheticProjectSummaryFeed, callerId: string, limit: number) => {
  const out: PageEntry[][] = []; let cursor: string | null = null;
  do { const p = pageOf(f, callerId, cursor, limit); out.push(p.entries); cursor = p.nextCursor; } while (cursor);
  return out;
};
const goodContent = (): SummaryContent => ({
  text: "ok", citations: [handoffSession, commit17, pr17],
  edges: [{ from: handoffSession.ref, to: commit17.ref, relation: "session_to_commit", basis: "observed", assignedBy: null }],
  clocks: { eventAt: "2026-11-20T10:00:00.000Z", observedAt: "2026-11-20T10:01:00.000Z", projectedAt: "2026-11-20T10:02:00.000Z" },
  claims: { commitPushed: true, prOpened: null, prMerged: null, ciPassed: null, contribution: null },
});

describe("receipt", () => {
  it("passes every check, is synthetic-only, and is deterministic", () => {
    const a = runFixture(), b = runFixture();
    expect(a.schema).toBe(RECEIPT_SCHEMA);
    expect(a.checks.filter(c => !c.pass)).toEqual([]);
    expect(a.pass).toBe(true);
    expect([a.synthetic, a.productionReads, a.credentialsUsed, a.network, a.deployOrActivation]).toEqual([true, false, false, false, false]);
    expect(a.project).toEqual({ projectId: pid, repo: "Synthetic/T28", verified: true });
    expect(a.citations).toEqual(["Synthetic/T28#17", `Synthetic/T28@${SYNTHETIC.commitSha}`, "codex/handoff-session"]);
    expect(JSON.stringify(a)).toBe(JSON.stringify(b));
    expect(a.checks.map(c => c.id).sort()).toEqual([
      "a_cache_evicted", "a_fresh_snapshot_no_content", "a_old_cursor_known_id_retraction", "attribution_separate_provenance",
      "b_never_saw_row", "bounded_paging", "cached_upsert", "caller_scoped_positions",
      "citation_lookup_refused", "clocks", "commit_link_matches_producer", "commit_visible_link_unavailable",
      "contribution_unknown", "cross_caller_denied", "edge_without_record_no_link", "handoff_replacement_resolves",
      "late_update_applied", "limit_bound_refused", "member_sees_change", "no_inaccessible_content_on_replay",
      "no_leak_to_a_or_b", "revoke_after_cached_upsert", "revoke_evicts_highest_generation", "revoked_caller_denied",
      "stable_replay_positions", "stale_generation_ignored", "typed_edges", "unauthorized_present_equals_absent",
      "unknown_mapping_excluded", "unknown_mapping_listed_ids_only", "unsupported_claims_null",
    ]);
    expect(a.consumer.finalVisible.map(v => v.summaryId)).not.toContain(SUMMARY.handoff);
  });
  it("the consumer invocation prints the same receipt and exits 0", () => {
    const root = fileURLToPath(new URL("../../../", import.meta.url));
    const out = execFileSync(process.execPath, ["run", "src/canonical-project-events/project-summary-fixture-cli.ts"], { cwd: root, env: { PATH: process.env.PATH ?? "" } }).toString();
    expect(CONSUMER_INVOCATION).toBe("bun run src/canonical-project-events/project-summary-fixture-cli.ts");
    expect(JSON.parse(out)).toEqual(JSON.parse(JSON.stringify(runFixture())));
  });
});

describe("paging and replay", () => {
  it("pages are bounded, ascending, gap-free and identical on replay", () => {
    const f = seeded();
    const a = allPages(f, member, 3), b = allPages(f, member, 3);
    expect(a).toEqual(b);
    expect(a.every(p => p.length <= 3)).toBe(true);
    // Caller-scoped positions: dense 1..n, ascending, no gaps.
    expect(a.flat().map(e => e.position)).toEqual(a.flat().map((_, i) => i + 1));
    // Same entries regardless of page size.
    expect(allPages(f, member, 1).flat()).toEqual(allPages(f, member, MAX_PAGE_LIMIT).flat());
  });
  it("late updates append after the high-water mark and never shift an earlier page", () => {
    const f = seeded();
    const first = pageOf(f, member, null, 3);
    const tail = pageOf(f, member, null, MAX_PAGE_LIMIT).resumeCursor;
    const marks = buildPhase2(f);
    expect(pageOf(f, member, null, 3).entries.map(e => [e.position, e.summaryId])).toEqual(first.entries.map(e => [e.position, e.summaryId]));
    const later = pageOf(f, member, tail, MAX_PAGE_LIMIT);
    // A's row-level retraction is not member's: member sees the late, stale and post-revoke upserts only.
    expect(later.entries.map(e => [e.op, e.summaryId, e.generation])).toEqual([
      ["upsert", SUMMARY.pr, "3"], ["upsert", SUMMARY.pr, "2"], ["upsert", SUMMARY.handoff, "2"]]);
    expect(marks.revokeASeqs).toHaveLength(1);
    const tail2 = later.resumeCursor;
    const { revokeSourceSeqs } = buildPhase3(f);
    expect(revokeSourceSeqs).toHaveLength(1);
    expect(pageOf(f, member, tail2, MAX_PAGE_LIMIT).entries.map(e => [e.op, e.summaryId, e.generation])).toEqual([["retract", SUMMARY.handoff, "2"]]);
  });
  it("refuses limits outside [1, MAX] and tampered or cross-project cursors", () => {
    const f = seeded();
    for (const limit of [0, -1, MAX_PAGE_LIMIT + 1, 1.5]) expect(f.read({ callerId: member, projectId: pid, limit })).toEqual({ ok: false, error: "invalid_request" });
    const c = pageOf(f, member, null, 2).nextCursor!;
    const forged = Buffer.from(JSON.stringify({ ...JSON.parse(Buffer.from(c, "base64url").toString()), after: 0 })).toString("base64url");
    expect(f.read({ callerId: member, projectId: pid, cursor: forged })).toEqual({ ok: false, error: "invalid_cursor" });
    expect(f.read({ callerId: member, projectId: pid, cursor: "not-a-cursor" })).toEqual({ ok: false, error: "invalid_cursor" });
    // A cursor issued to another authorised caller does not transfer.
    const other = pageOf(f, SYNTHETIC.callers.revokedLater, null, 2).nextCursor!;
    expect(f.read({ callerId: member, projectId: pid, cursor: other })).toEqual({ ok: false, error: "invalid_cursor" });
  });
});

describe("consumer", () => {
  it("applies the late generation, ignores the stale one, and drops the revoked cache", () => {
    const f = seeded();
    const s = newConsumer(member, pid);
    expect(consume(f, s, 2).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.handoff)?.content?.citations.map(c => c.ref)).toContain("codex/handoff-session");
    buildPhase2(f);
    expect(consume(f, s, 2).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.pr)?.generation).toBe(3n);
    expect(s.summaries.get(SUMMARY.pr)?.content?.text).toContain("late-arriving");
    expect(s.ignoredStale).toBe(1);
    expect(s.summaries.get(SUMMARY.handoff)?.content?.text).toBe(POST_REVOKE.text);
    buildPhase3(f);
    expect(consume(f, s, 2).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.handoff)).toEqual({ generation: 2n, content: null });
    expect(JSON.stringify(visible(s))).not.toContain("codex/handoff-session");
  });
  it("a fresh replay after revocation sees a tombstone and the retraction, never the revoked content", () => {
    const f = seeded(); buildPhase2(f); buildPhase3(f);
    const entries = allPages(f, member, MAX_PAGE_LIMIT).flat().filter(e => e.summaryId === SUMMARY.handoff);
    expect(entries.map(e => [e.op, e.generation])).toEqual([["tombstone", "1"], ["tombstone", "2"], ["retract", "2"]]);
    for (const e of entries) expect(Object.keys(e).sort()).toEqual(e.op === "retract"
      ? ["generation", "op", "position", "projectId", "reason", "summaryId"] : ["generation", "op", "position", "projectId", "summaryId"]);
    expect(JSON.stringify(allPages(f, member, 1))).not.toContain("codex/handoff-session");
  });
  it("is order-independent on generation: a stale page applied after a newer one changes nothing", () => {
    const s = newConsumer(member, pid);
    const up = (generation: string, text: string): PageEntry => ({ position: 1, op: "upsert", summaryId: SUMMARY.pr, generation, projectId: pid, content: { ...goodContent(), text } });
    applyPage(s, { entries: [up("5", "new")], nextCursor: null, resumeCursor: "", highWater: 1, limit: 1 });
    applyPage(s, { entries: [up("4", "old")], nextCursor: null, resumeCursor: "", highWater: 1, limit: 1 });
    expect(s.summaries.get(SUMMARY.pr)?.content?.text).toBe("new");
    expect(s.ignoredStale).toBe(1);
  });
  it("refuses an entry for another project", () => {
    const s = newConsumer(member, pid);
    expect(() => applyPage(s, { entries: [{ position: 1, op: "tombstone", summaryId: SUMMARY.pr, generation: "1", projectId: SYNTHETIC.otherWorkspaceId }], nextCursor: null, resumeCursor: "", highWater: 1, limit: 1 }))
      .toThrow(expect.objectContaining({ code: "project_summary_fixture_invalid" }));
  });
});

describe("caller scope", () => {
  it("denies a caller with no grant in this workspace, identically for real and absent projects", () => {
    const f = seeded();
    const outsider = SYNTHETIC.callers.outsider;
    const real = f.read({ callerId: outsider, projectId: pid });
    const absent = f.read({ callerId: outsider, projectId: "7e500000-0000-4000-8000-0000000000ff" });
    expect(real).toEqual({ ok: false, error: "not_found_or_forbidden" });
    expect(absent).toEqual(real);
    expect(f.unmapped(outsider)).toEqual({ ok: false, error: "not_found_or_forbidden" });
    // A member's cursor does not let the outsider in.
    const c = pageOf(f, member, null, 2).nextCursor!;
    expect(f.read({ callerId: outsider, projectId: pid, cursor: c })).toEqual({ ok: false, error: "not_found_or_forbidden" });
  });
  it("a caller revoked after caching loses every cached summary and gets no content", () => {
    const f = seeded();
    const s = newConsumer(SYNTHETIC.callers.revokedLater, pid);
    expect(consume(f, s).ok).toBe(true);
    expect(s.summaries.size).toBeGreaterThan(0);
    buildPhase2(f); buildPhase3(f);
    expect(consume(f, s)).toEqual({ ok: false, error: "not_found_or_forbidden" });
    expect(s.summaries.size).toBe(0);
  });
});

describe("mapping, edges, clocks and claims", () => {
  it("keeps unknown-mapping summaries out of the project feed and lists them by id only", () => {
    const f = seeded();
    expect(allPages(f, member, MAX_PAGE_LIMIT).flat().some(e => e.summaryId === SUMMARY.unmapped)).toBe(false);
    expect(f.unmapped(member)).toEqual({ ok: true, summaryIds: [SUMMARY.unmapped] });
  });
  it("types observed and assigned edges distinctly", () => {
    const f = seeded();
    const handoff = allPages(f, member, MAX_PAGE_LIMIT).flat().find(e => e.summaryId === SUMMARY.handoff);
    if (handoff?.op !== "upsert") throw new Error("expected upsert");
    expect(handoff.content.edges.map(e => [e.relation, e.basis, e.assignedBy])).toEqual([
      ["session_to_commit", "observed", null], ["commit_to_pr", "observed", null], ["assignment_to_pr", "assigned", SYNTHETIC.assigner],
    ]);
    expect(handoff.content.clocks).toEqual({ eventAt: "2026-09-19T10:00:00.000Z", observedAt: "2026-09-19T10:02:00.000Z", projectedAt: "2026-09-19T10:03:00.000Z" });
  });
  it("nulls claims the evidence cannot support", () => {
    expect(supportedClaims({ commitPushed: true, prOpened: true, prMerged: true, ciPassed: false }, [pr17], []))
      .toEqual({ commitPushed: null, prOpened: null, prMerged: null, ciPassed: null, contribution: null });
    // An assigned edge alone is not evidence.
    expect(supportedClaims({ prOpened: true }, [handoffSession, pr17],
      [{ from: handoffSession.ref, to: pr17.ref, relation: "session_to_pr", basis: "assigned", assignedBy: SYNTHETIC.assigner }]).prOpened).toBeNull();
  });
  it("refuses content that breaks bounds, edge typing, clock order or claim support", () => {
    const cases: [string, (c: SummaryContent) => void][] = [
      ["text_bounds", c => { c.text = "x".repeat(MAX_TEXT_CHARS + 1); }],
      ["text_bounds", c => { c.text = ""; }],
      ["citation_bounds", c => { c.citations = []; }],
      ["citation_bounds", c => { c.citations = Array.from({ length: MAX_CITATIONS + 1 }, (_, i) => ({ ...pr17, number: i, ref: `Synthetic/T28#${i}` })); }],
      ["duplicate_citation", c => { c.citations = [pr17, pr17]; c.edges = []; c.claims.commitPushed = null; }],
      ["edge_uncited", c => { c.edges[0]!.to = "Synthetic/T28#99"; }],
      ["observed_edge_assigned_by", c => { c.edges[0]!.assignedBy = SYNTHETIC.assigner; }],
      ["assigned_edge_without_assigner", c => { c.edges[0]!.basis = "assigned"; c.claims.commitPushed = null; }],
      ["clock_format", c => { c.clocks.eventAt = "yesterday"; }],
      ["observed_before_event", c => { c.clocks.observedAt = "2026-11-20T09:00:00.000Z"; }],
      ["projected_before_observed", c => { c.clocks.projectedAt = "2026-11-20T10:00:30.000Z"; }],
      ["unsupported_claim:prMerged", c => { c.claims.prMerged = true; }],
      ["unsupported_claim:ciPassed", c => { c.claims.ciPassed = false; }],
      ["commit_link_uncited", c => { c.citations.push({ ...commitLink17, commitSha: SYNTHETIC.postRevokeCommitSha }); }],
      ["commit_link_uncited", c => { c.citations.push({ ...commitLink17, sessionId: "other-session" }); }],
      ["commit_link_uncited", c => { c.citations.push({ ...commitLink17, matchMethod: "" }); }],
      ["unsupported_claim:contribution", c => { (c.claims as unknown as Record<string, unknown>).contribution = "authored"; }],
    ];
    expect(() => assertContent(goodContent())).not.toThrow();
    for (const [reason, mutate] of cases) {
      const c = structuredClone(goodContent()); mutate(c);
      expect(() => assertContent(c)).toThrow(expect.objectContaining({ reason }));
    }
    const f = new SyntheticProjectSummaryFeed();
    const mapping = { status: "verified" as const, projectId: pid };
    for (const generation of ["0", "01", "9223372036854775808", "x"])
      expect(() => f.upsert({ summaryId: SUMMARY.pr, generation, mapping, sourceRefs: [pr17.ref], content: goodContent() })).toThrow(expect.objectContaining({ reason: "generation" }));
    expect(() => f.upsert({ summaryId: SUMMARY.pr, generation: "1", mapping, sourceRefs: [], content: goodContent() })).toThrow(expect.objectContaining({ reason: "source_refs" }));
  });
});

describe("row-level revocation: A cached, lost access, the row changed; B never saw it", () => {
  const { a, b } = SYNTHETIC.callers;
  const absent = "Synthetic/T28#404";
  const setup = () => {
    const f = seeded();
    const s = newConsumer(a, pid);
    expect(consume(f, s, 3).ok).toBe(true);
    const oldCursor = s.cursor!;
    const cachedText = s.summaries.get(SUMMARY.handoff)?.content?.text;
    const marks = buildPhase2(f);
    return { f, s, oldCursor, cachedText, marks };
  };
  it("A's old cursor yields exactly one minimal known-ID retraction at the cached generation, and the cache evicts", () => {
    const { f, s, oldCursor, cachedText, marks } = setup();
    expect(cachedText).toContain("Handoff session pushed");
    const poll = f.read({ callerId: a, projectId: pid, cursor: oldCursor, limit: MAX_PAGE_LIMIT });
    if (!poll.ok) throw new Error(poll.error);
    const p0 = s.summaries.size; // A's delivered count before phase 2 equals its old cursor position
    expect(marks.postRevokeSeq).toBeGreaterThan(marks.revokeASeqs[0]!);
    expect(poll.page.entries).toEqual([
      { position: p0 + 1, op: "upsert", summaryId: SUMMARY.pr, generation: "3", projectId: pid, content: expect.anything() },
      { position: p0 + 2, op: "upsert", summaryId: SUMMARY.pr, generation: "2", projectId: pid, content: expect.anything() },
      { position: p0 + 3, op: "retract", summaryId: SUMMARY.handoff, generation: "1", projectId: pid, reason: "access_revoked" },
    ]);
    expect(poll.page.highWater).toBe(p0 + 3);
    expect(leaks(poll)).toEqual([]);
    applyPage(s, poll.page);
    expect(s.summaries.get(SUMMARY.handoff)).toEqual({ generation: 1n, content: null });
    expect(s.summaries.get(SUMMARY.pr)?.generation).toBe(3n);
    // A replayed stale upsert at the evicted generation cannot bring content back.
    const resurrect = { position: 1, op: "upsert" as const, summaryId: SUMMARY.handoff, generation: "1", projectId: pid, content: goodContent() };
    applyPage(s, { entries: [resurrect], nextCursor: null, resumeCursor: "", highWater: 1, limit: 1 });
    expect(s.summaries.get(SUMMARY.handoff)?.content).toBeNull();
  });
  it("A's fresh authorised snapshot has a tombstone and the retraction, no content", () => {
    const { f } = setup();
    const fresh = newConsumer(a, pid);
    expect(consume(f, fresh, 1).ok).toBe(true);
    expect(fresh.summaries.get(SUMMARY.handoff)).toEqual({ generation: 1n, content: null });
    const snap = allPages(f, a, MAX_PAGE_LIMIT).flat().filter(e => e.summaryId === SUMMARY.handoff);
    expect(snap.map(e => e.op)).toEqual(["tombstone", "retract"]);
    expect(leaks(allPages(f, a, 1))).toEqual([]);
    expect(leaks(visible(fresh))).toEqual([]);
  });
  it("direct citation lookup refuses for A and B exactly as for an absent citation; a holder still resolves it", () => {
    const { f } = setup();
    const refusal = f.lookupCitation(a, pid, absent);
    expect(refusal).toEqual({ ok: false, error: "not_found_or_forbidden" });
    for (const caller of [a, b]) for (const ref of [handoffSession.ref, POST_REVOKE.commit.ref]) expect(f.lookupCitation(caller, pid, ref)).toEqual(refusal);
    expect(f.lookupCitation(a, pid, commit17.ref)).toEqual({ ok: true, citation: commit17, summaryIds: [SUMMARY.pr] });
    expect(f.lookupCitation(member, pid, POST_REVOKE.commit.ref)).toEqual({ ok: true, citation: POST_REVOKE.commit, summaryIds: [SUMMARY.handoff] });
    expect(f.lookupCitation(SYNTHETIC.callers.outsider, pid, commit17.ref)).toEqual(refusal);
  });
  it("B, who never held the session, never sees the row's id, position, content or citations", () => {
    const { f } = setup();
    const before = JSON.stringify(allPages(f, b, MAX_PAGE_LIMIT));
    buildPhase3(f);
    for (const pages of [allPages(f, b, 1), allPages(f, b, MAX_PAGE_LIMIT)]) {
      expect(pages.flat().some(e => e.summaryId === SUMMARY.handoff)).toBe(false);
      expect(leaks(pages, [...[POST_REVOKE.text, SYNTHETIC.postRevokeCommitSha, handoffSession.ref], SUMMARY.handoff])).toEqual([]);
    }
    // The global source revocation adds nothing to B's feed.
    expect(JSON.stringify(allPages(f, b, MAX_PAGE_LIMIT))).toBe(before);
    expect(f.unmapped(b)).toEqual({ ok: true, summaryIds: [] });
  });
  it("an explicit withdrawal reaches only callers who could have seen the row", () => {
    const f = seeded();
    f.retract({ summaryId: SUMMARY.handoff, generation: "2", mapping: { status: "verified", projectId: pid }, reason: "withdrawn" });
    expect(allPages(f, member, MAX_PAGE_LIMIT).flat().filter(e => e.summaryId === SUMMARY.handoff).map(e => e.op)).toEqual(["tombstone", "retract"]);
    expect(allPages(f, b, MAX_PAGE_LIMIT).flat().some(e => e.summaryId === SUMMARY.handoff)).toBe(false);
    // A withdrawal below a row's generation does not withhold that row.
    const g = seeded();
    g.retract({ summaryId: SUMMARY.pr, generation: "1", mapping: { status: "verified", projectId: pid }, reason: "superseded" });
    buildPhase2(g);
    expect(allPages(g, member, MAX_PAGE_LIMIT).flat().filter(e => e.summaryId === SUMMARY.pr).map(e => [e.op, e.generation]))
      .toEqual([["tombstone", "1"], ["retract", "1"], ["upsert", "3"], ["upsert", "2"]]);
  });
  it("the receipt carries A's and B's synthetic responses and cache states", () => {
    const r = runFixture().revocationProbe;
    expect(r.aCacheBefore.find(x => x.summaryId === SUMMARY.handoff)?.text).toContain("Handoff session pushed");
    expect(r.aCacheAfter.find(x => x.summaryId === SUMMARY.handoff)).toEqual({ summaryId: SUMMARY.handoff, generation: "1", text: null });
    expect(r.memberSeesChange).toBe(true);
    const { aCacheBefore: _before, ...afterRevoke } = r;
    expect(leaks(afterRevoke)).toEqual([]);
  });
});

describe("producer attribution cross-check", () => {
  it("pins the producer's exact four CommitLink fields, separately cited facts, and unknown contribution", () => {
    const r = runFixture();
    expect(r.attribution.synthetic).toBe(true);
    expect(r.attribution.producer).toEqual({ repo: "AgentWorkforce/relayhistory", commit: "a02c0f9390f7eb878faac4c2604e3ae90d73589c",
      fixture: "examples/fixtures/t30_attribution.py", test: "crates/ai-hist/tests/t28_project_evidence.rs::stale_pr_handoff" });
    expect(r.attribution.commitLink).toEqual({ source: "codex", sessionId: "handoff-session",
      commitSha: "be3754e505bdeec939aa5f53341db6c576f37b1b", matchMethod: "explicit_session" });
    expect(r.attribution.prMembership).toEqual({ citation: "Synthetic/T28#17", provenance: "fixture_pr_head", headRef: "refs/pull/17/head",
      observedHead: "be3754e505bdeec939aa5f53341db6c576f37b1b", observedAt: "2026-09-19T10:00:00.000Z", membership: "matches fixture PR head" });
    expect(r.attribution.actorRegistration).toEqual({ citation: "synthetic_launch_receipt", context: ["test-reader", "org-A", "workspace-A", "codex", "handoff-session"], actor: "agent-1" });
    expect(r.attribution.action).toEqual({ citation: `Synthetic/T28@${SYNTHETIC.commitSha}`, kind: "commit", actor: "agent-1", status: "succeeded", at: "2026-09-19T10:00:00.000Z" });
    expect(r.attribution.assignment).toEqual({ citation: "assignment_receipt/assign-17", provenance: "assignment_receipt", receiptId: "assign-17", target: "Synthetic/T28#17", assignee: "agent-3" });
    expect(r.attribution.branchHint).toEqual({ branch: "fixture/work", use: "search_context_only" });
    expect([r.attribution.contribution, r.attribution.contributionStatus]).toEqual([null, "unknown_hosted_lookup_unsupported"]);
    expect(r.attribution.sdk).toEqual({ assignedOwner: null, relayActor: null, resumeVerified: false, livePresenceChecked: false });
  });
  it("the replacement caller resolves the handoff; unauthorized present and absent lookups are identical", () => {
    const { handoff } = runFixture();
    expect(handoff.replacementCaller).toBe(SYNTHETIC.callers.replacement);
    expect(handoff.resolvedSession).toEqual({ ok: true, citation: handoffSession, summaryIds: [SUMMARY.handoff] });
    expect(handoff.resolvedCommitLink).toEqual({ ok: true, relation: "CommitLink", summaryId: SUMMARY.handoff,
      edge: { from: handoffSession.ref, to: commit17.ref, relation: "session_to_commit", basis: "observed", assignedBy: null },
      evidence: `CommitLink/codex/handoff-session@${SYNTHETIC.commitSha}`,
      commitLink: { source: "codex", sessionId: "handoff-session", commitSha: SYNTHETIC.commitSha, matchMethod: "explicit_session" } });
    // A commit citation is a different outcome from the typed relation.
    expect(handoff.resolvedCommitCitation).toEqual({ ok: true, citation: commit17, summaryIds: [SUMMARY.handoff, SUMMARY.pr] });
    expect(handoff.edgeWithoutRecord).toEqual({ commit: { ok: true, citation: POST_REVOKE.commit, summaryIds: [SUMMARY.handoff] },
      link: { ok: false, error: "not_found_or_forbidden" } });
    expect(handoff.commitVisibleLinkUnavailable).toEqual({
      commit: { ok: true, citation: commit17, summaryIds: [SUMMARY.pr] },
      link: { ok: false, error: "not_found_or_forbidden" }, absentLink: { ok: false, error: "not_found_or_forbidden" } });
    const refusal = { ok: false, error: "not_found_or_forbidden" };
    expect([handoff.unauthorizedPresent, handoff.unauthorizedAbsent, handoff.outsiderPresent]).toEqual([refusal, refusal, refusal]);
  });
});

describe("review regressions (HOLD 251975898514997248)", () => {
  const verifiedMapping = { status: "verified" as const, projectId: pid };
  it("revoking a source evicts the highest cached generation, not the last arrival", () => {
    const f = seeded(); buildPhase2(f);
    const s = newConsumer(member, pid);
    expect(consume(f, s).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.pr)?.generation).toBe(3n); // gen 2 arrived after gen 3
    const seqs = f.revokeAccess(member, pr17.ref);
    expect(consume(f, s).ok).toBe(true);
    // PR #17 and every filler came from pr17; none survives.
    expect(visible(s).map(v => v.summaryId)).toEqual([SUMMARY.handoff]);
    expect(s.summaries.get(SUMMARY.pr)).toEqual({ generation: 3n, content: null });
    expect(seqs).toHaveLength(6);
    // commit17 stays visible only through the handoff row, which member still fully holds.
    expect(f.lookupCitation(member, pid, commit17.ref)).toEqual({ ok: true, citation: commit17, summaryIds: [SUMMARY.handoff] });
    expect(f.lookupCitation(member, pid, pr17.ref)).toEqual({ ok: true, citation: pr17, summaryIds: [SUMMARY.handoff] });
  });
  it("a revocation tells only callers eligible for the row's full source set", () => {
    const f = new SyntheticProjectSummaryFeed();
    const extra = "codex/extra-session";
    const [both, onlyPr] = [SYNTHETIC.callers.member, SYNTHETIC.callers.b];
    for (const c of [both, onlyPr]) { f.grant(c, SYNTHETIC.workspaceId, pid); f.grantSource(c, pr17.ref); }
    f.grantSource(both, extra);
    const multi = SUMMARY.filler(9);
    const extraCitation = { kind: "session" as const, source: "codex", sessionId: "extra-session", ref: extra };
    f.upsert({ summaryId: multi, generation: "1", mapping: verifiedMapping, sourceRefs: [pr17.ref, extra],
      content: { ...goodContent(), text: "MULTISOURCE row", citations: [pr17, extraCitation], edges: [], claims: { commitPushed: null, prOpened: null, prMerged: null, ciPassed: null, contribution: null } } });
    const raw = () => JSON.stringify(f.read({ callerId: onlyPr, projectId: pid, limit: MAX_PAGE_LIMIT }));
    const before = raw();
    f.revokeAccess(onlyPr, pr17.ref);
    f.revokeAccess(both, pr17.ref);
    // onlyPr never held `extra`: its raw responses never change and never carry the multi-source id.
    expect(raw()).toBe(before);
    expect(raw()).not.toContain(multi);
    expect(JSON.parse(raw())).toEqual({ ok: true, page: { entries: [], nextCursor: null, resumeCursor: expect.any(String), highWater: 0, limit: MAX_PAGE_LIMIT } });
    // The caller that held both is told, at the row's generation.
    const told = pageOf(f, both, null, MAX_PAGE_LIMIT).entries.map(e => [e.op, e.summaryId, e.generation]);
    expect(told).toEqual([["tombstone", multi, "1"], ["retract", multi, "1"]]);
  });
  it("consume resumes from the cursor returned with the terminal page, so an interleaved change is never skipped", () => {
    const f = seeded();
    const s = newConsumer(member, pid);
    let injected = false;
    const racing = Object.create(f) as SyntheticProjectSummaryFeed;
    racing.read = (req) => {
      const r = f.read(req);
      // A change lands right after the terminal page is served, before the consumer's next action.
      if (r.ok && r.page.nextCursor === null && !injected) {
        injected = true;
        f.upsert({ summaryId: SUMMARY.filler(7), generation: "1", mapping: verifiedMapping, sourceRefs: [pr17.ref],
          content: { ...goodContent(), text: "INTERLEAVED change", citations: [pr17], edges: [], claims: { commitPushed: null, prOpened: null, prMerged: null, ciPassed: null, contribution: null } } });
      }
      return r;
    };
    expect(consume(racing, s, 3).ok).toBe(true);
    expect(injected).toBe(true);
    expect(s.summaries.has(SUMMARY.filler(7))).toBe(false);
    expect(consume(f, s, 3).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.filler(7))?.content?.text).toBe("INTERLEAVED change");
    expect("tailCursor" in f).toBe(false);
  });
  it("hidden work changes nothing in another caller's raw responses: no gap, count or high-water signal", () => {
    const f = seeded();
    const { b } = SYNTHETIC.callers;
    const raw = () => JSON.stringify([f.read({ callerId: b, projectId: pid, limit: 2 }), f.read({ callerId: b, projectId: pid, limit: MAX_PAGE_LIMIT }),
      f.lookupCitation(b, pid, handoffSession.ref), f.lookupCitation(b, pid, POST_REVOKE.commit.ref), f.unmapped(b)]);
    const before = raw();
    // Work B cannot see: a change to the handoff row, a row-level revocation, and a global source revocation.
    f.upsert({ summaryId: SUMMARY.handoff, generation: "5", mapping: verifiedMapping, sourceRefs: [handoffSession.ref],
      content: { ...goodContent(), text: POST_REVOKE.text, citations: [handoffSession, POST_REVOKE.commit], edges: [], claims: { commitPushed: null, prOpened: null, prMerged: null, ciPassed: null, contribution: null } } });
    f.revokeAccess(SYNTHETIC.callers.a, handoffSession.ref);
    f.revokeSource(handoffSession.ref);
    expect(raw()).toBe(before);
    const bPage = pageOf(f, b, null, MAX_PAGE_LIMIT);
    expect(bPage.highWater).toBe(bPage.entries.length);
    expect(bPage.entries.map(e => e.position)).toEqual(bPage.entries.map((_, i) => i + 1));
  });
  it("a late source grant delivers the newest eligible generation at a new position", () => {
    const f = seeded(); buildPhase2(f);
    const { b } = SYNTHETIC.callers;
    const s = newConsumer(b, pid);
    expect(consume(f, s).ok).toBe(true);
    expect(s.summaries.has(SUMMARY.handoff)).toBe(false);
    f.grantSource(b, handoffSession.ref);
    expect(consume(f, s).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.handoff)?.content?.text).toBe(POST_REVOKE.text);
  });
});

describe("review regressions (HOLD 251979521422340096)", () => {
  const pidv = { status: "verified" as const, projectId: pid };
  const hidden = "codex/hidden-session";
  const hiddenUpsert = (f: SyntheticProjectSummaryFeed) => {
    f.grantSource(member, hidden);
    f.upsert({ summaryId: SUMMARY.pr, generation: "9", mapping: pidv, sourceRefs: [pr17.ref, hidden],
      content: { ...goodContent(), text: "HIDDEN generation nine", citations: [pr17], edges: [], claims: { commitPushed: null, prOpened: null, prMerged: null, ciPassed: null, contribution: null } } });
  };
  const bView = (withHidden: boolean, revoke: (f: SyntheticProjectSummaryFeed) => void) => {
    const f = seeded();
    const cursor = pageOf(f, SYNTHETIC.callers.b, null, MAX_PAGE_LIMIT).resumeCursor;
    if (withHidden) hiddenUpsert(f);
    revoke(f);
    const { b } = SYNTHETIC.callers;
    return JSON.stringify([f.read({ callerId: b, projectId: pid, cursor, limit: MAX_PAGE_LIMIT }), f.read({ callerId: b, projectId: pid, limit: MAX_PAGE_LIMIT }),
      f.lookupCitation(b, pid, pr17.ref), f.unmapped(b)]);
  };
  it("B's entire response is identical with and without a generation B could not see", () => {
    for (const revoke of [(f: SyntheticProjectSummaryFeed) => f.revokeAccess(SYNTHETIC.callers.b, pr17.ref), (f: SyntheticProjectSummaryFeed) => f.revokeSource(pr17.ref)]) {
      const plain = bView(false, revoke), withHidden = bView(true, revoke);
      expect(withHidden).toBe(plain);
      expect(withHidden).not.toContain('"generation":"9"');
      expect(withHidden).not.toContain("HIDDEN");
    }
  });
  it("B's retraction fences at the highest generation B was delivered, and still evicts B's cache", () => {
    const f = seeded();
    const s = newConsumer(SYNTHETIC.callers.b, pid);
    expect(consume(f, s).ok).toBe(true);
    hiddenUpsert(f);
    f.revokeAccess(SYNTHETIC.callers.b, pr17.ref);
    const page = pageOf(f, SYNTHETIC.callers.b, s.cursor, MAX_PAGE_LIMIT);
    expect(page.entries.find(e => e.summaryId === SUMMARY.pr)).toMatchObject({ op: "retract", generation: "1" });
    applyPage(s, page);
    expect(visible(s)).toEqual([]);
  });
  it("a recipient delivered the higher generation is fenced at it", () => {
    const f = seeded(); hiddenUpsert(f);
    const s = newConsumer(member, pid);
    expect(consume(f, s).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.pr)?.generation).toBe(9n);
    f.revokeSource(pr17.ref);
    expect(consume(f, s).ok).toBe(true);
    expect(s.summaries.get(SUMMARY.pr)).toEqual({ generation: 9n, content: null });
  });
  it("an explicit retraction never reveals a generation above what the recipient saw", () => {
    const f = seeded(); hiddenUpsert(f);
    f.retract({ summaryId: SUMMARY.pr, generation: "10", mapping: pidv, reason: "withdrawn" });
    const gen = (c: string) => pageOf(f, c, null, MAX_PAGE_LIMIT).entries.filter(e => e.summaryId === SUMMARY.pr && e.op === "retract").map(e => e.generation);
    expect(gen(SYNTHETIC.callers.b)).toEqual(["1"]);
    expect(gen(member)).toEqual(["9"]);
  });
  it("a visible commit is not a CommitLink; the link is refused like an absent one", () => {
    const f = seeded();
    const { b } = SYNTHETIC.callers;
    expect(f.lookupCitation(b, pid, commit17.ref)).toEqual({ ok: true, citation: commit17, summaryIds: [SUMMARY.pr] });
    const refused = { ok: false, error: "not_found_or_forbidden" };
    expect(f.lookupCommitLink(b, pid, handoffSession.ref, commit17.ref)).toEqual(refused);
    expect(f.lookupCommitLink(b, pid, "codex/absent-session", commit17.ref)).toEqual(refused);
    // The PR summary carries commit_to_pr, never session_to_commit: even a full holder only gets the link from the handoff summary.
    expect(f.lookupCommitLink(member, pid, handoffSession.ref, commit17.ref)).toMatchObject({ ok: true, summaryId: SUMMARY.handoff });
    // After A loses the session, the commit stays visible through the PR summary but the link is gone.
    f.revokeAccess(SYNTHETIC.callers.a, handoffSession.ref);
    expect(f.lookupCitation(SYNTHETIC.callers.a, pid, commit17.ref)).toEqual({ ok: true, citation: commit17, summaryIds: [SUMMARY.pr] });
    expect(f.lookupCommitLink(SYNTHETIC.callers.a, pid, handoffSession.ref, commit17.ref)).toEqual(refused);
  });
});

describe("review regressions (HOLD 251981702511329280): CommitLink provenance", () => {
  const pidv = { status: "verified" as const, projectId: pid };
  const noClaims = { commitPushed: null, prOpened: null, prMerged: null, ciPassed: null, contribution: null };
  const refused = { ok: false, error: "not_found_or_forbidden" };
  const observed = (to: string) => ({ from: handoffSession.ref, to, relation: "session_to_commit" as const, basis: "observed" as const, assignedBy: null });
  it("an observed edge to c018 without a stored record leaves the typed link unavailable", () => {
    const f = seeded(); buildPhase2(f);
    expect(f.lookupCitation(member, pid, POST_REVOKE.commit.ref)).toMatchObject({ ok: true, summaryIds: [SUMMARY.handoff] });
    expect(f.lookupCommitLink(member, pid, handoffSession.ref, POST_REVOKE.commit.ref)).toEqual(refused);
    // The pinned record still resolves, from the same live row.
    expect(f.lookupCommitLink(member, pid, handoffSession.ref, commit17.ref)).toMatchObject({ ok: true, summaryId: SUMMARY.handoff, evidence: commitLink17.ref,
      commitLink: { source: "codex", sessionId: "handoff-session", commitSha: SYNTHETIC.commitSha, matchMethod: "explicit_session" } });
  });
  it("returns the stored method verbatim, never a constructed one", () => {
    const f = seeded();
    const record = { ...commitLink17, matchMethod: "synthetic_stored_method" };
    f.upsert({ summaryId: SUMMARY.handoff, generation: "4", mapping: pidv, sourceRefs: [handoffSession.ref],
      content: { ...goodContent(), citations: [handoffSession, commit17, record], edges: [observed(commit17.ref)], claims: { ...noClaims, commitPushed: true } } });
    const r = f.lookupCommitLink(member, pid, handoffSession.ref, commit17.ref);
    expect(r).toMatchObject({ ok: true, commitLink: { matchMethod: "synthetic_stored_method" } });
  });
  it("a stored record without the observed edge is not a link either", () => {
    const f = seeded();
    f.upsert({ summaryId: SUMMARY.handoff, generation: "4", mapping: pidv, sourceRefs: [handoffSession.ref],
      content: { ...goodContent(), citations: [handoffSession, commit17, commitLink17], edges: [], claims: noClaims } });
    expect(f.lookupCommitLink(member, pid, handoffSession.ref, commit17.ref)).toEqual(refused);
  });
  it("a record the caller is not authorised for is refused like an absent one", () => {
    const f = seeded();
    const { b, outsider } = SYNTHETIC.callers;
    for (const c of [b, outsider]) {
      expect(f.lookupCommitLink(c, pid, handoffSession.ref, commit17.ref)).toEqual(refused);
      expect(f.lookupCommitLink(c, pid, handoffSession.ref, commit17.ref)).toEqual(f.lookupCommitLink(c, pid, "codex/absent-session", commit17.ref));
    }
    f.revokeAccess(SYNTHETIC.callers.a, handoffSession.ref);
    expect(f.lookupCommitLink(SYNTHETIC.callers.a, pid, handoffSession.ref, commit17.ref)).toEqual(refused);
    expect(f.lookupCommitLink(member, pid, handoffSession.ref, commit17.ref)).toMatchObject({ ok: true });
  });
});
