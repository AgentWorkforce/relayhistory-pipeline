import { describe, expect, test } from "bun:test";
import canonicalPage from "../../shared/work-groups/fixtures/v2-d-semantic-shared.json";
import canonicalInputs from "../../shared/work-groups/fixtures/v2-d-semantic-inputs.json";
import { semanticWorkGroupV2Schema } from "../../shared/work-groups/v2.ts";
import crossTitle from "../fixtures/cross-title.json";
import {
  compareSemanticSessions,
  evaluateSemanticScope,
  normalizeSemanticSummary,
  quantizedCosineBps,
  semanticCandidateToV2Group,
  semanticSha256,
} from "../engine.ts";
import type {
  SemanticAlgorithmConfig,
  SemanticEvaluationRequest,
  SemanticEvaluationResult,
  SemanticRefusal,
  SemanticScopeSession,
} from "../engine.ts";

const clone = <T>(value: T): T => structuredClone(value);
const request = (): SemanticEvaluationRequest => clone(crossTitle.request) as SemanticEvaluationRequest;
const fake = (id = crossTitle.allocatedId) => ({
  digest: () => crossTitle.fakeDigest,
  allocateId: () => id,
});
const success = (result: SemanticEvaluationResult) => {
  expect(result.ok).toBe(true);
  if (!result.ok) throw new Error(result.reason);
  return result;
};
const refused = (result: SemanticEvaluationResult, reason: SemanticRefusal) => expect(result).toEqual({ ok: false, reason });

const row = (
  id: string,
  summary: string,
  hashCharacter: string,
  extra: Partial<SemanticScopeSession> = {},
): SemanticScopeSession => ({
  session: { source: "synthetic", sessionId: id },
  authorized: true,
  shortSummary: summary,
  summaryVersion: "2000-01-01T00:00:00Z",
  summarySha256: `sha256:${hashCharacter.repeat(64)}`,
  lifecycle: "ended",
  ...extra,
});

const smallRequest = (
  sessions: SemanticScopeSession[],
  vectors: number[][],
  over: Partial<SemanticAlgorithmConfig> = {},
): SemanticEvaluationRequest => {
  const value = request();
  value.scope.sessions = sessions;
  value.scope.eligibleCount = sessions.length;
  value.embeddings = sessions.map((session, index) => ({ session: session.session, values: vectors[index]! }));
  value.priorLineages = [];
  value.config = { ...value.config, dimensions: vectors[0]!.length, ...over };
  return value;
};

describe("pure semantic membership engine", () => {
  test("fixed fake vectors reproduce the canonical cross-title semantic group", () => {
    let digestInput = "";
    const result = success(evaluateSemanticScope(request(), {
      allocateId: () => crossTitle.allocatedId,
      digest: canonical => { digestInput = canonical; return crossTitle.fakeDigest; },
    }));
    expect(result.candidates).toHaveLength(1);
    expect(result.ungrouped).toEqual([{ source: "synthetic", sessionId: "session-e" }]);
    const actual = semanticCandidateToV2Group(result.candidates[0]!);
    const expected = semanticWorkGroupV2Schema.parse(canonicalPage.groups.find(group => group.kind === "semantic"));
    expect(actual).toEqual(expected);
    expect(semanticWorkGroupV2Schema.safeParse(actual).success).toBe(true);
    expect(digestInput).toContain("semantic-candidate/1");
    expect(digestInput).toContain("example-candidate-generation");
    expect(digestInput).not.toContain("Move bucket policy");
    expect(digestInput).not.toContain("Cut over workers");
    expect(actual.members.map(member => member.session.sessionId)).toEqual(
      canonicalInputs.expected.semanticGroups[0]!.members,
    );
    expect(new Set(actual.members.map(member => canonicalInputs.sessions.find(
      item => item.session.sessionId === member.session.sessionId,
    )!.taskTitle)).size).toBe(2);
  });

  test("exact-group rows need no vector and cannot bridge or enter a semantic group", () => {
    const value = request();
    value.scope.sessions[2]!.shortSummary = "ignored\nexact summary";
    value.scope.sessions[2]!.summaryVersion = "not-an-instant";
    value.scope.sessions[2]!.summarySha256 = "not-a-digest";
    expect(value.embeddings.map(item => item.session.sessionId)).toEqual(["session-a", "session-b", "session-e"]);
    const result = success(evaluateSemanticScope(value, fake()));
    expect(result.candidates.flatMap(candidate => candidate.members.map(member => member.session.sessionId)))
      .toEqual(["session-a", "session-b"]);

    value.embeddings = [
      ...value.embeddings,
      { session: { source: "synthetic", sessionId: "session-c" }, values: [1000, 0, 0] },
    ];
    refused(evaluateSemanticScope(value, fake()), "embedding_invalid");
  });

  test("default SHA fingerprints and results are byte-stable under input reordering", () => {
    const firstRequest = request();
    const secondRequest = request();
    secondRequest.scope.sessions = [...secondRequest.scope.sessions].reverse();
    secondRequest.embeddings = [...secondRequest.embeddings].reverse();
    const deps = { allocateId: () => crossTitle.allocatedId };
    const first = success(evaluateSemanticScope(firstRequest, deps));
    const second = success(evaluateSemanticScope(secondRequest, deps));
    expect(second).toEqual(first);
    expect(first.candidates[0]!.candidateFingerprint).toBe(crossTitle.expectedEngineFingerprint);

    const expectedFingerprintPreimage = JSON.stringify([
      "semantic-candidate/1",
      crossTitle.request.scope.organization,
      crossTitle.request.scope.workspace,
      crossTitle.request.scope.authorizedAudience,
      crossTitle.request.scope.candidateGeneration,
      crossTitle.request.scope.authorizationRevision,
      crossTitle.request.scope.eraseGeneration,
      crossTitle.request.scope.through,
      {
        version: crossTitle.request.config.version,
        dimensions: crossTitle.request.config.dimensions,
        neighborCount: crossTitle.request.config.neighborCount,
        similarityFloorBps: crossTitle.request.config.similarityFloorBps,
        diameterFloorBps: crossTitle.request.config.diameterFloorBps,
        cohesionFloorBps: crossTitle.request.config.cohesionFloorBps,
        memberScoreCapBps: crossTitle.request.config.memberScoreCapBps,
        lineageOverlapFloorBps: crossTitle.request.config.lineageOverlapFloorBps,
      },
      crossTitle.request.scope.sessions.slice(0, 2).map(member => [
        member.session.source,
        member.session.sessionId,
        member.summaryVersion,
        member.summarySha256,
        member.shortSummary,
      ]),
    ]);
    expect(semanticSha256(expectedFingerprintPreimage)).toBe(crossTitle.expectedEngineFingerprint);

    firstRequest.scope.sessions[0]!.session.sessionId = "mutated-after-evaluation";
    expect(first.candidates[0]!.members[0]!.session.sessionId).toBe("session-a");
    expect(Object.isFrozen(first.candidates)).toBe(true);
    expect(Object.isFrozen(first.candidates[0]!.members)).toBe(true);
    expect(Object.isFrozen(first.candidates[0]!.members[0]!.session)).toBe(true);

    const changed = request();
    changed.scope.sessions[1]!.summarySha256 = `sha256:${"f".repeat(64)}`;
    expect(success(evaluateSemanticScope(changed, deps)).candidates[0]!.candidateFingerprint)
      .not.toBe(first.candidates[0]!.candidateFingerprint);
  });

  test("task-title-like extra fields cannot affect membership, ids, scores, order or fingerprint", () => {
    const plain = success(evaluateSemanticScope(request(), fake()));
    const decorated = request() as SemanticEvaluationRequest & { scope: { sessions: Array<SemanticScopeSession & { taskTitle?: string }> } };
    decorated.scope.sessions[0]!.taskTitle = "Completely different title";
    decorated.scope.sessions[1]!.taskTitle = "Another unrelated title";
    expect(success(evaluateSemanticScope(decorated, fake()))).toEqual(plain);
  });

  test("scope completeness and authorization are fail-closed before clustering", () => {
    const incomplete = request();
    incomplete.scope.complete = false;
    refused(evaluateSemanticScope(incomplete, fake()), "scope_incomplete");

    const mismatched = request();
    mismatched.scope.eligibleCount += 1;
    refused(evaluateSemanticScope(mismatched, fake()), "scope_incomplete");

    const hiddenBridge = request();
    hiddenBridge.scope.sessions = [
      ...hiddenBridge.scope.sessions,
      row("session-hidden", "Bridge the new account changes.", "a", { authorized: false }),
    ];
    hiddenBridge.scope.eligibleCount += 1;
    hiddenBridge.embeddings = [
      ...hiddenBridge.embeddings,
      { session: { source: "synthetic", sessionId: "session-hidden" }, values: [900, 100, 0] },
    ];
    refused(evaluateSemanticScope(hiddenBridge, fake()), "foreign_scope_row");
  });

  test("summary, vector, and scope limits refuse without a partial result", () => {
    const control = request();
    control.scope.sessions[0]!.shortSummary = "unsafe\nsummary";
    refused(evaluateSemanticScope(control, fake()), "summary_invalid");

    const missing = request();
    missing.embeddings = missing.embeddings.filter(item => item.session.sessionId !== "session-b");
    refused(evaluateSemanticScope(missing, fake()), "embedding_missing");

    const dimension = request();
    dimension.embeddings[0]!.values = [1, 2];
    refused(evaluateSemanticScope(dimension, fake()), "embedding_invalid");

    const foreignVector = request();
    foreignVector.embeddings = [
      ...foreignVector.embeddings,
      { session: { source: "synthetic", sessionId: "not-in-scope" }, values: [1, 0, 0] },
    ];
    refused(evaluateSemanticScope(foreignVector, fake()), "embedding_invalid");

    const capped = request();
    capped.config.maxEligibleSessions = 2;
    refused(evaluateSemanticScope(capped, fake()), "scope_limit");
  });

  test("a nearest-neighbor tie at the admission boundary is refused", () => {
    const value = smallRequest(
      [row("a", "First migration task.", "a"), row("b", "Second migration task.", "b"), row("c", "Third migration task.", "c")],
      [[1000, 0], [900, 435], [900, -435]],
      { neighborCount: 1, similarityFloorBps: 8000, diameterFloorBps: 8000, cohesionFloorBps: 8000 },
    );
    refused(evaluateSemanticScope(value, fake()), "ambiguous_neighbor_tie");
  });

  test("small vectors cannot cross the edge threshold because of norm flooring", () => {
    const below = smallRequest(
      [row("a", "First threshold task.", "a"), row("b", "Second threshold task.", "b")],
      [[1, 0], [1, 1]],
      { neighborCount: 1, similarityFloorBps: 8000, diameterFloorBps: 8000, cohesionFloorBps: 8000 },
    );
    const belowResult = success(evaluateSemanticScope(below, { allocateId: () => "wg_semantic_not_used" }));
    expect(belowResult.candidates).toEqual([]);
    expect(belowResult.ungrouped).toEqual([
      { source: "synthetic", sessionId: "a" },
      { source: "synthetic", sessionId: "b" },
    ]);

    const atEdge = smallRequest(
      [row("a", "First edge task.", "a"), row("b", "Second edge task.", "b")],
      [[1, 0], [4, 3]],
      { neighborCount: 1, similarityFloorBps: 8000, diameterFloorBps: 8000, cohesionFloorBps: 8000 },
    );
    expect(success(evaluateSemanticScope(atEdge, { allocateId: () => "wg_semantic_edge" })).candidates)
      .toHaveLength(1);
  });

  test("component-wise UTF-8 ordering selects the anchor even when tuple JSON sorts differently", () => {
    const quote = row("\"", "Quote identifier task.", "a");
    const letter = row("A", "Letter identifier task.", "b");
    expect(compareSemanticSessions(quote.session, letter.session)).toBeLessThan(0);
    const value = smallRequest(
      [letter, quote],
      [[1, 0], [1, 0]],
      { neighborCount: 1, similarityFloorBps: 10_000, diameterFloorBps: 10_000, cohesionFloorBps: 10_000 },
    );
    const result = success(evaluateSemanticScope(value, { allocateId: () => "wg_semantic_escaped_order" }));
    expect(result.candidates[0]!.members.map(member => member.session.sessionId)).toEqual(["\"", "A"]);
    expect(result.candidates[0]!.anchor).toEqual({ source: "synthetic", sessionId: "\"" });
  });

  test("complete-link refinement splits a weak chain deterministically", () => {
    const value = smallRequest(
      [row("a", "First related task.", "a"), row("b", "Middle related task.", "b"), row("c", "Last related task.", "c")],
      [[1000, 0], [866, 500], [500, 866]],
      { neighborCount: 2, similarityFloorBps: 8000, diameterFloorBps: 8000, cohesionFloorBps: 8000 },
    );
    const result = success(evaluateSemanticScope(value, { allocateId: () => "wg_semantic_split" }));
    expect(result.candidates).toHaveLength(1);
    expect(result.candidates[0]!.members.map(member => member.session.sessionId)).toEqual(["a", "b"]);
    expect(result.ungrouped).toEqual([{ source: "synthetic", sessionId: "c" }]);
  });

  test("groups larger than two require two corroborating mutual edges per member", () => {
    const sessions = [row("a", "Related task one.", "a"), row("b", "Related task two.", "b"), row("c", "Related task three.", "c")];
    const vectors = [[1000, 0], [990, 100], [970, 243]];
    const accepted = smallRequest(sessions, vectors, {
      neighborCount: 2, similarityFloorBps: 9000, diameterFloorBps: 9000, cohesionFloorBps: 9000,
    });
    expect(success(evaluateSemanticScope(accepted, { allocateId: () => "wg_semantic_three" })).candidates[0]!.members)
      .toHaveLength(3);

    const weak = smallRequest(sessions, vectors, {
      neighborCount: 1, similarityFloorBps: 9000, diameterFloorBps: 9000, cohesionFloorBps: 9000,
    });
    expect(success(evaluateSemanticScope(weak, { allocateId: () => "wg_semantic_pair" })).candidates[0]!.members)
      .toHaveLength(2);
  });

  test("the final group limit refuses instead of publishing a sample", () => {
    const value = smallRequest(
      [
        row("a", "Pair one first.", "a"), row("b", "Pair one second.", "b"),
        row("c", "Pair two first.", "c"), row("d", "Pair two second.", "d"),
      ],
      [[1000, 0, 0], [999, 20, 0], [0, 1000, 0], [0, 999, 20]],
      { neighborCount: 1, similarityFloorBps: 9500, diameterFloorBps: 9500, cohesionFloorBps: 9500,
        maxCandidateGroups: 2, maxPublishedGroups: 1 },
    );
    refused(evaluateSemanticScope(value, { allocateId: (_, ordinal) => `wg_semantic_${ordinal}` }), "group_limit");

    value.config.maxPublishedGroups = 2;
    refused(evaluateSemanticScope(value, {
      allocateId: (_, ordinal) => `wg_semantic_${ordinal}`,
      digest: () => crossTitle.fakeDigest,
    }), "scope_invalid");
  });
});

describe("semantic lineage", () => {
  test("a unique predecessor with the immutable anchor retains its opaque id", () => {
    const value = request();
    value.priorLineages = [{
      id: "wg_semantic_retained",
      anchor: { source: "synthetic", sessionId: "session-a" },
      members: [
        { source: "synthetic", sessionId: "session-a" },
        { source: "synthetic", sessionId: "session-b" },
      ],
      active: true,
    }];
    const result = success(evaluateSemanticScope(value, {
      ...fake(),
      allocateId: () => { throw new Error("allocator_must_not_run"); },
    }));
    expect(result.candidates[0]!.id).toBe("wg_semantic_retained");
    expect(result.candidates[0]!.anchor.sessionId).toBe("session-a");
  });

  test("anchor loss ends the lineage and allocates a new id", () => {
    const value = request();
    value.priorLineages = [{
      id: "wg_semantic_old",
      anchor: { source: "synthetic", sessionId: "session-z" },
      members: [
        { source: "synthetic", sessionId: "session-z" },
        { source: "synthetic", sessionId: "session-b" },
      ],
      active: true,
    }];
    expect(success(evaluateSemanticScope(value, fake("wg_semantic_new"))).candidates[0]!.id).toBe("wg_semantic_new");
  });

  test("equal eligible predecessors refuse rather than guessing a lineage", () => {
    const value = request();
    const a = { source: "synthetic", sessionId: "session-a" };
    const b = { source: "synthetic", sessionId: "session-b" };
    value.priorLineages = [
      { id: "wg_semantic_left", anchor: a, members: [a, b, { source: "synthetic", sessionId: "left-old" }], active: true },
      { id: "wg_semantic_right", anchor: b, members: [a, b, { source: "synthetic", sessionId: "right-old" }], active: true },
    ];
    refused(evaluateSemanticScope(value, fake()), "lineage_ambiguous");
  });

  test("duplicate active lineage ids or anchors are invalid", () => {
    const value = request();
    const a = { source: "synthetic", sessionId: "session-a" };
    const b = { source: "synthetic", sessionId: "session-b" };
    value.priorLineages = [
      { id: "wg_semantic_same", anchor: a, members: [a, b], active: true },
      { id: "wg_semantic_same", anchor: b, members: [a, b], active: true },
    ];
    refused(evaluateSemanticScope(value, fake()), "lineage_invalid");
  });

  test("a new allocation cannot reuse an ended lineage id", () => {
    const value = request();
    const a = { source: "synthetic", sessionId: "old-a" };
    const b = { source: "synthetic", sessionId: "old-b" };
    value.priorLineages = [{ id: "wg_semantic_ended", anchor: a, members: [a, b], active: false }];
    refused(evaluateSemanticScope(value, fake("wg_semantic_ended")), "allocated_id_invalid");
  });
});

describe("quantized input helpers", () => {
  test("cosine comparison is integer, bounded, and deterministic", () => {
    expect(quantizedCosineBps([1000, 0, 0], [750, 504, 0])).toBe(8300);
    expect(quantizedCosineBps([1, 0], [1, 1])).toBe(7071);
    expect(quantizedCosineBps([100, 0], [100, 100])).toBe(7071);
    expect(quantizedCosineBps([1, 0], [4, 3])).toBe(8000);
    expect(quantizedCosineBps([1, 0], [-1, 0])).toBe(-10_000);
    expect(quantizedCosineBps([0, 0], [1, 0])).toBeNull();
    expect(quantizedCosineBps([1], [1, 0])).toBeNull();
  });

  test("summary normalization is NFC-only, trimmed, bounded, and control-free", () => {
    expect(normalizeSemanticSummary("  Cafe\u0301  ")).toBe("Café");
    expect(normalizeSemanticSummary("line one\nline two")).toBeNull();
    expect(normalizeSemanticSummary("summary\n")).toBeNull();
    expect(normalizeSemanticSummary("x".repeat(513))).toBeNull();
  });
});
