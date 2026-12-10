/**
 * Pure option-3 semantic membership engine.
 *
 * This module has no database, environment, transport, provider SDK, model alias, or
 * entrypoint. Its caller must supply one complete authorized scope, fixed quantized
 * vectors, an opaque-id allocator, and (optionally) a digest implementation. The later
 * fenced evaluator and publisher remain separate review slices.
 */
import { createHash } from "node:crypto";
import type { SemanticWorkGroupV2 } from "../shared/work-groups/v2.ts";

export interface SessionRef {
  source: string;
  sessionId: string;
}

export type SessionLifecycle = "unknown" | "running" | "ended";

export interface SemanticScopeSession {
  session: SessionRef;
  /** Discovery must refuse, not post-filter, a row outside its authorized scope. */
  authorized: boolean;
  shortSummary: string;
  summaryVersion: string;
  summarySha256: string;
  lifecycle: SessionLifecycle;
  /** Exact-group members are excluded before vector validation or graph construction. */
  exactGroupId?: string;
}

export interface SemanticCandidateScope {
  organization: string;
  workspace: string;
  authorizedAudience: string;
  candidateGeneration: string;
  authorizationRevision: string;
  eraseGeneration: string;
  through: string;
  complete: boolean;
  eligibleCount: number;
  sessions: readonly SemanticScopeSession[];
}

export interface QuantizedEmbedding {
  session: SessionRef;
  values: readonly number[];
}

export interface SemanticAlgorithmConfig {
  version: string;
  dimensions: number;
  neighborCount: number;
  similarityFloorBps: number;
  diameterFloorBps: number;
  cohesionFloorBps: number;
  memberScoreCapBps: number;
  lineageOverlapFloorBps: number;
  maxEligibleSessions: number;
  maxCandidateGroups: number;
  maxPublishedGroups: number;
  maxGroupMembers: number;
  maxSummaryCodePoints: number;
}

export interface SemanticLineage {
  id: string;
  anchor: SessionRef;
  members: readonly SessionRef[];
  active: boolean;
}

export interface SemanticEvaluationRequest {
  scope: SemanticCandidateScope;
  embeddings: readonly QuantizedEmbedding[];
  priorLineages: readonly SemanticLineage[];
  config: SemanticAlgorithmConfig;
  generatedAt: string;
  expiresAt: string;
}

export interface SemanticCandidateMember {
  session: SessionRef;
  summaryVersion: string;
  summarySha256: string;
  lifecycle: SessionLifecycle;
  confidence: { score: number; version: string };
}

export interface SemanticCandidate {
  id: string;
  anchor: SessionRef;
  candidateFingerprint: string;
  confidence: { score: number; version: string };
  freshness: { through: string; generatedAt: string; expiresAt: string };
  members: readonly SemanticCandidateMember[];
}

export type SemanticRefusal =
  | "scope_incomplete"
  | "scope_limit"
  | "scope_invalid"
  | "foreign_scope_row"
  | "summary_invalid"
  | "embedding_invalid"
  | "embedding_missing"
  | "ambiguous_neighbor_tie"
  | "weak_cluster"
  | "group_limit"
  | "lineage_invalid"
  | "lineage_ambiguous"
  | "allocated_id_invalid";

export type SemanticEvaluationResult =
  | { ok: true; candidates: readonly SemanticCandidate[]; ungrouped: readonly SessionRef[] }
  | { ok: false; reason: SemanticRefusal };

export interface SemanticEngineDependencies {
  allocateId: (candidateFingerprint: string, ordinal: number) => string;
  digest?: (canonical: string) => string;
}

interface PreparedSession extends SemanticScopeSession {
  key: string;
  normalizedSummary: string;
  vector: readonly number[];
}

interface ScoredCluster {
  members: readonly PreparedSession[];
  memberScoresBps: ReadonlyMap<string, number>;
  groupScoreBps: number;
  candidateFingerprint: string;
}

const SHA256 = /^sha256:[0-9a-f]{64}$/u;
const SEMANTIC_ID = /^wg_semantic_[A-Za-z0-9_-]{1,200}$/u;
const ISO_INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$/u;
const CONTROL = /\p{Cc}/u;

const byteCompare = (left: string, right: string): number =>
  Buffer.compare(Buffer.from(left, "utf8"), Buffer.from(right, "utf8"));
const copySession = (session: SessionRef): SessionRef => ({ source: session.source, sessionId: session.sessionId });

export const semanticSessionKey = (session: SessionRef): string =>
  JSON.stringify([session.source, session.sessionId]);

/** Contract ordering is component-wise UTF-8, never the encoding of the tuple. */
export const compareSemanticSessions = (left: SessionRef, right: SessionRef): number =>
  byteCompare(left.source, right.source) || byteCompare(left.sessionId, right.sessionId);

const validId = (value: string): boolean => value.length > 0 && value.length <= 300;
const validTime = (value: string): boolean => ISO_INSTANT.test(value) && Number.isFinite(Date.parse(value));
const inBps = (value: number): boolean => Number.isInteger(value) && value >= 0 && value <= 10_000;

export function normalizeSemanticSummary(summary: string, maxCodePoints = 512): string | null {
  const nfc = summary.normalize("NFC");
  if (CONTROL.test(nfc)) return null;
  const normalized = nfc.trim();
  if (!normalized || [...normalized].length > maxCodePoints) return null;
  return normalized;
}

/** Integer cosine in basis points; no floating-point comparison decides an edge. */
export function quantizedCosineBps(left: readonly number[], right: readonly number[]): number | null {
  if (left.length === 0 || left.length !== right.length) return null;
  let dot = 0n;
  let leftNorm = 0n;
  let rightNorm = 0n;
  for (let index = 0; index < left.length; index += 1) {
    const l = left[index];
    const r = right[index];
    if (!Number.isSafeInteger(l) || !Number.isSafeInteger(r) || Math.abs(l) > 32_767 || Math.abs(r) > 32_767)
      return null;
    const lb = BigInt(l);
    const rb = BigInt(r);
    dot += lb * rb;
    leftNorm += lb * lb;
    rightNorm += rb * rb;
  }
  if (leftNorm === 0n || rightNorm === 0n) return null;
  const normProduct = leftNorm * rightNorm;
  const numerator = (dot < 0n ? -dot : dot) * 10_000n;
  const numeratorSquared = numerator * numerator;
  let low = 0n;
  let high = 10_000n;
  while (low < high) {
    const middle = (low + high + 1n) >> 1n;
    if (middle * middle * normProduct <= numeratorSquared) low = middle;
    else high = middle - 1n;
  }
  const halfway = 2n * low + 1n;
  const rounded = 4n * numeratorSquared >= halfway * halfway * normProduct ? low + 1n : low;
  const signed = dot < 0n ? -rounded : rounded;
  return Math.max(-10_000, Math.min(10_000, Number(signed)));
}

export const semanticSha256 = (canonical: string): string =>
  `sha256:${createHash("sha256").update(canonical, "utf8").digest("hex")}`;

const configIssue = (config: SemanticAlgorithmConfig): boolean =>
  !validId(config.version) || !Number.isInteger(config.dimensions) || config.dimensions < 1 || config.dimensions > 4_096 ||
  !Number.isInteger(config.neighborCount) || config.neighborCount < 1 || config.neighborCount > 64 ||
  !inBps(config.similarityFloorBps) || !inBps(config.diameterFloorBps) || !inBps(config.cohesionFloorBps) ||
  !inBps(config.memberScoreCapBps) || !inBps(config.lineageOverlapFloorBps) ||
  config.diameterFloorBps < config.similarityFloorBps || config.cohesionFloorBps < config.similarityFloorBps ||
  !Number.isInteger(config.maxEligibleSessions) || config.maxEligibleSessions < 2 || config.maxEligibleSessions > 200 ||
  !Number.isInteger(config.maxCandidateGroups) || config.maxCandidateGroups < 1 || config.maxCandidateGroups > 20 ||
  !Number.isInteger(config.maxPublishedGroups) || config.maxPublishedGroups < 1 ||
  config.maxPublishedGroups > config.maxCandidateGroups ||
  !Number.isInteger(config.maxGroupMembers) || config.maxGroupMembers < 2 || config.maxGroupMembers > 12 ||
  !Number.isInteger(config.maxSummaryCodePoints) || config.maxSummaryCodePoints < 1 || config.maxSummaryCodePoints > 512;

const prepare = (
  request: SemanticEvaluationRequest,
): { ok: true; sessions: PreparedSession[] } | { ok: false; reason: SemanticRefusal } => {
  const { scope, config } = request;
  if (configIssue(config) || !validId(scope.organization) || !validId(scope.workspace) ||
      !validId(scope.authorizedAudience) || !validId(scope.candidateGeneration) ||
      !validId(scope.authorizationRevision) || !validId(scope.eraseGeneration) ||
      !validTime(scope.through) || !validTime(request.generatedAt) || !validTime(request.expiresAt) ||
      Date.parse(request.generatedAt) < Date.parse(scope.through) || Date.parse(request.expiresAt) <= Date.parse(request.generatedAt))
    return { ok: false, reason: "scope_invalid" };
  if (!scope.complete || scope.eligibleCount !== scope.sessions.length) return { ok: false, reason: "scope_incomplete" };
  if (scope.sessions.length > config.maxEligibleSessions) return { ok: false, reason: "scope_limit" };

  const vectors = new Map<string, readonly number[]>();
  for (const embedded of request.embeddings) {
    const key = semanticSessionKey(embedded.session);
    if (vectors.has(key) || embedded.values.length !== config.dimensions ||
        embedded.values.some(value => !Number.isSafeInteger(value) || Math.abs(value) > 32_767))
      return { ok: false, reason: "embedding_invalid" };
    vectors.set(key, embedded.values);
  }

  const seen = new Set<string>();
  const candidateKeys = new Set<string>();
  const sessions: PreparedSession[] = [];
  for (const row of scope.sessions) {
    const key = semanticSessionKey(row.session);
    if (!validId(row.session.source) || !validId(row.session.sessionId) || seen.has(key))
      return { ok: false, reason: "scope_invalid" };
    seen.add(key);
    if (!row.authorized) return { ok: false, reason: "foreign_scope_row" };
    if (row.exactGroupId !== undefined) {
      if (!validId(row.exactGroupId)) return { ok: false, reason: "scope_invalid" };
      if (vectors.has(key)) return { ok: false, reason: "embedding_invalid" };
      continue;
    }
    const normalizedSummary = normalizeSemanticSummary(row.shortSummary, config.maxSummaryCodePoints);
    if (normalizedSummary === null || !validTime(row.summaryVersion) || !SHA256.test(row.summarySha256))
      return { ok: false, reason: "summary_invalid" };
    const vector = vectors.get(key);
    if (vector === undefined) return { ok: false, reason: "embedding_missing" };
    if (quantizedCosineBps(vector, vector) !== 10_000) return { ok: false, reason: "embedding_invalid" };
    candidateKeys.add(key);
    sessions.push({ ...row, key, normalizedSummary, vector });
  }
  if ([...vectors.keys()].some(key => !candidateKeys.has(key))) return { ok: false, reason: "embedding_invalid" };
  sessions.sort((left, right) => compareSemanticSessions(left.session, right.session));
  return { ok: true, sessions };
};

const compareSessionIndexes = (
  left: readonly number[],
  right: readonly number[],
  sessions: readonly PreparedSession[],
): number => {
  const sharedLength = Math.min(left.length, right.length);
  for (let index = 0; index < sharedLength; index += 1) {
    const comparison = compareSemanticSessions(sessions[left[index]!]!.session, sessions[right[index]!]!.session);
    if (comparison !== 0) return comparison;
  }
  return left.length - right.length;
};

const comparePreparedSessions = (
  left: readonly PreparedSession[],
  right: readonly PreparedSession[],
): number => {
  const sharedLength = Math.min(left.length, right.length);
  for (let index = 0; index < sharedLength; index += 1) {
    const comparison = compareSemanticSessions(left[index]!.session, right[index]!.session);
    if (comparison !== 0) return comparison;
  }
  return left.length - right.length;
};

const similarityMatrix = (sessions: readonly PreparedSession[]): number[][] | null => {
  const matrix = sessions.map(() => sessions.map(() => 10_000));
  for (let left = 0; left < sessions.length; left += 1) {
    for (let right = left + 1; right < sessions.length; right += 1) {
      const similarity = quantizedCosineBps(sessions[left]!.vector, sessions[right]!.vector);
      if (similarity === null) return null;
      matrix[left]![right] = similarity;
      matrix[right]![left] = similarity;
    }
  }
  return matrix;
};

const mutualGraph = (
  sessions: readonly PreparedSession[],
  similarities: readonly (readonly number[])[],
  config: SemanticAlgorithmConfig,
): { ok: true; edges: boolean[][] } | { ok: false; reason: SemanticRefusal } => {
  const nearest: Array<Set<number>> = [];
  for (let left = 0; left < sessions.length; left += 1) {
    const ranked = sessions.flatMap((session, right) => right === left ? [] : [{ right, session: session.session, score: similarities[left]![right]! }])
      .sort((a, b) => b.score - a.score || compareSemanticSessions(a.session, b.session));
    const boundary = ranked[config.neighborCount - 1];
    const after = ranked[config.neighborCount];
    if (boundary !== undefined && after !== undefined && boundary.score >= config.similarityFloorBps &&
        boundary.score === after.score)
      return { ok: false, reason: "ambiguous_neighbor_tie" };
    nearest.push(new Set(ranked.slice(0, config.neighborCount).map(item => item.right)));
  }
  const edges = sessions.map(() => sessions.map(() => false));
  for (let left = 0; left < sessions.length; left += 1) {
    for (let right = left + 1; right < sessions.length; right += 1) {
      if (similarities[left]![right]! >= config.similarityFloorBps && nearest[left]!.has(right) && nearest[right]!.has(left))
        edges[left]![right] = edges[right]![left] = true;
    }
  }
  return { ok: true, edges };
};

const connectedComponents = (edges: readonly (readonly boolean[])[]): number[][] => {
  const seen = new Set<number>();
  const components: number[][] = [];
  for (let start = 0; start < edges.length; start += 1) {
    if (seen.has(start)) continue;
    const pending = [start];
    const component: number[] = [];
    seen.add(start);
    while (pending.length) {
      const current = pending.shift()!;
      component.push(current);
      for (let next = 0; next < edges.length; next += 1) if (edges[current]![next] && !seen.has(next)) {
        seen.add(next);
        pending.push(next);
      }
    }
    components.push(component.sort((a, b) => a - b));
  }
  return components;
};

/** Deterministic complete-link refinement splits chains and oversize components. */
const refineComponent = (
  component: readonly number[],
  similarities: readonly (readonly number[])[],
  edges: readonly (readonly boolean[])[],
  sessions: readonly PreparedSession[],
  config: SemanticAlgorithmConfig,
): number[][] => {
  let clusters = component.map(member => [member]);
  for (;;) {
    let best: { left: number; right: number; floor: number; members: number[] } | undefined;
    for (let left = 0; left < clusters.length; left += 1) {
      for (let right = left + 1; right < clusters.length; right += 1) {
        const combined = [...clusters[left]!, ...clusters[right]!].sort((a, b) => a - b);
        if (combined.length > config.maxGroupMembers) continue;
        let linked = false;
        let floor = 10_000;
        for (const a of clusters[left]!) for (const b of clusters[right]!) {
          linked ||= edges[a]![b]!;
          floor = Math.min(floor, similarities[a]![b]!);
        }
        if (!linked || floor < config.diameterFloorBps) continue;
        if (best === undefined || floor > best.floor ||
            (floor === best.floor && compareSessionIndexes(combined, best.members, sessions) < 0))
          best = { left, right, floor, members: combined };
      }
    }
    if (best === undefined) return clusters.map(cluster => [...cluster].sort((a, b) => a - b));
    const merged = [...clusters[best.left]!, ...clusters[best.right]!].sort((a, b) => a - b);
    clusters = clusters.filter((_, index) => index !== best.left && index !== best.right);
    clusters.push(merged);
    clusters.sort((left, right) => compareSessionIndexes(left, right, sessions));
  }
};

const candidateCanonical = (
  request: SemanticEvaluationRequest,
  members: readonly PreparedSession[],
): string => JSON.stringify([
  "semantic-candidate/1",
  request.scope.organization,
  request.scope.workspace,
  request.scope.authorizedAudience,
  request.scope.candidateGeneration,
  request.scope.authorizationRevision,
  request.scope.eraseGeneration,
  request.scope.through,
  {
    version: request.config.version,
    dimensions: request.config.dimensions,
    neighborCount: request.config.neighborCount,
    similarityFloorBps: request.config.similarityFloorBps,
    diameterFloorBps: request.config.diameterFloorBps,
    cohesionFloorBps: request.config.cohesionFloorBps,
    memberScoreCapBps: request.config.memberScoreCapBps,
    lineageOverlapFloorBps: request.config.lineageOverlapFloorBps,
  },
  members.map(member => [
    member.session.source,
    member.session.sessionId,
    member.summaryVersion,
    member.summarySha256,
    member.normalizedSummary,
  ]),
]);

const scoreClusters = (
  request: SemanticEvaluationRequest,
  sessions: readonly PreparedSession[],
  similarities: readonly (readonly number[])[],
  edges: readonly (readonly boolean[])[],
  digest: (canonical: string) => string,
): { ok: true; clusters: ScoredCluster[] } | { ok: false; reason: SemanticRefusal } => {
  const refined = connectedComponents(edges).flatMap(component =>
    refineComponent(component, similarities, edges, sessions, request.config));
  const groups = refined.filter(component => component.length >= 2);
  if (groups.length > request.config.maxCandidateGroups || groups.length > request.config.maxPublishedGroups)
    return { ok: false, reason: "group_limit" };

  const clusters: ScoredCluster[] = [];
  const fingerprints = new Set<string>();
  for (const indexes of groups) {
    if (indexes.length > 2 && indexes.some(index => indexes.filter(other => other !== index && edges[index]![other]).length < 2))
      return { ok: false, reason: "weak_cluster" };
    let cohesion = 10_000;
    for (let left = 0; left < indexes.length; left += 1)
      for (let right = left + 1; right < indexes.length; right += 1)
        cohesion = Math.min(cohesion, similarities[indexes[left]!]![indexes[right]!]!);
    if (cohesion < request.config.cohesionFloorBps) return { ok: false, reason: "weak_cluster" };

    const medoid = [...indexes].sort((left, right) => {
      const leftTotal = indexes.reduce((total, other) => total + similarities[left]![other]!, 0);
      const rightTotal = indexes.reduce((total, other) => total + similarities[right]![other]!, 0);
      return rightTotal - leftTotal || compareSemanticSessions(sessions[left]!.session, sessions[right]!.session);
    })[0]!;
    const memberScoresBps = new Map<string, number>();
    for (const index of indexes)
      memberScoresBps.set(sessions[index]!.key, Math.min(request.config.memberScoreCapBps, similarities[medoid]![index]!));
    const groupScoreBps = Math.min(cohesion, ...memberScoresBps.values());
    const members = indexes.map(index => sessions[index]!).sort((a, b) => compareSemanticSessions(a.session, b.session));
    const candidateFingerprint = digest(candidateCanonical(request, members));
    if (!SHA256.test(candidateFingerprint) || fingerprints.has(candidateFingerprint))
      return { ok: false, reason: "scope_invalid" };
    fingerprints.add(candidateFingerprint);
    clusters.push({ members, memberScoresBps, groupScoreBps, candidateFingerprint });
  }
  clusters.sort((left, right) => right.groupScoreBps - left.groupScoreBps ||
    comparePreparedSessions(left.members, right.members));
  return { ok: true, clusters };
};

const overlapBps = (left: ReadonlySet<string>, right: ReadonlySet<string>): number => {
  const intersection = [...left].filter(key => right.has(key)).length;
  const union = new Set([...left, ...right]).size;
  return union === 0 ? 0 : Math.floor((intersection * 10_000) / union);
};

const assignLineage = (
  clusters: readonly ScoredCluster[],
  lineages: readonly SemanticLineage[],
  request: SemanticEvaluationRequest,
  allocateId: SemanticEngineDependencies["allocateId"],
): { ok: true; candidates: readonly SemanticCandidate[] } | { ok: false; reason: SemanticRefusal } => {
  const active = lineages.filter(lineage => lineage.active);
  const reservedIds = new Set<string>();
  const anchors = new Set<string>();
  for (const lineage of lineages) {
    const anchor = semanticSessionKey(lineage.anchor);
    const members = lineage.members.map(semanticSessionKey);
    if (!SEMANTIC_ID.test(lineage.id) || reservedIds.has(lineage.id) || lineage.members.length < 2 ||
        new Set(members).size !== members.length || !members.includes(anchor) || (lineage.active && anchors.has(anchor)))
      return { ok: false, reason: "lineage_invalid" };
    reservedIds.add(lineage.id);
    if (lineage.active) anchors.add(anchor);
  }

  const assigned = new Set<string>();
  const candidates: SemanticCandidate[] = [];
  for (let ordinal = 0; ordinal < clusters.length; ordinal += 1) {
    const cluster = clusters[ordinal]!;
    const memberKeys = new Set(cluster.members.map(member => member.key));
    const matches = active.flatMap(lineage => {
      const anchor = semanticSessionKey(lineage.anchor);
      if (!memberKeys.has(anchor) || assigned.has(lineage.id)) return [];
      const score = overlapBps(memberKeys, new Set(lineage.members.map(semanticSessionKey)));
      return score >= request.config.lineageOverlapFloorBps ? [{ lineage, score }] : [];
    }).sort((a, b) => b.score - a.score || byteCompare(a.lineage.id, b.lineage.id));
    if (matches.length > 1 && matches[0]!.score === matches[1]!.score)
      return { ok: false, reason: "lineage_ambiguous" };
    const inherited = matches[0]?.lineage;
    const id = inherited?.id ?? allocateId(cluster.candidateFingerprint, ordinal);
    if (!SEMANTIC_ID.test(id) || assigned.has(id) || (inherited === undefined && reservedIds.has(id)))
      return { ok: false, reason: "allocated_id_invalid" };
    assigned.add(id);
    const anchor = Object.freeze(copySession(inherited?.anchor ?? cluster.members[0]!.session));
    const members = Object.freeze(cluster.members.map(member => Object.freeze({
      session: Object.freeze(copySession(member.session)),
      summaryVersion: member.summaryVersion,
      summarySha256: member.summarySha256,
      lifecycle: member.lifecycle,
      confidence: Object.freeze({
        score: cluster.memberScoresBps.get(member.key)! / 10_000,
        version: request.config.version,
      }),
    })));
    candidates.push(Object.freeze({
      id,
      anchor,
      candidateFingerprint: cluster.candidateFingerprint,
      confidence: Object.freeze({ score: cluster.groupScoreBps / 10_000, version: request.config.version }),
      freshness: Object.freeze({
        through: request.scope.through,
        generatedAt: request.generatedAt,
        expiresAt: request.expiresAt,
      }),
      members,
    }));
  }
  return { ok: true, candidates: Object.freeze(candidates) };
};

export function evaluateSemanticScope(
  request: SemanticEvaluationRequest,
  dependencies: SemanticEngineDependencies,
): SemanticEvaluationResult {
  const prepared = prepare(request);
  if (!prepared.ok) return prepared;
  const similarities = similarityMatrix(prepared.sessions);
  if (similarities === null) return { ok: false, reason: "embedding_invalid" };
  const graph = mutualGraph(prepared.sessions, similarities, request.config);
  if (!graph.ok) return graph;
  const scored = scoreClusters(request, prepared.sessions, similarities, graph.edges, dependencies.digest ?? semanticSha256);
  if (!scored.ok) return scored;
  const lineage = assignLineage(scored.clusters, request.priorLineages, request, dependencies.allocateId);
  if (!lineage.ok) return lineage;
  const grouped = new Set(lineage.candidates.flatMap(candidate => candidate.members.map(member => semanticSessionKey(member.session))));
  return {
    ok: true,
    candidates: lineage.candidates,
    ungrouped: Object.freeze(prepared.sessions.filter(session => !grouped.has(session.key))
      .map(session => Object.freeze(copySession(session.session)))),
  };
}

export function semanticCandidateToV2Group(candidate: SemanticCandidate): SemanticWorkGroupV2 {
  const evidence = candidate.members.map(member => ({
    kind: "recorded_summary" as const,
    session: member.session,
    summaryVersion: member.summaryVersion,
    summarySha256: member.summarySha256,
    candidateFingerprint: candidate.candidateFingerprint,
  }));
  return {
    id: candidate.id,
    kind: "semantic",
    evidence,
    outcome: { state: "unknown", reason: null, evidence: [] },
    decisions: [],
    ownerSessions: [],
    state: "unknown",
    memberCount: candidate.members.length,
    members: candidate.members.map((member, index) => ({
      session: member.session,
      displayName: null,
      registrationRef: null,
      membershipEvidence: [evidence[index]!],
      role: "unknown",
      presence: null,
      lifecycle: member.lifecycle,
      outcome: "unknown",
      humanDecision: "unknown",
      membershipOrigin: "semantic",
      confidence: member.confidence,
    })),
    edges: [],
    pullRequests: [],
    confidence: candidate.confidence,
    freshness: candidate.freshness,
  };
}
