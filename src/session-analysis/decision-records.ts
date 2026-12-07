/**
 * Relayfacts, the extractor (docs/relayfacts.md): the decisions of one completed
 * session analysis become decision records with evidence, written through
 * sessions.relayfacts_insert_v1 (migration 20261105062080).
 *
 * Off unless SUMMARY_DECISION_RECORDS_ENABLED is exactly "true". Off, the analysis tick gets no
 * sink: no extractor call, no database call, no log line.
 *
 * Pure apart from the sink. Reads only the decisions (`understanding.decisions`), the evidence
 * references' id, source, session id and order, and `metrics.filesChanged` paths. The references'
 * `summary` and `detail` (transcript excerpts) are never read. A decision whose text the scrubber
 * would change in any way is not recorded at all, so no stored string ever holds a redaction or a
 * secret-like value. Whitespace (including line breaks) collapses to one space.
 */
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { AdvisorDirtyMarker } from "../shared/advisor-dirty-marker.ts";
import { cutAt } from "../bob-costas/summarizer.ts";
import { scrubText } from "../shared/vendor.ts";
import type { SessionAnalysisSnapshot } from "./engine/session-analysis-result.ts";
import type { AnalysisJob, AnalysisJobOutput } from "./processor.ts";

export const DECISION_TITLE_MAX = 200;
export const DECISION_STATEMENT_MAX = 1000;
export const DECISION_CLAIM_MAX = 300;
/** Per call of relayfacts_insert_v1. */
export const DECISION_BATCH_MAX = 100;
/** Evidence rows per record and call. */
export const DECISION_EVIDENCE_MAX = 10;
const TOPIC_MAX = 64;
const SESSION_ID_MAX = 512;
const TURN_MAX = 1_000_000;
const SOURCE = /^[a-z][a-z0-9_-]{0,31}$/u;
const GITHUB_REF =
  /https:\/\/github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+\/(?:commit\/[0-9a-f]{7,40}|pull\/[0-9]{1,10}|issues\/[0-9]{1,10})(?![A-Za-z0-9_/-]|\.[A-Za-z0-9])/u;
/** Directory names a repository's code usually sits under; an absolute path is anchored at the first one. */
const SOURCE_ROOTS = new Set(["src", "packages", "apps", "lib", "libs", "services", "crates", "cmd", "internal", "scripts", "docs", "supabase", "flows", "test", "tests", "e2e", "infra"]);

/** SUMMARY_DECISION_RECORDS_ENABLED, "true" only. */
export function decisionRecordsEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return env.SUMMARY_DECISION_RECORDS_ENABLED === "true";
}

export interface DecisionEvidence {
  source: string;
  session_id: string;
  turn_start: number;
  turn_end: number;
  claim: string;
  ref: string | null;
  /** Latest event time covered by the analysis that produced this evidence; absent on legacy writers. */
  covered_through?: string;
  /** Source-owned stamp attesting that covered_through is a complete prefix, not only a maximum event time. */
  coverage_source_stamp?: string;
  /** Fenced pointer-set revision processed by that analysis; paired with covered_through. */
  coverage_source_revision?: string;
}

export interface DecisionRecordInput {
  topic: string;
  title: string;
  statement: string;
  status: "decided";
  evidence: DecisionEvidence[];
}

const collapse = (text: string) => text.replace(/\s+/gu, " ").trim();

/** The same normalization as the table's title_key: lowercase, whitespace collapsed, trailing punctuation removed. */
export function decisionTitleKey(title: string): string {
  return collapse(title.toLowerCase()).replace(/[\p{P}\p{S}\s]+$/u, "");
}

/** True when the scrubber leaves `text` exactly as it is (and does not refuse it). */
function scrubClean(text: string): boolean {
  try {
    return scrubText(text) === text;
  } catch {
    return false;
  }
}

/**
 * The topic slug: the first two directory segments of the most-edited file, relative to the
 * repository. A relative path starts at its first segment; an absolute one at its first known
 * source root (src, packages, ...), so no home directory or user name becomes a topic. Else "general".
 */
export function decisionTopic(files: readonly { path: string; editCount: number }[]): string {
  let best: { path: string; editCount: number } | undefined;
  for (const file of files) if (!best || file.editCount > best.editCount) best = file;
  if (!best) return "general";
  const raw = best.path.replace(/\\/gu, "/");
  const absolute = /^(?:\/|~|[A-Za-z]:\/)/u.test(raw);
  let parts = raw.split("/").filter((p) => p !== "" && p !== ".");
  if (parts.some((p) => p === ".." || p === "~")) return "general";
  if (absolute) {
    const root = parts.findIndex((p) => SOURCE_ROOTS.has(p.toLowerCase()));
    if (root < 0) return "general";
    parts = parts.slice(root);
  }
  // Directories only: the file name is never part of the topic.
  const dirs = parts.slice(0, -1).slice(0, 2);
  const slug = dirs
    .join("-")
    .toLowerCase()
    .replace(/[^a-z0-9-]+/gu, "-")
    .replace(/-{2,}/gu, "-")
    .replace(/^-+|-+$/gu, "");
  const cut = slug.slice(0, TOPIC_MAX).replace(/-+$/u, "");
  return /^[a-z0-9][a-z0-9-]{0,63}$/u.test(cut) ? cut : "general";
}

/** The first sentence, at most 200 characters, never empty. */
function firstSentence(text: string): string {
  const match = /^(.+?[.!?])(?=\s|$)/u.exec(text);
  return cutAt(match ? match[1]! : text, DECISION_TITLE_MAX).trim();
}

/** A cited reference, as far as the extractors read it (never its summary or detail). */
export interface CitedReference {
  source: string;
  sessionId: string;
  /** 0-based position among the snapshot's references of the same session. */
  index: number;
  kind: string | null;
  at: string | null;
}

/** Each reference id's source, session, per-session position, kind and time (first occurrence wins). */
export function referencePositions(snapshot: SessionAnalysisSnapshot): Map<string, CitedReference> {
  const position = new Map<string, CitedReference>();
  const perSession = new Map<string, number>();
  for (const reference of snapshot.evidence?.references ?? []) {
    const index = perSession.get(reference.sessionId) ?? 0;
    perSession.set(reference.sessionId, index + 1);
    if (!position.has(reference.id))
      position.set(reference.id, {
        source: reference.source,
        sessionId: reference.sessionId,
        index,
        kind: typeof reference.kind === "string" ? reference.kind : null,
        at: typeof reference.at === "string" ? reference.at : null,
      });
  }
  return position;
}

/** One claim cut to the record bounds: its text, its evidence rows, and the references those rows cite. */
export interface ClaimCut {
  title: string;
  statement: string;
  spans: DecisionEvidence[];
  cited: CitedReference[];
}

/**
 * The shared rules for every recorded claim: confidence high or medium, text present, the whole text
 * and every stored cut scrub-clean, and at least one usable cited reference (one evidence row per
 * cited session, at most 10). Null when the claim is not recorded.
 */
export function cutClaim(
  claim: { text?: unknown; evidenceIds?: readonly string[]; confidence?: unknown },
  position: ReadonlyMap<string, CitedReference>,
): ClaimCut | null {
  if (claim.confidence !== "high" && claim.confidence !== "medium") return null;
  if (typeof claim.text !== "string") return null;
  const statementFull = collapse(claim.text);
  if (!statementFull) return null;
  const statement = cutAt(statementFull, DECISION_STATEMENT_MAX).trim();
  const title = firstSentence(statement);
  const text = cutAt(statement, DECISION_CLAIM_MAX).trim();
  // The whole text and every stored cut must pass the scrubber unchanged.
  if (![statementFull, statement, title, text].every(scrubClean)) return null;
  const refMatch = GITHUB_REF.exec(statementFull);
  const ref = refMatch && refMatch[0].length <= 500 ? refMatch[0] : null;
  // One evidence row per cited session: its lowest and highest cited position.
  const spans = new Map<string, DecisionEvidence>();
  const cited: CitedReference[] = [];
  for (const id of claim.evidenceIds ?? []) {
    const at = position.get(id);
    if (!at) continue;
    if (!SOURCE.test(at.source)) continue;
    if (!at.sessionId || at.sessionId.length > SESSION_ID_MAX || /[\r\n]/u.test(at.sessionId)) continue;
    if (at.index > TURN_MAX) continue;
    const key = `${at.source}\u0000${at.sessionId}`;
    const span = spans.get(key);
    if (span) {
      span.turn_start = Math.min(span.turn_start, at.index);
      span.turn_end = Math.max(span.turn_end, at.index);
      cited.push(at);
    } else if (spans.size < DECISION_EVIDENCE_MAX) {
      spans.set(key, { source: at.source, session_id: at.sessionId, turn_start: at.index, turn_end: at.index, claim: text, ref });
      cited.push(at);
    }
  }
  if (spans.size === 0) return null;
  return { title, statement, spans: [...spans.values()], cited };
}

/**
 * Adds `spans` to `existing`: at most one evidence row per session per record in a batch (a
 * second claim with the same title widens that session's span instead of adding a row for a
 * shifted range), at most 10 rows.
 */
export function mergeSpans(existing: DecisionEvidence[], spans: readonly DecisionEvidence[]): void {
  for (const span of spans) {
    const same = existing.find((e) => e.source === span.source && e.session_id === span.session_id);
    if (same) {
      same.turn_start = Math.min(same.turn_start, span.turn_start);
      same.turn_end = Math.max(same.turn_end, span.turn_end);
    } else if (existing.length < DECISION_EVIDENCE_MAX) {
      existing.push(span);
    }
  }
}

/**
 * The decision records of one analysis snapshot, for the job's own workspace. Only decisions
 * with high or medium confidence and at least one cited reference; at most 100 records of at
 * most 10 evidence rows, and at most one evidence row per session per record. Two decisions with
 * the same topic and title key become one record. Dedupe is per batch here and on the exact
 * (source, session, range) in relayfacts_insert_v1, so a re-analysis whose spans shift can
 * still add rows (up to the 50-row cap), and reworded titles give a new record
 * (docs/relayfacts.md, Deduplication limits).
 */
export function extractDecisionRecords(snapshot: SessionAnalysisSnapshot): DecisionRecordInput[] {
  const position = referencePositions(snapshot);
  const topic = decisionTopic(snapshot.metrics?.filesChanged ?? []);
  const records = new Map<string, DecisionRecordInput>();
  for (const decision of snapshot.understanding?.decisions ?? []) {
    if (records.size >= DECISION_BATCH_MAX) break;
    const cut = cutClaim(decision, position);
    if (!cut) continue;
    const dedupe = `${topic}\u0000${decisionTitleKey(cut.title)}`;
    const existing = records.get(dedupe);
    if (existing) {
      mergeSpans(existing.evidence, cut.spans);
      continue;
    }
    records.set(dedupe, { topic, title: cut.title, statement: cut.statement, status: "decided", evidence: cut.spans });
  }
  return [...records.values()];
}

/**
 * The snapshot's honest analysis-coverage boundary. The cursor is usable only when a full hydration provides a
 * source-owned stamp for its complete prefix and the successfully completed job names the same fenced pointer-set
 * generation. A partial hydration's last event is only a maximum over what happened to arrive, so it is never
 * stamped. Missing, fractional, future, or otherwise invalid proof is omitted: the live advisor then caps a
 * proposed HIGH rather than guessing currentness. Proof is attached only to the analysed root session; references
 * to related sessions were not independently analysed by this job.
 */
export function stampEvidenceCoverage<T extends { evidence: DecisionEvidence[] }>(
  records: readonly T[],
  snapshot: SessionAnalysisSnapshot,
  sourceRevision?: string,
): T[] {
  const raw = snapshot.evidence?.indexedThroughMs;
  const sourceStamp = snapshot.evidence?.sourceStamp;
  const analyzedAt = Date.parse(snapshot.analyzedAt);
  const cursor = Number.isSafeInteger(raw) && raw! >= 0 && Number.isFinite(analyzedAt) && raw! <= analyzedAt
    && snapshot.evidence?.capability === "full" && snapshot.evidence?.discoveryState === "complete"
    && typeof sourceStamp === "string" && sourceStamp.length > 0 && sourceStamp.length <= 2_048 && !/[\r\n]/u.test(sourceStamp)
    && typeof sourceRevision === "string" && /^[0-9a-f]{64}$/.test(sourceRevision)
    ? new Date(raw!).toISOString()
    : null;
  return records.map((record) => ({
    ...record,
    evidence: record.evidence.map((e) => ({
      ...e,
      ...(cursor !== null && e.source === snapshot.source && e.session_id === snapshot.sessionId
        ? { covered_through: cursor, coverage_source_stamp: sourceStamp, coverage_source_revision: sourceRevision }
        : {}),
    })),
  }));
}

export interface DecisionRecordsWrite {
  inserted: number;
  merged: number;
  evidence_added: number;
}

/** Writes one workspace's records; nothing is called for an empty list. */
export type DecisionRecordsSink = (
  scope: { orgId: string; workspaceId: string },
  records: DecisionRecordInput[],
) => Promise<DecisionRecordsWrite | null>;

/** The sink over the worker's HoopDb connection (service_role or the runtime role). */
export function postgresDecisionRecordsSink(db: SqlExecutor, markAdvisorDirty?: AdvisorDirtyMarker): DecisionRecordsSink {
  return async (scope, records) => {
    if (records.length === 0) return null;
    const { rows } = await db.query<DecisionRecordsWrite>(
      "SELECT inserted, merged, evidence_added FROM sessions.relayfacts_insert_v1($1, $2, $3::jsonb)",
      [scope.orgId, scope.workspaceId, JSON.stringify(records)],
    );
    if (rows[0]) markAdvisorDirty?.(scope);
    return rows[0] ?? null;
  };
}

/** Extract and write; returns the number of records sent (0 = nothing written, no call). */
export async function recordDecisions(
  sink: DecisionRecordsSink,
  scope: { orgId: string; workspaceId: string },
  snapshot: SessionAnalysisSnapshot,
  sourceRevision?: string,
): Promise<number> {
  const records = stampEvidenceCoverage(extractDecisionRecords(snapshot), snapshot, sourceRevision);
  if (records.length === 0) return 0;
  await sink(scope, records);
  return records.length;
}

/**
 * The analysis tick's completion hook: records the decisions of a job that has just completed,
 * in that job's own workspace. Counts `decision_records` (records sent), `decision_records_fenced`
 * (the batch was refused with RH016: a reference to an erased, fenced session; the whole batch is
 * lost, see docs/relayfacts.md, Retention) and `decision_records_failed` (any other failure);
 * never throws, never logs.
 */
export function decisionRecordsHook(
  sink: DecisionRecordsSink,
  counts: Record<string, number>,
): (job: AnalysisJob, output: AnalysisJobOutput) => Promise<void> {
  return async (job, output) => {
    try {
      const sent = await recordDecisions(sink, { orgId: job.orgId, workspaceId: job.workspaceId }, output.result.analysis, job.sourceRevision);
      counts.decision_records = (counts.decision_records ?? 0) + sent;
    } catch (e) {
      const key = (e as { code?: unknown } | null)?.code === "RH016" ? "decision_records_fenced" : "decision_records_failed";
      counts[key] = (counts[key] ?? 0) + 1;
    }
  };
}
