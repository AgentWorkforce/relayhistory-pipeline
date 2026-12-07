/**
 * One advisor scan (docs/coordination-live-advisories.md, "Detection"): candidate lanes from the
 * session directory, facts through a CoordinationBackend, the detector, the rubric, the limits, the
 * writes and the HIGH DMs. Writes go only through sessions.coordination_advisories_upsert_v1,
 * _mark_delivered_v1 and _sweep_v1 (supabase/migrations/20261105062000_coordination_advisories.sql).
 * Before writing, it seeds the limits from _recent_v1 (20261105062070) so the cooldown and cap survive a
 * restart. It reads no transcript body.
 */
import { detectCoordination } from "../../packages/coordination-detect/src/index.ts";
import type { CoordinationBackend } from "../session-read-api/coordination-backend.ts";
import type { Directory, DirectoryListRow } from "../session-read-api/directory.ts";
import type { SqlQuery } from "../session-read-api/liveness.ts";
import { errorFields, log } from "../shared/log.ts";
import { sessionIntelControls, type SessionIntelControls } from "../shared/session-intel-controls.ts";
import type { RelaySender } from "./relay-sender.ts";
import {
  ADVISOR_DETECTOR_PARAMS, AdvisorLimits, CANDIDATE_WINDOW_MS, highAdvisories, lowAdvisories, orderAdvisories,
  pairKey, refKey, truncatedStreams, type Advisory, type CandidateLane, type CooldownSource, type RecentAdvisory, type SessionRef,
} from "./rubric.ts";
import {
  CLAIMS_LIMIT, CLAIMS_SQL, claimsSince, liveConflictAdvisories, liveSessions, mergeConflicts, parseClaimRows,
  type ClaimRow, type ConflictAdvisory, type LiveConflictBounds,
} from "./conflicts.ts";
import { conflictExcerpts } from "./excerpts.ts";
import { advisoryMessage } from "./template.ts";
import { dirtyWorkspaceScanner } from "./dirty-workspaces.ts";

/** Directory rows read per scan; more is logged and the newest are kept. */
export const CANDIDATE_LIMIT = 2_000;
/** Directory rows read per workspace per scan, so one busy tenant cannot starve the others. */
export const CANDIDATES_PER_WORKSPACE = 200;
/** The 062000 table's bounds: artifact 1..512 characters, evidence::text at most 4096. */
export const ARTIFACT_MAX_CHARS = 512;
export const EVIDENCE_TEXT_MAX = 4_096;
export const FACTS_TIMEOUT_MS = 30_000;
export const DETECTOR_LIMIT = 500;
export const SWEEP_EVERY_MS = 60 * 60 * 1_000;

const PARENTS_SQL = `ARRAY(SELECT DISTINCT r.parent_session_id
           FROM sessions.session_directory_relationships AS r
          WHERE r.org_id = d.org_id AND r.workspace_id = d.workspace_id AND r.harness = d.harness
            AND r.child_session_id = d.session_id
          ORDER BY 1 LIMIT 64)`;

/**
 * Live (not deleted) directory sessions active since $1, with a project, in the allowed workspaces ($3: an
 * array of workspace ids, or NULL for "*"). At most $4 per workspace, newest first; $2 = overall limit.
 */
export const CANDIDATES_SQL = `SELECT d.org_id, d.workspace_id, d.harness, d.session_id, d.project_id, d.git_repo,
       d.short_summary, d.last_activity_at, ${PARENTS_SQL} AS parent_session_ids
  FROM (SELECT s.org_id, s.workspace_id, s.harness, s.session_id, s.project_id, s.git_repo, s.short_summary, s.last_activity_at,
               row_number() OVER (PARTITION BY s.org_id, s.workspace_id
                                  ORDER BY s.last_activity_at DESC, s.harness, s.session_id) AS rn
          FROM sessions.session_directory AS s
         WHERE s.deleted_at IS NULL AND s.project_id IS NOT NULL AND s.last_activity_at >= $1
           AND ($3::text[] IS NULL OR s.workspace_id = ANY ($3::text[]))) AS d
 WHERE d.rn <= $4
 ORDER BY d.last_activity_at DESC, d.org_id, d.workspace_id, d.harness, d.session_id
 LIMIT $2`;

/** One tenant, served by the existing live directory workspace/recency index. */
export const WORKSPACE_CANDIDATES_SQL = `SELECT d.org_id, d.workspace_id, d.harness, d.session_id, d.project_id, d.git_repo,
       d.short_summary, d.last_activity_at, ${PARENTS_SQL} AS parent_session_ids
  FROM sessions.session_directory AS d
 WHERE d.org_id = $1 AND d.workspace_id = $2 AND d.deleted_at IS NULL
   AND d.project_id IS NOT NULL AND d.last_activity_at >= $3
 ORDER BY d.last_activity_at DESC, d.harness, d.session_id
 LIMIT $4`;

/** The directory rows normalizeCoordinationFacts reads (git_repo, branch, title, parents, times). */
export const DIRECTORY_KEYS_SQL = `SELECT d.org_id, d.workspace_id, d.harness, d.session_id, d.created_at, d.last_activity_at,
       d.title, d.project_id, d.git_repo, d.git_branch, d.short_summary, ${PARENTS_SQL} AS parent_session_ids
  FROM sessions.session_directory AS d
  JOIN unnest($3::text[], $4::text[]) AS k(h, s) ON d.harness = k.h AND d.session_id = k.s
 WHERE d.org_id = $1 AND d.workspace_id = $2 AND d.deleted_at IS NULL`;

export const UPSERT_SQL = "SELECT inserted, upgraded, skipped FROM sessions.coordination_advisories_upsert_v1($1, $2, $3::jsonb)";
/** 20261105062220: the instance writer (COORDINATION_ADVISOR_INCARNATION_ENABLED). Same arguments and counts as v1. */
export const UPSERT_V2_SQL = "SELECT inserted, upgraded, skipped FROM sessions.coordination_advisories_upsert_v2($1, $2, $3::jsonb)";
export const MARK_DELIVERED_SQL = "SELECT sessions.coordination_advisories_mark_delivered_v1($1, $2, $3, $4, $5) AS matched";
export const SWEEP_SQL = "SELECT expired, deleted FROM sessions.coordination_advisories_sweep_v1()";
export const RECENT_SQL = `SELECT row_kind, harness, session_id, peer_harness, peer_session_id, urgency, latest_at, sent_last_hour
  FROM sessions.coordination_advisories_recent_v1($1, $2, $3)`;
/** Prepared migration 20261206213000: source-backed revisions for live coverage proof, at most 200 refs. */
export const ANALYSIS_REVISIONS_SQL = `SELECT source, session_id, source_revision
  FROM sessions.coordination_advisor_analysis_revisions_v1($1, $2, $3::jsonb)`;

const iso = (v: Date | string) => v instanceof Date ? v.toISOString() : new Date(v).toISOString();

function candidateLane(r: Record<string, unknown>): CandidateLane {
  return {
    orgId: r.org_id as string, workspaceId: r.workspace_id as string, harness: r.harness as string,
    sessionId: r.session_id as string, projectId: (r.project_id as string | null) ?? null,
    repo: (r.git_repo as string | null) ?? null, parentSessionIds: ((r.parent_session_ids as string[] | null) ?? []).filter(Boolean),
    shortSummary: (r.short_summary as string | null) ?? null, lastActivityAt: iso(r.last_activity_at as Date | string),
  };
}

/** The worker's Directory: only `list` by session keys, the one call readFacts makes. */
export function workerDirectory(db: SqlQuery): Directory {
  const unsupported = () => { throw new Error("coordination advisor directory: only keyed list is supported"); };
  return {
    async list(orgId, workspaceId, args) {
      const keys = args.sessionKeys ?? [];
      if (!keys.length) return [];
      const { rows } = await db.query<Record<string, unknown>>(DIRECTORY_KEYS_SQL,
        [orgId, workspaceId, keys.map((k) => k.harness), keys.map((k) => k.sessionId)]);
      return rows.map((r): DirectoryListRow => ({
        org_id: r.org_id as string, workspace_id: r.workspace_id as string, harness: r.harness as string,
        session_id: r.session_id as string, created_at: r.created_at as Date, last_activity_at: r.last_activity_at as Date,
        title: (r.title as string | null) ?? null, task_title: null, agent_names: null,
        project_id: (r.project_id as string | null) ?? null, project_key: null, project_key_method: null,
        git_repo: (r.git_repo as string | null) ?? null, git_branch: (r.git_branch as string | null) ?? null,
        initial_commit: null, originator: null, agent_version: null, models: null, state: null,
        event_count: 0, input_tokens: 0, output_tokens: 0, cost_usd_micros: null, machine_ids: null, user_ids: null,
        parent_session_ids: (r.parent_session_ids as string[] | null) ?? [], child_session_count: 0,
        short_summary: (r.short_summary as string | null) ?? null, short_summary_generated_at: null,
        catalog_projected_at: null, projected_at: null,
      }));
    },
    activity: unsupported, query: unsupported, queryActivity: unsupported,
  };
}

export interface UpsertResult { inserted: number; upgraded: number; skipped: number }
export interface AdvisoryRowInput {
  advisory_id: string; harness: string; session_id: string; peer_harness: string; peer_session_id: string;
  urgency: "high" | "low"; kind: string; artifact: string; evidence: Advisory["evidence"];
}

/** Everything the scan reads from and writes to Postgres. */
export interface AdvisorStore {
  controls(orgId: string, workspaceId: string): Promise<SessionIntelControls>;
  /** `workspaces` null: every workspace ("*"). */
  candidates(since: Date, limit: number, workspaces: string[] | null): Promise<CandidateLane[]>;
  directory(): Directory;
  upsert(orgId: string, workspaceId: string, row: AdvisoryRowInput): Promise<UpsertResult>;
  markDelivered(orgId: string, workspaceId: string, advisoryId: string, recipient: SessionRef): Promise<boolean>;
  sweep(): Promise<{ expired: number; deleted: number }>;
  /** Durable cooldown and cap state for one tenant (062070). */
  recent(orgId: string, workspaceId: string, pairSince: Date): Promise<RecentAdvisory[]>;
  /**
   * The workspace's current claims and decisions (062150 relayfacts_claims_v1), for the conflict rows. Called only
   * with SESSION_INTEL_CONFLICTS_ENABLED and the `conflicts` control on; a store without it skips conflicts.
   */
  claims?(orgId: string, workspaceId: string, since: Date, limit: number): Promise<ClaimRow[]>;
  /** Current fenced pointer-set revision for each conflict candidate (20261206213000). */
  analysisRevisions?(orgId: string, workspaceId: string, refs: readonly SessionRef[]): Promise<ReadonlyMap<string, string | null>>;
}

/** `incarnation` (COORDINATION_ADVISOR_INCARNATION_ENABLED): upsert through 062220's v2; otherwise 062000's v1, as before. */
export function sqlAdvisorStore(db: SqlQuery, opts: { incarnation?: boolean } = {}): AdvisorStore {
  const controls = sessionIntelControls(db);
  const upsertSql = opts.incarnation === true ? UPSERT_V2_SQL : UPSERT_SQL;
  return {
    controls: (orgId, workspaceId) => controls.read(orgId, workspaceId),
    async candidates(since, limit, workspaces) {
      const { rows } = await db.query<Record<string, unknown>>(CANDIDATES_SQL, [since, limit, workspaces, CANDIDATES_PER_WORKSPACE]);
      return rows.map(candidateLane);
    },
    directory: () => workerDirectory(db),
    async upsert(orgId, workspaceId, row) {
      const { rows } = await db.query<{ inserted: number; upgraded: number; skipped: number }>(upsertSql,
        [orgId, workspaceId, JSON.stringify([row])]);
      const r = rows[0];
      return { inserted: Number(r?.inserted ?? 0), upgraded: Number(r?.upgraded ?? 0), skipped: Number(r?.skipped ?? 0) };
    },
    async markDelivered(orgId, workspaceId, advisoryId, recipient) {
      const { rows } = await db.query<{ matched: boolean }>(MARK_DELIVERED_SQL,
        [orgId, workspaceId, advisoryId, recipient.harness, recipient.sessionId]);
      return rows[0]?.matched === true;
    },
    async sweep() {
      const { rows } = await db.query<{ expired: number; deleted: number }>(SWEEP_SQL);
      return { expired: Number(rows[0]?.expired ?? 0), deleted: Number(rows[0]?.deleted ?? 0) };
    },
    async claims(orgId, workspaceId, since, limit) {
      const { rows } = await db.query<Record<string, unknown>>(CLAIMS_SQL, [orgId, workspaceId, since, limit]);
      return parseClaimRows(rows);
    },
    async analysisRevisions(orgId, workspaceId, refs) {
      const { rows } = await db.query<{ source: string; session_id: string; source_revision: string | null }>(ANALYSIS_REVISIONS_SQL,
        [orgId, workspaceId, JSON.stringify(refs.map((r) => ({ source: r.harness, session_id: r.sessionId })))]);
      return new Map(rows.map((r) => [refKey({ harness: r.source, sessionId: r.session_id }), r.source_revision]));
    },
    async recent(orgId, workspaceId, pairSince) {
      const { rows } = await db.query<Record<string, unknown>>(RECENT_SQL, [orgId, workspaceId, pairSince]);
      const ms = (v: unknown) => new Date(v as Date | string).getTime();
      return rows.map((r): RecentAdvisory => {
        const recipient = { harness: String(r.harness), sessionId: String(r.session_id) };
        return r.row_kind === "pair"
          ? { kind: "pair", recipient, peer: { harness: String(r.peer_harness), sessionId: String(r.peer_session_id) },
              urgency: r.urgency === "high" ? "high" : "low", latestAt: ms(r.latest_at) }
          : { kind: "recipient", recipient, latestAt: ms(r.latest_at), sentLastHour: Number(r.sent_last_hour ?? 0) };
      });
    },
  };
}

export interface ScanDeps {
  store: AdvisorStore;
  backend: CoordinationBackend;
  limits: AdvisorLimits;
  /** The routes' canary allowlist (READ_API_DIRECTORY_WORKSPACES): only these workspaces are scanned. */
  workspaces: ReadonlySet<string> | "*";
  /** Absent: DMs are off; HIGH rows stay pending for the pull path. */
  sender?: RelaySender;
  /** SESSION_INTEL_CONFLICTS_ENABLED. Absent or false: the scan is exactly as before (no claims read, no conflict code). */
  conflicts?: boolean;
  /** Overrides the live conflict path's CPU bounds (tests). */
  conflictBounds?: LiveConflictBounds;
}

export interface ScanStats {
  candidates: number; workspaces: number; findings: number; written: number; existing: number;
  cooldown: number; capped: number; dmSent: number; dmFailed: number; truncated: number; failed: number;
  /** Rows the database refused (a data or constraint error); the scan goes on with the next row. */
  rejected: number;
  /** Conflicts on only: conflict advisories found, and workspaces whose conflicts were skipped (fail-open). */
  conflicts?: number;
  conflictsSkipped?: number;
  /** Conflicts on only: live HIGH rows capped to LOW because one side's claims were not provably current. */
  capAMiss?: number;
  capAStale?: number;
  capCMiss?: number;
  capCStale?: number;
  /** Advisories skipped because their DM text could not be built; present only when one was. */
  messageFailed?: number;
}

const emptyStats = (): ScanStats => ({
  candidates: 0, workspaces: 0, findings: 0, written: 0, existing: 0,
  cooldown: 0, capped: 0, dmSent: 0, dmFailed: 0, truncated: 0, failed: 0, rejected: 0,
});
const scanStats = (deps: ScanDeps): ScanStats =>
  deps.conflicts === true ? { ...emptyStats(), conflicts: 0, conflictsSkipped: 0,
    capAMiss: 0, capAStale: 0, capCMiss: 0, capCStale: 0 } : emptyStats();

/** The artifact clipped to the column's 512 characters, by code point (never splitting a surrogate pair). */
export function boundedArtifact(artifact: string): string {
  const chars = Array.from(artifact);
  return chars.length <= ARTIFACT_MAX_CHARS ? artifact : chars.slice(0, ARTIFACT_MAX_CHARS).join("");
}

/**
 * The longest evidence prefix whose jsonb text fits the column's 4096 characters. jsonb prints ": " and ", ",
 * one character more per key and per separator than JSON.stringify: at most 8 per four-key entry. JS string
 * length counts UTF-16 units, never fewer than PostgreSQL's characters, so the estimate is an upper bound.
 */
export function boundedEvidence(evidence: Advisory["evidence"]): Advisory["evidence"] {
  const fits = (list: Advisory["evidence"]) => JSON.stringify(list).length + 8 * list.length <= EVIDENCE_TEXT_MAX;
  let n = evidence.length;
  while (n > 0 && !fits(evidence.slice(0, n))) n--;
  return evidence.slice(0, n);
}

/**
 * This row is bad, not the database: an integrity violation (class 23, e.g. the 23514 evidence bounds), an
 * over-long value (22001) or untranslatable text (22P05). Not the rest of class 22: the upsert's own 22023
 * raises (invalid tenant, malformed evidence) mean the worker is wrong, so they fail the workspace.
 */
const rowRejected = (err: unknown) => /^(?:23...|22001|22P05)$/.test(String((err as { code?: unknown } | null)?.code ?? ""));

function rowFor(a: Advisory, recipient: SessionRef, peer: SessionRef): AdvisoryRowInput {
  return {
    advisory_id: a.advisoryId, harness: recipient.harness, session_id: recipient.sessionId,
    peer_harness: peer.harness, peer_session_id: peer.sessionId, urgency: a.urgency, kind: a.kind,
    artifact: boundedArtifact(a.artifact), evidence: boundedEvidence(a.evidence),
  };
}

/** The cooldown source class of an advisory: the conflict detector's rows, or the advisor's (collision and overlap). */
const sourceOf = (a: Advisory | ConflictAdvisory): CooldownSource => "rows" in a ? "conflict" : "advisor";

/** Applies the limits and writes one workspace's advisories; DMs HIGH rows that were newly written. Exported for tests. */
export async function deliver(deps: ScanDeps, orgId: string, workspaceId: string, advisories: Array<Advisory | ConflictAdvisory>, now: number, stats: ScanStats) {
  // The pair cooldown is per source class (rubric.ts AdvisorLimits): a conflict row written by this process never
  // cools down a collision or overlap row for the pair, in this tick or a later one, nor the reverse; within a class
  // it is exactly as before. After a restart, durable rows (062070 carries no class) hold back both classes for up
  // to one pair cooldown (6 hours by default). Conflicts off, every advisory is the advisor's: as it was.
  for (const a of orderAdvisories(advisories)) {
    const pair = pairKey(a.lanes[0], a.lanes[1]);
    const source = sourceOf(a);
    if (deps.limits.inCooldown(pair, a.urgency, now, source)) { stats.cooldown++; continue; }
    // A conflict advisory names its own rows (a fleet conflict: the orchestrator only; a repo-policy owner: none).
    const rows: ReadonlyArray<readonly [SessionRef, SessionRef]> = "rows" in a
      ? (a as ConflictAdvisory).rows.map((r) => [r.recipient, r.peer] as const)
      : [[a.lanes[0], a.lanes[1]], [a.lanes[1], a.lanes[0]]];
    // The DM texts are built before anything is written: an advisory whose text cannot be built (an error in the
    // template or the excerpts) is skipped and counted, with no row written, and the workspace goes on.
    let texts: string[] | null = null;
    if (a.urgency === "high" && deps.sender) {
      try {
        texts = rows.map(([recipient, peer]) => advisoryMessage({
          advisoryId: a.advisoryId, urgency: a.urgency, kind: a.kind, artifact: a.artifact,
          harness: recipient.harness, sessionId: recipient.sessionId, peerHarness: peer.harness, peerSessionId: peer.sessionId,
          firstSeen: a.evidence.map((e) => e.ts).sort()[0] ?? new Date(now).toISOString(),
          ...("rows" in a ? { claimIds: (a as ConflictAdvisory).claimIds, excerpts: conflictExcerpts(a as ConflictAdvisory) } : {}),
        }));
      } catch (err) {
        stats.messageFailed = (stats.messageFailed ?? 0) + 1;
        log.warn("coordination advisor message failed; advisory skipped", { org_id: orgId, workspace_id: workspaceId, kind: a.kind, ...errorFields(err) });
        continue;
      }
    }
    let attempted = false;
    for (const [i, [recipient, peer]] of rows.entries()) {
      if (!deps.limits.underCap(recipient, now)) { stats.capped++; continue; }
      attempted = true;
      let result: UpsertResult;
      try {
        result = await deps.store.upsert(orgId, workspaceId, rowFor(a, recipient, peer));
      } catch (err) {
        // One bad row must not block the workspace: it is skipped, and the pair cooldown below stops a retry
        // every tick. Any other error still fails the workspace.
        if (!rowRejected(err)) throw err;
        stats.rejected++;
        log.warn("coordination advisor row rejected", { org_id: orgId, workspace_id: workspaceId, kind: a.kind, ...errorFields(err) });
        continue;
      }
      if (result.inserted + result.upgraded === 0) { stats.existing++; continue; }
      stats.written++;
      deps.limits.recordSent(recipient, now);
      if (!texts || !deps.sender) continue;
      try {
        await deps.sender.send({ orgId, workspaceId, to: recipient, text: texts[i]!, advisoryId: a.advisoryId });
      } catch (err) {
        // Not delivered: the row stays pending and the pull path still serves it.
        stats.dmFailed++;
        log.warn("coordination advisor dm failed", { org_id: orgId, workspace_id: workspaceId, kind: a.kind, ...errorFields(err) });
        continue;
      }
      stats.dmSent++;
      await deps.store.markDelivered(orgId, workspaceId, a.advisoryId, recipient);
    }
    if (attempted) deps.limits.touchPair(pair, a.urgency, now, source);
  }
}

/**
 * Loads the tenant's durable cooldown and cap state before writing. A HoopDb without 062070 (42883) keeps the
 * in-memory limits, with a warning; any other failure fails the workspace, so nothing is written unchecked.
 */
async function seedLimits(deps: ScanDeps, orgId: string, workspaceId: string, now: number) {
  try {
    deps.limits.seed(await deps.store.recent(orgId, workspaceId, new Date(now - deps.limits.pairCooldownMs)), now);
  } catch (err) {
    if ((err as { code?: unknown } | null)?.code !== "42883") throw err;
    log.warn("coordination advisor durable limits unavailable (20261105062070 not applied); using in-memory limits",
      { org_id: orgId, workspace_id: workspaceId });
  }
}

/**
 * The workspace's conflict advisories, or null when they are skipped. Fail-open for the advisor: a claims read
 * that fails (any error, including 42883 when 062150 is not applied), a read that may be cut (CLAIMS_LIMIT rows),
 * truncated facts, a workspace over the live path's CPU bounds (conflicts.ts CONFLICT_MAX_INPUTS and
 * CONFLICT_STEP_BUDGET), or any error in the conflict code skips conflicts for this workspace with a counted
 * warning; the collision and overlap rows go on.
 */
async function workspaceConflicts(deps: ScanDeps, orgId: string, workspaceId: string, since: Date, now: Date,
  lanes: CandidateLane[], live: Parameters<typeof liveSessions>[1], factsTruncated: boolean, stats: ScanStats): Promise<ConflictAdvisory[] | null> {
  const skip = (why: string, err?: unknown) => {
    stats.conflictsSkipped = (stats.conflictsSkipped ?? 0) + 1;
    // The reason is fixed text; ids only in the allowlisted fields.
    log.warn(`coordination advisor conflicts skipped: ${why}`, { org_id: orgId, workspace_id: workspaceId, count: 1, ...(err ? errorFields(err) : {}) });
    return null;
  };
  if (factsTruncated) return skip("facts truncated");
  if (!deps.store.claims) return skip("no claims reader");
  if (!deps.store.analysisRevisions) return skip("no analysis coverage reader");
  let claims: ClaimRow[];
  let sourceRevisions: ReadonlyMap<string, string | null>;
  try {
    claims = await deps.store.claims(orgId, workspaceId, claimsSince(since), CLAIMS_LIMIT);
  } catch (err) {
    return skip((err as { code?: unknown } | null)?.code === "42883" ? "claims reader missing (20261105062150 not applied)" : "claims read failed", err);
  }
  if (claims.length >= CLAIMS_LIMIT) return skip(`claims read truncated at ${CLAIMS_LIMIT}`);
  try {
    sourceRevisions = await deps.store.analysisRevisions(orgId, workspaceId,
      lanes.map((l) => ({ harness: l.harness, sessionId: l.sessionId })));
  } catch (err) {
    return skip((err as { code?: unknown } | null)?.code === "42883"
      ? "analysis coverage reader missing (20261206213000 not applied)"
      : "analysis coverage read failed", err);
  }
  try {
    const result = liveConflictAdvisories(workspaceId, liveSessions(lanes, live, claims, now, sourceRevisions), now, deps.conflictBounds);
    if (result.overBudget) return skip(`conflict budget exceeded (${result.overBudget})`);
    const { advisories, stats: conflictStats } = result;
    stats.capAMiss = (stats.capAMiss ?? 0) + conflictStats.cappedActionMissing;
    stats.capAStale = (stats.capAStale ?? 0) + conflictStats.cappedActionStale;
    stats.capCMiss = (stats.capCMiss ?? 0) + conflictStats.cappedClaimMissing;
    stats.capCStale = (stats.capCStale ?? 0) + conflictStats.cappedClaimStale;
    stats.conflicts = (stats.conflicts ?? 0) + advisories.length;
    return advisories;
  } catch (err) {
    return skip("conflict detection failed", err);
  }
}

/** One full scan at `now`. A failing workspace is logged and does not stop the others. */
export async function scanOnce(deps: ScanDeps, now: Date): Promise<ScanStats> {
  // With conflicts off the stats keep exactly their old keys (the scan log line is unchanged).
  const stats = scanStats(deps);
  const nowMs = now.getTime();
  deps.limits.prune(nowMs);
  // No workspace enabled: nothing is read.
  if (deps.workspaces !== "*" && deps.workspaces.size === 0) return stats;
  const since = new Date(nowMs - CANDIDATE_WINDOW_MS);
  const allowed = deps.workspaces === "*" ? null : [...deps.workspaces].sort();
  const rows = (await deps.store.candidates(since, CANDIDATE_LIMIT + 1, allowed))
    .filter((r) => deps.workspaces === "*" || deps.workspaces.has(r.workspaceId));
  if (rows.length > CANDIDATE_LIMIT) log.warn("coordination advisor candidates truncated", { count: CANDIDATE_LIMIT });
  const byWorkspace = new Map<string, CandidateLane[]>();
  for (const row of rows.slice(0, CANDIDATE_LIMIT)) {
    const k = `${row.orgId}\u0000${row.workspaceId}`;
    byWorkspace.set(k, [...(byWorkspace.get(k) ?? []), row]);
  }
  stats.candidates = Math.min(rows.length, CANDIDATE_LIMIT);
  for (const lanes of byWorkspace.values()) await scanWorkspace(deps, now, since, lanes, stats);
  return stats;
}

async function scanWorkspace(deps: ScanDeps, now: Date, since: Date, lanes: CandidateLane[], stats: ScanStats): Promise<boolean> {
  if (lanes.length < 2) return true;
  const { orgId, workspaceId } = lanes[0]!;
  const nowMs = now.getTime();
  // A pair needs two sessions in one project.
  const perProject = new Map<string, number>();
  for (const l of lanes) perProject.set(l.projectId!, (perProject.get(l.projectId!) ?? 0) + 1);
  if (![...perProject.values()].some((n) => n >= 2)) return true;
  try {
    const controls = await deps.store.controls(orgId, workspaceId);
    if (controls.get("advisor") !== true) return true;
    stats.workspaces++;
    const candidates = new Map(lanes.map((l) => [refKey(l), l]));
    const facts = await deps.backend.readFacts(deps.store.directory(),
      { orgId, workspaceId, since, until: now }, { timeoutMs: FACTS_TIMEOUT_MS });
    const truncated = truncatedStreams(facts.notes);
    if (facts.sessionsTruncated) {
      stats.truncated++;
      // The notes are fixed text with numeric caps: no ids or content.
      log.warn(`coordination advisor facts truncated: ${facts.notes.filter((n) => n.includes("stream cap")).join("; ")}`,
        { org_id: orgId, workspace_id: workspaceId });
    }
    const live = facts.lanes.filter((l) => candidates.has(refKey({ harness: l.source, sessionId: l.sessionId })));
    const output = detectCoordination({ workspaceId, window: { since: since.toISOString(), until: now.toISOString() }, lanes: live },
      { params: ADVISOR_DETECTOR_PARAMS, limit: DETECTOR_LIMIT });
    const high = highAdvisories(output, candidates, truncated);
    const low = lowAdvisories(workspaceId, live, candidates, new Set(high.map((a) => pairKey(a.lanes[0], a.lanes[1]))),
      since.toISOString(), truncated);
    stats.findings += high.length + low.length;
    let advisories: Array<Advisory | ConflictAdvisory> = [...high, ...low];
    if (deps.conflicts === true && controls.get("conflicts") === true) {
      const conflicts = await workspaceConflicts(deps, orgId, workspaceId, since, now, lanes, live,
        Boolean(facts.sessionsTruncated) || truncated.writes || truncated.outputs, stats);
      if (conflicts) advisories = mergeConflicts(high, low, conflicts);
    }
    if (advisories.length) await seedLimits(deps, orgId, workspaceId, nowMs);
    await deliver({ ...deps, sender: controls.get("dm") === true ? deps.sender : undefined }, orgId, workspaceId, advisories, nowMs, stats);
    return true;
  } catch (err) {
    stats.failed++;
    log.warn("coordination advisor workspace scan failed", { org_id: orgId, workspace_id: workspaceId, ...errorFields(err) });
    return false;
  }
}

/** The runWorker side tick: a scan every `intervalMs`, a retention sweep every hour. */
export function advisorTick(make: (db: SqlQuery) => ScanDeps, opts: { intervalMs: number; sweepEveryMs?: number; backstopEveryMs?: number }) {
  let lastScan = Number.NEGATIVE_INFINITY;
  let lastSweep = Number.NEGATIVE_INFINITY;
  let deps: ScanDeps | undefined;
  const dirtyScan = opts.backstopEveryMs === undefined ? undefined : dirtyWorkspaceScanner(opts.backstopEveryMs);
  async function scanDirty(db: SqlQuery, deps: ScanDeps, now: Date, scan: NonNullable<typeof dirtyScan>) {
    const stats = scanStats(deps);
    deps.limits.prune(now.getTime());
    await scan(db, now, deps.workspaces === "*" ? null : [...deps.workspaces].sort(), async ({ orgId, workspaceId }) => {
      // The mark may have arrived after the tick began (including during the backstop). Use
      // the time of this workspace's scan so the facts window covers its claimed publication.
      const scanAt = new Date(Math.max(now.getTime(), Date.now()));
      const since = new Date(scanAt.getTime() - CANDIDATE_WINDOW_MS);
      let lanes: CandidateLane[];
      try {
        const { rows } = await db.query<Record<string, unknown>>(WORKSPACE_CANDIDATES_SQL, [orgId, workspaceId, since, CANDIDATES_PER_WORKSPACE]);
        lanes = rows.map(candidateLane);
      } catch (err) {
        stats.failed++;
        log.warn("coordination advisor workspace candidates failed", { org_id: orgId, workspace_id: workspaceId, ...errorFields(err) });
        return false;
      }
      stats.candidates += lanes.length;
      return scanWorkspace(deps, scanAt, since, lanes, stats);
    });
    return stats;
  }
  return async (db: SqlQuery, now: Date) => {
    const t = now.getTime();
    if (t - lastScan < opts.intervalMs) return;
    lastScan = t;
    deps ??= make(db);
    const stats = dirtyScan ? await scanDirty(db, deps, now, dirtyScan) : await scanOnce(deps, now);
    // Counts only, in the message: the log allowlist has no fields for them. The shared logger bounds messages
    // at 200 characters, so keep the four conflicts-only cap reasons on their own complete line.
    const { capAMiss, capAStale = 0, capCMiss = 0, capCStale = 0, ...base } = stats;
    if (!dirtyScan || stats.candidates > 0 || stats.failed > 0) {
      log.info(`coordination advisor scan: ${Object.entries(base).map(([k, v]) => `${k}=${v}`).join(" ")}`, { count: stats.written });
      if (capAMiss !== undefined) log.info(
        `coordination advisor conflict caps: capAMiss=${capAMiss} capAStale=${capAStale} capCMiss=${capCMiss} capCStale=${capCStale}`,
        { count: capAMiss + capAStale + capCMiss + capCStale },
      );
    }
    if (t - lastSweep >= (opts.sweepEveryMs ?? SWEEP_EVERY_MS)) {
      lastSweep = t;
      const swept = await deps.store.sweep();
      log.info("coordination advisor sweep", { count: swept.expired, deleted: swept.deleted });
    }
  };
}
