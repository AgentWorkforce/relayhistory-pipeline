/**
 * Highest-precision work-group producer. Clean explicit spawn trees and exact shared task-title declarations are
 * separate inputs, so task metadata can add a group without weakening the spawn tier's structural evidence rules.
 * Every membership and edge cites a real event returned by a bounded, tenant-scoped definer reader.
 */
import { createHash } from "node:crypto";
import {
  WORK_GROUPS_CONTRACT,
  compareWorkGroupIds,
  workGroupsPageSchema,
  type WorkGroup,
  type WorkGroupEvidence,
  type WorkGroupsPage,
} from "../shared/work-groups/index.ts";
import { errorFields, log } from "../shared/log.ts";
import { sessionIntelControls } from "../shared/session-intel-controls.ts";
import type { SqlQuery } from "../session-read-api/liveness.ts";

export const WORK_GROUPS_MAX_WORKSPACES = 1_000;
export const WORK_GROUPS_MAX_SPAWN_ROWS = 10_000;
export const WORK_GROUPS_MAX_TASK_ROWS = 10_000;
export const WORK_GROUPS_MAX_REF_ROWS = 10_000;

export interface ProducerWorkspace { orgId: string; workspaceId: string }

export interface SpawnRow extends ProducerWorkspace {
  source: string;
  relationshipUid: string;
  parentSessionId: string;
  childSessionId: string;
  relationshipKind: string;
  evidenceKind: string;
  evidenceEventId: string;
  evidenceObservedAt: string;
  parentDisplayName: string | null;
  parentRegistrationName: string | null;
  parentRegistrationRef: string | null;
  parentState: string | null;
  childDisplayName: string | null;
  childRegistrationName: string | null;
  childRegistrationRef: string | null;
  childState: string | null;
}

export interface TaskRow extends ProducerWorkspace {
  source: string;
  sessionId: string;
  eventId: string;
  observedAt: string;
  taskTitle: string | null;
  displayName: string | null;
  state: string | null;
}

/**
 * One session's earliest event naming a work-group reference (session_directory.work_group_refs), for a
 * reference that at least two live sessions of the workspace name (sessions.work_groups_ref_rows_v1).
 */
export interface RefRow extends ProducerWorkspace {
  source: string;
  sessionId: string;
  refKind: "task" | "pr";
  refValue: string;
  eventId: string;
  observedAt: string;
  displayName: string | null;
  state: string | null;
}

export interface WorkGroupsProducerStore {
  controls: { read(orgId: string, workspaceId: string): Promise<ReadonlyMap<string, boolean>> };
  workspaces(
    allowed: ReadonlySet<string> | "*",
    after: ProducerWorkspace | null,
    limit: number,
  ): Promise<ProducerWorkspace[]>;
  spawnRows(orgId: string, workspaceId: string, limit: number): Promise<SpawnRow[]>;
  taskRows(orgId: string, workspaceId: string, limit: number): Promise<TaskRow[]>;
  /** Present only with WORK_GROUPS_REF_TIERS_ENABLED=true: the reference tiers' input. Absent: those tiers are off. */
  refRows?(orgId: string, workspaceId: string, limit: number): Promise<RefRow[]>;
  publish(orgId: string, workspaceId: string, page: WorkGroupsPage): Promise<void>;
}

export const WORKSPACES_SQL = "SELECT * FROM sessions.work_groups_workspaces_v1($1,$2,$3,$4)";

export const SPAWN_ROWS_SQL = "SELECT * FROM sessions.work_groups_spawn_rows_v1($1,$2,$3)";

export const TASK_ROWS_SQL = "SELECT * FROM sessions.work_groups_task_rows_v1($1,$2,$3)";

export const REF_ROWS_SQL = "SELECT * FROM sessions.work_groups_ref_rows_v1($1,$2,$3)";

export const PUBLISH_SQL = "SELECT sessions.work_groups_publish_v1($1,$2,$3::jsonb) AS snapshot_id";

const nonEmptyCodePointsAtMost = (value: string, max: number): boolean => {
  let count = 0;
  for (const _point of value) if (++count > max) return false;
  return count > 0;
};
const text = (value: unknown, max = 2_048): string => {
  if (typeof value !== "string" || !nonEmptyCodePointsAtMost(value, max) || /[\u0000-\u001f\u007f]/u.test(value))
    throw new Error("work_groups_candidate_invalid");
  return value;
};
const nullableText = (value: unknown, max = 200): string | null => value === null || value === undefined ? null : text(value, max);
const registrationRef = (value: unknown): string | null => {
  if (value === null || value === undefined) return null;
  const candidate = text(value, 128);
  if (!/^[A-Za-z0-9_-]+$/u.test(candidate)) throw new Error("work_groups_candidate_invalid");
  return candidate;
};
const registrationName = (value: unknown): string | null => {
  if (value === null || value === undefined) return null;
  const candidate = text(value, 48);
  if (!/^[a-z0-9][a-z0-9-]*[a-z0-9]$/u.test(candidate) || candidate.includes("--"))
    throw new Error("work_groups_candidate_invalid");
  return candidate;
};
const taskTitleText = (
  value: unknown,
  fields: Pick<TaskRow, "orgId" | "workspaceId" | "source" | "sessionId">,
): string | null => {
  if (value === null || value === undefined) return null;
  // PostgreSQL char_length(text) counts Unicode code points, not UTF-16 code units. Keep this boundary identical to
  // storage so supplementary characters cannot turn one bad candidate into a failed workspace tick.
  const valid = typeof value === "string" && nonEmptyCodePointsAtMost(value, 200) &&
    !/[\u0000-\u001f\u007f]/u.test(value);
  if (valid) return value;
  log.warn("work groups producer task title skipped", {
    org_id: fields.orgId,
    workspace_id: fields.workspaceId,
    harness: fields.source,
    session_id: fields.sessionId,
    reason: "task_title_invalid",
  });
  return null;
};
const iso = (value: unknown): string => {
  const parsed = value instanceof Date ? value : new Date(String(value));
  if (!Number.isFinite(parsed.getTime())) throw new Error("work_groups_candidate_invalid");
  return parsed.toISOString();
};
const compareText = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const compareWorkspace = (a: ProducerWorkspace, b: ProducerWorkspace) =>
  compareText(a.orgId, b.orgId) || compareText(a.workspaceId, b.workspaceId);

const TASK_REF = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
const PR_REF = /^([a-z0-9](?:[a-z0-9-]{0,37}[a-z0-9])?\/[a-z0-9._-]{1,100})#([1-9][0-9]{0,8})$/u;
const refValue = (kind: unknown, value: unknown): { refKind: RefRow["refKind"]; refValue: string } => {
  const candidate = text(value, 160);
  if (kind === "task" && TASK_REF.test(candidate)) return { refKind: "task", refValue: candidate };
  if (kind === "pr" && PR_REF.test(candidate)) return { refKind: "pr", refValue: candidate };
  throw new Error("work_groups_candidate_invalid");
};

export interface SqlWorkGroupsProducerStoreOptions {
  /** WORK_GROUPS_REF_TIERS_ENABLED=true: read the reference tiers' input (migration 20261221010000). */
  refTiers?: boolean;
}

export function sqlWorkGroupsProducerStore(db: SqlQuery, options: SqlWorkGroupsProducerStoreOptions = {}): WorkGroupsProducerStore {
  const controls = sessionIntelControls(db);
  const refRows = async (orgId: string, workspaceId: string, limit: number): Promise<RefRow[]> => {
    const rows = (await db.query<Record<string, unknown>>(REF_ROWS_SQL, [orgId, workspaceId, limit])).rows;
    return rows.map((row): RefRow => {
      const candidateOrgId = text(row.org_id, 255);
      const candidateWorkspaceId = text(row.workspace_id, 255);
      if (candidateOrgId !== orgId || candidateWorkspaceId !== workspaceId)
        throw new Error("work_groups_cross_tenant_candidate");
      return {
        orgId: candidateOrgId,
        workspaceId: candidateWorkspaceId,
        source: text(row.source, 255),
        sessionId: text(row.session_id, 255),
        ...refValue(row.ref_kind, row.ref_value),
        eventId: text(row.evidence_event_id),
        observedAt: iso(row.evidence_observed_at),
        displayName: nullableText(row.display_name),
        state: nullableText(row.state, 64),
      };
    });
  };
  return {
    ...(options.refTiers === true ? { refRows } : {}),
    controls: { read: async (orgId, workspaceId) =>
      (await controls.read(orgId, workspaceId)) as ReadonlyMap<string, boolean> },
    async workspaces(allowed, after, limit) {
      const rows = (await db.query<Record<string, unknown>>(WORKSPACES_SQL, [
        allowed === "*" ? null : [...allowed], after?.orgId ?? null, after?.workspaceId ?? null, limit,
      ])).rows;
      let previous = after;
      return rows.map((row) => {
        const workspace = { orgId: text(row.org_id, 255), workspaceId: text(row.workspace_id, 255) };
        if (previous && compareWorkspace(previous, workspace) >= 0) throw new Error("work_groups_workspace_page_invalid");
        if (allowed !== "*" && !allowed.has(workspace.workspaceId)) throw new Error("work_groups_workspace_page_invalid");
        previous = workspace;
        return workspace;
      });
    },
    async spawnRows(orgId, workspaceId, limit) {
      const rows = (await db.query<Record<string, unknown>>(SPAWN_ROWS_SQL, [orgId, workspaceId, limit])).rows;
      return rows.map((row): SpawnRow => {
        const candidateOrgId = text(row.org_id, 255);
        const candidateWorkspaceId = text(row.workspace_id, 255);
        if (candidateOrgId !== orgId || candidateWorkspaceId !== workspaceId)
          throw new Error("work_groups_cross_tenant_candidate");
        return {
          orgId: candidateOrgId, workspaceId: candidateWorkspaceId, source: text(row.source, 255),
          relationshipUid: text(row.relationship_uid, 255), parentSessionId: text(row.parent_session_id, 255),
          childSessionId: text(row.child_session_id, 255), relationshipKind: text(row.relationship_kind, 64),
          evidenceKind: text(row.evidence_kind, 64), evidenceEventId: text(row.evidence_event_id),
          evidenceObservedAt: iso(row.evidence_observed_at), parentDisplayName: nullableText(row.parent_display_name),
          parentRegistrationName: registrationName(row.parent_registration_name),
          parentRegistrationRef: registrationRef(row.parent_registration_ref),
          parentState: nullableText(row.parent_state, 64), childDisplayName: nullableText(row.child_display_name),
          childRegistrationName: registrationName(row.child_registration_name),
          childRegistrationRef: registrationRef(row.child_registration_ref),
          childState: nullableText(row.child_state, 64),
        };
      });
    },
    async taskRows(orgId, workspaceId, limit) {
      const rows = (await db.query<Record<string, unknown>>(TASK_ROWS_SQL, [orgId, workspaceId, limit])).rows;
      return rows.map((row): TaskRow => {
        const candidateOrgId = text(row.org_id, 255);
        const candidateWorkspaceId = text(row.workspace_id, 255);
        if (candidateOrgId !== orgId || candidateWorkspaceId !== workspaceId)
          throw new Error("work_groups_cross_tenant_candidate");
        const identity = {
          orgId: candidateOrgId,
          workspaceId: candidateWorkspaceId,
          source: text(row.source, 255),
          sessionId: text(row.session_id, 255),
        };
        return {
          ...identity,
          eventId: text(row.evidence_event_id),
          observedAt: iso(row.evidence_observed_at),
          taskTitle: taskTitleText(row.task_title, identity),
          displayName: nullableText(row.display_name),
          state: nullableText(row.state, 64),
        };
      });
    },
    async publish(orgId, workspaceId, page) {
      const { rows } = await db.query<{ snapshot_id: string }>(PUBLISH_SQL, [orgId, workspaceId, JSON.stringify(page)]);
      if (rows.length !== 1 || rows[0]?.snapshot_id !== page.snapshotId) throw new Error("work_groups_publish_refused");
    },
  };
}

const ref = (source: string, sessionId: string) => `${source}\u0000${sessionId}`;
const evidenceKey = (e: WorkGroupEvidence) => `${e.session.source}\u0000${e.session.sessionId}\u0000${e.eventId}\u0000${e.observedAt}\u0000${e.kind}`;
const evidenceOf = (row: SpawnRow): WorkGroupEvidence => ({
  session: { source: row.source, sessionId: row.parentSessionId },
  eventId: row.evidenceEventId,
  observedAt: row.evidenceObservedAt,
  kind: "spawn",
});
const lifecycle = (state: string | null): "unknown" | "running" | "ended" => {
  if (state && ["active", "running"].includes(state.toLowerCase())) return "running";
  if (state && ["done", "completed", "ended", "abandoned", "cancelled", "failed"].includes(state.toLowerCase())) return "ended";
  return "unknown";
};
const groupId = (source: string, rootEventId: string) =>
  `wg_explicit_spawn_${createHash("sha256").update(JSON.stringify([source, rootEventId])).digest("hex").slice(0, 32)}`;
const taskGroupId = (taskTitle: string) =>
  `wg_explicit_task_${createHash("sha256").update(taskTitle).digest("hex").slice(0, 32)}`;

type Node = {
  source: string;
  sessionId: string;
  displayName: string | null;
  registrationRef: string | null;
  state: string | null;
};

const node = (
  source: string,
  sessionId: string,
  displayName: string | null,
  registrationName: string | null,
  opaqueRegistrationRef: string | null,
  state: string | null,
): Node => {
  if ((registrationName === null) !== (opaqueRegistrationRef === null))
    throw new Error("work_groups_candidate_invalid");
  if (registrationName !== null && (!/^[a-z0-9][a-z0-9-]*[a-z0-9]$/u.test(registrationName) ||
      registrationName.length > 48 || registrationName.includes("--")))
    throw new Error("work_groups_candidate_invalid");
  if (opaqueRegistrationRef !== null && !/^[A-Za-z0-9_-]{1,128}$/u.test(opaqueRegistrationRef))
    throw new Error("work_groups_candidate_invalid");
  return {
    source,
    sessionId,
    displayName: registrationName ?? displayName,
    registrationRef: opaqueRegistrationRef,
    state,
  };
};

const placeNode = (nodes: Map<string, Node>, key: string, candidate: Node): void => {
  const previous = nodes.get(key);
  if (previous && (previous.source !== candidate.source || previous.sessionId !== candidate.sessionId ||
      previous.registrationRef !== candidate.registrationRef ||
      (previous.registrationRef !== null && previous.displayName !== candidate.displayName)))
    throw new Error("work_groups_candidate_invalid");
  nodes.set(key, candidate);
};

/** Build only rooted arborescences: one root, one incoming edge per other member, and n-1 edges. */
export function explicitSpawnGroups(rows: readonly SpawnRow[]): WorkGroup[] {
  const nodes = new Map<string, Node>();
  const edges = new Map<string, SpawnRow>();
  const neighbors = new Map<string, Set<string>>();
  const incoming = new Map<string, SpawnRow[]>();
  for (const row of rows) {
    if (row.orgId !== rows[0]?.orgId || row.workspaceId !== rows[0]?.workspaceId)
      throw new Error("work_groups_cross_tenant_candidate");
    if (!["spawn", "subagent"].includes(row.relationshipKind) || row.evidenceKind !== "tool_use" ||
        row.parentSessionId === row.childSessionId) continue;
    const parent = ref(row.source, row.parentSessionId);
    const child = ref(row.source, row.childSessionId);
    placeNode(nodes, parent, node(row.source, row.parentSessionId, row.parentDisplayName,
      row.parentRegistrationName, row.parentRegistrationRef, row.parentState));
    placeNode(nodes, child, node(row.source, row.childSessionId, row.childDisplayName,
      row.childRegistrationName, row.childRegistrationRef, row.childState));
    edges.set(`${parent}\u0000${child}\u0000${row.relationshipUid}`, row);
    (neighbors.get(parent) ?? neighbors.set(parent, new Set()).get(parent)!).add(child);
    (neighbors.get(child) ?? neighbors.set(child, new Set()).get(child)!).add(parent);
    (incoming.get(child) ?? incoming.set(child, []).get(child)!).push(row);
  }
  const seen = new Set<string>();
  const groups: WorkGroup[] = [];
  for (const start of [...nodes.keys()].sort(compareText)) {
    if (seen.has(start)) continue;
    const component = new Set<string>();
    const queue = [start];
    while (queue.length) {
      const current = queue.pop()!;
      if (component.has(current)) continue;
      component.add(current); seen.add(current);
      for (const next of neighbors.get(current) ?? []) queue.push(next);
    }
    const componentEdges = [...edges.values()].filter((edge) =>
      component.has(ref(edge.source, edge.parentSessionId)) && component.has(ref(edge.source, edge.childSessionId)));
    const roots = [...component].filter((key) => !(incoming.get(key)?.length));
    if (roots.length !== 1 || componentEdges.length !== component.size - 1 ||
        [...component].some((key) => key !== roots[0] && incoming.get(key)?.length !== 1)) continue;
    const rootKey = roots[0]!;
    const root = nodes.get(rootKey)!;
    const rootAnchor = componentEdges
      .filter((edge) => ref(edge.source, edge.parentSessionId) === rootKey)
      .sort((a, b) => compareText(
        `${a.evidenceObservedAt}\u0000${a.evidenceEventId}\u0000${a.relationshipUid}`,
        `${b.evidenceObservedAt}\u0000${b.evidenceEventId}\u0000${b.relationshipUid}`,
      ))[0];
    if (!rootAnchor) continue;
    const evidence = [...new Map(componentEdges.map((edge) => {
      const value = evidenceOf(edge); return [evidenceKey(value), value];
    })).values()].sort((a, b) => compareText(evidenceKey(a), evidenceKey(b)));
    const members = [...component].sort(compareText).map((key) => {
      const node = nodes.get(key)!;
      const membership = key === rootKey
        ? evidence.filter((item) => item.session.source === root.source && item.session.sessionId === root.sessionId).slice(0, 1)
        : (incoming.get(key) ?? []).map(evidenceOf).slice(0, 1);
      // A singleton cannot occur because components are formed by edges; a root always has an outgoing spawn.
      return {
        session: { source: node.source, sessionId: node.sessionId },
        displayName: node.displayName,
        registrationRef: node.registrationRef,
        membershipEvidence: membership,
        role: key === rootKey ? "owner" as const : "contributor" as const,
        presence: null,
        lifecycle: lifecycle(node.state),
        outcome: "unknown" as const,
        humanDecision: "unknown" as const,
      };
    });
    groups.push({
      id: groupId(root.source, rootAnchor.evidenceEventId), kind: "explicit", evidence, summary: null,
      outcome: { state: "unknown", reason: null, evidence: [] }, decisions: [],
      ownerSessions: [{ source: root.source, sessionId: root.sessionId }], state: "unknown",
      memberCount: members.length, members,
      edges: componentEdges.sort((a, b) => compareText(`${a.source}\u0000${a.parentSessionId}\u0000${a.childSessionId}\u0000${a.relationshipUid}`,
        `${b.source}\u0000${b.parentSessionId}\u0000${b.childSessionId}\u0000${b.relationshipUid}`)).map((edge) => ({
          kind: "spawn" as const,
          from: { source: edge.source, sessionId: edge.parentSessionId },
          to: { source: edge.source, sessionId: edge.childSessionId },
          evidence: [evidenceOf(edge)],
        })),
      pullRequests: [],
    });
  }
  return groups.sort(compareWorkGroupIds);
}

const taskEvidenceOf = (row: TaskRow): WorkGroupEvidence => ({
  session: { source: row.source, sessionId: row.sessionId },
  eventId: row.eventId,
  observedAt: row.observedAt,
  kind: "declaration",
});

/** Exact, current task-title declarations shared by at least two distinct sessions. */
export function explicitTaskTitleGroups(rows: readonly TaskRow[]): WorkGroup[] {
  const latestBySession = new Map<string, TaskRow>();
  for (const row of rows) {
    if (row.orgId !== rows[0]?.orgId || row.workspaceId !== rows[0]?.workspaceId)
      throw new Error("work_groups_cross_tenant_candidate");
    if (row.taskTitle === null) continue;
    const key = ref(row.source, row.sessionId);
    const previous = latestBySession.get(key);
    if (!previous || compareText(`${previous.observedAt}\u0000${previous.eventId}`, `${row.observedAt}\u0000${row.eventId}`) < 0)
      latestBySession.set(key, row);
  }
  const byTitle = new Map<string, TaskRow[]>();
  for (const row of latestBySession.values())
    (byTitle.get(row.taskTitle!) ?? byTitle.set(row.taskTitle!, []).get(row.taskTitle!)!).push(row);

  const groups: WorkGroup[] = [];
  for (const [taskTitle, titleRows] of [...byTitle].sort(([a], [b]) => compareText(a, b))) {
    if (titleRows.length < 2) continue;
    const orderedRows = titleRows.sort((a, b) => compareText(ref(a.source, a.sessionId), ref(b.source, b.sessionId)));
    const evidence = orderedRows.map(taskEvidenceOf).sort((a, b) => compareText(evidenceKey(a), evidenceKey(b)));
    const members = orderedRows.map((row) => ({
      session: { source: row.source, sessionId: row.sessionId },
      displayName: row.displayName,
      registrationRef: null,
      membershipEvidence: [taskEvidenceOf(row)],
      role: "unknown" as const,
      presence: null,
      lifecycle: lifecycle(row.state),
      outcome: "unknown" as const,
      humanDecision: "unknown" as const,
    }));
    groups.push({
      id: taskGroupId(taskTitle),
      kind: "explicit",
      evidence,
      summary: taskTitle,
      outcome: { state: "unknown", reason: null, evidence: [] },
      decisions: [],
      ownerSessions: [],
      state: "unknown",
      memberCount: members.length,
      members,
      edges: [],
      pullRequests: [],
    });
  }
  return groups.sort(compareWorkGroupIds);
}

const refEvidenceOf = (row: RefRow): WorkGroupEvidence => ({
  session: { source: row.source, sessionId: row.sessionId },
  eventId: row.eventId,
  observedAt: row.observedAt,
  kind: "mention",
});
const refGroupId = (kind: RefRow["refKind"], value: string) =>
  `wg_suggested_${kind}_${createHash("sha256").update(JSON.stringify([kind, value])).digest("hex").slice(0, 32)}`;

/**
 * Suggested groups of sessions whose events name the same task ID, or the same pull request. A
 * reference is a mention, not a declaration, so these stay suggestions; a coordinator session joins
 * every group it names. Each member cites its earliest event naming the reference, and a pull
 * request group lists the pull request with one mention per member. One row per session and
 * reference is used (the earliest); a reference named by fewer than two sessions forms no group.
 */
export function suggestedRefGroups(rows: readonly RefRow[]): WorkGroup[] {
  const earliest = new Map<string, RefRow>();
  for (const row of rows) {
    if (row.orgId !== rows[0]?.orgId || row.workspaceId !== rows[0]?.workspaceId)
      throw new Error("work_groups_cross_tenant_candidate");
    const key = `${row.refKind}\u0000${row.refValue}\u0000${ref(row.source, row.sessionId)}`;
    const previous = earliest.get(key);
    if (!previous || compareText(`${row.observedAt}\u0000${row.eventId}`, `${previous.observedAt}\u0000${previous.eventId}`) < 0)
      earliest.set(key, row);
  }
  const byRef = new Map<string, RefRow[]>();
  for (const row of earliest.values()) {
    const key = JSON.stringify([row.refKind, row.refValue]);
    (byRef.get(key) ?? byRef.set(key, []).get(key)!).push(row);
  }
  const groups: WorkGroup[] = [];
  for (const refRows of byRef.values()) {
    if (refRows.length < 2) continue;
    const ordered = refRows.sort((a, b) => compareText(ref(a.source, a.sessionId), ref(b.source, b.sessionId)));
    const { refKind, refValue } = ordered[0]!;
    const evidence = ordered.map(refEvidenceOf).sort((a, b) => compareText(evidenceKey(a), evidenceKey(b)));
    const pr = refKind === "pr" ? PR_REF.exec(refValue) : null;
    groups.push({
      id: refGroupId(refKind, refValue),
      kind: "suggested",
      evidence,
      summary: refKind === "pr" ? `Pull request ${refValue}` : `Task ${refValue}`,
      outcome: { state: "unknown", reason: null, evidence: [] },
      decisions: [],
      ownerSessions: [],
      state: "unknown",
      memberCount: ordered.length,
      members: ordered.map((row) => ({
        session: { source: row.source, sessionId: row.sessionId },
        displayName: row.displayName,
        registrationRef: null,
        membershipEvidence: [refEvidenceOf(row)],
        role: "unknown" as const,
        presence: null,
        lifecycle: lifecycle(row.state),
        outcome: "unknown" as const,
        humanDecision: "unknown" as const,
      })),
      edges: [],
      pullRequests: pr
        ? [{
          repository: pr[1]!,
          number: Number(pr[2]),
          relations: ordered.map((row) => ({
            session: { source: row.source, sessionId: row.sessionId },
            relation: "mention" as const,
            evidence: [refEvidenceOf(row)],
          })),
        }]
        : [],
    });
  }
  return groups.sort(compareWorkGroupIds);
}

export function workGroupsSnapshot(
  workspaceId: string,
  spawnRows: readonly SpawnRow[],
  taskRows: readonly TaskRow[],
  now: Date,
  snapshotId = `wgs_${crypto.randomUUID()}`,
  refRows: readonly RefRow[] = [],
): WorkGroupsPage {
  const sources = [...new Set([...spawnRows, ...taskRows, ...refRows].map((row) => row.source))].sort(compareText);
  return workGroupsPageSchema.parse({
    contract: WORK_GROUPS_CONTRACT,
    workspace: workspaceId,
    snapshotId,
    asOf: now.toISOString(),
    sourceCoverage: sources.map((source) => ({ source, status: "complete", through: now.toISOString() })),
    groups: [...explicitSpawnGroups(spawnRows), ...explicitTaskTitleGroups(taskRows), ...suggestedRefGroups(refRows)]
      .sort(compareWorkGroupIds),
    nextCursor: null,
  });
}

export function spawnSnapshot(workspaceId: string, rows: readonly SpawnRow[], now: Date, snapshotId = `wgs_${crypto.randomUUID()}`): WorkGroupsPage {
  return workGroupsSnapshot(workspaceId, rows, [], now, snapshotId);
}

export interface ProducerStats { workspaces: number; controlledOff: number; published: number; groups: number; truncated: number; failed: number }

export interface ProducerPage { stats: ProducerStats; next: ProducerWorkspace | null }

export interface ProducerPageOptions {
  /** Refuse before any publish unless the census returns exactly one workspace. */
  exactlyOneWorkspace?: boolean;
  /** Refuse an empty snapshot instead of replacing the served snapshot with no groups. */
  requireGroups?: boolean;
}

/** Process at most one bounded keyset page. `next` advances the following tick and null starts the next full cycle. */
export async function produceWorkGroupsPage(
  store: WorkGroupsProducerStore,
  allowed: ReadonlySet<string> | "*",
  now: Date,
  after: ProducerWorkspace | null,
  opts: ProducerPageOptions = {},
): Promise<ProducerPage> {
  const stats: ProducerStats = { workspaces: 0, controlledOff: 0, published: 0, groups: 0, truncated: 0, failed: 0 };
  const maxWorkspaces = opts.exactlyOneWorkspace ? 1 : WORK_GROUPS_MAX_WORKSPACES;
  const candidates = await store.workspaces(allowed, after, maxWorkspaces + 1);
  if (candidates.length > maxWorkspaces + 1) throw new Error("work_groups_workspace_page_invalid");
  if (opts.exactlyOneWorkspace && candidates.length !== 1)
    throw new Error("work_groups_producer_once_workspace_count");
  const hasMore = candidates.length > maxWorkspaces;
  const workspaces = hasMore ? candidates.slice(0, maxWorkspaces) : candidates;
  stats.workspaces = workspaces.length;
  for (const workspace of workspaces) {
    try {
      const controls = await store.controls.read(workspace.orgId, workspace.workspaceId);
      if (controls.get("work_groups") !== true) { stats.controlledOff++; continue; }
      const rows = await store.spawnRows(workspace.orgId, workspace.workspaceId, WORK_GROUPS_MAX_SPAWN_ROWS + 1);
      if (rows.length > WORK_GROUPS_MAX_SPAWN_ROWS) { stats.truncated++; continue; }
      const taskRows = await store.taskRows(workspace.orgId, workspace.workspaceId, WORK_GROUPS_MAX_TASK_ROWS + 1);
      if (taskRows.length > WORK_GROUPS_MAX_TASK_ROWS) { stats.truncated++; continue; }
      const refRows = store.refRows
        ? await store.refRows(workspace.orgId, workspace.workspaceId, WORK_GROUPS_MAX_REF_ROWS + 1)
        : [];
      if (refRows.length > WORK_GROUPS_MAX_REF_ROWS) { stats.truncated++; continue; }
      const page = workGroupsSnapshot(workspace.workspaceId, rows, taskRows, now, undefined, refRows);
      if (opts.requireGroups && page.groups.length === 0) throw new Error("work_groups_producer_once_empty");
      await store.publish(workspace.orgId, workspace.workspaceId, page);
      stats.published++; stats.groups += page.groups.length;
    } catch (error) {
      stats.failed++;
      log.warn("work groups producer workspace failed", { org_id: workspace.orgId, workspace_id: workspace.workspaceId, ...errorFields(error) });
    }
  }
  return { stats, next: hasMore ? workspaces.at(-1)! : null };
}

export async function produceWorkGroupsOnce(store: WorkGroupsProducerStore, allowed: ReadonlySet<string> | "*", now: Date): Promise<ProducerStats> {
  return (await produceWorkGroupsPage(store, allowed, now, null)).stats;
}

/** A runWorker side tick, with interval state local to one worker process. */
export function workGroupsProducerTick(make: (db: SqlQuery) => WorkGroupsProducerStore, opts: { intervalMs: number; workspaces: ReadonlySet<string> | "*" }) {
  let last = Number.NEGATIVE_INFINITY;
  let store: WorkGroupsProducerStore | undefined;
  let after: ProducerWorkspace | null = null;
  return async (db: SqlQuery, now: Date) => {
    if (now.getTime() - last < opts.intervalMs) return;
    last = now.getTime();
    store ??= make(db);
    const page = await produceWorkGroupsPage(store, opts.workspaces, now, after);
    after = page.next;
    log.info(`work groups producer: ${Object.entries(page.stats).map(([key, value]) => `${key}=${value}`).join(" ")}`, {
      count: page.stats.published,
      page_has_more: page.next !== null,
    });
  };
}

/** A runWorker one-shot side tick: one explicit workspace, one non-empty qualified publish, or a failed process. */
export function workGroupsProducerOnceTick(
  make: (db: SqlQuery) => WorkGroupsProducerStore,
  workspaceId: string,
) {
  let called = false;
  return async (db: SqlQuery, now: Date) => {
    if (called) throw new Error("work_groups_producer_once_repeated");
    called = true;
    const page = await produceWorkGroupsPage(make(db), new Set([workspaceId]), now, null, {
      exactlyOneWorkspace: true,
      requireGroups: true,
    });
    const stats = page.stats;
    if (page.next !== null || stats.workspaces !== 1 || stats.controlledOff !== 0 || stats.published !== 1 ||
        stats.groups < 1 || stats.truncated !== 0 || stats.failed !== 0)
      throw new Error("work_groups_producer_once_unqualified");
    log.info(`work groups producer once: ${Object.entries(stats).map(([key, value]) => `${key}=${value}`).join(" ")}`, {
      count: stats.published,
      mode: "once",
    });
  };
}
