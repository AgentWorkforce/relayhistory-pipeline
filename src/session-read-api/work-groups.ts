import { createHash } from "node:crypto";
import {
  compareWorkGroupIds, matchesWorkGroupCursorBinding, WORK_GROUPS_CONTRACT,
  type WorkGroup, type WorkGroupCursorBinding, type WorkGroupEdge, type WorkGroupEvidence, type WorkGroupsPage,
} from "../shared/work-groups/index.ts";
import { StaleWorkGroupCursor, WorkGroupCursorUnavailable, type WorkGroupCursorProvider } from "./work-group-cursor.ts";
import type { VerifiedIdentity } from "./app.ts";

type Session = WorkGroupEvidence["session"];
type PullRequest = WorkGroup["pullRequests"][number];
interface Membership {
  groupKind: WorkGroup["kind"];
  anchor: string;
  evidence: WorkGroupEvidence;
  summary: string | null;
}

const groupKey = (session: Session) => JSON.stringify([session.source, session.sessionId]);
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const compare = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const ordered = <T>(map: Map<string, T>) => [...map.entries()].sort(([a], [b]) => compare(a, b)).map(([, value]) => value);
const evidenceKey = (e: WorkGroupEvidence) => JSON.stringify([e.session.source, e.session.sessionId, e.eventId, e.kind]);

function uniqueEvidence(input: WorkGroupEvidence[]) {
  const refs = new Map<string, WorkGroupEvidence>();
  for (const e of input) {
    const key = evidenceKey(e);
    const old = refs.get(key);
    if (!old || Date.parse(e.observedAt) < Date.parse(old.observedAt)) refs.set(key, e);
  }
  return ordered(refs);
}

/** Optional links must come from authorized evidence; a link never adds an endpoint to the membership set. */
export interface ItemLinks {
  edges: WorkGroupEdge[];
  pullRequests: PullRequest[];
}

function projectLinks(input: ItemLinks | undefined, members: Set<string>, asOf: number): ItemLinks {
  const edges = new Map<string, WorkGroupEdge>();
  const prs = new Map<string, { repository: string; number: number; relations: Map<string, PullRequest["relations"][number]> }>();
  const visible = (e: WorkGroupEvidence) => members.has(groupKey(e.session)) && Date.parse(e.observedAt) <= asOf;
  for (const link of input?.edges ?? []) {
    let { from, to } = link;
    if (!members.has(groupKey(from)) || (to && !members.has(groupKey(to)))) continue;
    const refs = link.evidence.filter(e => visible(e) && e.kind === link.kind);
    if (!refs.length) continue;
    if (link.kind === "peer" && to && (compare(from.source, to.source) || compare(from.sessionId, to.sessionId)) > 0) [from, to] = [to, from];
    const key = JSON.stringify([link.kind, groupKey(from), to && groupKey(to)]);
    edges.set(key, { kind: link.kind, from, to, evidence: uniqueEvidence([...(edges.get(key)?.evidence ?? []), ...refs]) });
  }
  for (const pr of input?.pullRequests ?? []) {
    const repository = pr.repository.trim().toLowerCase();
    const key = JSON.stringify([repository, pr.number]);
    for (const relation of pr.relations) {
      if (!members.has(groupKey(relation.session))) continue;
      const refs = relation.evidence.filter(e => visible(e) && e.kind === (relation.relation === "owner" ? "ownership" : "mention"));
      if (!refs.length) continue;
      const item = prs.get(key) ?? { repository, number: pr.number, relations: new Map() };
      const relationKey = JSON.stringify([groupKey(relation.session), relation.relation]);
      const existing = item.relations.get(relationKey);
      item.relations.set(relationKey, { ...relation, evidence: uniqueEvidence([...(existing?.evidence ?? []), ...refs]) });
      prs.set(key, item);
    }
  }
  return { edges: ordered(edges), pullRequests: ordered(prs).map(pr => ({ ...pr, relations: ordered(pr.relations) })) };
}

export function projectGroups(facts: Membership[], asOf = Date.now(), links?: ReadonlyMap<string, ItemLinks>): WorkGroup[] {
  const items = new Map<string, Membership[]>();
  for (const fact of facts) {
    if (!(Date.parse(fact.evidence.observedAt) <= asOf)) continue;
    const id = fact.groupKind + "." + digest(fact.anchor);
    const rows = items.get(id) ?? [];
    rows.push(fact);
    items.set(id, rows);
  }
  const groups: WorkGroup[] = [];
  for (const [id, rows] of items) {
    const evidence = uniqueEvidence(rows.map(row => row.evidence));
    const memberRefs = new Map<string, WorkGroupEvidence[]>();
    for (const e of evidence) {
      const key = groupKey(e.session);
      const refs = memberRefs.get(key) ?? [];
      refs.push(e);
      memberRefs.set(key, refs);
    }
    const members: WorkGroup["members"] = ordered(memberRefs).map(refs => ({
      session: refs[0]!.session, displayName: null, registrationRef: null, membershipEvidence: refs,
      role: "unknown", presence: null, lifecycle: "unknown", outcome: "unknown", humanDecision: "unknown",
    }));
    const titles = rows.filter(row => row.summary).sort((a, b) => Date.parse(b.evidence.observedAt) - Date.parse(a.evidence.observedAt)
      || compare(evidenceKey(a.evidence), evidenceKey(b.evidence)) || compare(a.summary!, b.summary!));
    groups.push({
      id, kind: rows[0]!.groupKind, evidence, summary: titles[0]?.summary ?? null,
      ownerSessions: [], state: "unknown", outcome: { state: "unknown", reason: null, evidence: [] }, decisions: [],
      members, memberCount: members.length, ...projectLinks(links?.get(id), new Set(memberRefs.keys()), asOf),
    });
  }
  return groups.sort(compareWorkGroupIds);
}

export function eventFacts(events: ReadonlyArray<{
  source: string; sessionId: string; eventId: string; ts?: string; taskTitle?: string | null; taskRef: Record<string, unknown>;
}>): Membership[] {
  const facts: Membership[] = [];
  for (const event of events) {
    const anchor = event.taskRef.id;
    if (typeof anchor !== "string" || !anchor || !event.eventId || !event.ts || !Number.isFinite(Date.parse(event.ts))) continue;
    facts.push({ groupKind: "explicit", anchor, summary: event.taskTitle?.trim() || null, evidence: {
      session: { source: event.source, sessionId: event.sessionId }, eventId: event.eventId,
      observedAt: new Date(event.ts).toISOString(), kind: "declaration",
    } });
  }
  return facts;
}

type Viewer = Pick<VerifiedIdentity, "orgId" | "userId" | "scopes">;
export function workGroupPager(provider?: WorkGroupCursorProvider) {
  return (viewer: Viewer, workspace: string, groups: WorkGroup[], cursor?: string, now = Date.now(),
    grant?: { revision: string; scope: string }): WorkGroupsPage => {
    if (cursor !== undefined && !provider) throw new WorkGroupCursorUnavailable();
    const saved = cursor === undefined ? undefined : provider!.open(cursor);
    if (saved && saved.expires <= now) throw new StaleWorkGroupCursor();
    const asOf = saved?.binding.asOf ?? new Date(now).toISOString();
    const scope = digest([grant?.scope, [...new Set(viewer.scopes)].sort()]);
    const snapshotId = digest([WORK_GROUPS_CONTRACT, workspace, viewer.orgId, viewer.userId, scope, asOf, groups]);
    const binding: WorkGroupCursorBinding | undefined = grant ? {
      contract: WORK_GROUPS_CONTRACT, organization: viewer.orgId, viewer: viewer.userId, workspace,
      scope, query: "workspace", authorizationRevision: grant.revision, snapshotId, asOf,
    } : undefined;
    if (saved && (!binding || !matchesWorkGroupCursorBinding(saved.binding, binding))) throw new StaleWorkGroupCursor();
    const position = saved?.position ?? 0;
    const page = groups.slice(position, position + 25);
    let nextCursor: string | null = null;
    if (position + page.length < groups.length) {
      if (!binding || !provider) throw new WorkGroupCursorUnavailable();
      nextCursor = provider.seal({ binding, position: position + page.length, expires: saved?.expires ?? now + 300_000 });
    }
    return { contract: WORK_GROUPS_CONTRACT, sourceCoverage: [
      { source: "events", status: "partial", through: null },
      ...["relationships", "pull_requests", "presence", "decisions"].map(source => ({ source, status: "missing" as const, through: null })),
    ], workspace, snapshotId, asOf, groups: page, nextCursor };
  };
}
