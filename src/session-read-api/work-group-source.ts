import type { VerifiedIdentity } from "./app.ts";
import { eventFacts, projectGroups } from "./work-groups.ts";
import { WorkGroupScopeUnavailable } from "./work-group-scope-error.ts";

export { WorkGroupScopeUnavailable };

export type WorkGroupEvent = Parameters<typeof eventFacts>[0][number];
type EventKey = Pick<WorkGroupEvent, "source" | "sessionId" | "eventId">;
interface ViewerGrant {
  orgId: string;
  workspaceId: string;
  userId: string;
  scope: string;
  revision: string;
  /** Every currently permitted event key in this scope and snapshot, before any source limit. */
  eventKeys: readonly EventKey[];
}

export interface WorkGroupAuthority {
  /** Resolve live permissions on every call; asOf applies only to the event snapshot. */
  grants(identity: VerifiedIdentity, asOf: number): Promise<ViewerGrant | null>;
  /** Read only the exact granted keys in this tenant, as they existed at asOf. */
  events(identity: VerifiedIdentity, keys: readonly EventKey[], asOf: number): Promise<readonly (WorkGroupEvent & { orgId: string; workspaceId: string })[]>;
}

/**
 * The most event keys one request reads. A larger authorized set is refused (501), never truncated: a
 * page built from a prefix of the inventory would silently drop groups the viewer may read.
 */
export const MAX_WORK_GROUP_EVENT_KEYS = 400;
const keyOf = (row: EventKey) => JSON.stringify([row.source, row.sessionId, row.eventId]);

/** Enumerate grants before selecting candidates. The directory list cannot implement grants. */
export function viewerScopedWorkGroups(authority: WorkGroupAuthority) {
  return async (identity: VerifiedIdentity, asOf: number) => {
    const current = async () => {
      const grant = await authority.grants(identity, asOf);
      if (!grant || !grant.scope || !grant.revision || grant.userId !== identity.userId ||
          grant.workspaceId !== identity.workspaceId || grant.orgId !== identity.orgId) throw new WorkGroupScopeUnavailable();
      return grant;
    };
    const grant = await current();
    const allowed = new Map(grant.eventKeys.map(key => [keyOf(key), key]));
    const ordered = [...allowed.keys()].sort();
    // The complete visible key set is established first; over the bound the read is refused, not cut.
    if (ordered.length > MAX_WORK_GROUP_EVENT_KEYS) throw new WorkGroupScopeUnavailable();
    const selected = ordered;
    const requested = new Set(selected);
    const events = selected.length ? await authority.events(identity, selected.map(k => allowed.get(k)!), asOf) : [];
    // Every granted key must come back: a missing key is a partial inventory, refused like a foreign one.
    const returned = new Set(events.map(keyOf));
    if (events.some(row => row.orgId !== identity.orgId || row.workspaceId !== identity.workspaceId || !requested.has(keyOf(row))) || selected.some(k => !returned.has(k))) throw new WorkGroupScopeUnavailable();
    const live = await current();
    const liveKeys = new Set(live.eventKeys.map(keyOf));
    if (grant.scope !== live.scope || grant.revision !== live.revision || liveKeys.size !== allowed.size ||
        ordered.some(k => !liveKeys.has(k))) throw new WorkGroupScopeUnavailable();
    return { groups: projectGroups(eventFacts(events), asOf), revision: live.revision, scope: live.scope };
  };
}
