/**
 * Fail-closed adapter for the work-group reader's grant protocol.
 *
 * The hosted inventory is deliberately an injected dependency: no existing
 * directory or transcript-search page proves a complete readable key set.
 * The route must not install this adapter until its inventory is backed by a
 * complete, tenant-scoped live source. Cloud/Control check live workspace
 * membership before and after the Reader call.
 */
import { createHash } from "node:crypto";
import type { VerifiedIdentity } from "./app.ts";
import { WorkGroupScopeUnavailable } from "./work-group-scope-error.ts";

export interface WorkGroupEventKey { source: string; sessionId: string; eventId: string }
export interface WorkGroupSelectedKey extends WorkGroupEventKey {
  /** Expected evidence version carried through the Reader's selected key objects. */
  fingerprint: string;
}
export interface WorkGroupEvidenceEvent extends WorkGroupEventKey {
  orgId: string;
  workspaceId: string;
  ts?: string;
  taskTitle?: string | null;
  taskRef: Record<string, unknown>;
}

/** One complete-inventory key and its digest of readable projector inputs. */
export type WorkGroupInventoryRow = WorkGroupSelectedKey;

export interface WorkGroupInventorySnapshot {
  orgId: string;
  workspaceId: string;
  userId: string;
  /** Stable, nonempty authorization-scope identifier. */
  scope: string;
  /** Live source generation: changes on reset, erasure or control-head changes. */
  stateRevision: string;
  /** False if the backend has a history floor, partial session or truncated scan. */
  complete: true;
  /** Every currently readable evidence key, before the Reader's source limit. */
  rows: readonly WorkGroupInventoryRow[];
}

export interface WorkGroupEvidenceInventory {
  snapshot(identity: VerifiedIdentity, asOf: number): Promise<WorkGroupInventorySnapshot | null>;
  events(identity: VerifiedIdentity, keys: readonly WorkGroupSelectedKey[], asOf: number): Promise<readonly WorkGroupEvidenceEvent[]>;
}

export interface WorkGroupViewerGrant {
  orgId: string;
  workspaceId: string;
  userId: string;
  scope: string;
  revision: string;
  eventKeys: readonly WorkGroupSelectedKey[];
}

/** Matches work-group-source.ts's structural WorkGroupAuthority interface. */
export interface WorkGroupGrantAuthority {
  grants(identity: VerifiedIdentity, asOf: number): Promise<WorkGroupViewerGrant | null>;
  events(identity: VerifiedIdentity, keys: readonly WorkGroupEventKey[], asOf: number): Promise<readonly WorkGroupEvidenceEvent[]>;
}

export class WorkGroupInventoryUnavailable extends WorkGroupScopeUnavailable {
  constructor() { super("work-group inventory unavailable"); this.name = "WorkGroupInventoryUnavailable"; }
}

const FINGERPRINT = /^[0-9a-f]{64}$/u;
const MAX_KEYS = 100_000;
const validId = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= 512 && !/[\u0000-\u001f\u007f]/u.test(v);
const keyOf = (key: WorkGroupEventKey) => JSON.stringify([key.source, key.sessionId, key.eventId]);
const validKey = (key: unknown): key is WorkGroupEventKey =>
  !!key && typeof key === "object" &&
  validId((key as WorkGroupEventKey).source) && validId((key as WorkGroupEventKey).sessionId) && validId((key as WorkGroupEventKey).eventId);
const validSelectedKey = (key: unknown): key is WorkGroupSelectedKey =>
  validKey(key) && typeof (key as WorkGroupSelectedKey).fingerprint === "string" &&
  FINGERPRINT.test((key as WorkGroupSelectedKey).fingerprint);

/** Exact projector inputs; the inventory must calculate this same digest. */
export function workGroupEvidenceFingerprint(event: WorkGroupEvidenceEvent): string | null {
  if (!validKey(event) || !validId(event.orgId) || !validId(event.workspaceId) ||
      typeof event.ts !== "string" || !Number.isFinite(Date.parse(event.ts)) ||
      !event.taskRef || typeof event.taskRef !== "object" || Array.isArray(event.taskRef) ||
      !validId(event.taskRef.id) ||
      event.taskTitle !== undefined && event.taskTitle !== null && typeof event.taskTitle !== "string") return null;
  return createHash("sha256").update("work-group-evidence/1\n").update(JSON.stringify([
    event.orgId, event.workspaceId, event.source, event.sessionId, event.eventId,
    Date.parse(event.ts), event.taskRef.id, event.taskTitle?.trim() || null,
  ])).digest("hex");
}

/** A digest of the full readable key and evidence-version set, independent of row order. */
export function workGroupEventSetRevision(scope: string, stateRevision: string, rows: readonly WorkGroupInventoryRow[]): string | null {
  if (!validId(scope) || !validId(stateRevision) || rows.length > MAX_KEYS) return null;
  const ordered = new Map<string, string>();
  for (const row of rows) {
    if (!validSelectedKey(row)) return null;
    const key = keyOf(row);
    // An ambiguous key cannot be represented by the Reader's three-part key.
    if (ordered.has(key)) return null;
    ordered.set(key, row.fingerprint);
  }
  const hash = createHash("sha256").update("work-group-event-set/1\n")
    .update(JSON.stringify([scope, stateRevision])).update("\n");
  for (const key of [...ordered.keys()].sort()) hash.update(key).update("\n").update(ordered.get(key)!).update("\n");
  return hash.digest("hex");
}

/**
 * The adapter validates the whole live inventory on each grants() call. The
 * Reader wrapper calls grants() before and after events() and compares scope,
 * revision and the complete key set. An unavailable inventory is null, which
 * that wrapper maps to work_group_viewer_scope_unavailable.
 */
export function createWorkGroupAuthority(inventory: WorkGroupEvidenceInventory): WorkGroupGrantAuthority {
  return {
    async grants(identity, asOf) {
      if (!validId(identity.orgId) || !validId(identity.workspaceId) || !validId(identity.userId) ||
          !Array.isArray(identity.scopes) || !identity.scopes.includes("rth:read") || !Number.isSafeInteger(asOf) || asOf < 0) return null;
      let snapshot: WorkGroupInventorySnapshot | null;
      try { snapshot = await inventory.snapshot(identity, asOf); } catch { return null; }
      if (!snapshot || typeof snapshot !== "object" || snapshot.complete !== true || snapshot.orgId !== identity.orgId || snapshot.workspaceId !== identity.workspaceId ||
          snapshot.userId !== identity.userId || !Array.isArray(snapshot.rows)) return null;
      const revision = workGroupEventSetRevision(snapshot.scope, snapshot.stateRevision, snapshot.rows);
      if (!revision) return null;
      return {
        orgId: identity.orgId, workspaceId: identity.workspaceId, userId: identity.userId,
        scope: snapshot.scope, revision,
        eventKeys: snapshot.rows.map(({ source, sessionId, eventId, fingerprint }) => ({ source, sessionId, eventId, fingerprint })),
      };
    },
    async events(identity, keys, asOf) {
      if (!validId(identity.orgId) || !validId(identity.workspaceId) || !validId(identity.userId) ||
          !Array.isArray(identity.scopes) || !identity.scopes.includes("rth:read") || !Number.isSafeInteger(asOf) || asOf < 0 ||
          !Array.isArray(keys) || keys.length > MAX_KEYS || keys.some(key => !validSelectedKey(key))) throw new WorkGroupInventoryUnavailable();
      const selected = keys as readonly WorkGroupSelectedKey[];
      const requested = new Map(selected.map(key => [keyOf(key), key.fingerprint]));
      if (requested.size !== keys.length) throw new WorkGroupInventoryUnavailable();
      let rows: readonly WorkGroupEvidenceEvent[];
      try { rows = await inventory.events(identity, selected, asOf); } catch { throw new WorkGroupInventoryUnavailable(); }
      if (!Array.isArray(rows) || rows.length !== keys.length || rows.some(value => {
          if (!validKey(value)) return true;
          const row = value as WorkGroupEvidenceEvent;
          return row.orgId !== identity.orgId || row.workspaceId !== identity.workspaceId ||
            requested.get(keyOf(row)) !== workGroupEvidenceFingerprint(row) ||
            typeof row.ts !== "string" || Date.parse(row.ts) > asOf;
        }) ||
          new Set(rows.map(keyOf)).size !== requested.size)
        throw new WorkGroupInventoryUnavailable();
      return rows;
    },
  };
}
