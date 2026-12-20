/**
 * Pure transition plan for one durable native-brief obligation per original.
 * The caller supplies the structural result of decideOriginalClaim; this file
 * does not repeat its grant, access, object or supersession policy. A plan is
 * not a queue, a claim, a SQL transaction, or a visible summary response.
 *
 * The eventual store must insert the obligation with the canonical receipt
 * in one transaction, compare-and-swap every generation, and recheck access
 * and erasure before work, publication and delivery. The first creation clock
 * and earliest visible queue ACK are immutable, including after retry/restore.
 * The caller must derive the obligation and claim decision from the same
 * verified original evidence; the policy key alone omits physical provenance.
 */

export interface NativeOriginalKey {
  tenantId: string;
  workspaceId: string;
  originalId: string;
  canonicalRevision: string;
  surface: "native";
}

export type NativeClaimDecision =
  | { status: "eligible"; key: Omit<NativeOriginalKey, "surface"> &
      { surface: "search" | "native" } }
  | { status: "withheld"; reason: "erased" | "revoked" | "expired" | "superseded" }
  | { status: "unresolved"; reason: string };

export interface ClockInterval {
  earliestMs: number;
  latestMs: number;
}

export interface NativeObligation {
  key: NativeOriginalKey;
  physicalSessionId: string;
  machineId: string;
  sourceSha256: string;
  inputMapSha256: string;
  /** First immutable creation, not admission or worker pickup. */
  creation: ClockInterval;
  /** Null means no user-visible queue ACK has been proved. */
  queueAck: ClockInterval | null;
}

export type NativeOutboxState =
  | { kind: "pending" }
  | { kind: "claimed"; leaseId: string }
  | { kind: "published"; resultSha256: string; resultBytes: number };

export interface NativeOutboxRow extends NativeObligation {
  generation: number;
  state: NativeOutboxState;
}

export type NativeOutboxEvent =
  | { kind: "ensure" }
  | { kind: "claim"; expectedGeneration: number; leaseId: string }
  | { kind: "release"; expectedGeneration: number; leaseId: string }
  | { kind: "publish"; expectedGeneration: number; leaseId: string;
      resultKind: "native"; resultSha256: string; resultBytes: number;
      resultTenantId: string; resultWorkspaceId: string;
      resultOriginalId: string; resultRevision: string;
      resultPhysicalSessionId: string; resultMachineId: string;
      resultSourceSha256: string; resultInputMapSha256: string };

export type NativeOutboxPlan =
  | { status: "write"; operation: "insert" | "cas"; next: NativeOutboxRow;
      expectedGeneration: number | null }
  | { status: "same"; row: NativeOutboxRow }
  | { status: "withheld"; reason: "erased" | "revoked" | "expired" | "superseded" }
  | { status: "unresolved"; reason: "policy" | "identity" | "clock" | "state" | "stale" | "result" };

const SHA256 = /^[a-f0-9]{64}$/;
const REVISION = /^(0|[1-9][0-9]*)$/;

function sha256(value: unknown): value is string {
  return typeof value === "string" && SHA256.test(value);
}

function revision(value: unknown): value is string {
  return typeof value === "string" && REVISION.test(value);
}

function id(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !/[\u0000-\u001f\u007f]/.test(value);
}

function interval(value: unknown): value is ClockInterval {
  if (value === null || typeof value !== "object" || Array.isArray(value))
    return false;
  const bounds = value as ClockInterval;
  return Number.isSafeInteger(bounds.earliestMs) &&
    Number.isSafeInteger(bounds.latestMs) && bounds.earliestMs >= 0 &&
    bounds.latestMs >= bounds.earliestMs;
}

function sameInterval(a: ClockInterval | null, b: ClockInterval | null): boolean {
  return a === null || b === null ? a === b
    : a.earliestMs === b.earliestMs && a.latestMs === b.latestMs;
}

function validObligation(o: NativeObligation): boolean {
  return o?.key?.surface === "native" && id(o.key.tenantId) &&
    id(o.key.workspaceId) && id(o.key.originalId) &&
    revision(o.key.canonicalRevision) && id(o.physicalSessionId) &&
    id(o.machineId) && sha256(o.sourceSha256) &&
    sha256(o.inputMapSha256) && interval(o.creation) &&
    (o.queueAck === null || interval(o.queueAck));
}

function sameIdentity(a: NativeObligation, b: NativeObligation): boolean {
  return a.key.tenantId === b.key.tenantId &&
    a.key.workspaceId === b.key.workspaceId &&
    a.key.originalId === b.key.originalId &&
    a.key.canonicalRevision === b.key.canonicalRevision &&
    a.key.surface === b.key.surface &&
    a.physicalSessionId === b.physicalSessionId && a.machineId === b.machineId &&
    a.sourceSha256 === b.sourceSha256 &&
    a.inputMapSha256 === b.inputMapSha256;
}

function validState(state: NativeOutboxState): boolean {
  if (state?.kind === "pending") return true;
  if (state?.kind === "claimed") return id(state.leaseId);
  return state?.kind === "published" && sha256(state.resultSha256) &&
    Number.isSafeInteger(state.resultBytes) && state.resultBytes > 0;
}

/** Return a proposed single-row transition. A writer must commit it with CAS. */
export function planNativeOutboxTransition(
  decision: NativeClaimDecision,
  obligation: NativeObligation,
  stored: NativeOutboxRow | null,
  event: NativeOutboxEvent,
): NativeOutboxPlan {
  if (decision?.status === "withheld")
    return { status: "withheld", reason: decision.reason };
  if (decision?.status !== "eligible")
    return { status: "unresolved", reason: "policy" };
  if (!validObligation(obligation) ||
      decision.key?.tenantId !== obligation.key.tenantId ||
      decision.key.workspaceId !== obligation.key.workspaceId ||
      decision.key.originalId !== obligation.key.originalId ||
      decision.key.canonicalRevision !== obligation.key.canonicalRevision ||
      decision.key.surface !== "native")
    return { status: "unresolved", reason: "identity" };

  if (stored === null) {
    if (event?.kind !== "ensure") return { status: "unresolved", reason: "state" };
    return { status: "write", operation: "insert", expectedGeneration: null,
      next: { ...obligation, generation: 0, state: { kind: "pending" } } };
  }
  if (!validObligation(stored) || !sameIdentity(stored, obligation))
    return { status: "unresolved", reason: "identity" };
  if (!sameInterval(stored.creation, obligation.creation) ||
      !sameInterval(stored.queueAck, obligation.queueAck))
    return { status: "unresolved", reason: "clock" };
  if (!Number.isSafeInteger(stored.generation) || stored.generation < 0 ||
      !validState(stored.state))
    return { status: "unresolved", reason: "state" };
  if (event?.kind === "ensure") return { status: "same", row: stored };
  if (!Number.isSafeInteger(event?.expectedGeneration) ||
      event.expectedGeneration !== stored.generation)
    return { status: "unresolved", reason: "stale" };
  const generation = stored.generation + 1;
  if (!Number.isSafeInteger(generation))
    return { status: "unresolved", reason: "state" };

  let state: NativeOutboxState;
  if (event.kind === "claim") {
    if (stored.state.kind !== "pending" || !id(event.leaseId))
      return { status: "unresolved", reason: "state" };
    state = { kind: "claimed", leaseId: event.leaseId };
  } else if (event.kind === "release") {
    if (stored.state.kind !== "claimed" || stored.state.leaseId !== event.leaseId)
      return { status: "unresolved", reason: "stale" };
    state = { kind: "pending" };
  } else if (event.kind === "publish") {
    if (stored.state.kind !== "claimed" || stored.state.leaseId !== event.leaseId)
      return { status: "unresolved", reason: "stale" };
    if (event.resultKind !== "native" || !sha256(event.resultSha256) ||
        !Number.isSafeInteger(event.resultBytes) || event.resultBytes <= 0 ||
        event.resultTenantId !== obligation.key.tenantId ||
        event.resultWorkspaceId !== obligation.key.workspaceId ||
        event.resultOriginalId !== obligation.key.originalId ||
        event.resultRevision !== obligation.key.canonicalRevision ||
        event.resultPhysicalSessionId !== obligation.physicalSessionId ||
        event.resultMachineId !== obligation.machineId ||
        event.resultSourceSha256 !== obligation.sourceSha256 ||
        event.resultInputMapSha256 !== obligation.inputMapSha256)
      return { status: "unresolved", reason: "result" };
    state = { kind: "published", resultSha256: event.resultSha256,
      resultBytes: event.resultBytes };
  } else {
    return { status: "unresolved", reason: "state" };
  }
  return { status: "write", operation: "cas", expectedGeneration: stored.generation,
    next: { ...stored, generation, state } };
}
