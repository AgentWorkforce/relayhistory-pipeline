/**
 * A pure precheck for one original and one consumer surface. Inputs must come
 * from trusted, independently verified producer and privacy records. This
 * function does not verify a signature or stored bytes, reserve capacity,
 * acquire a claim, authorize a read, or publish a result. The eventual store
 * claim and delivery must repeat the current access and erasure fences.
 *
 * A latest-session pointer is deliberately absent. It cannot select or cancel
 * an explicit original. Supersession requires an explicit disposition for the
 * requested scoped original and revision; missing policy never defaults to
 * either retention or supersession.
 */

export type OriginalSurface = "search" | "native";
export interface OriginalClaimKey {
  tenantId: string;
  workspaceId: string;
  originalId: string;
  canonicalRevision: string;
  surface: OriginalSurface;
}

export type OriginalClaimDecision =
  | { status: "eligible"; key: OriginalClaimKey }
  | { status: "withheld"; reason: "erased" | "revoked" | "expired" | "superseded" }
  | { status: "unresolved"; reason: "request" | "access" | "grant" | "reservation" | "object" | "membership" | "supersession" | "identity_conflict" };

type Evidence = Record<string, unknown>;
const DIGEST = /^[a-f0-9]{64}$/;
const REVISION = /^(0|[1-9][0-9]*)$/;

function record(value: unknown): Evidence | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Evidence : null;
}

function id(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !/[\u0000-\u001f\u007f]/.test(value);
}

function digest(value: unknown): value is string {
  return typeof value === "string" && DIGEST.test(value);
}

function bytes(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function original(e: Evidence): boolean {
  return id(e.tenantId) && id(e.workspaceId) && id(e.physicalSessionId) &&
    id(e.machineId) && id(e.originalId) &&
    typeof e.canonicalRevision === "string" && REVISION.test(e.canonicalRevision) &&
    digest(e.sourceSha256) && digest(e.inputMapSha256);
}

function same(a: Evidence, b: Evidence, fields: readonly string[]): boolean {
  return fields.every((field) => a[field] === b[field]);
}

const SCOPE = ["tenantId", "workspaceId"] as const;
const ORIGINAL = [
  ...SCOPE, "physicalSessionId", "machineId", "originalId",
  "canonicalRevision", "sourceSha256", "inputMapSha256",
] as const;

export function decideOriginalClaim(value: unknown): OriginalClaimDecision {
  const input = record(value);
  const request = record(input?.request);
  if (!request || !original(request) ||
      (request.surface !== "search" && request.surface !== "native"))
    return { status: "unresolved", reason: "request" };

  const access = record(input?.access);
  if (!access || !same(request, access,
      ["tenantId", "workspaceId", "physicalSessionId", "originalId", "canonicalRevision"]))
    return { status: "unresolved", reason: "access" };
  // Explicit denies take priority even if older producer evidence is absent.
  if (access.erased === true) return { status: "withheld", reason: "erased" };
  if (access.revoked === true) return { status: "withheld", reason: "revoked" };
  if (access.expired === true) return { status: "withheld", reason: "expired" };
  if (typeof access.erased !== "boolean" ||
      typeof access.revoked !== "boolean" || typeof access.expired !== "boolean")
    return { status: "unresolved", reason: "access" };

  const grant = record(input?.grant);
  if (!grant || grant.state !== "finite_verified" || !id(grant.grantId) ||
      !id(grant.tenantId) || !id(grant.workspaceId) || !id(grant.objectKey) ||
      !digest(grant.encodedSha256) || !bytes(grant.encodedBytes) ||
      grant.lengthEnforced !== true || grant.checksumEnforced !== true ||
      grant.createOnly !== true)
    return { status: "unresolved", reason: "grant" };

  const reservation = record(input?.reservation);
  if (!reservation || reservation.state !== "durable_committed" ||
      !id(reservation.grantId) || !id(reservation.tenantId) ||
      !id(reservation.workspaceId) || !id(reservation.objectKey) ||
      reservation.capacityBounded !== true)
    return { status: "unresolved", reason: "reservation" };

  const object = record(input?.object);
  if (!object || object.state !== "immutable_verified" ||
      !id(object.grantId) || !id(object.tenantId) ||
      !id(object.workspaceId) || !id(object.objectKey) || !id(object.objectVersionId) ||
      !digest(object.encodedSha256) || !bytes(object.encodedBytes) ||
      object.creationBoundsVerified !== true)
    return { status: "unresolved", reason: "object" };

  const membership = record(input?.membership);
  if (!membership || membership.state !== "verified" || !original(membership) ||
      !id(membership.grantId) || !id(membership.objectKey) ||
      !id(membership.objectVersionId))
    return { status: "unresolved", reason: "membership" };

  const supersession = record(input?.supersession);
  if (!supersession ||
      (supersession.state !== "retained" && supersession.state !== "superseded") ||
      !id(supersession.tenantId) || !id(supersession.workspaceId) ||
      !id(supersession.originalId) ||
      typeof supersession.canonicalRevision !== "string" ||
      !REVISION.test(supersession.canonicalRevision))
    return { status: "unresolved", reason: "supersession" };

  if (!same(request, grant, SCOPE) || !same(grant, reservation,
      ["grantId", "tenantId", "workspaceId", "objectKey"]) ||
      !same(grant, object,
        ["grantId", "tenantId", "workspaceId", "objectKey", "encodedSha256", "encodedBytes"]) ||
      !same(request, membership, ORIGINAL) ||
      !same(object, membership, ["grantId", "objectKey", "objectVersionId"]) ||
      !same(request, supersession,
        ["tenantId", "workspaceId", "originalId", "canonicalRevision"]))
    return { status: "unresolved", reason: "identity_conflict" };

  if (supersession.state === "superseded")
    return { status: "withheld", reason: "superseded" };

  return { status: "eligible", key: {
    tenantId: request.tenantId as string,
    workspaceId: request.workspaceId as string,
    originalId: request.originalId as string,
    canonicalRevision: request.canonicalRevision as string,
    surface: request.surface as OriginalSurface,
  } };
}
