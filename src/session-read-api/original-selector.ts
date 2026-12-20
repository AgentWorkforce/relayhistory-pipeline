/**
 * Resolve one explicitly requested, durable original from trusted, already
 * scoped records. This is a pure selection precheck, not a read authorization
 * or response. The caller must validate the current alias/access authority
 * before lookup and again at delivery, including cache hits, and map every
 * unavailable or unresolved result to a non-disclosing external response.
 *
 * No latest pointer or fallback is accepted. A missing original or revision
 * selector cannot silently select a newer upload or a different machine.
 */

export interface SelectedOriginal {
  tenantId: string;
  workspaceId: string;
  source: string;
  physicalSessionId: string;
  machineId: string;
  originalId: string;
  canonicalRevision: string;
  sourceSha256: string;
  inputMapSha256: string;
  objectKey: string;
  objectVersionId: string;
}

export type OriginalSelection =
  | { status: "selected"; original: SelectedOriginal }
  | { status: "withheld"; reason: "unavailable" | "unauthorized" | "erased" | "revoked" | "expired" }
  | { status: "unresolved"; reason: "request" | "policy" | "ambiguous" | "candidate" | "identity_conflict" };

type Evidence = Record<string, unknown>;
const REVISION = /^(0|[1-9][0-9]*)$/;
const DIGEST = /^[a-f0-9]{64}$/;
const POLICY_SCOPE = [
  "principalId", "tenantId", "workspaceId", "source", "logicalSessionId",
  "physicalSessionId", "machineId", "aliasId", "aliasGeneration",
  "originalId", "canonicalRevision",
] as const;
const ORIGINAL_SCOPE = [
  "tenantId", "workspaceId", "source", "physicalSessionId", "machineId",
  "originalId", "canonicalRevision",
] as const;

function record(value: unknown): Evidence | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Evidence : null;
}

function id(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !/[\u0000-\u001f\u007f]/.test(value);
}

function same(a: Evidence, b: Evidence, fields: readonly string[]): boolean {
  return fields.every((field) => a[field] === b[field]);
}

function validRequest(request: Evidence): boolean {
  return POLICY_SCOPE.every((field) => id(request[field])) &&
    typeof request.canonicalRevision === "string" &&
    REVISION.test(request.canonicalRevision);
}

function validCandidate(candidate: Evidence): boolean {
  return candidate.state === "durable_verified" &&
    ORIGINAL_SCOPE.every((field) => id(candidate[field])) &&
    typeof candidate.canonicalRevision === "string" &&
    REVISION.test(candidate.canonicalRevision) &&
    typeof candidate.sourceSha256 === "string" && DIGEST.test(candidate.sourceSha256) &&
    typeof candidate.inputMapSha256 === "string" && DIGEST.test(candidate.inputMapSha256) &&
    id(candidate.objectKey) && id(candidate.objectVersionId);
}

export function selectExactOriginal(value: unknown): OriginalSelection {
  const input = record(value);
  const request = record(input?.request);
  if (!request || !validRequest(request))
    return { status: "unresolved", reason: "request" };

  const policy = record(input?.policy);
  if (!policy || !same(request, policy, POLICY_SCOPE))
    return { status: "unresolved", reason: "policy" };

  if (policy.erased === true) return { status: "withheld", reason: "erased" };
  if (policy.revoked === true) return { status: "withheld", reason: "revoked" };
  if (policy.expired === true) return { status: "withheld", reason: "expired" };
  if (policy.state === "denied") return { status: "withheld", reason: "unauthorized" };
  if (policy.state !== "authorized" ||
      typeof policy.erased !== "boolean" ||
      typeof policy.revoked !== "boolean" ||
      typeof policy.expired !== "boolean")
    return { status: "unresolved", reason: "policy" };

  const candidates = input?.candidates;
  if (!Array.isArray(candidates))
    return { status: "unresolved", reason: "candidate" };
  if (candidates.length === 0) return { status: "withheld", reason: "unavailable" };
  // The caller queries exact scoped candidates. Never choose among duplicates,
  // even if their visible fields look identical: they may conceal reuse.
  if (candidates.length !== 1) return { status: "unresolved", reason: "ambiguous" };

  const candidate = record(candidates[0]);
  if (!candidate || !validCandidate(candidate))
    return { status: "unresolved", reason: "candidate" };
  if (!same(request, candidate, ORIGINAL_SCOPE))
    return { status: "unresolved", reason: "identity_conflict" };

  return { status: "selected", original: {
    tenantId: candidate.tenantId as string,
    workspaceId: candidate.workspaceId as string,
    source: candidate.source as string,
    physicalSessionId: candidate.physicalSessionId as string,
    machineId: candidate.machineId as string,
    originalId: candidate.originalId as string,
    canonicalRevision: candidate.canonicalRevision as string,
    sourceSha256: candidate.sourceSha256 as string,
    inputMapSha256: candidate.inputMapSha256 as string,
    objectKey: candidate.objectKey as string,
    objectVersionId: candidate.objectVersionId as string,
  } };
}
