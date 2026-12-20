/**
 * Compare the revision bound to a durable upload with the revision bound to a
 * completed, visible native brief. This is an evidence check, not an access
 * check: callers must obtain both records from trusted storage and enforce
 * current access, expiry and erasure at delivery.
 *
 * In particular, a 412, a latest-session pointer, a fallback brief and an
 * equal source digest on a different original do not supply this evidence.
 */

const IDENTITY_FIELDS = [
  "tenantId",
  "workspaceId",
  "physicalSessionId",
  "machineId",
  "originalId",
  "canonicalRevision",
  "sourceSha256",
  "inputMapSha256",
  "objectVersionId",
] as const;

export type RevisionField = (typeof IDENTITY_FIELDS)[number];
export type RevisionMatchResult =
  | { status: "match" }
  | { status: "missing"; field: RevisionField | "accepted" | "nativeDelivery" }
  | { status: "mismatch"; field: RevisionField };

type Evidence = Record<string, unknown>;

function record(value: unknown): Evidence | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Evidence
    : null;
}

function valid(field: RevisionField, value: unknown): value is string {
  if (typeof value !== "string" || value.length === 0) return false;
  if (field === "sourceSha256" || field === "inputMapSha256")
    return /^[a-f0-9]{64}$/.test(value);
  if (field === "canonicalRevision") return /^(0|[1-9][0-9]*)$/.test(value);
  return !/[\u0000-\u001f\u007f]/.test(value);
}

export function matchAcceptedRevisionToNativeBrief(
  acceptedValue: unknown,
  visibleValue: unknown,
): RevisionMatchResult {
  const accepted = record(acceptedValue);
  if (!accepted || accepted.status !== "durable")
    return { status: "missing", field: "accepted" };

  const visible = record(visibleValue);
  if (!visible || visible.kind !== "native" || visible.status !== "complete")
    return { status: "missing", field: "nativeDelivery" };

  let missing: RevisionField | undefined;
  for (const field of IDENTITY_FIELDS) {
    if (!valid(field, accepted[field]) || !valid(field, visible[field])) {
      missing ??= field;
    } else if (accepted[field] !== visible[field]) {
      // A known conflict takes precedence over another field's missing proof.
      return { status: "mismatch", field };
    }
  }
  return missing ? { status: "missing", field: missing } : { status: "match" };
}
