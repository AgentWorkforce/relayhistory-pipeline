/**
 * Shape one verified original bundle for the claim policy and native outbox.
 * This adapter does not decide eligibility, verify producer evidence, widen or
 * infer clocks, or create work. The caller must obtain every field from the
 * same original's durable evidence and pass the policy decision to the outbox.
 *
 * Keep independently attested access, grant, reservation, object, membership
 * and supersession records intact. In particular, never replace their claimed
 * identities with request values: decideOriginalClaim must see conflicts.
 * The policy and outbox modules live on separate unlanded branches, so this
 * structural adapter deliberately imports neither one.
 */

export interface OriginalIdentity {
  tenantId: string;
  workspaceId: string;
  physicalSessionId: string;
  machineId: string;
  originalId: string;
  canonicalRevision: string;
  sourceSha256: string;
  inputMapSha256: string;
}

export interface ClockInterval {
  earliestMs: number;
  latestMs: number;
}

/**
 * A trust-bounded input assembled from one original's durable records. The
 * evidence records retain their own identity fields for the policy to check.
 * A null queue ACK means no user-visible acknowledgement is proved.
 */
export interface VerifiedOriginalBundle {
  original: OriginalIdentity;
  access: Readonly<Record<string, unknown>>;
  grant: Readonly<Record<string, unknown>>;
  reservation: Readonly<Record<string, unknown>>;
  object: Readonly<Record<string, unknown>>;
  membership: Readonly<Record<string, unknown>>;
  supersession: Readonly<Record<string, unknown>>;
  creation: ClockInterval;
  queueAck: ClockInterval | null;
}

export interface NativePolicyInput {
  request: OriginalIdentity & { surface: "native" };
  access: Readonly<Record<string, unknown>>;
  grant: Readonly<Record<string, unknown>>;
  reservation: Readonly<Record<string, unknown>>;
  object: Readonly<Record<string, unknown>>;
  membership: Readonly<Record<string, unknown>>;
  supersession: Readonly<Record<string, unknown>>;
}

export interface NativeObligationInput {
  key: {
    tenantId: string;
    workspaceId: string;
    originalId: string;
    canonicalRevision: string;
    surface: "native";
  };
  physicalSessionId: string;
  machineId: string;
  sourceSha256: string;
  inputMapSha256: string;
  creation: ClockInterval;
  queueAck: ClockInterval | null;
}

export interface NativeOriginalInputs {
  policyInput: NativePolicyInput;
  obligation: NativeObligationInput;
}

/**
 * Copy the request identity once into both inputs. This does not certify that
 * the request matches producer evidence; the claim policy decides that.
 */
export function adaptVerifiedOriginalForNative(
  bundle: VerifiedOriginalBundle,
): NativeOriginalInputs {
  const original = bundle.original;
  const request: NativePolicyInput["request"] = {
    tenantId: original.tenantId,
    workspaceId: original.workspaceId,
    physicalSessionId: original.physicalSessionId,
    machineId: original.machineId,
    originalId: original.originalId,
    canonicalRevision: original.canonicalRevision,
    sourceSha256: original.sourceSha256,
    inputMapSha256: original.inputMapSha256,
    surface: "native",
  };
  return {
    policyInput: {
      request,
      access: { ...bundle.access },
      grant: { ...bundle.grant },
      reservation: { ...bundle.reservation },
      object: { ...bundle.object },
      membership: { ...bundle.membership },
      supersession: { ...bundle.supersession },
    },
    obligation: {
      key: {
        tenantId: request.tenantId,
        workspaceId: request.workspaceId,
        originalId: request.originalId,
        canonicalRevision: request.canonicalRevision,
        surface: "native",
      },
      physicalSessionId: request.physicalSessionId,
      machineId: request.machineId,
      sourceSha256: request.sourceSha256,
      inputMapSha256: request.inputMapSha256,
      creation: { earliestMs: bundle.creation.earliestMs,
        latestMs: bundle.creation.latestMs },
      queueAck: bundle.queueAck === null ? null : {
        earliestMs: bundle.queueAck.earliestMs,
        latestMs: bundle.queueAck.latestMs,
      },
    },
  };
}
