import { z } from "zod";

export const WORK_GROUPS_CONTRACT = "session-intel-work-groups/1";
const id = z.string().min(1);
const time = z.iso.datetime();
const session = z.strictObject({ source: id, sessionId: id });

export const workGroupEvidenceSchema = z.strictObject({
  session,
  eventId: id,
  observedAt: time,
  kind: z.enum([
    "declaration", "handoff", "inference", "spawn", "delegation", "peer", "fork", "reports_to",
    "ownership", "mention", "terminal", "request", "resolved", "reopened", "presence",
  ]),
});
const evidence = z.array(workGroupEvidenceSchema).min(1);

export const workGroupActivitySchema = z.strictObject({
  at: time,
  kind: z.enum(["commit", "message", "pr_update"]),
  session,
  eventId: id,
});

const activityFields = {
  latestActivity: workGroupActivitySchema.nullable(),
  activityCoverage: z.enum(["complete", "partial", "stale", "missing"]),
};

export const workGroupMemberSchema = z.strictObject({
  session,
  displayName: id.nullable(),
  registrationRef: id.nullable(),
  membershipEvidence: evidence,
  role: z.enum(["owner", "contributor", "unknown"]),
  ...activityFields,
  idle: z.boolean().nullable(),
  presence: z.strictObject({ observedAt: time, expiresAt: time, evidence }).nullable(),
  lifecycle: z.enum(["unknown", "running", "ended"]),
  outcome: z.enum(["unknown", "succeeded", "failed", "cancelled"]),
  humanDecision: z.enum(["unknown", "pending", "approved", "declined"]),
});

export const workGroupEdgeSchema = z.strictObject({
  kind: z.enum(["spawn", "delegation", "peer", "fork", "reports_to"]),
  from: session,
  to: session.nullable(),
  evidence,
});

export const workGroupSchema = z.strictObject({
  id,
  kind: z.enum(["explicit", "suggested"]),
  evidence,
  summary: id.nullable(),
  outcome: z.strictObject({
    state: z.enum(["unknown", "succeeded", "failed", "cancelled"]),
    reason: id.nullable(),
    evidence: z.array(workGroupEvidenceSchema),
  }),
  decisions: z.array(z.strictObject({
    id,
    owner: id.nullable(),
    action: id,
    status: z.enum(["pending", "resolved", "reopened"]),
    resolution: id.nullable(),
    evidence,
  })),
  ownerSessions: z.array(session),
  state: z.enum(["open", "completed", "unknown"]),
  ...activityFields,
  stalledOpen: z.boolean().nullable(),
  memberCount: z.int().positive(),
  members: z.array(workGroupMemberSchema).min(1),
  edges: z.array(workGroupEdgeSchema),
  pullRequests: z.array(z.strictObject({
    repository: id,
    number: z.int().positive(),
    relations: z.array(z.strictObject({
      session,
      relation: z.enum(["owner", "mention"]),
      evidence,
    })).min(1),
  })),
});

export const workGroupsPageSchema = z.strictObject({
  contract: z.literal(WORK_GROUPS_CONTRACT),
  workspace: id,
  snapshotId: id,
  asOf: time,
  sourceCoverage: z.array(z.strictObject({
    source: id,
    status: z.enum(["complete", "partial", "stale", "missing"]),
    through: time.nullable(),
  })),
  inactivityDays: z.int().positive(),
  groups: z.array(workGroupSchema),
  nextCursor: id.nullable(),
});

export type WorkGroupsPage = z.infer<typeof workGroupsPageSchema>;
export type WorkGroup = z.infer<typeof workGroupSchema>;
export type WorkGroupMember = z.infer<typeof workGroupMemberSchema>;
export type WorkGroupEdge = z.infer<typeof workGroupEdgeSchema>;
export type WorkGroupEvidence = z.infer<typeof workGroupEvidenceSchema>;
export type WorkGroupActivity = z.infer<typeof workGroupActivitySchema>;

// Server-internal context from the authenticated handle and the current authorized read.
// The reader must verify the handle, expiry and current grants before using this comparison.
const bindingSchema = z.strictObject({
  contract: z.literal(WORK_GROUPS_CONTRACT),
  organization: id,
  workspace: id,
  viewer: id,
  scope: id,
  authorizationRevision: id,
  query: id,
  snapshotId: id,
  asOf: time,
  inactivityDays: z.int().positive(),
});
export type WorkGroupCursorBinding = z.infer<typeof bindingSchema>;

export function matchesWorkGroupCursorBinding(saved: WorkGroupCursorBinding, current: WorkGroupCursorBinding): boolean {
  return bindingSchema.safeParse(saved).success && bindingSchema.safeParse(current).success &&
    bindingSchema.keyof().options.every(key => saved[key] === current[key]);
}

export function compareWorkGroupIds(left: Pick<WorkGroup, "id">, right: Pick<WorkGroup, "id">): number {
  return Buffer.compare(Buffer.from(left.id, "utf8"), Buffer.from(right.id, "utf8"));
}
