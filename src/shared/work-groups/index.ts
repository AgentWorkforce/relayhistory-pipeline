import { z } from "zod";

export const WORK_GROUPS_CONTRACT = "session-intel-work-groups/1";
const id = z.string().min(1);
const time = z.iso.datetime();
const session = z.strictObject({ source: id, sessionId: id });

export const workGroupEvidenceSchema = z.strictObject({
  session,
  eventId: id,
  kind: z.enum(["declaration", "inference", "spawn", "delegation", "peer", "ownership", "mention"]),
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
  role: z.enum(["owner", "contributor", "unknown"]),
  ...activityFields,
  idle: z.boolean().nullable(),
  presence: z.strictObject({ observedAt: time, expiresAt: time }).nullable(),
  lifecycle: z.enum(["unknown", "running", "ended"]),
  outcome: z.enum(["unknown", "succeeded", "failed", "cancelled"]),
  humanDecision: z.enum(["unknown", "pending", "approved", "declined"]),
});

export const workGroupEdgeSchema = z.strictObject({
  kind: z.enum(["spawn", "delegation", "peer"]),
  from: session,
  to: session.nullable(),
  evidence,
});

export const workGroupSchema = z.strictObject({
  id,
  kind: z.enum(["explicit", "suggested"]),
  evidence,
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
    session,
    relation: z.enum(["owner", "mention"]),
    evidence,
  })),
});

export const workGroupsPageSchema = z.strictObject({
  contract: z.literal(WORK_GROUPS_CONTRACT),
  workspace: id,
  snapshotId: id,
  asOf: time,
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
