/**
 * Contract `session-intel-work-groups/2` (docs/design/work-groups-v2-semantic.md). Source only: no route, reader,
 * producer or migration uses it yet. The v1 contract in ./index.ts is unchanged and stays the default response.
 *
 * - Exact groups are the v1 group plus optional, non-null label keys and an optional per-member membership origin.
 * - Semantic groups are a v2-only variant (kind "semantic"). Membership, confidence, freshness and ids are owned
 *   by the option-3 semantic producer; the legacy v1 `summary` key is absent and evidence is a recorded summary,
 *   never a fabricated event id.
 * - Generated titles and summaries are display metadata only and never decide membership, ids or access.
 */
import { z } from "zod";
import {
  WORK_GROUPS_CONTRACT,
  workGroupEvidenceSchema,
  workGroupMemberSchema,
  workGroupSchema,
  workGroupsPageSchema,
} from "./index.ts";

export const WORK_GROUPS_CONTRACT_V2 = "session-intel-work-groups/2";
const id = z.string().min(1);
const time = z.iso.datetime();
const sha = z.string().regex(/^sha256:[0-9a-f]{64}$/u);
const session = z.strictObject({ source: id, sessionId: id });

export const workGroupScoreSchema = z.strictObject({ score: z.number().min(0).max(1), version: id });
export const workGroupMembershipOriginSchema = z.enum(["semantic", "spawn", "task_title"]);
export const workGroupTitleSourceSchema = z.enum(["model", "task_title", "spawn_root"]);
export const workGroupLabelFallbackSchema = z.enum([
  "labels_off", "pending", "model_failed", "unsafe_output", "budget", "expired", "inputs_unavailable",
]);
export const workGroupGenerationSchema = z.strictObject({
  model: id,
  promptVersion: id,
  schemaVersion: id,
  inputsFingerprint: sha,
  inputMemberCount: z.int().positive(),
  generatedAt: time,
  expiresAt: time,
  state: z.enum(["fresh", "stale"]),
});
export const workGroupFreshnessSchema = z.strictObject({ through: time, generatedAt: time, expiresAt: time });

/** Optional label keys: absent when they do not apply, never null. */
const label = {
  title: z.string().min(1).max(80).optional(),
  titleSource: workGroupTitleSourceSchema.optional(),
  generatedSummary: z.strictObject({ text: z.string().min(1).max(600) }).optional(),
  generation: workGroupGenerationSchema.optional(),
  labelFallback: workGroupLabelFallbackSchema.optional(),
};

export const recordedSummaryEvidenceSchema = z.strictObject({
  kind: z.literal("recorded_summary"),
  session,
  summaryVersion: time,
  summarySha256: sha,
  candidateFingerprint: sha,
});

export const exactWorkGroupMemberV2Schema = workGroupMemberSchema.extend({
  membershipOrigin: workGroupMembershipOriginSchema.exclude(["semantic"]).optional(),
});
export const semanticWorkGroupMemberV2Schema = workGroupMemberSchema.extend({
  role: z.literal("unknown"),
  membershipEvidence: z.array(recordedSummaryEvidenceSchema).min(1),
  membershipOrigin: z.literal("semantic"),
  confidence: workGroupScoreSchema,
});

export const exactWorkGroupV2Schema = workGroupSchema.extend({
  kind: z.literal("explicit"),
  ...label,
  members: z.array(exactWorkGroupMemberV2Schema).min(1),
});
export const semanticWorkGroupV2Schema = workGroupSchema.omit({ summary: true }).extend({
  id: z.string().regex(/^wg_semantic_[A-Za-z0-9_-]{1,200}$/u),
  kind: z.literal("semantic"),
  evidence: z.array(recordedSummaryEvidenceSchema).min(1),
  ownerSessions: z.array(session).max(0),
  edges: z.array(z.never()).max(0),
  decisions: z.array(z.never()).max(0),
  pullRequests: z.array(z.never()).max(0),
  outcome: z.strictObject({
    state: z.literal("unknown"),
    reason: z.null(),
    evidence: z.array(workGroupEvidenceSchema).max(0),
  }),
  confidence: workGroupScoreSchema,
  freshness: workGroupFreshnessSchema,
  ...label,
  titleSource: z.literal("model").optional(),
  members: z.array(semanticWorkGroupMemberV2Schema).min(2).max(12),
});
export const workGroupV2Schema = z.discriminatedUnion("kind", [exactWorkGroupV2Schema, semanticWorkGroupV2Schema]);

const norm = (text: string) => text.normalize("NFKC").toLowerCase().replace(/\s+/gu, " ").trim();
const sessionKey = (s: { source: string; sessionId: string }) => JSON.stringify([s.source, s.sessionId]);
const ORIGIN_EVIDENCE = { spawn: "spawn", task_title: "declaration" } as const;

/** Cross-field rules shared by every v2 group; reported per group path. */
export function workGroupV2Issues(group: z.infer<typeof workGroupV2Schema>): string[] {
  const issues: string[] = [];
  if ((group.title === undefined) !== (group.titleSource === undefined)) issues.push("title and titleSource travel together");
  const model = group.titleSource === "model" || group.generatedSummary !== undefined;
  if (model !== (group.generation !== undefined)) issues.push("generation is present exactly when model text is served");
  if (model && group.labelFallback !== undefined) issues.push("labelFallback only without model text");
  if (group.title !== undefined && group.generatedSummary !== undefined &&
      norm(group.generatedSummary.text).startsWith(norm(group.title)))
    issues.push("generated summary must be distinct from the title");
  if (group.kind === "explicit") {
    for (const member of group.members) {
      if (member.membershipOrigin !== undefined &&
          !member.membershipEvidence.some(e => e.kind === ORIGIN_EVIDENCE[member.membershipOrigin!]))
        issues.push("exact membership origin must match its evidence");
    }
  } else {
    if (group.memberCount !== group.members.length) issues.push("a semantic group is served whole");
    const members = new Set(group.members.map(m => sessionKey(m.session)));
    if (members.size !== group.members.length) issues.push("semantic members are distinct");
    for (const member of group.members) {
      if (member.membershipEvidence.some(e => sessionKey(e.session) !== sessionKey(member.session)))
        issues.push("semantic membership evidence cites the member's own summary");
    }
    if (group.evidence.some(e => !members.has(sessionKey(e.session))))
      issues.push("semantic group evidence cites only members");
  }
  return issues;
}

export const workGroupsPageV2Schema = workGroupsPageSchema.extend({
  contract: z.literal(WORK_GROUPS_CONTRACT_V2),
  labels: z.strictObject({ state: z.enum(["on", "off"]) }),
  groups: z.array(workGroupV2Schema),
}).superRefine((page, ctx) => page.groups.forEach((group, index) => {
  for (const message of workGroupV2Issues(group)) ctx.addIssue({ code: "custom", path: ["groups", index], message });
}));

/** A v2 client accepts either contract: an old server answers `?contract=2` with 501 `param_contract`. */
export const workGroupsClientPageSchema = z.discriminatedUnion("contract", [workGroupsPageV2Schema, workGroupsPageSchema]);
export const WORK_GROUPS_CONTRACTS = [WORK_GROUPS_CONTRACT, WORK_GROUPS_CONTRACT_V2] as const;

export type WorkGroupsPageV2 = z.infer<typeof workGroupsPageV2Schema>;
export type WorkGroupV2 = z.infer<typeof workGroupV2Schema>;
export type ExactWorkGroupV2 = z.infer<typeof exactWorkGroupV2Schema>;
export type SemanticWorkGroupV2 = z.infer<typeof semanticWorkGroupV2Schema>;
export type RecordedSummaryEvidence = z.infer<typeof recordedSummaryEvidenceSchema>;
export type WorkGroupsClientPage = z.infer<typeof workGroupsClientPageSchema>;

// Server-internal cursor binding for contract 2: the same fields as v1 with the v2 contract literal, so a v1 cursor
// never continues a v2 traversal (or the reverse).
const cursorBindingV2Schema = z.strictObject({
  contract: z.literal(WORK_GROUPS_CONTRACT_V2),
  organization: id,
  workspace: id,
  viewer: id,
  scope: id,
  authorizationRevision: id,
  query: id,
  snapshotId: id,
  asOf: time,
});
export type WorkGroupCursorBindingV2 = z.infer<typeof cursorBindingV2Schema>;

export function matchesWorkGroupCursorBindingV2(saved: WorkGroupCursorBindingV2, current: WorkGroupCursorBindingV2): boolean {
  return cursorBindingV2Schema.safeParse(saved).success && cursorBindingV2Schema.safeParse(current).success &&
    cursorBindingV2Schema.keyof().options.every(key => saved[key] === current[key]);
}
