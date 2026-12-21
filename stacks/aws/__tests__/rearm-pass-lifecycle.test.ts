/**
 * The re-arm sweeper pass receipts' lifecycle rule (transcriptStore.rearmPassLifecycle; rearmPassLifecycleRule) in the
 * transcript-store plan contract: "rearm pass receipt lifecycle", exactly as built, appended, alone; and its interplay
 * with the upload inbox lifecycle phase (either rule may already be applied when the other is added).
 */
import { describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import { formatDeclaredPropertyYaml } from "alchemy/Cli/PropertyDiff";
import { rearmPassesPrefix } from "../../../src/session-ingest/rearm-sweeper-receipt.ts";
import { SESSION_PIPELINE_RESOURCES } from "../session-pipeline.ts";
import { TENANT_KEY_BASE } from "../tenants.ts";
import {
  assertTranscriptStoreInputs, assertTranscriptStorePlanContract, REARM_PASS_LIFECYCLE_RULE_ID, REARM_PASS_RECEIPT_DAYS, REARM_PASS_RECEIPTS_PREFIX,
  rearmPassLifecycleRule, transcriptLifecycleRules, TRANSCRIPT_ACCOUNT_ID, TRANSCRIPT_REGION, TRANSCRIPT_STAGE,
} from "../transcript-store.ts";
import { UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS_VAR, UPLOAD_INBOX_READ_DEADLINE_DAYS, UPLOAD_INBOX_RESOURCES } from "../upload-inbox.ts";

const STAGE = TRANSCRIPT_STAGE;
const store = [
  "access-logs", "budget", "trail", "trail-key", "trail-key-alias", "trail-logs",
  "transcript-eraser", "transcript-reader", "transcript-srv-writer", "transcript-writer", "transcripts",
  "transcripts-key", "transcripts-key-alias",
];
const all = [...store, ...SESSION_PIPELINE_RESOURCES, ...UPLOAD_INBOX_RESOURCES];
const h = (text: string) => createHash("sha256").update(text).digest("hex");
const DEPLOYED = JSON.stringify({
  schema: 1,
  objects: [{ key: `96bulls/96bulls-aws/${STAGE}/upload-admission.json`,
    text: JSON.stringify({ status: "updated", props: { env: { HISTORY_UPLOAD_DIRECT: "on", [UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS_VAR]: UPLOAD_INBOX_READ_DEADLINE_DAYS } } }) }],
});

function check(actions: Record<string, string>, blocks: Record<string, string[]> = {}, state: string | null = DEPLOYED) {
  const counts = new Map<string, number>();
  for (const [, a] of Object.entries(actions)) if (a !== "noop") counts.set(a, (counts.get(a) ?? 0) + 1);
  const summary = counts.size ? `Plan: ${[...counts].map(([a, c]) => `${c} to ${a}`).join(", ")}` : "Plan: 0 changes";
  const compact = `${summary}\n${all.map((r) => `[${r}] ${actions[r] ?? "noop"}`).join("\n")}\n`;
  const detailed = `${summary}\n${all.map((r) => [`[${r}] ${actions[r] ?? "noop"}`, ...(blocks[r] ?? [])].join("\n")).join("\n")}\n`;
  return assertTranscriptStorePlanContract(compact, {
    ...(state === null ? {} : { stateSnapshotText: state }),
    detailedPlanText: detailed,
    provenanceText: JSON.stringify({
      schema: 1, stage: STAGE, summary,
      outputs: { plan: { path: `docs/plans/${STAGE}.plan.txt`, sha256: h(compact) }, detailed: { path: `docs/plans/${STAGE}.plan.detailed.txt`, sha256: h(detailed) } },
    }),
  });
}

// Synthetic bucket props (public repo: no production name).
const common = { bucketName: "synthetic-transcripts", objectLockEnabled: false, objectOwnership: "BucketOwnerEnforced", versioning: "Enabled", tags: { component: "transcripts" } };
function bucketBlock(oldProps: Record<string, unknown>, newProps: Record<string, unknown>): string[] {
  const document = formatDeclaredPropertyYaml({ ...common, ...oldProps }, { ...common, ...newProps }, "update");
  if (!document) throw new Error("fixture has no diff");
  return document.lines.map((line: string) => `  ${line}`);
}
const lifecycle = (live: unknown[], planned: unknown[]) => bucketBlock({ lifecycleRules: live }, { lifecycleRules: planned });
const base = transcriptLifecycleRules();
const withInbox = transcriptLifecycleRules({ uploadInbox: true });
const withPasses = transcriptLifecycleRules({ rearmPasses: true });
const both = transcriptLifecycleRules({ uploadInbox: true, rearmPasses: true });
const T = { transcripts: "update" };

describe("the pass receipt lifecycle rule", () => {
  it("expires current receipt objects under exactly the sweeper's passes prefix, after 30 days, last", () => {
    expect(REARM_PASS_RECEIPTS_PREFIX).toBe(`${rearmPassesPrefix(TENANT_KEY_BASE)}/`);
    expect(rearmPassLifecycleRule()).toEqual({ ID: REARM_PASS_LIFECYCLE_RULE_ID, Status: "Enabled", Filter: { Prefix: REARM_PASS_RECEIPTS_PREFIX }, Expiration: { Days: 30 } });
    expect(REARM_PASS_RECEIPT_DAYS * 86_400).toBeGreaterThan(1800 * 48);
    expect(withPasses).toEqual([...base, rearmPassLifecycleRule()]);
    expect(both.at(-1)).toEqual(rearmPassLifecycleRule());
    expect(transcriptLifecycleRules()).toEqual(base); // off: byte-identical to before
  });
});

describe("rearm pass receipt lifecycle plan phase", () => {
  it("accepts the rule appended alone, with or without an applied inbox rule", () => {
    expect(check(T, { transcripts: lifecycle(base, withPasses) })).toBe("rearm pass receipt lifecycle");
    expect(check(T, { transcripts: lifecycle(withInbox, both) })).toBe("rearm pass receipt lifecycle");
  });

  it("refuses a planned rule that is not exactly the one built here, an extra rule, or a removal", () => {
    const rule = rearmPassLifecycleRule();
    for (const tampered of [
      { ...rule, Expiration: { Days: 1 } },
      { ...rule, Expiration: { Days: 31 } },
      { ...rule, Filter: { Prefix: "96bulls/" } },
      { ...rule, Filter: { Prefix: "96bulls/.ledger/" } },
      { ...rule, Filter: { Prefix: "" } },
      { ...rule, Status: "Disabled" },
      { ...rule, NoncurrentVersionExpiration: { NoncurrentDays: 1 } },
    ])
      expect(() => check(T, { transcripts: lifecycle(base, [...base, tampered]) })).toThrow(/rearm pass receipt lifecycle: the planned lifecycle rules must be exactly/);
    const extra = { ID: "expire-everything", Status: "Enabled", Filter: { Prefix: "" }, Expiration: { Days: 1 } };
    expect(() => check(T, { transcripts: lifecycle(base, [...withPasses, extra]) })).toThrow(/must be exactly/);
    // Removing it: the live side already carries the rule, which no phase starts from.
    expect(() => check(T, { transcripts: lifecycle(withPasses, base) })).toThrow(/rearm pass receipt lifecycle: the (live|planned) lifecycle rules must be exactly/);
  });

  it("refuses unknown or changed live rules riding along", () => {
    const loosened = base.map((r) => (r.ID === "expire-noncurrent-versions" ? { ...r, NoncurrentVersionExpiration: { NoncurrentDays: 30 } } : r));
    expect(() => check(T, { transcripts: lifecycle(loosened, withPasses) })).toThrow(/rearm pass receipt lifecycle: the live lifecycle rules must be exactly/);
    const other = [...base, { ID: "other", Status: "Enabled", Filter: { Prefix: "x/" }, Expiration: { Days: 3 } }];
    expect(() => check(T, { transcripts: lifecycle(other, [...other, rearmPassLifecycleRule()]) })).toThrow(/live lifecycle rules must be exactly/);
  });

  it("alone: lifecycleRules is the only changed property, and every other resource is noop", () => {
    const withTags = bucketBlock({ lifecycleRules: base }, { lifecycleRules: withPasses, tags: { component: "other" } });
    expect(() => check(T, { transcripts: withTags })).toThrow(/lifecycleRules must be the only changed property/);
    for (const other of ["transcripts-key", "transcript-reader", "session-pipeline", "upload-admission"])
      expect(() => check({ ...T, [other]: "update" }, { transcripts: lifecycle(base, withPasses) })).toThrow(/rearm pass receipt lifecycle: must deploy alone/);
  });

  it("adding the inbox rule beside an applied pass receipt rule stays the inbox phase, consumer first", () => {
    expect(check(T, { transcripts: lifecycle(withPasses, both) })).toBe("upload inbox lifecycle");
    // Both at once is neither phase.
    expect(() => check(T, { transcripts: lifecycle(base, both) })).toThrow();
  });

  it("the input: true only", () => {
    const production = (extra: Record<string, unknown>) => ({ accountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, partition: "aws",
      transcriptStore: { bufferedGcRoleArn: `arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/synthetic-buffered-gc`, ...extra } });
    for (const bad of [false, "true", 1, null])
      expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, production({ rearmPassLifecycle: bad }))).toThrow(/rearmPassLifecycle must be true/);
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, production({ rearmPassLifecycle: true }))).not.toThrow();
  });
});
