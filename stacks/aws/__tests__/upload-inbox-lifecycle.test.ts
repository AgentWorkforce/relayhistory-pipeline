/**
 * The upload inbox's lifecycle rule (decision 0004; upload-inbox.ts uploadInboxLifecycleRule) in the transcript-store
 * plan contract: "upload inbox lifecycle" alone, or inside "upload inbox rollout". The detailed diffs are rendered by
 * Alchemy's own plan formatter (formatDeclaredPropertyYaml), so the phase is judged against the real line format.
 */
import { describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import { formatDeclaredPropertyYaml } from "alchemy/Cli/PropertyDiff";
import { SESSION_PIPELINE_RESOURCES } from "../session-pipeline.ts";
import { assertTranscriptStorePlanContract, transcriptLifecycleRules, TRANSCRIPT_STAGE } from "../transcript-store.ts";
import { UPLOAD_INBOX_RESOURCES, uploadInboxLifecycleRule } from "../upload-inbox.ts";

const STAGE = TRANSCRIPT_STAGE;
const store = [
  "access-logs", "budget", "trail", "trail-key", "trail-key-alias", "trail-logs",
  "transcript-eraser", "transcript-reader", "transcript-srv-writer", "transcript-writer", "transcripts",
  "transcripts-key", "transcripts-key-alias",
];
const all = [...store, ...SESSION_PIPELINE_RESOURCES, ...UPLOAD_INBOX_RESOURCES];
const h = (text: string) => createHash("sha256").update(text).digest("hex");

function check(actions: Record<string, string>, blocks: Record<string, string[]> = {}) {
  const counts = new Map<string, number>();
  for (const [r, a] of Object.entries(actions)) if (a !== "noop") counts.set(a, (counts.get(a) ?? 0) + 1);
  const summary = counts.size ? `Plan: ${[...counts].map(([a, c]) => `${c} to ${a}`).join(", ")}` : "Plan: 0 changes";
  const compact = `${summary}\n${all.map((r) => `[${r}] ${actions[r] ?? "noop"}`).join("\n")}\n`;
  const detailed = `${summary}\n${all.map((r) => [`[${r}] ${actions[r] ?? "noop"}`, ...(blocks[r] ?? [])].join("\n")).join("\n")}\n`;
  return assertTranscriptStorePlanContract(compact, {
    detailedPlanText: detailed,
    provenanceText: JSON.stringify({
      schema: 1, stage: STAGE, summary,
      outputs: { plan: { path: `docs/plans/${STAGE}.plan.txt`, sha256: h(compact) }, detailed: { path: `docs/plans/${STAGE}.plan.detailed.txt`, sha256: h(detailed) } },
    }),
  });
}

// Synthetic bucket props (public repo: no production name); only lifecycleRules (and, where a test says so, policy/tags) differ.
const common = { bucketName: "synthetic-transcripts", objectLockEnabled: false, objectOwnership: "BucketOwnerEnforced", versioning: "Enabled", tags: { component: "transcripts" } };
const base = transcriptLifecycleRules();
const withInbox = transcriptLifecycleRules({ uploadInbox: true });
/** The `[transcripts] update` block as Alchemy prints it for these old and new props. */
function bucketBlock(oldProps: Record<string, unknown>, newProps: Record<string, unknown>): string[] {
  const document = formatDeclaredPropertyYaml({ ...common, ...oldProps }, { ...common, ...newProps }, "update");
  if (!document) throw new Error("fixture has no diff");
  return document.lines.map((line: string) => `  ${line}`);
}
const lifecycle = (live: unknown[], planned: unknown[]) => bucketBlock({ lifecycleRules: live }, { lifecycleRules: planned });
const added = () => lifecycle(base, withInbox);

describe("upload inbox lifecycle: the plan diff", () => {
  it("is exactly one appended rule; the three bucket-wide rules print identically on both sides", () => {
    const block = added();
    const minus = block.filter((l) => l.startsWith("  - ")).map((l) => l.slice(4));
    const plus = block.filter((l) => l.startsWith("  + ")).map((l) => l.slice(4));
    expect(plus.slice(0, minus.length)).toEqual(minus);
    expect(plus.slice(minus.length)).toEqual([
      "    - AbortIncompleteMultipartUpload:",
      "        DaysAfterInitiation: 1",
      "      Expiration:",
      "        Days: 15",
      "      Filter:",
      "        Prefix: 96bulls/.upload-inbox/",
      "      ID: expire-upload-inbox",
      "      NoncurrentVersionExpiration:",
      "        NoncurrentDays: 1",
      "      Status: Enabled",
    ]);
    // Nothing but lifecycleRules is marked.
    expect(block.filter((l) => /^ {2}[+-] {3}\S/.test(l))).toEqual(["  -   lifecycleRules:", "  +   lifecycleRules:"]);
  });
});

describe("upload inbox lifecycle plan phase", () => {
  const T = { transcripts: "update" };

  it("accepts the rule added alone (the stage already has the upload inbox)", () => {
    expect(check(T, { transcripts: added() })).toBe("upload inbox lifecycle");
  });

  it("accepts moving an earlier version of the inbox rule to the one built here", () => {
    const earlier = { ...uploadInboxLifecycleRule(), Expiration: { Days: 30 } };
    expect(check(T, { transcripts: lifecycle([...base, earlier], withInbox) })).toBe("upload inbox lifecycle");
  });

  it("refuses a planned rule that is not exactly the one built here", () => {
    const rule = uploadInboxLifecycleRule();
    for (const tampered of [
      { ...rule, Expiration: { Days: 16 } },
      { ...rule, Expiration: { Days: 14 } },
      { ...rule, Expiration: { Days: 1 } },
      { ...rule, Filter: { Prefix: "96bulls/" } },
      { ...rule, Filter: { Prefix: "" } },
      { ...rule, Status: "Disabled" },
      { ...rule, NoncurrentVersionExpiration: { NoncurrentDays: 30 } },
      (({ AbortIncompleteMultipartUpload: _, ...r }) => r)(rule),
    ])
      expect(() => check(T, { transcripts: lifecycle(base, [...base, tampered]) })).toThrow(/upload inbox lifecycle: the planned lifecycle rules must be exactly/);
    // An extra rule beside it.
    const extra = { ID: "expire-everything", Status: "Enabled", Filter: { Prefix: "" }, Expiration: { Days: 1 } };
    expect(() => check(T, { transcripts: lifecycle(base, [...withInbox, extra]) })).toThrow(/must be exactly/);
  });

  it("refuses removing the rule: no phase drops the inbox expiry", () => {
    expect(() => check(T, { transcripts: lifecycle(withInbox, base) })).toThrow(/upload inbox lifecycle: the planned lifecycle rules must be exactly/);
  });

  it("refuses any change to the bucket-wide rules riding along", () => {
    const loosened = base.map((r) => (r.ID === "expire-noncurrent-versions" ? { ...r, NoncurrentVersionExpiration: { NoncurrentDays: 30 } } : r));
    expect(() => check(T, { transcripts: lifecycle(loosened, withInbox) })).toThrow(/bucket-wide lifecycle rules must stay byte-identical/);
    const reordered = [base[1]!, base[0]!, base[2]!];
    expect(() => check(T, { transcripts: lifecycle(reordered, withInbox) })).toThrow(/bucket-wide lifecycle rules must stay byte-identical/);
    const two = [...base, { ID: "other", Status: "Enabled", Filter: { Prefix: "x/" }, Expiration: { Days: 3 } }];
    expect(() => check(T, { transcripts: lifecycle(two, withInbox) })).toThrow(/bucket-wide lifecycle rules must stay byte-identical/);
  });

  it("alone: lifecycleRules is the only changed property, and every other resource is noop", () => {
    const withTags = bucketBlock({ lifecycleRules: base }, { lifecycleRules: withInbox, tags: { component: "other" } });
    expect(() => check(T, { transcripts: withTags })).toThrow(/lifecycleRules must be the only changed property/);
    for (const other of ["transcripts-key", "transcript-reader", "session-pipeline", "trail-logs"])
      expect(() => check({ ...T, [other]: "update" }, { transcripts: added() })).toThrow(/upload inbox lifecycle: must deploy alone/);
  });

  it("never inside an upload inbox update", () => {
    expect(() => check({ ...T, "upload-admission": "update" }, { transcripts: added() })).toThrow(/never in an upload inbox update/);
  });

  it("inside the upload inbox rollout: checked here, judged as the rollout", () => {
    const creates = Object.fromEntries(UPLOAD_INBOX_RESOURCES.map((r) => [r, "create"]));
    const grants = { transcripts: "update", "transcripts-key": "update", "transcript-writer": "update", "transcript-reader": "update", "transcript-srv-writer": "update" };
    const rollout = bucketBlock({ lifecycleRules: base, policy: [{ Sid: "Old", Effect: "Allow" }] }, { lifecycleRules: withInbox, policy: [{ Sid: "New", Effect: "Allow" }] });
    expect(check({ ...creates, ...grants }, { transcripts: rollout })).toBe("upload inbox rollout");
    // Still exact inside the rollout.
    const wrong = bucketBlock({ lifecycleRules: base }, { lifecycleRules: [...base, { ...uploadInboxLifecycleRule(), Expiration: { Days: 2 } }] });
    expect(() => check({ ...creates, ...grants }, { transcripts: wrong })).toThrow(/upload inbox lifecycle: the planned lifecycle rules must be exactly/);
  });

  it("a transcripts update that leaves the lifecycle unchanged (printed unmarked) is not this phase", () => {
    const tagsOnly = bucketBlock({ lifecycleRules: withInbox }, { lifecycleRules: withInbox, tags: { component: "other" } });
    expect(tagsOnly.some((l) => l.includes("expire-upload-inbox") && /^ {2}[+-] /.test(l))).toBe(false);
    expect(() => check(T, { transcripts: tagsOnly })).not.toThrow(/upload inbox lifecycle/);
  });

  it("once applied, the all-noop plan is post-apply", () => {
    expect(check({})).toBe("post-apply");
  });
});
