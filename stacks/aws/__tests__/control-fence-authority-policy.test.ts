import { describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import {
  CONTROL_FENCE_BUCKET_SIDS, CONTROL_FENCE_KEY_SIDS,
  controlFenceBucketStatements, controlFenceKeyStatements, controlFenceRoleAccount,
} from "../control-fence-authority-policy.ts";
import {
  assertTranscriptStoreInputs, assertTranscriptStorePlanContract, transcriptBucketPolicy, transcriptKeyPolicy,
  transcriptNames, TRANSCRIPT_ACCOUNT_ID, TRANSCRIPT_REGION, TRANSCRIPT_STAGE,
} from "../transcript-store.ts";

// Synthetic fixtures only. The fixed-stage plan guard derives its target from existing constants.
const callerAccount = "222222222222", roleArn = `arn:aws:iam::${callerAccount}:role/synthetic-control`;
const bucketName = "synthetic-control-fence", bucketArn = `arn:aws:s3:::${bucketName}`;
const region = "us-east-1", keyArn = `arn:aws:kms:${region}:111111111111:key/synthetic`;
const eraserArn = "arn:aws:iam::111111111111:user/synthetic-eraser";
const bucket = controlFenceBucketStatements({ bucketArn, keyArn, roleArn });
const key = controlFenceKeyStatements({ region, bucketName, roleArn });
const many = (v: any): any[] => Array.isArray(v) ? v : [v];
const glob = (p: string, value: string) => new RegExp("^" + p.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".") + "$", "s").test(value);
function matches(s: any, action: string, resource: string, context: Record<string, string>) {
  if (s.Principal && s.Principal.AWS !== context["aws:PrincipalArn"]) return false;
  if (!many(s.Action).includes(action) || !many(s.Resource).some((p) => glob(p, resource))) return false;
  return Object.entries(s.Condition ?? {}).every(([op, fields]) => Object.entries(fields as object).every(([name, wanted]) => {
    const actual = context[name], values = many(wanted);
    if (op === "Null") return String(actual === undefined) === wanted;
    if (op === "StringEquals") return values.includes(actual);
    if (op === "StringLike") return actual !== undefined && values.some((p) => glob(p, actual));
    if (op === "StringNotLike") return actual === undefined || !values.some((p) => glob(p, actual));
    throw new Error(`unsupported condition ${op}`);
  }));
}
function allowed(statements: readonly any[], action: string, resource: string, context: Record<string, string>) {
  const hits = statements.filter((s) => matches(s, action, resource, context));
  return hits.some((s) => s.Effect === "Allow") && !hits.some((s) => s.Effect === "Deny");
}
const ctx = { "aws:PrincipalArn": roleArn, "s3:if-none-match": "*",
  "s3:x-amz-server-side-encryption": "aws:kms", "s3:x-amz-server-side-encryption-aws-kms-key-id": keyArn };
const org = "00000000-0000-4000-8000-000000000000";
const marker = `${bucketArn}/96bulls/.ledger/fence-authority/${org}.json`;

describe("Control org fence authority resource policies", () => {
  it("accepts only exact named roles, including a path", () => {
    expect(controlFenceRoleAccount(roleArn)).toBe(callerAccount);
    expect(controlFenceRoleAccount(roleArn.replace("role/", "role/path/"))).toBe(callerAccount);
    for (const bad of [undefined, null, false, "", "*", `${roleArn}\n`, `${roleArn} `,
      roleArn.replace("role/", "user/"), roleArn.replace("arn:aws:", "arn:aws-cn:"), `${roleArn}*`, `${roleArn}/`, roleArn.replace("role/", "role//"), roleArn.replace("role/", "assumed-role/")])
      expect(() => controlFenceRoleAccount(bad)).toThrow();
  });

  it("permits a conditional SSE-KMS marker PUT only; never overwrite, globals, delete or ACL", () => {
    expect(allowed(bucket, "s3:PutObject", marker, ctx)).toBe(true);
    for (const missing of ["s3:if-none-match", "s3:x-amz-server-side-encryption", "s3:x-amz-server-side-encryption-aws-kms-key-id"]) {
      const bad = { ...ctx }; delete (bad as Record<string, string>)[missing];
      expect(allowed(bucket, "s3:PutObject", marker, bad)).toBe(false);
    }
    expect(allowed(bucket, "s3:PutObject", marker, { ...ctx, "s3:x-amz-server-side-encryption-aws-kms-key-id": "other" })).toBe(false);
    for (const object of [".ledger/fence-authority/.stop.json", ".ledger/fence-authority/.ledger-home.json", ".ledger/rearm-sweeper/passes/.all/latest.json", `${org}/session.json`, ".upload-inbox/object"])
      expect(allowed(bucket, "s3:PutObject", `${bucketArn}/96bulls/${object}`, ctx)).toBe(false);
    const identity = { Effect: "Allow", Action: ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:PutObjectAcl", "s3:PutObjectVersionAcl"], Resource: `${bucketArn}/*` };
    for (const action of ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:PutObjectAcl", "s3:PutObjectVersionAcl"])
      expect(allowed([...bucket, identity], action, marker, ctx)).toBe(false);
    const noCondition = { ...ctx }; delete (noCondition as Record<string, string>)["s3:if-none-match"];
    expect(allowed([...bucket, identity], "s3:PutObject", marker, noCondition)).toBe(false);
    expect(allowed([...bucket, identity], "s3:PutObject", `${bucketArn}/96bulls/.ledger/fence-authority/.stop.json`, ctx)).toBe(false);
    expect(allowed(bucket, "s3:PutObject", marker, { ...ctx, "aws:PrincipalArn": `${roleArn}-other` })).toBe(false);
  });

  it("lists versions only on top-level UUID-shaped org prefixes and reads markers/receipts only", () => {
    for (const root of ["96bulls", "96bulls/.admission-inbox", "96bulls/.upload-inbox"]) {
      expect(allowed(bucket, "s3:ListBucketVersions", bucketArn, { ...ctx, "s3:prefix": `${root}/${org}/` })).toBe(true);
      for (const segment of [".ledger", "." + org.slice(1), org.replace("0", "/"), org + "/child", "short", "*"])
        expect(allowed(bucket, "s3:ListBucketVersions", bucketArn, { ...ctx, "s3:prefix": `${root}/${segment}/` })).toBe(false);
    }
    expect(allowed(bucket, "s3:ListBucketVersions", bucketArn, ctx)).toBe(false);
    for (const object of [".ledger/fence-authority/.stop.json", `.ledger/fence-authority/${org}.json`, ".ledger/rearm-sweeper/passes/.all/latest.json"])
      expect(allowed(bucket, "s3:GetObject", `${bucketArn}/96bulls/${object}`, ctx)).toBe(true);
    expect(allowed(bucket, "s3:GetObject", `${bucketArn}/96bulls/${org}/session.json`, ctx)).toBe(false);
  });

  it("restricts KMS to S3, caller account and per-object marker/read contexts", () => {
    const via = { "aws:PrincipalArn": roleArn, "kms:ViaService": `s3.${region}.amazonaws.com`, "kms:CallerAccount": callerAccount,
      "kms:EncryptionContext:aws:s3:arn": marker };
    expect(allowed(key, "kms:GenerateDataKey", "*", via)).toBe(true);
    expect(allowed(key, "kms:Decrypt", "*", via)).toBe(true);
    for (const bad of [{ "kms:ViaService": "lambda" }, { "kms:CallerAccount": "other" }, { "kms:EncryptionContext:aws:s3:arn": bucketArn }])
      expect(allowed(key, "kms:GenerateDataKey", "*", { ...via, ...bad })).toBe(false);
    const receipt = { ...via, "kms:EncryptionContext:aws:s3:arn": `${bucketArn}/96bulls/.ledger/rearm-sweeper/passes/.all/latest.json` };
    expect(allowed(key, "kms:Decrypt", "*", receipt)).toBe(true);
    expect(allowed(key, "kms:GenerateDataKey", "*", receipt)).toBe(false);
    expect(allowed(key, "kms:Encrypt", "*", via)).toBe(false);
  });

  it("omission preserves policies; selecting a role appends only the reviewed statements", () => {
    const b = { bucketArn, keyArn, eraserArn };
    const k = { accountId: "111111111111", region, bucketName, writerArn: "writer", srvWriterArn: "srv", readerArn: "reader" };
    expect(transcriptBucketPolicy({ ...b, controlOrgFenceAuthorityRoleArn: undefined })).toEqual(transcriptBucketPolicy(b));
    expect(transcriptKeyPolicy({ ...k, controlOrgFenceAuthorityRoleArn: undefined })).toEqual(transcriptKeyPolicy(k));
    expect(transcriptBucketPolicy({ ...b, controlOrgFenceAuthorityRoleArn: roleArn })).toEqual([...transcriptBucketPolicy(b), ...bucket]);
    expect(transcriptKeyPolicy({ ...k, controlOrgFenceAuthorityRoleArn: roleArn }).Statement).toEqual([...transcriptKeyPolicy(k).Statement, ...key]);
  });

  it("the default-off input refuses malformed selection or missing prerequisites", () => {
    const base = { accountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, partition: "aws" };
    const store = { bufferedGcRoleArn: `arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/synthetic-gc` };
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, { ...base, transcriptStore: store })).not.toThrow();
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, { ...base, transcriptStore: { ...store, uploadOrgFenceAuthority: true,
      uploadControlRoleArn: roleArn, uploadAdmission: { direct: "on" } } })).not.toThrow();
    for (const value of [false, "on", null, 1])
      expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, { ...base, transcriptStore: { ...store, uploadOrgFenceAuthority: value } as never })).toThrow(/uploadOrgFenceAuthority/);
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, { ...base, transcriptStore: { ...store, uploadOrgFenceAuthority: true } })).toThrow(/uploadOrgFenceAuthority/);
  });
});

// The plan guard receives synthetic policy documents in Alchemy's complete +/- format.
const resources = ["access-logs", "budget", "trail", "trail-key", "trail-key-alias", "trail-logs", "transcript-eraser", "transcript-reader", "transcript-srv-writer", "transcript-writer", "transcripts", "transcripts-key", "transcripts-key-alias"];
const n = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID);
const targetKey = `arn:aws:kms:${TRANSCRIPT_REGION}:${TRANSCRIPT_ACCOUNT_ID}:key/synthetic`;
const bargs = { bucketArn: n.bucketArn, keyArn: targetKey, eraserArn };
const kargs = { accountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, bucketName: n.bucket, writerArn: "writer", srvWriterArn: "srv", readerArn: "reader" };
const oldBucket = transcriptBucketPolicy(bargs), newBucket = transcriptBucketPolicy({ ...bargs, controlOrgFenceAuthorityRoleArn: roleArn });
const oldKey = transcriptKeyPolicy(kargs), newKey = transcriptKeyPolicy({ ...kargs, controlOrgFenceAuthorityRoleArn: roleArn });
const h = (value: string) => createHash("sha256").update(value).digest("hex");
const scalar = (value: unknown) => typeof value === "string" && /^[A-Za-z][A-Za-z0-9:_./*=-]*$/.test(value) ? value : JSON.stringify(value);
const yaml = (value: any, indent = 6): string[] => {
  const pad = " ".repeat(indent);
  if (Array.isArray(value)) return value.flatMap((v) => {
    if (v !== null && typeof v === "object") { const [first, ...rest] = yaml(v, indent + 2); return [`${pad}- ${first!.trimStart()}`, ...rest]; }
    return [`${pad}- ${scalar(v)}`];
  });
  return Object.keys(value).sort().flatMap((k) => value[k] !== null && typeof value[k] === "object"
    ? [`${pad}${k}:`, ...yaml(value[k], indent + 2)] : [`${pad}${k}: ${scalar(value[k])}`]);
};
function block(resource: string, before: unknown, after: unknown, action = "update") {
  return [`  [${resource}] ${action}`, "  properties:", "    policy:",
    ...yaml(before).map((l) => `  - ${l}`), ...yaml(after).map((l) => `  + ${l}`)].join("\n");
}
function check(beforeBucket: any[] = oldBucket, afterBucket: any[] = newBucket, beforeKey: any = oldKey, afterKey: any = newKey,
  input: any = { uploadControlRoleArn: roleArn, uploadOrgFenceAuthority: true }, extra: Record<string, string> = {}) {
  const actions: Record<string, string> = { transcripts: "update", "transcripts-key": "update", ...extra };
  const counts = new Map<string, number>(); for (const action of Object.values(actions)) if (action !== "noop") counts.set(action, (counts.get(action) ?? 0) + 1);
  const summary = `Plan: ${[...counts].map(([action, count]) => `${count} to ${action}`).join(", ")}`;
  const compact = `${summary}\n${resources.map((r) => `[${r}] ${actions[r] ?? "noop"}`).join("\n")}\n`;
  const detailed = `${summary}\n${resources.map((r) => !["update", "create"].includes(actions[r] ?? "noop") ? `  [${r}] ${actions[r] ?? "noop"}`
    : r === "transcripts" ? block(r, beforeBucket, afterBucket, actions[r]) : r === "transcripts-key" ? block(r, beforeKey, afterKey, actions[r]) : `  [${r}] ${actions[r]}\n  no declared property changes`).join("\n")}\n`;
  const provenanceText = JSON.stringify({ schema: 1, stage: TRANSCRIPT_STAGE, summary, outputs: {
    plan: { path: `docs/plans/${TRANSCRIPT_STAGE}.plan.txt`, sha256: h(compact) }, detailed: { path: `docs/plans/${TRANSCRIPT_STAGE}.plan.detailed.txt`, sha256: h(detailed) },
  } });
  return assertTranscriptStorePlanContract(compact, { detailedPlanText: detailed, provenanceText, uploadInputs: input });
}

describe("Control org fence authority isolated plan phase", () => {
  it("accepts only a full isolated grant or revocation bound to the input", () => {
    expect(check()).toBe("control org fence authority grants");
    expect(check(newBucket, oldBucket, newKey, oldKey, { uploadControlRoleArn: roleArn })).toBe("control org fence authority grants");
    expect(() => check(oldBucket, newBucket, oldKey, newKey, { uploadControlRoleArn: roleArn })).toThrow(/input must/);
    expect(() => check(newBucket, oldBucket, newKey, oldKey)).toThrow(/input must/);
    expect(() => check(oldBucket, newBucket, oldKey, newKey, { uploadControlRoleArn: `${roleArn}-other`, uploadOrgFenceAuthority: true })).toThrow(/reviewed statement/);
  });

  it("rejects broadened paths, conditions, principals, deletes and missing statements", () => {
    for (const sid of CONTROL_FENCE_BUCKET_SIDS) {
      const missing = newBucket.filter((s) => s.Sid !== sid);
      expect(() => check(oldBucket, missing)).toThrow();
    }
    for (const sid of CONTROL_FENCE_KEY_SIDS)
      expect(() => check(oldBucket, newBucket, oldKey, { ...newKey, Statement: newKey.Statement.filter((s) => s.Sid !== sid) })).toThrow();
    const widen = structuredClone(newBucket) as any[];
    widen.find((s) => s.Sid === CONTROL_FENCE_BUCKET_SIDS[0]).Resource = [`${n.bucketArn}/*`];
    expect(() => check(oldBucket, widen)).toThrow(/reviewed statement/);
    const condition = structuredClone(newBucket) as any[];
    delete condition.find((s) => s.Sid === CONTROL_FENCE_BUCKET_SIDS[0]).Condition.Null;
    expect(() => check(oldBucket, condition)).toThrow(/reviewed statement/);
    const decrypt = structuredClone(newKey) as any;
    decrypt.Statement.find((s: any) => s.Sid === CONTROL_FENCE_KEY_SIDS[1]).Action.push("kms:GenerateDataKey");
    expect(() => check(oldBucket, newBucket, oldKey, decrypt)).toThrow(/reviewed statement/);
  });

  it("refuses mixed changes, half grants, edits in place and opposite directions", () => {
    expect(() => check(oldBucket, newBucket, oldKey, newKey, undefined, { "transcript-reader": "update" })).toThrow(/deploy alone/);
    expect(() => check(oldBucket, newBucket, oldKey, newKey, undefined, { "transcripts-key": "noop" })).toThrow(/update together/);
    const unrelated = structuredClone(newBucket) as any[]; unrelated.find((s) => s.Sid === "DenyOtherEncryption").Action.push("s3:GetObject");
    expect(() => check(oldBucket, unrelated)).toThrow(/stay byte-identical/);
    const changed = structuredClone(newBucket) as any[]; changed.find((s) => s.Sid === CONTROL_FENCE_BUCKET_SIDS[4]).Resource.push(`${n.bucketArn}/*`);
    expect(() => check(newBucket, changed, newKey, newKey)).toThrow();
    expect(() => check(oldBucket, newBucket, newKey, oldKey)).toThrow(/same direction/);
    expect(() => check(oldBucket, newBucket, oldKey, newKey, undefined, Object.fromEntries(resources.map((r) => [r, "create"])))).toThrow(/never creation/);
  });
});
