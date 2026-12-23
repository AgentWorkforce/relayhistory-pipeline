import { describe, expect, it } from "bun:test";
import {
  controlFenceBucketStatements, controlFenceKeyStatements, controlFenceRoleAccount,
} from "../control-fence-authority-policy.ts";

// Synthetic fixtures only; this branch adds no stack wiring or target input.
const callerAccount = "222222222222", roleArn = `arn:aws:iam::${callerAccount}:role/synthetic-control`;
const bucketName = "synthetic-control-fence", bucketArn = `arn:aws:s3:::${bucketName}`;
const region = "us-east-1", keyArn = `arn:aws:kms:${region}:111111111111:key/synthetic`;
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

});
