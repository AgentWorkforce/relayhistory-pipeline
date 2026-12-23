/** Resource-account half of Control's default-off new-org fence authority grant.
 * No environment selects this grant here. Control's identity policy must grant the
 * same operations, and rollout still needs verified pipeline controls and approval.
 */
import { TENANT_KEY_BASE } from "./tenants.ts";

export const CONTROL_FENCE_BUCKET_SIDS = [
  "ControlOrgFenceCreatesMarkers", "ControlOrgFenceNeverOverwrites", "ControlOrgFenceNeverWritesGlobals",
  "ControlOrgFenceNeverDeletes", "ControlOrgFenceReadsMarkersAndReceipts", "ControlOrgFenceListsCanonical",
  "ControlOrgFenceListsAdmissionInbox", "ControlOrgFenceListsUploadInbox",
] as const;
export const CONTROL_FENCE_KEY_SIDS = ["ControlOrgFenceEncryptsViaS3", "ControlOrgFenceReadsViaS3"] as const;

/** Exact named role only; no users, sessions, roots, wildcards or whitespace. */
export function controlFenceRoleAccount(roleArn: unknown): string {
  if (typeof roleArn !== "string" || roleArn.trim() !== roleArn)
    throw new Error("control org fence authority requires an exact named Control role");
  const match = /^arn:aws:iam::([0-9]{12}):role\/(?:[A-Za-z0-9_+=,.@-]+\/)*[A-Za-z0-9_+=,.@-]{1,64}$/.exec(roleArn);
  if (!match || match[0] !== roleArn)
    throw new Error("control org fence authority requires an exact named Control role");
  return match[1]!;
}

export function controlFenceObjects(bucketArn: string) {
  const authority = `${bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority`;
  return {
    markers: `${authority}/*.json`, globals: `${authority}/.*`,
    reads: [`${authority}/*`, `${bucketArn}/${TENANT_KEY_BASE}/.ledger/rearm-sweeper/passes/*`],
  };
}

export function controlFenceBucketStatements(i: { bucketArn: string; keyArn: string; roleArn: string }) {
  controlFenceRoleAccount(i.roleArn);
  const Principal = { AWS: i.roleArn }, objects = controlFenceObjects(i.bucketArn);
  // IAM '?' matches '/' too: exclude dot-leading and nested segments explicitly.
  // These are the same UUID-shaped prefix bounds as the Control identity grant.
  const uuid = "????????-????-????-????-????????????";
  const roots = [TENANT_KEY_BASE, `${TENANT_KEY_BASE}/.admission-inbox`, `${TENANT_KEY_BASE}/.upload-inbox`];
  return [
    {
      Sid: CONTROL_FENCE_BUCKET_SIDS[0], Effect: "Allow" as const, Principal, Action: ["s3:PutObject"], Resource: [objects.markers],
      // S3 accepts only '*' for PutObject If-None-Match; AWS documents this Null condition for enforcement.
      Condition: { Null: { "s3:if-none-match": "false" }, StringEquals: {
        "s3:x-amz-server-side-encryption": "aws:kms", "s3:x-amz-server-side-encryption-aws-kms-key-id": i.keyArn,
      } },
    },
    { Sid: CONTROL_FENCE_BUCKET_SIDS[1], Effect: "Deny" as const, Principal, Action: ["s3:PutObject"], Resource: [objects.markers],
      Condition: { Null: { "s3:if-none-match": "true" } } },
    { Sid: CONTROL_FENCE_BUCKET_SIDS[2], Effect: "Deny" as const, Principal, Action: ["s3:PutObject"], Resource: [objects.globals] },
    { Sid: CONTROL_FENCE_BUCKET_SIDS[3], Effect: "Deny" as const, Principal,
      Action: ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:PutObjectAcl", "s3:PutObjectVersionAcl"], Resource: [`${i.bucketArn}/*`] },
    { Sid: CONTROL_FENCE_BUCKET_SIDS[4], Effect: "Allow" as const, Principal, Action: ["s3:GetObject"], Resource: objects.reads },
    ...roots.map((root, n) => ({
      Sid: CONTROL_FENCE_BUCKET_SIDS[n + 5]!, Effect: "Allow" as const, Principal, Action: ["s3:ListBucketVersions"], Resource: [i.bucketArn],
      Condition: { StringLike: { "s3:prefix": `${root}/${uuid}/` },
        StringNotLike: { "s3:prefix": [`${root}/.*`, `${root}/*/*/`] } },
    })),
  ];
}

export function controlFenceKeyStatements(i: { region: string; bucketName: string; roleArn: string }) {
  const account = controlFenceRoleAccount(i.roleArn), objects = controlFenceObjects(`arn:aws:s3:::${i.bucketName}`);
  const Principal = { AWS: i.roleArn };
  const via = { "kms:ViaService": `s3.${i.region}.amazonaws.com`, "kms:CallerAccount": account };
  return [
    { Sid: CONTROL_FENCE_KEY_SIDS[0], Effect: "Allow" as const, Principal, Action: ["kms:GenerateDataKey"], Resource: "*",
      Condition: { StringEquals: via, StringLike: { "kms:EncryptionContext:aws:s3:arn": objects.markers } } },
    { Sid: CONTROL_FENCE_KEY_SIDS[1], Effect: "Allow" as const, Principal, Action: ["kms:Decrypt"], Resource: "*",
      Condition: { StringEquals: via, StringLike: { "kms:EncryptionContext:aws:s3:arn": objects.reads } } },
  ];
}
