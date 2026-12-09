import { describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { formatDeclaredPropertyYaml } from "alchemy/Cli/PropertyDiff";
import * as Effect from "effect/Effect";
import * as Output from "alchemy/Output";
import { manifestKey, rawChunkKey, type SessionLocation } from "../../../packages/object-store/src/layout.ts";
import { NON_DESTROYABLE } from "../deploy-guard.ts";
import { isProductionLike, trailKeyPolicy } from "../hardening.ts";
import { validateAwsInputs, type AwsInputs } from "../inputs.ts";
import { TENANT_KEY_BASE } from "../tenants.ts";
import { fenceAuthorityKey, fenceAuthorityStopKey, orgFenceAuthorityKey } from "../../../src/session-ingest/ledger-s3.ts";
import { ledgerHomeKey } from "../../../src/session-ingest/ledger-store.ts";
import { SESSION_READ_API_RESOURCES } from "../session-read-api.ts";
import {
  SESSION_ANALYSIS_CACHE_RESOURCES,
  SESSION_BRIEF_RESOURCES,
  SESSION_PIPELINE_RESOURCES,
  SESSION_SEMANTIC_COPY_RESOURCES,
  SESSION_BUFFERED_SEARCH_FEED_RESOURCES,
  SESSION_BUFFERED_ERASURE_DELETE_RESOURCES,
  bucketNotificationConfiguration,
} from "../session-pipeline.ts";
import {
  ABORT_INCOMPLETE_UPLOAD_DAYS,
  ERASURE_SLA_HOURS,
  INBOX_CANDIDATE_KEY_ROOT,
  accessLogBucketPolicy,
  accessLogLifecycleRules,
  assertTranscriptStorePlanContract,
  transcriptBucketPolicy,
  transcriptEraserPolicy,
  transcriptKeyPolicy,
  transcriptLifecycleRules,
  transcriptNames,
  transcriptReaderPolicy,
  srvWriterObjects,
  fenceAuthorityMarkerObjects,
  srvWriterReadObjects,
  SRV_WRITER_POLICY_MAX_CHARS,
  SRV_WRITER_POLICY_OVER_CAP,
  assertSrvWriterInlinePoliciesFit,
  iamPolicyChars,
  transcriptSrvWriterPolicy,
  transcriptStoreStage,
  transcriptTrailSelectors,
  transcriptWriterPolicy,
  trailLogBucketPolicy,
  userArn,
} from "../transcript-store.ts";
import {
  UPLOAD_ADMISSION_DLQ_RETENTION,
  UPLOAD_ADMISSION_FUNCTION_TIMEOUT_SECONDS,
  UPLOAD_ADMISSION_QUEUE_RETENTION,
  UPLOAD_INBOX_ABORT_INCOMPLETE_UPLOAD_DAYS,
  UPLOAD_INBOX_CLOCK_SKEW_MS,
  UPLOAD_INBOX_EXPIRATION_DAYS,
  UPLOAD_INBOX_LIFECYCLE_RULE_ID,
  UPLOAD_INBOX_NONCURRENT_DAYS,
  UPLOAD_INBOX_PREFIX,
  assertUploadInboxExpiryCoversRedrive,
  uploadInboxLifecycleRule,
  uploadInboxLongestReadHours,
  uploadInboxObjects,
  uploadInboxQueueConfiguration,
  uploadInboxUnenforcedHorizonHours,
} from "../upload-inbox.ts";
import { UPLOAD_INBOX_MAX_OBJECT_AGE_MS } from "../../../src/session-ingest/upload-inbox-contract.ts";

const STAGE = "aws-sessions-prod";
const ACCOUNT = "941433935742";
const REGION = "us-east-1";
const n = transcriptNames(STAGE, ACCOUNT);
const KEY = `arn:aws:kms:${REGION}:${ACCOUNT}:key/1111`;
const AUTHORITY_ROOT = "96bulls/inbox-authority/v1";
const writerArn = userArn(ACCOUNT, n.userPath, n.writer);
const readerArn = userArn(ACCOUNT, n.userPath, n.reader);
const eraserArn = userArn(ACCOUNT, n.userPath, n.eraser);
const srvWriterArn = userArn(ACCOUNT, n.userPath, n.srvWriter);
const src = readFileSync(fileURLToPath(new URL("../transcript-store.ts", import.meta.url)), "utf8");
const stack = readFileSync(fileURLToPath(new URL("../alchemy.aws.run.ts", import.meta.url)), "utf8");
const captureWorkflow = readFileSync(fileURLToPath(new URL("../../../src/cli/aws-provenance-io.ts", import.meta.url)), "utf8");
const example = JSON.parse(readFileSync(fileURLToPath(new URL("../examples/aws-sessions-prod.inputs.example.json", import.meta.url)), "utf8")) as AwsInputs;

type Stmt = { Sid?: string; Effect: "Allow" | "Deny"; Principal?: unknown; Action: string[]; Resource: string | string[]; Condition?: Record<string, Record<string, unknown>> };
const res = (s: Stmt) => (Array.isArray(s.Resource) ? s.Resource : [s.Resource]);
/** IAM resource glob -> RegExp (`*` matches across `/`, as in IAM). */
const glob = (pattern: string) => new RegExp(`^${pattern.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*")}$`);
const covers = (pattern: string, action: string) => glob(pattern.replace(/\*/g, "*")).test(action) || pattern === action;
/** Effective decision for an identity policy alone: explicit Deny wins, then any Allow. */
const decide = (policy: { Statement: Stmt[] }, action: string, resource: string) => {
  const hit = (s: Stmt) => s.Action.some((a) => covers(a, action)) && res(s).some((r) => glob(r).test(resource));
  if (policy.Statement.some((s) => s.Effect === "Deny" && hit(s))) return "deny";
  return policy.Statement.some((s) => s.Effect === "Allow" && hit(s)) ? "allow" : "implicit-deny";
};

const loc: SessionLocation = { prefix: `${TENANT_KEY_BASE}/org_abc`, workspaceId: "ws1", machineId: "m1", harness: "claude", startDate: "2026-10-31", sessionId: "s1" };
const obj = (key: string) => `${n.bucketArn}/${key}`;
const RAW = obj(rawChunkKey(loc, 0, 0, "a".repeat(64), "jsonl"));
const MANIFEST = obj(manifestKey(loc));
const SUMMARY = obj(`${TENANT_KEY_BASE}/org_abc/v1/ws=ws1/m=m1/h=claude/d=2026/10/31/s=s1/summary/short.json.enc`);
const OUTSIDE = obj("v1/ws=ws1/m=m1/h=claude/d=2026/10/31/s=s1/manifest.json");
const allowedActions = (p: { Statement: Stmt[] }) => p.Statement.filter((s) => s.Effect === "Allow").flatMap((s) => s.Action);

describe("transcript store: names and layout", () => {
  it("names follow the stack convention and fit S3/IAM/KMS limits", () => {
    expect(n.bucket).toBe("96bulls-aws-sessions-prod-transcripts-941433935742");
    expect(n.accessLogBucket).toBe("96bulls-aws-sessions-prod-access-logs-941433935742");
    for (const b of [n.bucket, n.accessLogBucket, n.trailBucket]) expect(b).toMatch(/^(?!xn--)[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/);
    expect(srvWriterArn).toBe("arn:aws:iam::941433935742:user/96bulls/96bulls-aws-sessions-prod-transcript-srv-writer");
    for (const u of [n.writer, n.reader, n.eraser, n.srvWriter]) expect(u).toMatch(/^[\w+=,.@-]{1,64}$/);
    expect(n.keyAlias).toMatch(/^alias\/[a-zA-Z0-9/_-]{1,250}$/);
    expect(n.budget).toMatch(/^[^:\\]{1,100}$/);
  });

  it("the 96Bulls pipeline keys land at 96bulls/<org>/v1/...", () => {
    expect(manifestKey(loc).startsWith(`${TENANT_KEY_BASE}/org_abc/v1/ws=ws1/`)).toBe(true);
  });

  it("is a production stage: never destroyed, never purged", () => {
    expect(NON_DESTROYABLE(STAGE)).toBe(true);
    expect(isProductionLike(STAGE)).toBe(true);
    expect(src).not.toMatch(/forceDestroy/);
  });
});

describe("transcript store: bucket hardening", () => {
  const policy = transcriptBucketPolicy({ bucketArn: n.bucketArn, keyArn: KEY, eraserArn }) as Stmt[];
  const sid = (s: string) => {
    const found = policy.find((p) => p.Sid === s);
    expect(found).toBeDefined();
    return found!;
  };

  it("denies every non-TLS request and TLS below 1.2, on the bucket and its objects", () => {
    const tls = sid("DenyInsecureTransport");
    expect(tls.Effect).toBe("Deny");
    expect(tls.Principal).toBe("*");
    expect(tls.Action).toEqual(["s3:*"]);
    expect(res(tls)).toEqual([n.bucketArn, `${n.bucketArn}/*`]);
    expect(tls.Condition).toEqual({ Bool: { "aws:SecureTransport": "false" } });
    expect(sid("DenyTlsBelow12").Condition).toEqual({ NumericLessThan: { "s3:TlsVersion": "1.2" } });
  });

  it("has no Allow statement at all: nothing is public and nothing is granted by the bucket", () => {
    expect(policy.filter((s) => s.Effect === "Allow")).toEqual([]);
  });

  it("only the eraser deletes objects or versions", () => {
    const d = sid("OnlyTheEraserDeletes");
    expect(d.Effect).toBe("Deny");
    expect(d.Action.sort()).toEqual(["s3:DeleteObject", "s3:DeleteObjectVersion"]);
    expect(d.Condition).toEqual({ ArnNotEquals: { "aws:PrincipalArn": eraserArn } });
  });

  it("the rearm sweeper, set, is exempt from the eraser-only deny too, last after the eraser and the GC (every variant); unset, unchanged", () => {
    const gc = `arn:aws:iam::${ACCOUNT}:role/test-buffered-gc`, sweeper = "arn:aws:iam::444455556666:role/test-rearm-sweeper";
    const uploadInbox = { consumerRoleArn: `arn:aws:iam::${ACCOUNT}:role/test-consumer` };
    const deny = (p: unknown[]) => (p as Stmt[]).find((s) => s.Sid === "OnlyTheEraserDeletes")!;
    for (const variant of [{}, { uploadInbox }, { analysisDeleterArn: `arn:aws:iam::${ACCOUNT}:role/test-pipeline` }]) {
      const base = { bucketArn: n.bucketArn, keyArn: KEY, eraserArn, accountId: ACCOUNT, ...variant };
      for (const extra of [{ bufferedGcRoleArn: gc }, {}]) {
        const off = transcriptBucketPolicy({ ...base, ...extra });
        expect(transcriptBucketPolicy({ ...base, ...extra, rearmSweeperRoleArn: undefined })).toEqual(off);
        const on = transcriptBucketPolicy({ ...base, ...extra, rearmSweeperRoleArn: sweeper });
        const want = "bufferedGcRoleArn" in extra ? [eraserArn, gc, sweeper] : [eraserArn, sweeper];
        expect(deny(on).Condition).toEqual({ ArnNotEquals: { "aws:PrincipalArn": want } });
        // Nothing else changes: not the deny's other keys, not any other statement.
        expect(on.map((s: any) => s.Sid === "OnlyTheEraserDeletes" ? { ...s, Condition: deny(off).Condition } : s)).toEqual(off);
      }
    }
    expect(() => transcriptBucketPolicy({ bucketArn: n.bucketArn, keyArn: KEY, eraserArn, rearmSweeperRoleArn: "arn:aws:iam::444455556666:user/x" })).toThrow(/rearmSweeperRoleArn/);
  });

  it("refuses a PUT that names other encryption, another KMS key, or aws:kms with no key id (aws/s3)", () => {
    expect(sid("DenyOtherEncryption").Condition).toEqual({ StringNotEquals: { "s3:x-amz-server-side-encryption": "aws:kms" }, Null: { "s3:x-amz-server-side-encryption": "false" } });
    const k = sid("SseHeaderMustNameThisKey");
    expect(k.Effect).toBe("Deny");
    expect(k.Action).toEqual(["s3:PutObject"]);
    expect(k.Condition).toEqual({ Null: { "s3:x-amz-server-side-encryption": "false" }, StringNotEqualsIfExists: { "s3:x-amz-server-side-encryption-aws-kms-key-id": KEY } });
    // Evaluate the condition for the three request shapes that matter.
    const denies = (headers: Record<string, string>) => {
      const sseSent = "s3:x-amz-server-side-encryption" in headers;
      const keyId = headers["s3:x-amz-server-side-encryption-aws-kms-key-id"];
      return sseSent && (keyId === undefined || keyId !== KEY);
    };
    expect(denies({})).toBe(false); // bucket default: this key
    expect(denies({ "s3:x-amz-server-side-encryption": "aws:kms" })).toBe(true); // would be aws/s3
    expect(denies({ "s3:x-amz-server-side-encryption": "aws:kms", "s3:x-amz-server-side-encryption-aws-kms-key-id": KEY })).toBe(false);
  });

  it("is versioned, SSE-KMS with its own key and no bucket key, SSE-C blocked, all public access blocked, owner-enforced, Object Lock off, logged", () => {
    const block = src.slice(src.indexOf('AWS.S3.Bucket("transcripts"'), src.indexOf('yield* AWS.Budgets.Budget("budget"'));
    expect(block).toContain('versioning: "Enabled"');
    expect(block).toContain('encryption: { sseAlgorithm: "aws:kms", kmsMasterKeyId: key.keyArn, bucketKeyEnabled: false, blockedEncryptionTypes: ["SSE-C"] }');
    expect(block).toContain("publicAccessBlock: PUBLIC_ACCESS_BLOCK");
    expect(block).toContain('objectOwnership: "BucketOwnerEnforced"');
    expect(block).toContain("objectLockEnabled: false");
    expect(block).not.toContain("objectLockConfiguration");
    expect(block).toContain("logging: { targetBucket: accessLogs.bucketName");
    expect(src).toContain("const PUBLIC_ACCESS_BLOCK = { blockPublicAcls: true, ignorePublicAcls: true, blockPublicPolicy: true, restrictPublicBuckets: true } as const;");
  });

  it("the access-log bucket takes S3 server access logs from the transcripts bucket only, over TLS", () => {
    const p = accessLogBucketPolicy({ logBucketArn: "arn:aws:s3:::logs", sourceBucketArn: n.bucketArn, accountId: ACCOUNT }) as Stmt[];
    expect(p.find((s) => s.Sid === "DenyInsecureTransport")).toBeDefined();
    const allow = p.filter((s) => s.Effect === "Allow");
    expect(allow).toHaveLength(1);
    expect(allow[0]!.Principal).toEqual({ Service: "logging.s3.amazonaws.com" });
    expect(allow[0]!.Action).toEqual(["s3:PutObject"]);
    expect(allow[0]!.Condition).toEqual({ ArnLike: { "aws:SourceArn": n.bucketArn }, StringEquals: { "aws:SourceAccount": ACCOUNT } });
  });
});

describe("transcript store: lifecycle fits the K-45 erasure SLA", () => {
  const rules = transcriptLifecycleRules() as { ID: string; Status: string; Filter: { Prefix: string }; NoncurrentVersionExpiration?: { NoncurrentDays: number }; AbortIncompleteMultipartUpload?: { DaysAfterInitiation: number }; Expiration?: { ExpiredObjectDeleteMarker?: boolean } }[];

  it("expires noncurrent versions so they are due within 48 h (days + midnight rounding), bucket-wide", () => {
    const r = rules.find((x) => x.NoncurrentVersionExpiration)!;
    expect(r.Status).toBe("Enabled");
    expect(r.Filter).toEqual({ Prefix: "" });
    expect((r.NoncurrentVersionExpiration!.NoncurrentDays + 1) * 24).toBeLessThanOrEqual(ERASURE_SLA_HOURS);
  });

  it("aborts incomplete multipart uploads within the same bound and removes expired delete markers", () => {
    const a = rules.find((x) => x.AbortIncompleteMultipartUpload)!;
    expect((a.AbortIncompleteMultipartUpload!.DaysAfterInitiation + 1) * 24).toBeLessThanOrEqual(ERASURE_SLA_HOURS);
    expect(ABORT_INCOMPLETE_UPLOAD_DAYS).toBe(1);
    expect(rules.find((x) => x.Expiration?.ExpiredObjectDeleteMarker)?.Status).toBe("Enabled");
  });

  it("the three bucket-wide rules are unchanged, and unchanged without the upload inbox", () => {
    const base = [
      { ID: "expire-noncurrent-versions", Status: "Enabled", Filter: { Prefix: "" }, NoncurrentVersionExpiration: { NoncurrentDays: 1 } },
      { ID: "remove-expired-delete-markers", Status: "Enabled", Filter: { Prefix: "" }, Expiration: { ExpiredObjectDeleteMarker: true } },
      { ID: "abort-incomplete-uploads", Status: "Enabled", Filter: { Prefix: "" }, AbortIncompleteMultipartUpload: { DaysAfterInitiation: 1 } },
    ];
    expect(transcriptLifecycleRules()).toEqual(base);
    expect(transcriptLifecycleRules({})).toEqual(base);
    expect(transcriptLifecycleRules({ uploadInbox: false })).toEqual(base);
    expect(JSON.stringify(transcriptLifecycleRules())).not.toContain(".upload-inbox");
    // With the upload inbox: the same three, in place, then the inbox rule last.
    expect(transcriptLifecycleRules({ uploadInbox: true }).slice(0, 3)).toEqual(base);
  });

  it("with the upload inbox: one more rule, the inbox prefix only, current 15 d, noncurrent 1 d, multipart 1 d", () => {
    const all = transcriptLifecycleRules({ uploadInbox: true });
    expect(all).toHaveLength(4);
    expect(all[3]).toEqual({
      ID: "expire-upload-inbox",
      Status: "Enabled",
      Filter: { Prefix: "96bulls/.upload-inbox/" },
      Expiration: { Days: 15 },
      NoncurrentVersionExpiration: { NoncurrentDays: 1 },
      AbortIncompleteMultipartUpload: { DaysAfterInitiation: 1 },
    });
    expect(all[3]).toEqual(uploadInboxLifecycleRule());
    expect(UPLOAD_INBOX_LIFECYCLE_RULE_ID).toBe("expire-upload-inbox");
    // The prefix is the desktop's write prefix exactly (the role's and the notification's), slash-terminated so it
    // never reaches a sibling such as the admission inbox, where the per-upload status objects live.
    expect(all[3]!.Filter.Prefix).toBe(UPLOAD_INBOX_PREFIX);
    expect(uploadInboxObjects(n.bucketArn)).toBe(`${n.bucketArn}/${UPLOAD_INBOX_PREFIX}*`);
    expect(UPLOAD_INBOX_PREFIX.endsWith("/")).toBe(true);
    for (const other of ["96bulls/.admission-inbox/o/v1/ws=w/m=srv_u/u=x.json", "96bulls/.upload-inbox-x/o", "96bulls/o/v1/ws=w/manifest.json"])
      expect(other.startsWith(all[3]!.Filter.Prefix)).toBe(false);
    // Expired delete markers: removed by the bucket-wide rule (S3 refuses ExpiredObjectDeleteMarker beside Days).
    expect(all[3]!.Expiration).not.toHaveProperty("ExpiredObjectDeleteMarker");
    expect(all.find((r) => r.Expiration && "ExpiredObjectDeleteMarker" in r.Expiration)?.Filter).toEqual({ Prefix: "" });
    // S3 minimums, as bucket-wide (eligibility; S3 removes asynchronously after it).
    expect(UPLOAD_INBOX_NONCURRENT_DAYS).toBe(1);
    expect(UPLOAD_INBOX_ABORT_INCOMPLETE_UPLOAD_DAYS).toBe(1);
  });

  it("the expiry is sized against the enforced read deadline, because queue timing alone has no usable bound", () => {
    // The hosted consumer never reads an upload older than 14 days (by LastModified); the DLQ window is the same.
    expect(UPLOAD_INBOX_MAX_OBJECT_AGE_MS).toBe(14 * 24 * 3_600_000);
    expect(UPLOAD_ADMISSION_DLQ_RETENTION).toBe("14 days");
    // The last read of upload bytes: the deadline + one function timeout (the read in progress) + clock skew.
    expect(uploadInboxLongestReadHours()).toBe(14 * 24 + (UPLOAD_ADMISSION_FUNCTION_TIMEOUT_SECONDS * 1000 + UPLOAD_INBOX_CLOCK_SKEW_MS) / 3_600_000);
    expect(UPLOAD_INBOX_EXPIRATION_DAYS * 24).toBeGreaterThan(uploadInboxLongestReadHours());
    expect(() => assertUploadInboxExpiryCoversRedrive()).not.toThrow();
    // 14 days would race a read at the deadline: 15 is the shortest whole-day expiry for a 14-day deadline.
    expect(() => assertUploadInboxExpiryCoversRedrive(UPLOAD_INBOX_EXPIRATION_DAYS - 1)).toThrow(/must outlive the enforced read deadline/);
    expect(() => assertUploadInboxExpiryCoversRedrive(15.5)).toThrow(/must outlive/);
    // A longer deadline needs a longer expiry, and the deadline may not outlive the DLQ window.
    expect(() => assertUploadInboxExpiryCoversRedrive(15, 15 * 24 * 3_600_000)).toThrow(/must outlive/);
    expect(() => assertUploadInboxExpiryCoversRedrive(30, 15 * 24 * 3_600_000)).toThrow(/no longer than the DLQ retention/);
    expect(() => assertUploadInboxExpiryCoversRedrive(15, 0)).toThrow(/must be positive/);
    // Without the deadline: one last-moment redrive (DLQ 14 d from the original enqueue, 36 h move task, then the
    // redriven message unreceived for the whole 4-day source retention, then 8 receives 30 min apart) is 19 d 16 h,
    // past 15 days, and every further redrive adds as much again. That is why the deadline is enforced in the consumer.
    expect(UPLOAD_ADMISSION_QUEUE_RETENTION).toBe("4 days");
    expect(uploadInboxUnenforcedHorizonHours()).toBe(14 * 24 + 36 + 4 * 24 + 4);
    expect(UPLOAD_INBOX_EXPIRATION_DAYS * 24).toBeLessThan(uploadInboxUnenforcedHorizonHours());
  });

  it("eligibility, not removal: the bytes become eligible about N + 1-2 days after creation", () => {
    // Current version: eligible at the first 00:00 UTC at or after creation + 15 d (< 16 d); on this versioned bucket
    // that writes a delete marker, and the bytes, now noncurrent, are eligible 1 d later, rounded up again (< 2 d).
    // Each step runs with S3's asynchronous lag on top, for which AWS gives no deadline.
    expect((UPLOAD_INBOX_EXPIRATION_DAYS + 1) + (UPLOAD_INBOX_NONCURRENT_DAYS + 1)).toBe(18);
  });

  it("the inbox notification cannot fire on the lifecycle delete marker", () => {
    // Lifecycle expiry on a versioned bucket emits s3:LifecycleExpiration:DeleteMarkerCreated, never s3:ObjectCreated:*.
    const inbox = uploadInboxQueueConfiguration("arn:aws:sqs:us-east-1:111122223333:synthetic");
    expect(inbox.Events).toEqual(["s3:ObjectCreated:*"]);
    expect(inbox.Events.some((e) => e.startsWith("s3:LifecycleExpiration") || e.startsWith("s3:ObjectRemoved"))).toBe(false);
    // The manifests rule (which does take ObjectRemoved) never matches an inbox key: its suffix is /manifest.json.
    const both = bucketNotificationConfiguration("arn:aws:sqs:us-east-1:111122223333:a", "arn:aws:sqs:us-east-1:111122223333:b");
    for (const q of both.QueueConfigurations) {
      const rules = Object.fromEntries(q.Filter.Key.FilterRules.map((r: { Name: string; Value: string }) => [r.Name, r.Value]));
      if (q.Id !== inbox.Id) expect("96bulls/.upload-inbox/o/v1/ws=w/u=u/x.json.zst".endsWith(rules.suffix)).toBe(false);
      for (const e of q.Events) expect(e.startsWith("s3:LifecycleExpiration")).toBe(false);
    }
  });

  it("access logs expire and their noncurrent versions too", () => {
    const l = accessLogLifecycleRules() as { NoncurrentVersionExpiration?: { NoncurrentDays: number }; Expiration?: { Days: number } }[];
    expect(l.find((x) => x.Expiration)?.Expiration?.Days).toBeGreaterThan(0);
    expect(l.find((x) => x.NoncurrentVersionExpiration)!.NoncurrentVersionExpiration!.NoncurrentDays).toBe(1);
  });
});

describe("transcript store: KMS key policy is least privilege", () => {
  const kp = transcriptKeyPolicy({ accountId: ACCOUNT, region: REGION, bucketName: n.bucket, writerArn, srvWriterArn, readerArn });
  const st = kp.Statement as Stmt[];

  it("never grants kms:* or a wildcard principal; the root administers but cannot use the key", () => {
    for (const s of st) {
      expect(s.Action).not.toContain("kms:*");
      expect(JSON.stringify(s.Principal)).not.toBe('{"AWS":"*"}');
      expect(s.Principal).not.toBe("*");
    }
    const root = st.filter((s) => JSON.stringify(s.Principal).includes(":root"));
    expect(root).toHaveLength(1);
    for (const use of ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey", "kms:ReEncryptFrom", "kms:ReEncryptTo"]) expect(root[0]!.Action.some((a) => covers(a, use))).toBe(false);
  });

  it("only the writer, srv-writer and reader use it, only via S3 in us-east-1, only for objects under 96bulls/ in this bucket", () => {
    const users = st.filter((s) => !JSON.stringify(s.Principal).includes(":root"));
    expect(users.map((s) => (s.Principal as { AWS: string }).AWS).sort()).toEqual([readerArn, srvWriterArn, writerArn].sort());
    for (const s of users) {
      expect(s.Condition).toEqual({
        StringEquals: { "kms:ViaService": `s3.${REGION}.amazonaws.com`, "kms:CallerAccount": ACCOUNT },
        StringLike: { "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${n.bucket}/${TENANT_KEY_BASE}/*` },
      });
    }
    expect(users.find((s) => (s.Principal as { AWS: string }).AWS === writerArn)!.Action.sort()).toEqual(["kms:Decrypt", "kms:GenerateDataKey"]);
    expect(users.find((s) => (s.Principal as { AWS: string }).AWS === srvWriterArn)!.Action.sort()).toEqual(["kms:Decrypt", "kms:GenerateDataKey"]);
    expect(users.find((s) => (s.Principal as { AWS: string }).AWS === readerArn)!.Action).toEqual(["kms:Decrypt"]);
    expect(JSON.stringify(kp)).not.toContain(eraserArn);
  });
});

describe("transcript store: IAM users are least privilege", () => {
  const writer = transcriptWriterPolicy(n.bucketArn) as { Statement: Stmt[] };
  const reader = transcriptReaderPolicy(n.bucketArn) as { Statement: Stmt[] };
  const eraser = transcriptEraserPolicy(n.bucketArn) as { Statement: Stmt[] };

  it("writer puts raw chunks, manifests and summaries under 96bulls/<org>/v1/ and reads them, nothing else", () => {
    for (const k of [RAW, MANIFEST, SUMMARY]) expect(decide(writer, "s3:PutObject", k)).toBe("allow");
    expect(decide(writer, "s3:GetObject", MANIFEST)).toBe("allow");
    expect(decide(writer, "s3:PutObject", OUTSIDE)).toBe("implicit-deny");
    expect(decide(writer, "s3:PutObject", obj(`${TENANT_KEY_BASE}/org_abc/v1/ws=ws1/m=m1/h=claude/d=2026/10/31/s=s1/other.bin`))).toBe("implicit-deny");
    expect(decide(writer, "s3:PutObject", obj("anything"))).toBe("implicit-deny");
  });

  it("writer and reader never delete, never read old versions, never change the bucket", () => {
    for (const p of [writer, reader])
      for (const a of ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:GetObjectVersion", "s3:PutBucketPolicy", "s3:PutLifecycleConfiguration", "s3:PutBucketVersioning"])
        expect(decide(p, a, a.includes("Object") ? MANIFEST : n.bucketArn)).toBe("deny");
  });

  it("reader lists and reads, never writes", () => {
    expect(decide(reader, "s3:GetObject", RAW)).toBe("allow");
    expect(decide(reader, "s3:ListBucket", n.bucketArn)).toBe("allow");
    expect(decide(reader, "s3:PutObject", RAW)).toBe("deny");
  });

  it("eraser deletes every version under 96bulls/ and cannot read or write content", () => {
    expect(decide(eraser, "s3:DeleteObjectVersion", RAW)).toBe("allow");
    expect(decide(eraser, "s3:DeleteObject", MANIFEST)).toBe("allow");
    expect(decide(eraser, "s3:DeleteObject", OUTSIDE)).toBe("implicit-deny");
    for (const a of ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"]) expect(decide(eraser, a, RAW)).toBe("deny");
    const list = eraser.Statement.find((s) => s.Sid === "ListVersionsUnderPrefix")!;
    expect(list.Condition).toEqual({ StringLike: { "s3:prefix": [`${TENANT_KEY_BASE}/*`] } });
  });

  it("no writer/reader/eraser policy has a wildcard action, a wildcard resource, or any KMS or IAM grant", () => {
    for (const p of [writer, reader, eraser])
      for (const a of allowedActions(p)) {
        expect(a).not.toMatch(/\*/);
        expect(a.startsWith("s3:")).toBe(true);
      }
    for (const p of [writer, reader, eraser]) for (const s of p.Statement.filter((x) => x.Effect === "Allow")) for (const r of res(s)) expect(r.startsWith(n.bucketArn)).toBe(true);
  });

  it("creates the key after the users it names and after the trail that audits it", () => {
    const at = (s: string) => src.indexOf(s);
    expect(at('AWS.KMS.Key("transcripts-key"')).toBeGreaterThan(at('user("transcript-reader"'));
    expect(at('AWS.KMS.Key("transcripts-key"')).toBeGreaterThan(at('"transcript-srv-writer",'));
    expect(src).toContain("srvWriterArn: srvWriter.userArn as unknown as string,");
    expect(src).toContain('"96bulls:audit-trail": trail.trailName');
    expect(at('AWS.KMS.Key("transcripts-key"')).toBeGreaterThan(at('AWS.CloudTrail.Trail("trail"'));
  });

  it("declares no access keys: they would land in plaintext Alchemy state", () => {
    expect(src).not.toMatch(/IAM\.AccessKey|AccessKey\(/);
    expect(stack).not.toMatch(/IAM\.AccessKey/);
  });
});

describe("transcript store: CloudTrail data events", () => {
  it("logs S3 object events for the transcripts bucket only, plus management events", () => {
    const sel = transcriptTrailSelectors(n.bucket, true);
    expect(sel.map((s) => s.name)).toEqual(["management-events", "transcript-object-events"]);
    expect(sel[1]!.fieldSelectors).toEqual([
      { field: "eventCategory", equals: ["Data"] },
      { field: "resources.type", equals: ["AWS::S3::Object"] },
      { field: "resources.ARN", startsWith: [`arn:aws:s3:::${n.bucket}/`] },
    ]);
    expect(transcriptTrailSelectors(n.bucket, false).map((s) => s.name)).toEqual(["transcript-object-events"]);
  });

  it("binds both CloudTrail bucket service grants to the exact trail and account", () => {
    const trailArn = `arn:aws:cloudtrail:${REGION}:${ACCOUNT}:trail/${n.trail}`;
    const policy = trailLogBucketPolicy({ bucketArn: `arn:aws:s3:::${n.trailBucket}`, trailArn, accountId: ACCOUNT }) as Stmt[];
    const grants = policy.filter((s) => s.Effect === "Allow");
    expect(grants).toHaveLength(2);
    expect(grants[0]!.Condition).toEqual({ StringEquals: { "aws:SourceArn": trailArn, "aws:SourceAccount": ACCOUNT } });
    expect(grants[1]!.Condition).toEqual({ StringEquals: { "aws:SourceArn": trailArn, "aws:SourceAccount": ACCOUNT, "s3:x-amz-acl": "bucket-owner-full-control" } });
  });

  it("has no trail-log decrypt path unless one exact audit role is configured", () => {
    const closed = trailKeyPolicy(ACCOUNT, REGION, n.trail, null);
    expect(JSON.stringify(closed)).not.toMatch(/kms:Decrypt|kms:ReEncrypt/);
    expect(JSON.stringify(closed)).not.toContain('"AWS":"*"');
    const audit = `arn:aws:iam::${ACCOUNT}:role/security/96bulls-cloudtrail-auditor`;
    const configured = trailKeyPolicy(ACCOUNT, REGION, n.trail, audit);
    const reader = configured.Statement.find((s) => s.Sid === "AccountReadsLogs")!;
    expect(reader.Principal).toEqual({ AWS: audit });
    expect(reader.Action).toEqual(["kms:Decrypt", "kms:ReEncryptFrom"]);
  });
});

describe("transcript store: srv-writer (relayhistory-api live writer) is least privilege", () => {
  const p = transcriptSrvWriterPolicy({ bucketArn: n.bucketArn, accountId: ACCOUNT, region: REGION, keyAlias: n.keyAlias }) as { Statement: Stmt[] };
  const allow = p.Statement.filter((s) => s.Effect === "Allow");
  const sid = (x: string) => p.Statement.find((s) => s.Sid === x)!;
  const objects = [
    `${n.bucketArn}/${TENANT_KEY_BASE}/*/v1/ws=*/m=srv_*`,
    `${n.bucketArn}/${TENANT_KEY_BASE}/*/live-sessions/*`,
    `${n.bucketArn}/${TENANT_KEY_BASE}/*/live-batches/*`,
  ];
  const srvLoc: SessionLocation = { ...loc, machineId: "srv_0123abcd" };
  const SRV_MANIFEST = obj(manifestKey(srvLoc));
  const SRV_RAW = obj(rawChunkKey(srvLoc, 0, 0, "b".repeat(64), "ndjson"));
  const LIVE_SESSION = obj(`${TENANT_KEY_BASE}/org_abc/live-sessions/s1.json`);
  const LIVE_BATCH = obj(`${TENANT_KEY_BASE}/org_abc/live-batches/2026/11/01/b1.ndjson.zst`);
  const MARKERS = `${n.bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority/*.json`;

  it("is named like the other users and tagged with its purpose", () => {
    expect(n.srvWriter).toBe("96bulls-aws-sessions-prod-transcript-srv-writer");
    expect(src).toContain('"relayhistory-api-worker-writes-live-transcripts"');
  });

  it("allows exactly s3:GetObject and s3:PutObject on the srv_ machine, live-sessions and live-batches prefixes, ListBucket for 404s, plus key use", () => {
    expect(allow.map((s) => s.Sid)).toEqual(["ReadLiveObjects", "WriteLiveObjectsSseKmsOnly", "UseTranscriptKeyViaS3", "ListForMissingKeySemantics"]);
    // A missing key must 404 (the Worker's create-only reads), which S3
    // decides by s3:ListBucket on the bucket; no prefix condition can apply.
    expect(sid("ListForMissingKeySemantics").Action).toEqual(["s3:ListBucket"]);
    expect(res(sid("ListForMissingKeySemantics"))).toEqual([n.bucketArn]);
    expect(sid("ListForMissingKeySemantics").Condition).toBeUndefined();
    expect(sid("ReadLiveObjects").Action).toEqual(["s3:GetObject"]);
    expect(sid("WriteLiveObjectsSseKmsOnly").Action).toEqual(["s3:PutObject"]);
    expect(sid("UseTranscriptKeyViaS3").Action.sort()).toEqual(["kms:Decrypt", "kms:GenerateDataKey"]);
    expect(res(sid("ReadLiveObjects"))).toEqual([...objects, MARKERS]);
    expect(res(sid("WriteLiveObjectsSseKmsOnly"))).toEqual(objects);
    expect(res(sid("UseTranscriptKeyViaS3"))).toEqual([`arn:aws:kms:${REGION}:${ACCOUNT}:key/*`]);
    expect([...new Set(allowedActions(p))].sort()).toEqual(["kms:Decrypt", "kms:GenerateDataKey", "s3:GetObject", "s3:ListBucket", "s3:PutObject"]);
  });

  it("reads the per-org fence-authority markers the Worker GETs (and, recorded, the two dot-named operator markers beside them), never writes them or anything else under .ledger", () => {
    expect(fenceAuthorityMarkerObjects(n.bucketArn)).toEqual([MARKERS]);
    expect(srvWriterReadObjects(n.bucketArn)).toEqual(res(sid("ReadLiveObjects")));
    // The Worker's only marker GET (http-admission-stop.ts httpAdmissionStoppedByMarker): its signed org's own marker.
    for (const org of ["org_abc", "0rg-1.x", "A"]) {
      const key = orgFenceAuthorityKey(TENANT_KEY_BASE, org);
      expect(decide(p, "s3:GetObject", obj(key))).toBe("allow");
      expect(decide(p, "s3:PutObject", obj(key))).not.toBe("allow");
    }
    // Not read by the Worker, but matched by the pattern: IAM cannot exclude a leading dot without a Deny statement,
    // which does not fit the user's inline policy cap. Harmless operator markers (no tenant data, no secret), read-only.
    for (const key of [fenceAuthorityStopKey(TENANT_KEY_BASE), ledgerHomeKey(TENANT_KEY_BASE)]) {
      expect(decide(p, "s3:GetObject", obj(key))).toBe("allow");
      expect(decide(p, "s3:PutObject", obj(key))).not.toBe("allow");
    }
    for (const key of [
      fenceAuthorityKey(TENANT_KEY_BASE),
      `${TENANT_KEY_BASE}/.ledger/log/org_abc/x.json`,
      `${TENANT_KEY_BASE}/.ledger/fence-authority/org_abc.json.tmp`,
      `${TENANT_KEY_BASE}/.ledger/fence-authority-other/org_abc.json`,
      `${TENANT_KEY_BASE}/org_abc/.ledger/fence-authority/org_abc.json`,
      `${TENANT_KEY_BASE}/.upload-inbox/org_abc/v1/x`,
      `outside/.ledger/fence-authority/org_abc.json`,
    ]) for (const a of ["s3:GetObject", "s3:PutObject"]) expect(decide(p, a, obj(key))).not.toBe("allow");
  });

  it("fits the IAM user inline policy cap (2,048 characters without whitespace), so the marker read is one resource, not a statement", () => {
    const size = (policy: object) => JSON.stringify(policy).replace(/\s/g, "").length;
    expect(SRV_WRITER_POLICY_MAX_CHARS).toBe(2048);
    expect(size(p)).toBeLessThanOrEqual(SRV_WRITER_POLICY_MAX_CHARS);
    // The same grant as its own statement would not fit.
    const separate = { ...p, Statement: [
      { ...sid("ReadLiveObjects"), Resource: objects },
      { Sid: "ReadFenceAuthorityMarkers", Effect: "Allow", Action: ["s3:GetObject"], Resource: [MARKERS] },
      ...p.Statement.filter((s) => s.Sid !== "ReadLiveObjects"),
    ] };
    expect(size(separate)).toBeGreaterThan(SRV_WRITER_POLICY_MAX_CHARS);
  });

  it("keeps inbox authority grants dormant by default and scopes an enabled grant to exactly the reviewed roots", () => {
    const enabled = transcriptSrvWriterPolicy({
      bucketArn: n.bucketArn,
      accountId: ACCOUNT,
      region: REGION,
      keyAlias: n.keyAlias,
      inboxAuthorityKeyRoot: AUTHORITY_ROOT,
    }) as { Statement: Stmt[] };
    const enabledObjects = [
      ...objects,
      `${n.bucketArn}/${AUTHORITY_ROOT}/*`,
      `${n.bucketArn}/${INBOX_CANDIDATE_KEY_ROOT}/*`,
    ];
    expect(srvWriterObjects(n.bucketArn)).toEqual(objects);
    expect(srvWriterObjects(n.bucketArn, AUTHORITY_ROOT)).toEqual(enabledObjects);
    expect(src).toContain("inboxAuthorityKeyRoot: i.transcriptStore.inboxAuthorityKeyRoot");
    // Reads keep the markers between the live prefixes and the inbox roots, so the inbox expansion still only appends.
    expect(res(enabled.Statement.find((statement) => statement.Sid === "ReadLiveObjects")!)).toEqual([...objects, MARKERS, ...enabledObjects.slice(objects.length)]);
    expect(srvWriterReadObjects(n.bucketArn, AUTHORITY_ROOT)).toEqual([...objects, MARKERS, ...enabledObjects.slice(objects.length)]);
    expect(res(enabled.Statement.find((statement) => statement.Sid === "WriteLiveObjectsSseKmsOnly")!)).toEqual(enabledObjects);
    expect([...new Set(allowedActions(enabled))].sort()).toEqual(["kms:Decrypt", "kms:GenerateDataKey", "s3:GetObject", "s3:ListBucket", "s3:PutObject"]);

    for (const root of [AUTHORITY_ROOT, INBOX_CANDIDATE_KEY_ROOT]) {
      const key = obj(`${root}/tenant/head.json`);
      expect(decide(enabled, "s3:GetObject", key)).toBe("allow");
      expect(decide(enabled, "s3:PutObject", key)).toBe("allow");
    }
    for (const key of [
      obj("96bulls/inbox-authority-other/v1/head.json"),
      obj(`${AUTHORITY_ROOT}-other/head.json`),
      obj("96bulls/upload-inbox/v10/candidate"),
      obj("96bulls/upload-inbox/v1-sibling/candidate"),
      obj("outside/inbox-authority/v1/head.json"),
    ]) {
      expect(decide(enabled, "s3:GetObject", key)).toBe("implicit-deny");
      expect(decide(enabled, "s3:PutObject", key)).toBe("implicit-deny");
    }
    for (const bad of ["96bulls", "96bulls/", "96bulls//authority", "96bulls/../authority", INBOX_CANDIDATE_KEY_ROOT, "96bulls/upload-inbox"])
      expect(() => srvWriterObjects(n.bucketArn, bad)).toThrow(/inboxAuthorityKeyRoot/);
  });

  it("reaches the Worker's srv_ manifests and raw chunks and the live prefixes, nothing else", () => {
    for (const k of [SRV_MANIFEST, SRV_RAW, LIVE_SESSION, LIVE_BATCH])
      for (const a of ["s3:PutObject", "s3:GetObject"]) expect(decide(p, a, k)).toBe("allow");
    for (const k of [MANIFEST, RAW, SUMMARY, OUTSIDE, obj("anything"), obj("live-sessions/x"), obj(`${TENANT_KEY_BASE}/org_abc/v1/ws=ws1/m=m1/h=claude/d=2026/10/31/s=s1/raw/x`)])
      for (const a of ["s3:PutObject", "s3:GetObject"]) expect(decide(p, a, k)).toBe("implicit-deny");
  });

  it("never deletes, lists versions, reads old versions or changes the bucket; lists current keys only", () => {
    for (const a of ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:GetObjectVersion", "s3:PutBucketPolicy", "s3:PutObjectAcl"]) expect(decide(p, a, SRV_MANIFEST)).toBe("deny");
    for (const a of ["s3:ListBucketVersions", "s3:PutLifecycleConfiguration", "s3:DeleteBucket"]) expect(decide(p, a, n.bucketArn)).toBe("deny");
    expect(decide(p, "s3:ListBucket", n.bucketArn)).toBe("allow");
    for (const a of allowedActions(p)) expect(a).not.toMatch(/Delete|Versions|\*/);
  });

  it("PUT requires SSE-KMS with a key in this account and region; the bucket policy pins it to the transcripts CMK", () => {
    expect(sid("WriteLiveObjectsSseKmsOnly").Condition).toEqual({
      StringEquals: { "s3:x-amz-server-side-encryption": "aws:kms" },
      StringLike: { "s3:x-amz-server-side-encryption-aws-kms-key-id": `arn:aws:kms:${REGION}:${ACCOUNT}:key/*` },
    });
    const bucket = transcriptBucketPolicy({ bucketArn: n.bucketArn, keyArn: KEY, eraserArn }) as Stmt[];
    // Identity Allow and bucket Deny together: SSE-KMS naming exactly KEY, or nothing.
    const allowed = (h: Record<string, string>) => {
      const sse = h["s3:x-amz-server-side-encryption"];
      const keyId = h["s3:x-amz-server-side-encryption-aws-kms-key-id"];
      const identity = sse === "aws:kms" && keyId !== undefined && glob(`arn:aws:kms:${REGION}:${ACCOUNT}:key/*`).test(keyId);
      const bucketDenies = sse !== undefined && (sse !== "aws:kms" || keyId !== KEY);
      return identity && !bucketDenies;
    };
    expect(bucket.find((s) => s.Sid === "SseHeaderMustNameThisKey")!.Condition).toEqual({ Null: { "s3:x-amz-server-side-encryption": "false" }, StringNotEqualsIfExists: { "s3:x-amz-server-side-encryption-aws-kms-key-id": KEY } });
    expect(allowed({})).toBe(false);
    expect(allowed({ "s3:x-amz-server-side-encryption": "aws:kms" })).toBe(false);
    expect(allowed({ "s3:x-amz-server-side-encryption": "AES256" })).toBe(false);
    expect(allowed({ "s3:x-amz-server-side-encryption": "aws:kms", "s3:x-amz-server-side-encryption-aws-kms-key-id": `arn:aws:kms:${REGION}:${ACCOUNT}:key/2222` })).toBe(false);
    expect(allowed({ "s3:x-amz-server-side-encryption": "aws:kms", "s3:x-amz-server-side-encryption-aws-kms-key-id": KEY })).toBe(true);
  });

  it("key use is only via S3 in us-east-1 and only on the transcripts key's alias", () => {
    expect(sid("UseTranscriptKeyViaS3").Condition).toEqual({
      StringEquals: { "kms:ViaService": `s3.${REGION}.amazonaws.com` },
      "ForAnyValue:StringEquals": { "kms:ResourceAliases": n.keyAlias },
    });
  });

  it("the bucket admits it without a new grant: the bucket policy has no Allow and denies deletes to all but the eraser", () => {
    const bucket = transcriptBucketPolicy({ bucketArn: n.bucketArn, keyArn: KEY, eraserArn }) as Stmt[];
    expect(bucket.filter((s) => s.Effect === "Allow")).toEqual([]);
    expect(JSON.stringify(bucket)).not.toContain(srvWriterArn);
    expect(bucket.find((s) => s.Sid === "OnlyTheEraserDeletes")!.Condition).toEqual({ ArnNotEquals: { "aws:PrincipalArn": eraserArn } });
  });
});

describe("transcript store: deploy plan contract", () => {
  const resources = [
    "access-logs", "budget", "trail", "trail-key", "trail-key-alias", "trail-logs",
    "transcript-eraser", "transcript-reader", "transcript-srv-writer", "transcript-writer", "transcripts",
    "transcripts-key", "transcripts-key-alias",
  ];
  const h = (text: string) => createHash("sha256").update(text).digest("hex");
  const plan = (actions: Record<string, string>, summary?: string, extraResources: readonly string[] = []) => {
    const counts = new Map<string, number>();
    for (const action of Object.values(actions)) counts.set(action, (counts.get(action) ?? 0) + 1);
    const inferred = counts.size ? `Plan: ${[...counts].map(([action, count]) => `${count} to ${action}`).join(", ")}` : "Plan: 0 changes";
    return `${summary ?? inferred}\n${[...resources, ...extraResources].map((r) => `[${r}] ${actions[r] ?? "noop"}`).join("\n")}\n`;
  };
  const detailed = (compact: string) => compact.split("\n").map((line) => line.startsWith("[") ? `  ${line}` : line).join("\n");
  const provenance = (compact: string, full = detailed(compact), patch: Record<string, unknown> = {}) => JSON.stringify({
    schema: 1,
    stage: STAGE,
    outputs: {
      plan: { path: `docs/plans/${STAGE}.plan.txt`, sha256: h(compact) },
      detailed: { path: `docs/plans/${STAGE}.plan.detailed.txt`, sha256: h(full) },
    },
    summary: compact.split("\n")[0],
    ...patch,
  });
  const check = (compact: string, full = detailed(compact), record = provenance(compact, full)) =>
    assertTranscriptStorePlanContract(compact, { detailedPlanText: full, provenanceText: record });

  it("accepts only the exact initial, recovery, two-policy remediation, srv-writer addition, srv-writer recovery, and final all-noop phases", () => {
    expect(check(plan(Object.fromEntries(resources.map((resource) => [resource, "create"]))))).toBe("initial");
    expect(check(plan({ transcripts: "create", "transcripts-key": "create", "transcripts-key-alias": "create" }))).toBe("principal-propagation recovery");
    expect(check(plan({ "trail-key": "update", "trail-logs": "update" }))).toBe("post-merge policy remediation");
    expect(check(plan({ "transcript-srv-writer": "create", "transcripts-key": "update" }))).toBe("srv-writer addition");
    expect(check(plan({}))).toBe("post-apply");
  });

  it("the srv-writer addition is exactly the new user plus the key policy update", () => {
    for (const actions of [
      { "transcript-srv-writer": "create" },
      { "transcript-srv-writer": "create", "transcripts-key": "update", transcripts: "update" },
      { "transcript-srv-writer": "update", "transcripts-key": "update" },
    ]) expect(() => check(plan(actions))).toThrow(/action set does not match/);
  });

  // A detailed plan whose transcripts-key update shows the live policy (-) and the planned policy (+).
  const keyDiff = (live: string[], planned: string[]) => [
    "  properties:", "    policy:",
    ...live.map((sid) => `  -       - Sid: placeholder\n  -         Sid: ${sid}`),
    ...planned.map((sid) => `  +         Sid: ${sid}`),
  ].join("\n");
  const withKeyDiff = (compact: string, diff: string) =>
    detailed(compact).replace("  [transcripts-key] update", `  [transcripts-key] update\n${diff}`);
  type PolicyStatementFixture = { Sid: string; Effect: string; Action: string[]; Resource: string[]; Condition?: Record<string, unknown> };
  type PolicyFixture = { Version: string; Statement: PolicyStatementFixture[] };
  const inboxPolicy = (authorityRoot?: string) => transcriptSrvWriterPolicy({
    bucketArn: n.bucketArn,
    accountId: ACCOUNT,
    region: REGION,
    keyAlias: n.keyAlias,
    inboxAuthorityKeyRoot: authorityRoot,
  }) as unknown as PolicyFixture;
  const policyStatement = (policy: PolicyFixture, sid: string) => policy.Statement.find((statement) => statement.Sid === sid)!;
  const withNativeInboxPolicyDiff = (
    compact: string,
    authorityRoot = AUTHORITY_ROOT,
    mutate?: (oldPolicy: PolicyFixture, newPolicy: PolicyFixture) => void,
  ) => {
    const oldPolicy = structuredClone(inboxPolicy());
    const newPolicy = structuredClone(inboxPolicy(authorityRoot));
    // The real helper deliberately reuses one Resource array for read/write;
    // detach fixture arrays so one causal mutation cannot change two statements.
    for (const policy of [oldPolicy, newPolicy])
      policy.Statement = policy.Statement.map((statement) => ({
        ...statement,
        Action: [...statement.Action],
        Resource: [...statement.Resource],
        ...(statement.Condition ? { Condition: structuredClone(statement.Condition) } : {}),
      }));
    mutate?.(oldPolicy, newPolicy);
    const document = formatDeclaredPropertyYaml({ inlinePolicies: { transcripts: oldPolicy } }, { inlinePolicies: { transcripts: newPolicy } }, "update");
    if (!document) throw new Error("native inbox policy fixture unexpectedly has no diff");
    const rendered = document.lines.map((line) => `  ${line}`).join("\n");
    return detailed(compact).replace("  [transcript-srv-writer] update", `  [transcript-srv-writer] update\n${rendered}`);
  };
  const LIVE = ["AccountAdministersKey", "WriterEncryptsAndReadsViaS3", "ReaderDecryptsViaS3"];
  const PLANNED = ["AccountAdministersKey", "WriterEncryptsAndReadsViaS3", "SrvWriterEncryptsAndReadsViaS3", "ReaderDecryptsViaS3"];

  it("srv-writer recovery: accepts a lone transcripts-key update that adds the srv-writer's key statement", () => {
    const compact = plan({ "transcripts-key": "update" });
    const full = withKeyDiff(compact, keyDiff(LIVE, PLANNED));
    expect(check(compact, full, provenance(compact, full))).toBe("srv-writer propagation recovery");
  });

  it("srv-writer recovery: rejects a key update that does not add exactly the srv-writer statement, and any other single update", () => {
    const compact = plan({ "transcripts-key": "update" });
    for (const [diff, why] of [
      [keyDiff(LIVE, LIVE), /must add exactly one SrvWriterEncryptsAndReadsViaS3/],
      [keyDiff(PLANNED, PLANNED), /already has SrvWriterEncryptsAndReadsViaS3/],
      [keyDiff(LIVE, [...PLANNED, "SrvWriterEncryptsAndReadsViaS3"]), /must add exactly one/],
    ] as const) {
      const full = withKeyDiff(compact, diff);
      expect(() => check(compact, full, provenance(compact, full))).toThrow(why);
    }
    expect(() => check(compact)).toThrow(/must add exactly one/);
    for (const resource of resources.filter((r) => r !== "transcripts-key" && r !== "transcript-srv-writer"))
      expect(() => check(plan({ [resource]: "update" }))).toThrow(/action set does not match/);
    for (const actions of [
      { "transcripts-key": "update", "transcript-srv-writer": "update" },
      { "transcripts-key": "update", transcripts: "update" },
    ]) expect(() => check(plan(actions))).toThrow(/action set does not match/);
  });

  // The inbox expansion passes its diff validator, then meets the user cap: at 2,395 characters it cannot be applied.
  const INBOX_OVER_CAP = /srv-writer inbox policy update: srv_writer_policy_over_cap: the srv-writer inline policies are 2395 characters/;

  it("judges only the exact dormant-to-enabled srv-writer inbox policy expansion (then refuses it on the user cap)", () => {
    const compact = plan({ "transcript-srv-writer": "update" });
    const full = withNativeInboxPolicyDiff(compact);
    expect(() => check(compact, full, provenance(compact, full))).toThrow(INBOX_OVER_CAP);
    const additions = [
      `${n.bucketArn}/${AUTHORITY_ROOT}/*`,
      `${n.bucketArn}/${INBOX_CANDIDATE_KEY_ROOT}/*`,
      `${n.bucketArn}/${AUTHORITY_ROOT}/*`,
      `${n.bucketArn}/${INBOX_CANDIDATE_KEY_ROOT}/*`,
    ];
    for (const bad of [
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (_old, next) => {
        policyStatement(next, "WriteLiveObjectsSseKmsOnly").Resource.splice(-2);
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (_old, next) => {
        const resources = policyStatement(next, "WriteLiveObjectsSseKmsOnly").Resource;
        resources[resources.length - 2] = `${n.bucketArn}/96bulls/other-authority/v1/*`;
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (_old, next) => {
        for (const sid of ["ReadLiveObjects", "WriteLiveObjectsSseKmsOnly"]) {
          const resources = policyStatement(next, sid).Resource;
          resources[resources.length - 2] = `${n.bucketArn}/96bulls/upload-inbox/*`;
        }
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (_old, next) => {
        policyStatement(next, "ReadLiveObjects").Action.push("s3:DeleteObject");
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (_old, next) => {
        policyStatement(next, "WriteLiveObjectsSseKmsOnly").Resource.splice(-2);
        policyStatement(next, "ReadLiveObjects").Resource.push(...additions.slice(2));
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (_old, next) => {
        policyStatement(next, "ReadLiveObjects").Resource.splice(-2);
        policyStatement(next, "WriteLiveObjectsSseKmsOnly").Resource.splice(-2);
        policyStatement(next, "UseTranscriptKeyViaS3").Resource.push(...additions);
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (old, next) => {
        policyStatement(old, "ReadLiveObjects").Action = ["kms:Decrypt"];
        policyStatement(next, "ReadLiveObjects").Action = ["kms:Decrypt"];
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (_old, next) => {
        policyStatement(next, "ReadLiveObjects").Resource.splice(-2);
        policyStatement(next, "WriteLiveObjectsSseKmsOnly").Resource.splice(-2);
        policyStatement(next, "ReadLiveObjects").Condition = { StringEquals: { Injected: additions.slice(0, 2) } };
        policyStatement(next, "WriteLiveObjectsSseKmsOnly").Condition = { Injected: additions.slice(2) };
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (old, next) => {
        policyStatement(old, "WriteLiveObjectsSseKmsOnly").Sid = "ReadLiveObjects";
        policyStatement(next, "WriteLiveObjectsSseKmsOnly").Sid = "ReadLiveObjects";
      }),
      withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (old, next) => {
        policyStatement(old, "ReadLiveObjects").Condition = { StringEquals: { Sid: "WriteLiveObjectsSseKmsOnly" } };
        policyStatement(next, "ReadLiveObjects").Condition = { StringEquals: { Sid: "WriteLiveObjectsSseKmsOnly" } };
      }),
    ])
      expect(() => check(compact, bad, provenance(compact, bad))).toThrow(/srv-writer inbox policy update/);
  });

  // The fence-authority marker read, alone: the live policy (-) is today's policy without the marker resource in
  // ReadLiveObjects; the planned policy (+) is what the code builds, with the inbox expansion dormant or enabled.
  const MARKER = `${n.bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority/*.json`;
  const markerPolicy = (o: { authorityRoot?: string; denyUploadInbox?: boolean } = {}) => transcriptSrvWriterPolicy({
    bucketArn: n.bucketArn, accountId: ACCOUNT, region: REGION, keyAlias: n.keyAlias,
    ...(o.authorityRoot ? { inboxAuthorityKeyRoot: o.authorityRoot } : {}), ...(o.denyUploadInbox ? { denyUploadInbox: true } : {}),
  }) as unknown as PolicyFixture;
  const detach = (policy: PolicyFixture) => {
    policy.Statement = policy.Statement.map((statement) => ({
      ...statement,
      Action: [...statement.Action],
      Resource: [...statement.Resource],
      ...(statement.Condition ? { Condition: structuredClone(statement.Condition) } : {}),
    }));
    return policy;
  };
  const withNativeMarkerPolicyDiff = (
    compact: string,
    o: { authorityRoot?: string; denyUploadInbox?: boolean } = {},
    mutate?: (oldPolicy: PolicyFixture, newPolicy: PolicyFixture) => void,
  ) => {
    const newPolicy = detach(structuredClone(markerPolicy(o)));
    const oldPolicy = detach(structuredClone(markerPolicy(o)));
    const read = policyStatement(oldPolicy, "ReadLiveObjects");
    read.Resource = read.Resource.filter((r) => r !== MARKER);
    mutate?.(oldPolicy, newPolicy);
    const document = formatDeclaredPropertyYaml({ inlinePolicies: { transcripts: oldPolicy } }, { inlinePolicies: { transcripts: newPolicy } }, "update");
    if (!document) throw new Error("native marker policy fixture unexpectedly has no diff");
    const rendered = document.lines.map((line) => `  ${line}`).join("\n");
    return detailed(compact).replace("  [transcript-srv-writer] update", `  [transcript-srv-writer] update\n${rendered}`);
  };

  it("accepts the lone srv-writer fence-authority marker read: one GetObject resource on ReadLiveObjects, nothing else (dormant, 2,021 characters)", () => {
    const compact = plan({ "transcript-srv-writer": "update" });
    const full = withNativeMarkerPolicyDiff(compact);
    // Exactly one rendered line differs between the two sides: the marker resource.
    const block = full.split("\n");
    expect(block.filter((l) => l.startsWith("  + ")).length).toBe(block.filter((l) => l.startsWith("  - ")).length + 1);
    expect(block.filter((l) => l.startsWith("  + ") && l.includes("/.ledger/"))).toEqual([`  +             - ${MARKER}`]);
    expect(iamPolicyChars(markerPolicy())).toBe(2021);
    expect(check(compact, full, provenance(compact, full))).toBe("srv-writer marker read update");
    // Also with every deployed pipeline resource present as noop (the pipeline-aware dispatch).
    const withPipeline = plan({ "transcript-srv-writer": "update" }, undefined, SESSION_PIPELINE_RESOURCES);
    const pipelineFull = withNativeMarkerPolicyDiff(withPipeline);
    expect(check(withPipeline, pipelineFull, provenance(withPipeline, pipelineFull))).toBe("srv-writer marker read update");
  });

  it("refuses the srv-writer marker read when the planned policy is over the IAM user cap (wall 2,184; inbox authority 2,395; both 2,558)", () => {
    const compact = plan({ "transcript-srv-writer": "update" });
    for (const [o, chars] of [
      [{ denyUploadInbox: true }, 2184],
      [{ authorityRoot: AUTHORITY_ROOT }, 2395],
      [{ authorityRoot: AUTHORITY_ROOT, denyUploadInbox: true }, 2558],
    ] as const) {
      expect(iamPolicyChars(markerPolicy(o))).toBe(chars);
      const full = withNativeMarkerPolicyDiff(compact, o);
      expect(() => check(compact, full, provenance(compact, full)))
        .toThrow(new RegExp(`srv-writer marker read update: ${SRV_WRITER_POLICY_OVER_CAP}: the srv-writer inline policies are ${chars} characters`));
    }
  });

  it("sizes every inline policy the rendered plan shows on the user, changed or not, and refuses what it cannot parse", () => {
    const compact = plan({ "transcript-srv-writer": "update" });
    // A second, unchanged inline policy is rendered as context lines: summed with the changed one, over the cap.
    const other = { Version: "2012-10-17", Statement: [{ Sid: "Other", Effect: "Allow", Action: ["s3:GetObject"], Resource: [`${n.bucketArn}/other/*`] }] };
    const newPolicy = detach(structuredClone(markerPolicy()));
    const oldPolicy = detach(structuredClone(markerPolicy()));
    policyStatement(oldPolicy, "ReadLiveObjects").Resource = policyStatement(oldPolicy, "ReadLiveObjects").Resource.filter((r) => r !== MARKER);
    // The user's real declared shape (stack `user`): userName, path, tags and inlinePolicies, unchanged ones as context.
    const userProps = (inlinePolicies: Record<string, unknown>) => ({
      userName: n.srvWriter, path: n.userPath, inlinePolicies,
      tags: { "96bulls:component": "transcripts", "96bulls:purpose": "relayhistory-api-worker-writes-live-transcripts" },
    });
    const render = (oldProps: object, newProps: object) => detailed(compact).replace("  [transcript-srv-writer] update",
      `  [transcript-srv-writer] update\n${formatDeclaredPropertyYaml(oldProps, newProps, "update")!.lines.map((l) => `  ${l}`).join("\n")}`);
    const realShape = render(userProps({ transcripts: oldPolicy }), userProps({ transcripts: newPolicy }));
    expect(realShape).toContain("96bulls:purpose: relayhistory-api-worker-writes-live-transcripts");
    expect(check(compact, realShape, provenance(compact, realShape))).toBe("srv-writer marker read update");
    const twoPolicies = render(userProps({ other, transcripts: oldPolicy }), userProps({ other, transcripts: newPolicy }));
    expect(twoPolicies).toContain("          Sid: Other");
    expect(() => check(compact, twoPolicies, provenance(compact, twoPolicies)))
      .toThrow(new RegExp(`srv-writer marker read update: ${SRV_WRITER_POLICY_OVER_CAP}: the srv-writer inline policies are ${2021 + iamPolicyChars(other)} characters`));
    // An admitted diff with an unparseable context line (a flow mapping, a block scalar, an alias, a tab) refuses.
    const full = withNativeMarkerPolicyDiff(compact);
    for (const junk of ["    note: {a: 1}", "    note: |", "    note: *alias", "    note:\tx", "  stray"]) {
      const bad = full.replace("  [transcript-srv-writer] update\n", `  [transcript-srv-writer] update\n${junk}\n`);
      expect(() => check(compact, bad, provenance(compact, bad))).toThrow(/srv-writer marker read update: srv_writer_policy_unparsed/);
    }
  });

  describe("the planned user's inlinePolicies map, entry by entry", () => {
    const compact = plan({ "transcript-srv-writer": "update" });
    const userProps = (inlinePolicies: unknown, extra: Record<string, unknown> = {}) => ({
      userName: n.srvWriter, path: n.userPath, inlinePolicies,
      tags: { "96bulls:component": "transcripts", "96bulls:purpose": "relayhistory-api-worker-writes-live-transcripts" }, ...extra,
    });
    const render = (oldProps: object, newProps: object) => detailed(compact).replace("  [transcript-srv-writer] update",
      `  [transcript-srv-writer] update\n${formatDeclaredPropertyYaml(oldProps, newProps, "update")!.lines.map((l) => `  ${l}`).join("\n")}`);
    /** The marker read on the transcripts policy (optionally without its deny statement, to leave room for a sibling). */
    const sides = (withoutDeny = false) => {
      const next = detach(structuredClone(markerPolicy()));
      const old = detach(structuredClone(markerPolicy()));
      policyStatement(old, "ReadLiveObjects").Resource = policyStatement(old, "ReadLiveObjects").Resource.filter((r) => r !== MARKER);
      if (withoutDeny) for (const p of [old, next]) p.Statement = p.Statement.filter((st) => st.Sid !== "NoDeleteNoHistoryNoAdmin");
      return { old, next };
    };
    /** A sibling policy as serialized JSON text whose compact size is exactly `chars`. */
    const siblingText = (chars: number) => {
      const doc = (pad: string) => ({ Version: "2012-10-17", Statement: [{ Sid: "S", Effect: "Allow", Action: "s3:GetObject", Resource: `${n.bucketArn}/s/${pad}` }] });
      const base = iamPolicyChars(doc(""));
      expect(chars).toBeGreaterThanOrEqual(base);
      const text = JSON.stringify(doc("x".repeat(chars - base)));
      expect(iamPolicyChars(JSON.parse(text))).toBe(chars);
      return text;
    };
    const run = (oldProps: object, newProps: object) => { const full = render(oldProps, newProps); return () => check(compact, full, provenance(compact, full)); };
    const overCap = (total: number) => new RegExp(`srv-writer marker read update: ${SRV_WRITER_POLICY_OVER_CAP}: the srv-writer inline policies are ${total} characters`);

    it("a string-JSON sibling over the remaining budget is counted and refused", () => {
      const { old, next } = sides();
      expect(iamPolicyChars(next)).toBe(2021);
      for (const chars of [200, 400]) {
        const other = siblingText(chars);
        expect(run(userProps({ other, transcripts: old }), userProps({ other, transcripts: next }))).toThrow(overCap(2021 + chars));
      }
    });

    it("a string-JSON sibling within the remaining budget is counted and admitted, and one character more refuses", () => {
      const { old, next } = sides(true);
      const room = SRV_WRITER_POLICY_MAX_CHARS - iamPolicyChars(next);
      const fits = siblingText(room), over = siblingText(room + 1);
      expect(run(userProps({ other: fits, transcripts: old }), userProps({ other: fits, transcripts: next }))()).toBe("srv-writer marker read update");
      expect(run(userProps({ other: over, transcripts: old }), userProps({ other: over, transcripts: next }))).toThrow(overCap(SRV_WRITER_POLICY_MAX_CHARS + 1));
      // Structured, the same sibling is counted the same.
      const fitsDoc = JSON.parse(fits), overDoc = JSON.parse(over);
      expect(run(userProps({ other: fitsDoc, transcripts: old }), userProps({ other: fitsDoc, transcripts: next }))()).toBe("srv-writer marker read update");
      expect(run(userProps({ other: overDoc, transcripts: old }), userProps({ other: overDoc, transcripts: next }))).toThrow(overCap(SRV_WRITER_POLICY_MAX_CHARS + 1));
    });

    it("an opaque, placeholder, non-JSON or non-policy entry refuses", () => {
      const { old, next } = sides(true);
      for (const other of ["(opaque)", "(known after apply)", "(redacted)", "not json", "{\"Version\":\"2012-10-17\"}", "[]", "42", 42, true, null, [],
        { Version: "2012-10-17" }, { Version: "2012-10-17", Statement: [] }, { Version: "2012-10-17", Statement: ["x"] }, { Version: "2012-10-17", Statement: [{}], Extra: "x" }, { Statement: [{}] },
        ...[
          { Effect: "Allow", Action: "s3:GetObject", Resource: "*", Principal: "*" },
          { Effect: "Maybe", Action: "s3:GetObject", Resource: "*" },
          { Effect: "Allow", Action: "s3:GetObject", NotAction: "s3:PutObject", Resource: "*" },
          { Effect: "Allow", Resource: "*" },
          { Effect: "Allow", Action: "s3:GetObject" },
          { Effect: "Allow", Action: [], Resource: "*" },
          { Effect: "Allow", Action: [7], Resource: "*" },
          { Effect: "Allow", Action: "s3:GetObject", Resource: "*", Condition: {} },
          { Effect: "Allow", Action: "s3:GetObject", Resource: "*", Condition: { StringEquals: { k: { nested: "x" } } } },
          { Sid: "Not-alnum", Effect: "Allow", Action: "s3:GetObject", Resource: "*" },
        ].map((statement) => ({ Version: "2012-10-17", Statement: [statement] })),
        { Version: "2020-01-01", Statement: [{ Effect: "Allow", Action: "s3:GetObject", Resource: "*" }] }])
        expect(run(userProps({ other, transcripts: old }), userProps({ other, transcripts: next })))
          .toThrow(/srv-writer marker read update: srv_writer_policy_unparsed: inline policy "other" is not/);
    });

    it("a value the plan cannot know inside a counted document refuses: in a Resource, a Condition value or a sibling's statement", () => {
      const unknown = /srv-writer marker read update: srv_writer_policy_unparsed: inline policy "(transcripts|other)" is not a policy document/;
      const key = (p: PolicyFixture) => policyStatement(p, "UseTranscriptKeyViaS3");
      // A computed key Resource (rendered "(computed)") on the changed policy.
      {
        const { old, next } = sides();
        for (const p of [old, next]) key(p).Resource = [Effect.succeed(KEY) as never];
        expect(run(userProps({ transcripts: old }), userProps({ transcripts: next }))).toThrow(unknown);
      }
      // An output in a Condition value (rendered "(known after apply)"); resolved, the policy would be 2,084 characters.
      {
        const alias = `${n.keyAlias}-${"x".repeat(2084 - 2021 - 1)}`;
        const resolved = detach(structuredClone(markerPolicy()));
        (key(resolved).Condition as Record<string, Record<string, unknown>>)["ForAnyValue:StringEquals"]!["kms:ResourceAliases"] = alias;
        expect(iamPolicyChars(resolved)).toBe(2084);
        const { old, next } = sides();
        for (const p of [old, next]) (key(p).Condition as Record<string, Record<string, unknown>>)["ForAnyValue:StringEquals"]!["kms:ResourceAliases"] = Output.literal(alias);
        const full = render(userProps({ transcripts: old }), userProps({ transcripts: next }));
        expect(full).toContain("kms:ResourceAliases: (known after apply)");
        expect(() => check(compact, full, provenance(compact, full))).toThrow(unknown);
      }
      // An output in an unchanged sibling policy's statement, structured or as text carrying the marker.
      {
        const { old, next } = sides(true);
        const other = { Version: "2012-10-17", Statement: [{ Sid: "S", Effect: "Allow", Action: "s3:GetObject", Resource: [Output.literal(KEY)] }] };
        expect(run(userProps({ other, transcripts: old }), userProps({ other, transcripts: next }))).toThrow(unknown);
        const text = JSON.stringify({ Version: "2012-10-17", Statement: [{ Effect: "Allow", Action: "s3:GetObject", Resource: "(known after apply)" }] });
        expect(run(userProps({ other: text, transcripts: old }), userProps({ other: text, transcripts: next }))).toThrow(unknown);
      }
      // A fully resolved KMS key ARN is admitted.
      {
        const { old, next } = sides();
        for (const p of [old, next]) key(p).Resource = [KEY];
        expect(iamPolicyChars(next)).toBeLessThanOrEqual(SRV_WRITER_POLICY_MAX_CHARS);
        expect(run(userProps({ transcripts: old }), userProps({ transcripts: next }))()).toBe("srv-writer marker read update");
      }
    });

    it("other properties are ignored: a tag named Statement, or a policy-shaped value outside inlinePolicies, is never counted", () => {
      // The full dormant policy (2,021): counting any of these would take the user over the cap.
      const { old, next } = sides();
      const stray = JSON.parse(siblingText(200));
      for (const extra of [
        { tags: { "96bulls:component": "transcripts", Statement: "x" } },
        { tags: { "96bulls:component": "transcripts", Statement: JSON.stringify(stray) } },
        { boundary: stray }, { nested: { deeper: stray } }, { list: [stray] },
      ]) expect(run(userProps({ transcripts: old }, extra), userProps({ transcripts: next }, extra))()).toBe("srv-writer marker read update");
      // No inlinePolicies map at all: the same policy under another key is not evidence.
      const renamed = render({ userName: n.srvWriter, policies: { transcripts: old } }, { userName: n.srvWriter, policies: { transcripts: next } });
      expect(() => check(compact, renamed, provenance(compact, renamed))).toThrow(/srv-writer marker read update: srv_writer_policy_unparsed: no inlinePolicies map/);
    });
  });

  it("sizes a srv-writer inline policy set against the IAM user cap, failing closed", () => {
    const refuse = (why: string): never => { throw new Error(why); };
    expect(assertSrvWriterInlinePoliciesFit([markerPolicy()], refuse)).toBe(2021);
    for (const o of [{ denyUploadInbox: true }, { authorityRoot: AUTHORITY_ROOT }, { authorityRoot: AUTHORITY_ROOT, denyUploadInbox: true }])
      expect(() => assertSrvWriterInlinePoliciesFit([markerPolicy(o)], refuse)).toThrow(SRV_WRITER_POLICY_OVER_CAP);
    expect(() => assertSrvWriterInlinePoliciesFit([], refuse)).toThrow(SRV_WRITER_POLICY_OVER_CAP);
    // Two inline policies are summed.
    expect(() => assertSrvWriterInlinePoliciesFit([markerPolicy(), { Version: "2012-10-17", Statement: [{ Sid: "X", Effect: "Allow", Action: ["s3:GetObject"], Resource: [`${n.bucketArn}/x/*`] }] }], refuse))
      .toThrow(SRV_WRITER_POLICY_OVER_CAP);
  });

  const markerMutations: Array<[string, (old: PolicyFixture, next: PolicyFixture) => void, { authorityRoot?: string }?, RegExp?]> = [
    ["broader action alongside", (_old, next) => { policyStatement(next, "ReadLiveObjects").Action.push("s3:GetObjectVersion"); }],
    ["wildcard action", (old, next) => { policyStatement(old, "ReadLiveObjects").Action = ["s3:*"]; policyStatement(next, "ReadLiveObjects").Action = ["s3:*"]; }],
    ["PutObject instead", (old, next) => { policyStatement(old, "ReadLiveObjects").Action = ["s3:PutObject"]; policyStatement(next, "ReadLiveObjects").Action = ["s3:PutObject"]; }],
    ["Deny instead of Allow", (old, next) => { policyStatement(old, "ReadLiveObjects").Effect = "Deny"; policyStatement(next, "ReadLiveObjects").Effect = "Deny"; }],
    ["an extra resource", (_old, next) => { policyStatement(next, "ReadLiveObjects").Resource.push(`${n.bucketArn}/${TENANT_KEY_BASE}/.ledger/*`); }],
    ["an extra non-ledger resource", (_old, next) => { policyStatement(next, "ReadLiveObjects").Resource.splice(4, 0, `${n.bucketArn}/${TENANT_KEY_BASE}/*`); }],
    ["the whole .ledger prefix instead", (_old, next) => { const r = policyStatement(next, "ReadLiveObjects").Resource; r[r.indexOf(MARKER)] = `${n.bucketArn}/${TENANT_KEY_BASE}/.ledger/*`; }],
    ["any fence-authority key instead", (_old, next) => { const r = policyStatement(next, "ReadLiveObjects").Resource; r[r.indexOf(MARKER)] = `${n.bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority/*`; }],
    ["another bucket", (_old, next) => { const r = policyStatement(next, "ReadLiveObjects").Resource; r[r.indexOf(MARKER)] = MARKER.replace(n.bucket, `${n.bucket}-other`); }],
    ["the marker on the write statement too", (_old, next) => { policyStatement(next, "WriteLiveObjectsSseKmsOnly").Resource.push(MARKER); }],
    ["the marker on the write statement only", (_old, next) => {
      const read = policyStatement(next, "ReadLiveObjects"); read.Resource = read.Resource.filter((r) => r !== MARKER);
      policyStatement(next, "WriteLiveObjectsSseKmsOnly").Resource.push(MARKER);
    }],
    ["the marker after the inbox roots", (_old, next) => {
      const read = policyStatement(next, "ReadLiveObjects"); read.Resource = [...read.Resource.filter((r) => r !== MARKER), MARKER];
    }, { authorityRoot: AUTHORITY_ROOT }],
    ["its own statement (another Sid)", (_old, next) => {
      const read = policyStatement(next, "ReadLiveObjects"); read.Resource = read.Resource.filter((r) => r !== MARKER);
      next.Statement.splice(1, 0, { Sid: "ReadFenceAuthorityMarkers", Effect: "Allow", Action: ["s3:GetObject"], Resource: [MARKER] });
    }],
    ["a condition riding along", (_old, next) => { policyStatement(next, "ReadLiveObjects").Condition = { StringEquals: { "aws:PrincipalArn": writerArn } }; }],
    ["another statement changed too", (_old, next) => { policyStatement(next, "NoDeleteNoHistoryNoAdmin").Action.pop(); }],
    ["a statement dropped", (_old, next) => { next.Statement = next.Statement.filter((st) => st.Sid !== "NoDeleteNoHistoryNoAdmin"); }],
    ["statements reordered", (_old, next) => { next.Statement.reverse(); }],
    ["the marker already live (moved)", (old) => { policyStatement(old, "ReadLiveObjects").Resource.push(MARKER); }, { authorityRoot: AUTHORITY_ROOT }],
    ["the marker already live on the write statement", (old, next) => {
      for (const p of [old, next]) policyStatement(p, "WriteLiveObjectsSseKmsOnly").Resource.push(MARKER);
    }, {}, /srv-writer marker read update: the live policy already grants a \.ledger resource/],
    ["the live prefixes changed", (old, next) => {
      for (const p of [old, next]) policyStatement(p, "ReadLiveObjects").Resource[0] = `${n.bucketArn}/${TENANT_KEY_BASE}/*`;
    }],
  ];
  for (const [why, mutate, o, reason] of markerMutations) {
    it(`refuses a srv-writer marker read: ${why}`, () => {
      const compact = plan({ "transcript-srv-writer": "update" });
      const bad = withNativeMarkerPolicyDiff(compact, o ?? {}, mutate);
      expect(() => check(compact, bad, provenance(compact, bad))).toThrow(reason ?? /srv-writer marker read update/);
    });
  }

  it("refuses a srv-writer marker read: no rendered diff at all", () => {
    const compact = plan({ "transcript-srv-writer": "update" });
    expect(() => check(compact)).toThrow(/srv-writer marker read update: expected Alchemy's native/);
  });

  it("refuses the srv-writer marker read for another principal or beside any other change", () => {
    // The same rendered diff, but on another user: no phase takes it.
    for (const user of ["transcript-writer", "transcript-reader", "transcript-eraser"]) {
      const compact = plan({ [user]: "update" });
      const full = withNativeMarkerPolicyDiff(plan({ "transcript-srv-writer": "update" })).replace("  [transcript-srv-writer] update", `  [${user}] update`)
        .replace(`  [${user}] noop`, "  [transcript-srv-writer] noop");
      expect(() => check(compact, full, provenance(compact, full))).toThrow(/action set does not match/);
    }
    // Beside another transcript resource, a key policy or a pipeline change.
    for (const extra of ["transcript-writer", "transcripts", "transcripts-key"]) {
      const compact = plan({ "transcript-srv-writer": "update", [extra]: "update" });
      const full = withNativeMarkerPolicyDiff(compact);
      expect(() => check(compact, full, provenance(compact, full))).toThrow();
    }
    const mixed = plan({ "transcript-srv-writer": "update", [SESSION_PIPELINE_RESOURCES[0]]: "update" }, undefined, SESSION_PIPELINE_RESOURCES);
    const mixedFull = withNativeMarkerPolicyDiff(mixed);
    expect(() => check(mixed, mixedFull, provenance(mixed, mixedFull))).toThrow(/session pipeline rollout, update or post-apply phase/);
    // Beside the inbox expansion: the inbox validator judges it and refuses the extra marker line.
    const compact = plan({ "transcript-srv-writer": "update" });
    const both = withNativeMarkerPolicyDiff(compact, { authorityRoot: AUTHORITY_ROOT }, (old) => {
      for (const sid of ["ReadLiveObjects", "WriteLiveObjectsSseKmsOnly"]) policyStatement(old, sid).Resource = srvWriterObjects(n.bucketArn);
    });
    expect(() => check(compact, both, provenance(compact, both))).toThrow(/srv-writer inbox policy update: old ReadLiveObjects resources do not match/);
  });

  it("keeps the inbox expansion judged by its own validator, now from the post-marker baseline (then the user cap)", () => {
    const compact = plan({ "transcript-srv-writer": "update" });
    const full = withNativeInboxPolicyDiff(compact);
    expect(full).toContain(MARKER);
    expect(() => check(compact, full, provenance(compact, full))).toThrow(INBOX_OVER_CAP);
    // From a live policy that never got the marker read: refused, the marker read lands first, alone.
    const preMarker = withNativeInboxPolicyDiff(compact, AUTHORITY_ROOT, (old, next) => {
      for (const p of [old, next]) { const read = policyStatement(p, "ReadLiveObjects"); read.Resource = read.Resource.filter((r) => r !== MARKER); }
    });
    expect(() => check(compact, preMarker, provenance(compact, preMarker))).toThrow(/srv-writer inbox policy update: old ReadLiveObjects resources do not match/);
  });

  it("reaches the srv-writer inbox phase when every deployed pipeline resource is present as noop", () => {
    const compact = plan({ "transcript-srv-writer": "update" }, undefined, SESSION_PIPELINE_RESOURCES);
    const full = withNativeInboxPolicyDiff(compact);
    expect(() => check(compact, full, provenance(compact, full))).toThrow(INBOX_OVER_CAP);

    const mixed = plan({
      "transcript-srv-writer": "update",
      [SESSION_PIPELINE_RESOURCES[0]]: "update",
    }, undefined, SESSION_PIPELINE_RESOURCES);
    const mixedFull = withNativeInboxPolicyDiff(mixed);
    expect(() => check(mixed, mixedFull, provenance(mixed, mixedFull))).toThrow(/session pipeline rollout, update or post-apply phase/);
  });

  it("reaches the srv-writer inbox phase when deployed read-api and schedule resources are also noop", () => {
    const deployedContext = [
      ...SESSION_PIPELINE_RESOURCES,
      ...SESSION_READ_API_RESOURCES,
      ...SESSION_BRIEF_RESOURCES,
      ...SESSION_ANALYSIS_CACHE_RESOURCES,
      ...SESSION_SEMANTIC_COPY_RESOURCES,
      ...SESSION_BUFFERED_SEARCH_FEED_RESOURCES,
      ...SESSION_BUFFERED_ERASURE_DELETE_RESOURCES,
    ];
    const compact = plan({ "transcript-srv-writer": "update" }, undefined, deployedContext);
    const full = withNativeInboxPolicyDiff(compact);
    expect(() => check(compact, full, provenance(compact, full))).toThrow(INBOX_OVER_CAP);

    for (const changedResource of [
      SESSION_READ_API_RESOURCES[0],
      SESSION_BRIEF_RESOURCES[0],
      SESSION_ANALYSIS_CACHE_RESOURCES[0],
      SESSION_SEMANTIC_COPY_RESOURCES[0],
      SESSION_BUFFERED_SEARCH_FEED_RESOURCES[0],
      SESSION_BUFFERED_ERASURE_DELETE_RESOURCES[0],
    ]) {
      const mixed = plan({ "transcript-srv-writer": "update", [changedResource]: "update" }, undefined, deployedContext);
      const mixedFull = withNativeInboxPolicyDiff(mixed);
      expect(() => check(mixed, mixedFull, provenance(mixed, mixedFull))).toThrow(/session read api|session brief|session analysis cache|semantic copy|buffered search feed|buffered erasure delete/);
    }
  });

  it("does not reopen transcript-only legacy phases that the original pipeline dispatch refuses", () => {
    const legacyPhases = [
      Object.fromEntries(resources.map((resource) => [resource, "create"])),
      { transcripts: "create", "transcripts-key": "create", "transcripts-key-alias": "create" },
      { "trail-key": "update", "trail-logs": "update" },
      { "transcript-srv-writer": "create", "transcripts-key": "update" },
    ];
    for (const actions of legacyPhases) {
      const compact = plan(actions, undefined, SESSION_PIPELINE_RESOURCES);
      expect(() => check(compact)).toThrow(/session pipeline rollout, update or post-apply phase/);
    }
  });

  // Alchemy persisted the failed update: the plan shows no property change, the state holds the pending props.
  const SRV = `arn:aws:iam::${ACCOUNT}:user/96bulls/96bulls-aws-sessions-prod-transcript-srv-writer`;
  const stmt = (Sid: string, AWS = `arn:aws:iam::${ACCOUNT}:root`) => ({ Sid, Effect: "Allow", Principal: { AWS }, Action: ["kms:Decrypt"], Resource: "*" });
  const keyProps = (statements: object[]) => ({ deletionWindow: 30, enableKeyRotation: true, policy: { Version: "2012-10-17", Statement: statements } });
  const LIVE_STMTS = LIVE.map((sid) => stmt(sid));
  const SRV_STMT = stmt("SrvWriterEncryptsAndReadsViaS3", SRV);
  const snapshot = (o: { status?: string; props?: object; old?: object; user?: object } = {}) => JSON.stringify({
    schema: 1,
    objects: [
      { key: `96bulls/96bulls-aws/${STAGE}/transcripts-key.json`, text: JSON.stringify({
        status: o.status ?? "updating",
        props: o.props ?? keyProps([LIVE_STMTS[0], LIVE_STMTS[1], SRV_STMT, LIVE_STMTS[2]]),
        old: { status: "created", props: o.old ?? keyProps(LIVE_STMTS) },
      }) },
      { key: `96bulls/96bulls-aws/${STAGE}/transcript-srv-writer.json`, text: JSON.stringify(o.user ?? { status: "created", attr: { userArn: SRV } }) },
    ],
  });
  const pending = (stateSnapshotText?: string) => {
    const compact = plan({ "transcripts-key": "update" });
    const full = withKeyDiff(compact, "    no declared property changes");
    return assertTranscriptStorePlanContract(compact, { detailedPlanText: full, provenanceText: provenance(compact, full), stateSnapshotText });
  };

  it("srv-writer recovery: accepts a persisted pending key update that adds only the srv-writer's statement", () => {
    expect(pending(snapshot())).toBe("srv-writer propagation recovery");
    // The deploy has no snapshot; it is bound to the captured state by the version digest.
    expect(pending()).toBe("srv-writer propagation recovery");
  });

  it("srv-writer recovery: rejects a pending key update that is not exactly the srv-writer statement", () => {
    for (const [snap, why] of [
      [snapshot({ status: "created" }), /not a persisted pending update/],
      [snapshot({ props: keyProps(LIVE_STMTS) }), /must add exactly one/],
      [snapshot({ old: keyProps([...LIVE_STMTS, SRV_STMT]) }), /must add exactly one/],
      [snapshot({ props: keyProps([...LIVE_STMTS, stmt("SrvWriterEncryptsAndReadsViaS3", "*")]) }), /must name the srv-writer user/],
      [snapshot({ props: keyProps([...LIVE_STMTS.slice(0, 2), SRV_STMT]) }), /changes more than the srv-writer statement/],
      [snapshot({ props: { ...keyProps([...LIVE_STMTS, SRV_STMT]), enableKeyRotation: false } }), /changes more than the srv-writer statement/],
      [snapshot({ user: { status: "creating" } }), /transcript-srv-writer is not created/],
      ["not json", /not valid JSON/],
    ] as const) expect(() => pending(snap)).toThrow(why);
  });

  it("permits exactly two named updates, rejecting one, three, or a different resource", () => {
    for (const actions of [
      { "trail-key": "update" },
      { "trail-key": "update", "trail-logs": "update", trail: "update" },
      { "trail-key": "update", trail: "update" },
    ]) expect(() => check(plan(actions))).toThrow(/action set does not match/);
  });

  it("refuses replacements, deletes, imports/adoptions, unexpected partial creates, missing/extra resources, duplicates, and lying counts", () => {
    for (const action of ["replace", "delete", "adopt", "import"])
      expect(() => check(plan({ trail: action }))).toThrow(/forbidden action/);
    expect(() => check(plan({ trail: "create" }))).toThrow(/action set/);
    const allNoop = plan({});
    expect(() => check(allNoop.replace("[trail] noop\n", ""))).toThrow(/missing resource trail/);
    expect(() => check(allNoop + "[other] noop\n")).toThrow(/unexpected resource other/);
    expect(() => check(allNoop + "[trail] noop\n")).toThrow(/more than once/);
    expect(() => check(plan({}, "Plan: 1 to create"))).toThrow(/summary says 1 create/);
    expect(() => check(plan({ "trail-key": "update", "trail-logs": "update" }, "Plan: 2 to update plus something else"))).toThrow(/unrecognized summary/);
  });

  it("requires the detailed repair actions and exact compact/detailed provenance hashes and paths", () => {
    const compact = plan({ "trail-key": "update", "trail-logs": "update" });
    const full = detailed(compact);
    const otherUpdates = full.replace("[trail] noop", "[trail] update").replace("[trail-logs] update", "[trail-logs] noop");
    expect(() => check(compact, otherUpdates, provenance(compact, otherUpdates))).toThrow(/disagree on trail/);
    expect(() => check(compact, `${full}review-note\n`, provenance(compact, full))).toThrow(/detailed plan does not match/);
    expect(() => check(compact, full, provenance(compact, full, { stage: "aws-other" }))).toThrow(/schema 1 for aws-sessions-prod/);
    const badPath = JSON.stringify({
      ...JSON.parse(provenance(compact, full)),
      outputs: { ...JSON.parse(provenance(compact, full)).outputs, detailed: { path: "elsewhere", sha256: h(full) } },
    });
    expect(() => check(compact, full, badPath)).toThrow(/detailed plan path must be exactly/);
  });

  it("supports the required remediation reconciliation followed by an exact all-noop capture", () => {
    const phases = [
      check(plan({ "trail-key": "update", "trail-logs": "update" })),
      check(plan({})),
    ];
    expect(phases).toEqual(["post-merge policy remediation", "post-apply"]);
  });

  it("checks the production contract before a capture can replace reviewed files, and again before deploy", () => {
    const captureCheck = captureWorkflow.indexOf("if (stage === TRANSCRIPT_STAGE) assertTranscriptStorePlanContract(plan, { detailedPlanText: detailed, provenanceText, stateSnapshotText: snapText, uploadInputs: (inputs as { transcriptStore?: { uploadControlRoleArn?: unknown; uploadPresignIssuer?: unknown } }).transcriptStore ?? {} });");
    expect(captureCheck).toBeGreaterThan(0);
    expect(captureCheck).toBeLessThan(captureWorkflow.indexOf("writeFileSync(p.plan, plan)"));
    expect(stack).toContain("assertTranscriptStorePlanContract(planText, { detailedPlanText, provenanceText, uploadInputs: inputs.transcriptStore ?? {} })");
  });
});

describe("transcript store: inputs", () => {
  const filled = (patch: (i: AwsInputs & Record<string, unknown>) => void = () => {}) => {
    const i = structuredClone(example) as AwsInputs & Record<string, unknown>;
    delete i.$comment;
    i.transcriptStore!.bufferedGcRoleArn = `arn:aws:iam::${ACCOUNT}:role/test-buffered-gc`;
    i.approval = { ...i.approval!, decision: "approved", date: "2026-10-31", quote: "let's start the production s3 work now", capture: { provenanceSha256: "a".repeat(64), planSha256: "b".repeat(64), inputsSha256: "c".repeat(64), sourceCommit: "d".repeat(40) } };
    patch(i);
    return i;
  };

  it("validates once filled; the committed example still refuses its placeholders", () => {
    expect(() => validateAwsInputs(STAGE, filled())).not.toThrow();
    expect(() => validateAwsInputs(STAGE, filled((i) => { i.transcriptStore!.inboxAuthorityKeyRoot = AUTHORITY_ROOT; }))).not.toThrow();
    expect(() => validateAwsInputs(STAGE, example)).toThrow(/placeholder values/);
  });

  it("keeps the inbox grant default-off and refuses broad, overlapping or malformed authority roots", () => {
    expect((filled().transcriptStore as Record<string, unknown>).inboxAuthorityKeyRoot).toBeUndefined();
    for (const root of [
      "96bulls",
      "96bulls/",
      "96bulls//authority",
      "96bulls/../authority",
      "outside/inbox-authority/v1",
      INBOX_CANDIDATE_KEY_ROOT,
      "96bulls/upload-inbox",
      "96bulls/upload-inbox/v1/nested",
    ])
      expect(() => validateAwsInputs(STAGE, filled((i) => { i.transcriptStore!.inboxAuthorityKeyRoot = root; }))).toThrow(/inboxAuthorityKeyRoot/);
  });

  it("refuses an invalid authority root before a direct stage caller can request a provider", async () => {
    await expect(Effect.runPromise(transcriptStoreStage({
      stage: STAGE,
      accountId: ACCOUNT,
      region: REGION,
      budgetUsd: 1,
      budgetEmail: "test@example.invalid",
      transcriptStore: {
        bufferedGcRoleArn: `arn:aws:iam::${ACCOUNT}:role/test-buffered-gc`,
        inboxAuthorityKeyRoot: INBOX_CANDIDATE_KEY_ROOT,
      },
      tags: () => ({}),
    }))).rejects.toThrow(/inboxAuthorityKeyRoot/);
  });

  it("requires the exact production target, commercial partition, and a plain transcriptStore object", () => {
    expect(() => validateAwsInputs(STAGE, filled((i) => (i.accountId = "111111111111")))).toThrow(/accountId must be exactly 941433935742/);
    expect(() => validateAwsInputs(STAGE, filled((i) => (i.region = "us-west-2")))).toThrow(/must stay in us-east-1/);
    for (const partition of [undefined, "aws-cn", "aws-us-gov"]) expect(() => validateAwsInputs(STAGE, filled((i) => ((i as Record<string, unknown>).partition = partition)))).toThrow(/partition must be exactly aws/);
    expect(() => validateAwsInputs("aws-sandbox-x", filled())).toThrow(/reserved for aws-sessions-prod/);
    for (const bad of [null, [], "yes", 1]) expect(() => validateAwsInputs(STAGE, filled((i) => ((i as Record<string, unknown>).transcriptStore = bad)))).toThrow(/plain object/);
    expect(() => validateAwsInputs(STAGE, filled((i) => ((i as Record<string, unknown>).transcriptStore = new (class Store {})())))).toThrow(/plain object/);
    expect(() => validateAwsInputs(STAGE, filled((i) => delete (i as Record<string, unknown>).transcriptStore))).toThrow(/transcriptStore is required/);
  });

  it("forbids transcriptStore on every other stage and refuses every legacy-baseline option", () => {
    for (const stage of ["aws-sessions-dev", "aws-production", "aws-sandbox-x", "aws-proof", "aws-sessions-prod-copy"])
      expect(() => validateAwsInputs(stage, filled())).toThrow(/reserved for aws-sessions-prod/);
    for (const [k, v] of [["eks", {}], ["supabase", {}], ["accountShared", { ownerStage: "aws-sessions-dev" }], ["lockerNoncurrentVersionDays", 30], ["hoopdbSecretArn", "arn:x"]] as const)
      expect(() => validateAwsInputs(STAGE, filled((i) => ((i as Record<string, unknown>)[k] = v)))).toThrow(new RegExp(`${k} is not allowed`));
    expect(() => validateAwsInputs(STAGE, filled((i) => (i.teardown = { purgeBucketsOnDestroy: true })))).toThrow(/never allowed on a production-looking stage/);
    expect(() => validateAwsInputs(STAGE, filled((i) => ((i.transcriptStore as Record<string, unknown>).objectLock = true)))).toThrow(/not a known setting/);
  });

  it("the stack declares the store instead of the baseline", () => {
    const at = stack.indexOf("if (stage === TRANSCRIPT_STAGE)");
    expect(at).toBeGreaterThan(0);
    expect(at).toBeLessThan(stack.indexOf('AWS.KMS.Key("locker-key"'));
    expect(stack).not.toContain("if (inputs.transcriptStore)");
    expect(stack).toContain("assertTranscriptStorePlanContract(planText, { detailedPlanText, provenanceText, uploadInputs: inputs.transcriptStore ?? {} })");
  });

  it("accepts only an exact named audit role in the intended account and partition", () => {
    expect(() => validateAwsInputs(STAGE, filled((i) => ((i.transcriptStore as Record<string, unknown>).auditPrincipalArn = `arn:aws:iam::${ACCOUNT}:role/security/auditor`)))).not.toThrow();
    for (const arn of [`arn:aws:iam::111111111111:role/auditor`, `arn:aws-us-gov:iam::${ACCOUNT}:role/auditor`, `arn:aws:iam::${ACCOUNT}:user/auditor`, "*"])
      expect(() => validateAwsInputs(STAGE, filled((i) => ((i.transcriptStore as Record<string, unknown>).auditPrincipalArn = arn)))).toThrow(/named IAM role/);
  });

  it("keeps the rearm sweeper off by default and accepts only an exact role ARN for it", () => {
    expect((filled().transcriptStore as Record<string, unknown>).rearmSweeperRoleArn).toBeUndefined();
    const set = (v: unknown) => filled((i) => ((i.transcriptStore as Record<string, unknown>).rearmSweeperRoleArn = v));
    for (const good of ["arn:aws:iam::444455556666:role/test-rearm-sweeper", "arn:aws:iam::444455556666:role/ops/test-rearm-sweeper", `arn:aws:iam::${ACCOUNT}:role/test-rearm-sweeper`])
      expect(() => validateAwsInputs(STAGE, set(good))).not.toThrow();
    for (const bad of [
      "arn:aws:iam::444455556666:user/test-rearm-sweeper",
      "*",
      "arn:aws:iam::444455556666:role/*",
      "arn:aws-us-gov:iam::444455556666:role/test-rearm-sweeper",
      "arn:aws:iam::44445555666:role/test-rearm-sweeper",
      "arn:aws:sts::444455556666:assumed-role/test-rearm-sweeper/session",
      "",
      123456789012,
      null,
      ["arn:aws:iam::444455556666:role/test-rearm-sweeper"],
    ])
      expect(() => validateAwsInputs(STAGE, set(bad))).toThrow(/rearmSweeperRoleArn must be an exact named IAM role/);
  });

  it("refuses an invalid rearm sweeper role before a direct stage caller can request a provider", async () => {
    await expect(Effect.runPromise(transcriptStoreStage({
      stage: STAGE,
      accountId: ACCOUNT,
      region: REGION,
      budgetUsd: 1,
      budgetEmail: "test@example.invalid",
      transcriptStore: { bufferedGcRoleArn: `arn:aws:iam::${ACCOUNT}:role/test-buffered-gc`, rearmSweeperRoleArn: "arn:aws:iam::444455556666:user/test-rearm-sweeper" },
      tags: () => ({}),
    }))).rejects.toThrow(/rearmSweeperRoleArn/);
  });
});
