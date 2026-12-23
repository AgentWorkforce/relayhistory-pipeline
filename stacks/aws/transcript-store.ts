/**
 * The production transcript store: the S3 bucket RelayHistory content lands in
 * (decision 0001: production AWS is S3 only; the migration plan's S5/S6/P9).
 *
 * A stage with `transcriptStore` in its inputs declares this and nothing else
 * from the AWS baseline: no Locker, no ECR, no GitHub OIDC (only an adopted one: adoptIdentities), no EKS, no Supabase.
 *
 *   transcripts bucket   96bulls-<stage>-transcripts-<account>   versioned, SSE-KMS (own CMK, no bucket key),
 *                        bucket-owner-enforced, no public access, TLS 1.2+ only, Object Lock off,
 *                        noncurrent versions expire after 1 day (K-45 48 h purge), access logs on
 *   access-log bucket    96bulls-<stage>-access-logs-<account>   SSE-S3 (S3 server access logs cannot
 *                        be delivered to an SSE-KMS bucket), 90-day retention
 *   CloudTrail           management events + S3 data events for the transcripts bucket only,
 *                        into its own SSE-KMS bucket (the trail key policy from hardening.ts)
 *   IAM users            writer (the RelayHistory Worker), reader (the indexer), eraser (the purge job),
 *                        srv-writer (the relayhistory-api Worker's live writer: `m=srv_*` sessions,
 *                        live-sessions/, live-batches/, SSE-KMS headers required, no delete, no list;
 *                        reads, never writes, the fence-authority markers: fenceAuthorityMarkerObjects).
 *                        Users, not roles: a Cloudflare Worker cannot assume a role. No access keys
 *                        are declared here: Alchemy state is plaintext, so keys are created out of
 *                        band straight into 1Password (sessions-pipeline-cloud:hosted-ops/preserved/runbooks/sessions-prod-transcript-store.md).
 *
 * Key layout, the 96Bulls pipeline's org-prefix mode (tenants.ts, packages/object-store/src/layout.ts):
 *
 *   96bulls/<org>/v1/ws=<workspace>/m=<machine>/h=<harness>/d=<yyyy>/<mm>/<dd>/s=<session>/
 *       manifest.json | raw/... | summary/{short,long}.json.enc
 *
 * The writer's grants follow what relayhistory-cloud's Worker puts today
 * (lib/pipeline/raw-chunks.ts raw/, reconcile.ts manifest.json,
 * summary-objects.ts summary/); a stage that writes `normalized/` needs a
 * reviewed grant change, not a wider wildcard.
 *
 * Encryption: one dedicated CMK for the bucket with S3 Bucket Keys OFF, so every
 * object gets its own data key whose encryption context is the object's ARN
 * (`aws:s3:arn`, which carries `96bulls/<org>/v1/ws=<workspace>/`). The key
 * policy lets the named users and configured pipeline/GC roles use the key through S3, for objects under
 * `96bulls/`, and every Decrypt/GenerateDataKey lands in CloudTrail with the
 * object ARN, i.e. per-workspace attribution, not tenant cryptographic isolation.
 * All objects are still protected by one shared CMK. Per-workspace CMKs are not used:
 * see "Why one CMK" in the runbook.
 *
 * Direct-to-S3 desktop upload (decision 0004; stacks/aws/upload-inbox.ts), default OFF:
 *
 *   historyUploadDirectInfra   stage input, from env HISTORY_UPLOAD_DIRECT_INFRA ("on" | "off" | unset;
 *                              anything else refuses). Off (the default): nothing below is declared and
 *                              every resource and policy renders byte-identical to the stack without it
 *                              (stacks/aws/__tests__/upload-inbox-infra.test.ts). On: needs
 *                              `transcriptStore.uploadControlRoleArn` (relay-control's role, the only
 *                              principal the desktop-upload role trusts) and `transcriptStore.sessionPipeline`
 *                              (the notification writer puts both queue rules in one configuration),
 *                              and `transcriptStore.uploadInboxSse: "aws:kms"` (exactly; the consumer
 *                              runs with HISTORY_UPLOAD_INBOX_SSE=aws:kms, returned as
 *                              `uploadInbox.consumerEnvironment`; "none", "" or unset refuse here and are
 *                              for self-host only).
 *                              and `transcriptStore.uploadAdmission` (the consumer's HISTORY_UPLOAD_DIRECT
 *                              mode and its allowlist; it admits with INGEST_LEDGER=s3, decision 0005).
 *                              Declares the desktop-upload role (create-only SSE-KMS PutObject under
 *                              `96bulls/.upload-inbox/*`), the upload-admission consumer Lambda (reserved
 *                              concurrency 4, SQS batch size 1, ReportBatchItemFailures) with its secret
 *                              container, the upload-admission queue + DLQ + mapping + alarms, the consumer's
 *                              bucket and key grants, and the inbox wall (bucket-policy Deny `s3:*` on the
 *                              inbox for everyone but the consumer, the upload role and the eraser; identity
 *                              Deny on the writer, reader and srv-writer). The plan contract accepts it only as
 *                              its own "upload inbox rollout" / "upload inbox update" phase. With
 *                              `transcriptStore.uploadInboxLifecycle` also set (consumer first), the bucket's
 *                              `expire-upload-inbox` lifecycle rule (inbox objects eligible after 15 days,
 *                              uploadInboxLifecycleRule): its own "upload inbox lifecycle" phase, accepted only
 *                              once the capture's state shows the consumer carrying the read deadline.
 *
 * Cross-account sessions worker (decision 0007; stacks/aws/cross-account-worker-policy.ts), default OFF:
 *
 *   transcriptStore.crossAccountWorkerRoleArn  the summary/status worker's role in another account. Unset:
 *                              byte-identical policies. Set: the bucket and key policies also carry its list,
 *                              read, summary-write and via-S3 key statements. The plan contract accepts the
 *                              change only alone, as its own "cross-account worker grants" phase, with the
 *                              statements byte-for-byte as built (docs/cross-account-sessions-worker.md).
 *
 * The rearm sweeper (stacks/aws/rearm-sweeper-policy.ts), default OFF:
 *
 *   transcriptStore.rearmSweeperRoleArn  the rearm sweeper's exact role (created outside the stack). Unset:
 *                              byte-identical policies. Set: the bucket policy also carries its five statements
 *                              (last), OnlyTheEraserDeletes exempts it too (last in its principal list), and the
 *                              key policy carries its via-S3 statement. The plan contract accepts the change
 *                              only alone, as its own "rearm sweeper grants" phase (docs/aws-stage.md).
 *
 * Backlog-ops workflow roles (decision 0005; stacks/aws/backlog-ops-key-policy.ts), default OFF:
 *
 *   transcriptStore.backlogOpsRoles  { readRoleArn, writeRoleArn }: this account's exact
 *                              96bulls-<stage>-backlog-ops-read/-write roles (created outside the stack). Unset:
 *                              byte-identical key policy. Set: the key policy also carries their two via-S3
 *                              statements. The plan contract accepts the change only alone, as its own
 *                              "backlog ops key grants" phase (docs/backlog-ops-workflow.md).
 *
 * The old-desktop inbox bridge (relayhistory-cloud lib/inbox-bridge.ts; stacks/aws/upload-inbox.ts), default OFF:
 *
 *   transcriptStore.inboxBridgeUserArn  this account's exact 96bulls-<stage>-inbox-bridge user (created outside the
 *                              stack). Needs the upload inbox. Unset: byte-identical policies. Set: the inbox wall
 *                              also exempts it (one more ArnNotEquals entry, last) and the key policy also carries
 *                              its three via-S3 statements. The plan contract accepts the change only alone, as its
 *                              own "inbox bridge grants" phase.
 *
 * The identities created by hand outside the stack (stacks/aws/adopt-identities.ts), default OFF:
 *
 *   transcriptStore.adoptIdentities  { githubOidcProvider?, backlogOpsRoles?, uploadPresignIssuer?, inboxBridge? }:
 *                              each group declares those live identities, adopted in place (never replaced) and
 *                              retained on removal; no access keys. Unset: nothing declared, every other resource
 *                              byte-identical. The plan contract accepts the `adopted` action only for them, alone, as
 *                              its own "adopt identities" phase, bound to a clean live diff (adopt-identities-live.ts)
 *                              recorded by the capture and re-run by the deploy.
 *
 * Pure functions, unit-tested in stacks/aws/__tests__/transcript-store.test.ts;
 * `transcriptStoreStage` declares the resources.
 */
import * as AWS from "@alchemy.run/aws";
import * as Effect from "effect/Effect";
import { LAYOUT_VERSION } from "../../packages/object-store/src/layout.ts";
import { sha256, type Provenance } from "../../src/cli/plan-provenance.ts";
import { KMS_ADMIN_ACTIONS, denyInsecureTransport, trailKeyPolicy } from "./hardening.ts";
import { alchemyStatePrefix } from "./preflight.ts";
import { TENANT_KEY_BASE } from "./tenants.ts";
import { assertBufferedGcRoleArn, bufferedGcBucketStatements, bufferedGcKeyStatements } from "./buffered-gc-policy.ts";
import { ADOPTED_IDENTITY_GROUPS, ADOPTED_IDENTITY_RESOURCES, adoptedIdentities, assertAdoptIdentitiesInputs, declareAdoptedIdentities, inboxBridgeUserName, type AdoptIdentitiesInputs } from "./adopt-identities.ts";
import { BACKLOG_OPS_KEY_SIDS, assertBacklogOpsRoles, backlogOpsKeyStatements, backlogOpsRoleArns, type BacklogOpsRoles } from "./backlog-ops-key-policy.ts";
import { CONTROL_FENCE_BUCKET_SIDS, CONTROL_FENCE_KEY_SIDS, controlFenceBucketStatements, controlFenceKeyStatements, controlFenceRoleAccount } from "./control-fence-authority-policy.ts";
import { CROSS_ACCOUNT_WORKER_BUCKET_SIDS, CROSS_ACCOUNT_WORKER_KEY_SIDS, assertCrossAccountWorkerRoleArn, crossAccountWorkerBucketStatements, crossAccountWorkerKeyStatements } from "./cross-account-worker-policy.ts";
import { REARM_SWEEPER_BUCKET_SIDS, REARM_SWEEPER_KEY_SIDS, assertRearmSweeperRoleArn, rearmSweeperBucketStatements, rearmSweeperKeyStatement } from "./rearm-sweeper-policy.ts";
import {
  SESSION_ANALYSIS_RUNNER_BUCKET_SIDS,
  SESSION_ANALYSIS_RUNNER_KEY_SIDS,
  SESSION_ANALYSIS_RUNNER_ROLE_ARN,
  assertSessionAnalysisRunnerRoleArn,
  sessionAnalysisRunnerBucketStatements,
  sessionAnalysisRunnerKeyStatements,
} from "./session-analysis-runner-policy.ts";
import {
  UPLOAD_ADMISSION_DLQ_RETENTION,
  UPLOAD_ADMISSION_MAX_RECEIVE_COUNT,
  UPLOAD_ADMISSION_QUEUE_RETENTION,
  UPLOAD_ADMISSION_VISIBILITY_TIMEOUT_SECONDS,
  UPLOAD_ADMISSION_ROLE_GRANT_RESOURCES,
  UPLOAD_INBOX_RESOURCES,
  PRESIGN_ISSUER_RESOURCE,
  assertHostedUploadInboxSse,
  assertUploadAdmissionInputs,
  assertUploadControlRoleArn,
  assertInboxBridgeUserArn,
  inboxBridgeKeyStatements,
  inboxBridgeUserArn,
  INBOX_BRIDGE_KEY_SIDS,
  denyUploadInboxStatement,
  desktopUploadPolicy,
  desktopUploadTrustPolicy,
  uploadAdmissionBucketStatements,
  uploadAdmissionDlqPolicy,
  uploadAdmissionEnvironment,
  uploadAdmissionFunctionProps,
  uploadAdmissionMappingProps,
  uploadAdmissionQueuePolicy,
  uploadAdmissionSecretPolicy,
  presignIssuerUserName,
  uploadPresignIssuerPolicy,
  uploadInboxBucketStatements,
  uploadInboxKeyStatements,
  uploadInboxNames,
  uploadInboxObjects,
  uploadInboxLifecycleRule,
  UPLOAD_INBOX_LIFECYCLE_RULE_ID,
  UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS_VAR,
  UPLOAD_INBOX_READ_DEADLINE_DAYS,
  CONTROL_JOURNAL_BUCKET_SIDS,
  CONTROL_JOURNAL_KEY_SIDS,
  type UploadAdmissionInputs,
} from "./upload-inbox.ts";
import {
  SESSION_BRIEF_RESOURCES,
  SESSION_ANALYSIS_CACHE_RESOURCES,
  SESSION_SEMANTIC_COPY_RESOURCES,
  SESSION_ANALYSIS_JOB_RESOURCES,
  SESSION_BUFFERED_SEARCH_FEED_RESOURCES,
  SESSION_BUFFERED_ERASURE_DELETE_RESOURCES,
  SESSION_LOW_PRIORITY_RESOURCES,
  SESSION_SEARCH_JOBS_RESOURCES,
  SESSION_PIPELINE_RESOURCES,
  assertSessionPipelineInputs,
  pipelineBucketStatements,
  pipelineKeyStatement,
  pipelineAnalysisKeyStatement,
  pipelineOverlapAlertsKeyStatement,
  ANALYSIS_RESULT_OBJECT_GLOB,
  sessionPipelineFunction,
  sessionPipelineWiring,
  type SessionPipelineInputs,
} from "./session-pipeline.ts";
import {
  SESSION_READ_API_RESOURCES,
  assertSessionReadApiInputs,
  sessionReadApi,
  readApiAnalysisBucketStatement,
  readApiAnalysisKeyStatement,
  type SessionReadApiInputs,
} from "./session-read-api.ts";

/** K-45 (Khaliq, 2026-10-31): logical delete immediately, physical purge within 48 h. */
export const ERASURE_SLA_HOURS = 48;
/** Superseded and deleted versions expire after this many days (S3 rounds up to the next 00:00 UTC). */
export const NONCURRENT_VERSION_DAYS = 1;
/** Abandoned multipart uploads hold transcript bytes too. */
export const ABORT_INCOMPLETE_UPLOAD_DAYS = 1;
/** Access logs and CloudTrail carry object keys (ids), never content. */
export const ACCESS_LOG_RETENTION_DAYS = 90;
export const TRAIL_LOG_RETENTION_DAYS = 365;
/** Regional boundary (migration plan section 6): transcript content stays in us-east-1. */
export const TRANSCRIPT_REGION = "us-east-1";
export const TRANSCRIPT_STAGE = "aws-sessions-prod";
export const TRANSCRIPT_ACCOUNT_ID = "941433935742";
export const TRANSCRIPT_PARTITION = "aws";
export const ACCESS_LOG_PREFIX = "s3-access/transcripts/";
export const INBOX_CANDIDATE_KEY_ROOT = "96bulls/upload-inbox/v1";

export interface TranscriptStoreInputs {
  /** Exact, separately managed GC role. Required for this production stage: omission must never revoke active GC access. */
  bufferedGcRoleArn?: string;
  /**
   * Default off. The sessions worker role in ANOTHER account (decision 0007: the summary worker on agentrelay
   * EKS, infra terraform/examples/aws-sessions-worker-cross-account). Present: the bucket and key policies also
   * carry exactly its list/read/summary-write and via-S3 key statements (cross-account-worker-policy.ts). Omit: both
   * policies are byte-for-byte as without it.
   */
  crossAccountWorkerRoleArn?: string;
  /**
   * Default off. The rearm sweeper's exact IAM role (created outside the stack). Present: the bucket policy also
   * carries exactly its five statements, last, OnlyTheEraserDeletes exempts the role too (listed last), and the key
   * policy carries its via-S3 statement (rearm-sweeper-policy.ts).
   * Omit: both policies are byte-for-byte as without it. Once the statements are live, omitting it drops them.
   */
  rearmSweeperRoleArn?: string;
  /**
   * Default off. Exact dedicated EKS session-analysis runner role in agentrelay-prod.
   * Present: add its canonical-read/result-write bucket and via-S3 KMS grants,
   * reserve every dot namespace, and let it delete only session-analysis-v2 results.
   */
  sessionAnalysisRunnerRoleArn?: string;
  /**
   * Default off. The guarded `backlog ops` workflow's two roles in THIS account (created outside the stack;
   * docs/backlog-ops-workflow.md). Present: the key policy also carries exactly their via-S3 statements
   * (backlog-ops-key-policy.ts). Omit: the key policy is byte-for-byte as without it.
   */
  backlogOpsRoles?: BacklogOpsRoles;
  /**
   * Default off. The relayhistory-cloud inbox bridge's IAM user in THIS account (created outside the stack;
   * upload-inbox.ts inboxBridgeUserArn). Needs the upload inbox. Present: the inbox wall exempts it and the key
   * policy carries its via-S3 statements (inboxBridgeKeyStatements). Omit: both policies byte-for-byte as without it.
   */
  inboxBridgeUserArn?: string;
  /**
   * Default off. The IAM identities created by hand outside the stack, adopted in place (adopt-identities.ts):
   * the GitHub OIDC provider, the backlog-ops roles (their inline policies pasted from live), the presigned issuer
   * user and the inbox bridge user, each with its managed policy. Omit: nothing is declared.
   */
  adoptIdentities?: AdoptIdentitiesInputs;
  /**
   * Log management events too (default true). Set false only when another trail
   * in the account already logs them (a second copy is billed).
   */
  managementEvents?: boolean;
  /** Optional role allowed to decrypt/re-encrypt CloudTrail log files. Omit for no trail-log read path. */
  auditPrincipalArn?: string;
  /** Default-off immutable inbox authority root. Omit to preserve the existing srv-writer policy exactly. */
  inboxAuthorityKeyRoot?: string;
  /**
   * relay-control's IAM role (any account): the only principal the desktop-upload role trusts.
   * Read only when the stage's `historyUploadDirectInfra` is on; inert otherwise.
   */
  uploadControlRoleArn?: string;
  /** Default off: Control's create-only per-org authority resource grants. Needs
   * the upload inbox and its Control role; never selects the runtime flag. */
  uploadOrgFenceAuthority?: true;
  /**
   * The upload-admission consumer's SSE requirement (HISTORY_UPLOAD_INBOX_SSE). Hosted only ever
   * accepts exactly "aws:kms"; any other value refuses. Required when `historyUploadDirectInfra`
   * is on; inert otherwise.
   */
  uploadInboxSse?: "aws:kms";
  /**
   * The upload-admission consumer Lambda's settings (upload-inbox.ts UploadAdmissionInputs). Required when
   * `historyUploadDirectInfra` is on; inert otherwise (still validated).
   */
  uploadAdmission?: UploadAdmissionInputs;
  /**
   * Default off. `true` (with `historyUploadDirectInfra` on) declares the hosted presigned issuer: the IAM user
   * `96bulls-<stage>-upload-presign-issuer` whose out-of-band access keys Cloud signs presigned upload URLs with
   * (upload-inbox.ts uploadPresignIssuerPolicy). Inert while the flag is off.
   */
  uploadPresignIssuer?: true;
  /**
   * Default off. `true` (with `historyUploadDirectInfra` on) adds the inbox prefix's lifecycle rule
   * (upload-inbox.ts uploadInboxLifecycleRule) to the transcripts bucket. Consumer first: set it only once the
   * deployed upload-admission consumer carries the read deadline; the plan contract's "upload inbox lifecycle"
   * phase refuses it otherwise (the capture's state must show the deadline in the consumer's environment), and
   * never inside the upload inbox rollout. Needs the upload inbox; inert while the flag is off.
   */
  uploadInboxLifecycle?: true;
  /**
   * The session pipeline (session-pipeline.ts): S3 manifest events -> SQS -> Lambda -> Supabase
   * pointer + ClickHouse index. Omit for the store alone.
   */
  sessionPipeline?: SessionPipelineInputs;
  /**
   * The session read API (session-read-api.ts): Lambda + Function URL serving
   * /v1 event reads from ClickHouse with Supabase erasure checks. Omit for none.
   */
  sessionReadApi?: SessionReadApiInputs;
}

export interface TranscriptNames {
  bucket: string;
  bucketArn: string;
  accessLogBucket: string;
  trailBucket: string;
  trail: string;
  keyAlias: `alias/${string}`;
  trailKeyAlias: `alias/${string}`;
  budget: string;
  userPath: string;
  writer: string;
  reader: string;
  eraser: string;
  srvWriter: string;
}

export function transcriptNames(stage: string, accountId: string): TranscriptNames {
  const n = (base: string) => `96bulls-${stage}-${base}`;
  return {
    bucket: `${n("transcripts")}-${accountId}`,
    bucketArn: `arn:aws:s3:::${n("transcripts")}-${accountId}`,
    accessLogBucket: `${n("access-logs")}-${accountId}`,
    trailBucket: `${n("trail")}-${accountId}`,
    trail: n("trail"),
    keyAlias: `alias/${n("transcripts")}`,
    trailKeyAlias: `alias/${n("trail")}`,
    budget: n("monthly"),
    userPath: "/96bulls/",
    writer: n("transcript-writer"),
    reader: n("transcript-reader"),
    eraser: n("transcript-eraser"),
    srvWriter: n("transcript-srv-writer"),
  };
}

export const userArn = (accountId: string, path: string, name: string) => `arn:aws:iam::${accountId}:user${path}${name}`;

function validInboxAuthorityKeyRoot(value: unknown): value is string {
  if (typeof value !== "string" || !/^96bulls\/[A-Za-z0-9][A-Za-z0-9_/-]{0,151}$/.test(value) || value.endsWith("/")) return false;
  const parts = value.split("/");
  if (parts.some((part) => !part || part === "." || part === "..")) return false;
  return !(
    value === INBOX_CANDIDATE_KEY_ROOT ||
    value.startsWith(`${INBOX_CANDIDATE_KEY_ROOT}/`) ||
    INBOX_CANDIDATE_KEY_ROOT.startsWith(`${value}/`)
  );
}

function assertInboxAuthorityKeyRoot(value: unknown, refuse: (why: string) => never): asserts value is string | undefined {
  if (value !== undefined && !validInboxAuthorityKeyRoot(value))
    refuse(`transcriptStore.inboxAuthorityKeyRoot must be an isolated 96bulls/ root distinct from ${INBOX_CANDIDATE_KEY_ROOT}`);
}

/** Every session object, in every org: `<bucket>/96bulls/*\/v1/*<tail>`. */
const sessionObjects = (bucketArn: string, tail: string) => `${bucketArn}/${TENANT_KEY_BASE}/*/${LAYOUT_VERSION}/*${tail}`;
const allObjects = (bucketArn: string) => `${bucketArn}/${TENANT_KEY_BASE}/*`;
/** The relayhistory-api Worker's live writer: server-side machines (`m=srv_<hash>`) and the live prefixes, in every org. */
export const srvWriterObjects = (bucketArn: string, inboxAuthorityKeyRoot?: string) => {
  assertInboxAuthorityKeyRoot(inboxAuthorityKeyRoot, (why) => { throw new Error(why); });
  return [
    `${bucketArn}/${TENANT_KEY_BASE}/*/${LAYOUT_VERSION}/ws=*/m=srv_*`,
    `${bucketArn}/${TENANT_KEY_BASE}/*/live-sessions/*`,
    `${bucketArn}/${TENANT_KEY_BASE}/*/live-batches/*`,
    ...(inboxAuthorityKeyRoot ? [
      `${bucketArn}/${inboxAuthorityKeyRoot}/*`,
      `${bucketArn}/${INBOX_CANDIDATE_KEY_ROOT}/*`,
    ] : []),
  ];
};

/**
 * The per-org fence-authority markers the ingest Worker reads (bridge-by-marker, decision 0005): GetObject only, on
 * `<bucket>/96bulls/.ledger/fence-authority/*.json`. The Worker GETs exactly `fence-authority/<org>.json` for the
 * signed org, an org id that never starts with a dot (http-admission-stop.ts ORG and httpAdmissionStoppedByMarker;
 * ledger-s3.ts orgFenceAuthorityKey). It never reads `.stop.json` or `.ledger-home.json`, but the pattern also matches
 * those two dot-named operator markers: IAM cannot exclude a leading dot without a Deny statement, and the srv-writer
 * is an IAM user whose inline policies share a 2,048-character cap with no room for one (SRV_WRITER_POLICY_MAX_CHARS).
 * Reading them is harmless: they hold no tenant data or secret (ledger-s3.ts FenceAuthorityStopDoc, ledger-store.ts
 * LedgerHomeDoc), the prefix was laid out for every ledger reader to GET (ledger-store.ts ledgerHomeKey, ledger-s3.ts
 * fenceAuthorityStopKey), and the user's ListBucket already shows their names. Not the deployment-wide
 * `.ledger/fence-authority.json`, nothing else under `.ledger`, and no write: markers are written by an operator.
 */
export const fenceAuthorityMarkerObjects = (bucketArn: string) => [`${bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority/*.json`];

/** How many of srvWriterObjects are the live prefixes (srv_ machines, live-sessions, live-batches); the rest are inbox roots. */
const SRV_WRITER_LIVE_PREFIXES = 3;
/**
 * The srv-writer's ReadLiveObjects resources: its live objects (srvWriterObjects) with the fence-authority markers
 * inserted after the three live prefixes and before any inbox authority roots, so the dormant-to-enabled inbox
 * expansion still only appends. Reads only: WriteLiveObjectsSseKmsOnly keeps srvWriterObjects.
 */
export const srvWriterReadObjects = (bucketArn: string, inboxAuthorityKeyRoot?: string) => {
  const objects = srvWriterObjects(bucketArn, inboxAuthorityKeyRoot);
  return [...objects.slice(0, SRV_WRITER_LIVE_PREFIXES), ...fenceAuthorityMarkerObjects(bucketArn), ...objects.slice(SRV_WRITER_LIVE_PREFIXES)];
};
/**
 * IAM's cap on an IAM user's inline policies, in characters without whitespace, summed over the user's inline
 * policies (PutUserPolicy answers LimitExceeded above it). The srv-writer holds one inline policy (`transcripts`).
 */
export const SRV_WRITER_POLICY_MAX_CHARS = 2048;
/** The refusal code when the srv-writer's inline policies would exceed SRV_WRITER_POLICY_MAX_CHARS. */
export const SRV_WRITER_POLICY_OVER_CAP = "srv_writer_policy_over_cap";
/** One policy document's size as IAM counts it: its JSON, whitespace excluded. */
export const iamPolicyChars = (document: unknown) => JSON.stringify(document).replace(/\s/g, "").length;
/**
 * Fail closed: the srv-writer user's inline policies (every one, summed) must fit IAM's user cap, or PutUserPolicy
 * fails mid-apply. Called on the rendered plan by the lone srv-writer update phases (assertSrvWriterPlannedPoliciesFit).
 * Not yet where the stack declares the user: the upload-inbox wall (historyUploadDirectInfra) and the inbox authority
 * root already take the declared policy over the cap, so a declaration-time refusal would refuse every such stage.
 */
export function assertSrvWriterInlinePoliciesFit(documents: readonly unknown[], refuse: (why: string) => never): number {
  if (documents.length === 0) refuse(`${SRV_WRITER_POLICY_OVER_CAP}: no srv-writer inline policy document to size`);
  return assertSrvWriterPolicyCharsFit(documents.reduce<number>((sum, document) => sum + iamPolicyChars(document), 0), refuse);
}
function assertSrvWriterPolicyCharsFit(total: number, refuse: (why: string) => never): number {
  if (total > SRV_WRITER_POLICY_MAX_CHARS)
    refuse(`${SRV_WRITER_POLICY_OVER_CAP}: the srv-writer inline policies are ${total} characters (whitespace excluded), over IAM's ${SRV_WRITER_POLICY_MAX_CHARS} per user; PutUserPolicy would refuse them`);
  return total;
}

/**
 * Inputs a transcript-store stage must not carry: it is S3 only (decision 0001),
 * production-grade (no purge) and in us-east-1 (regional boundary).
 */
export function assertTranscriptStoreInputs(
  stage: string,
  inputs: Record<string, unknown> & { accountId: string; region: string; partition?: string; transcriptStore?: TranscriptStoreInputs },
) {
  const hasTranscriptStore = Object.prototype.hasOwnProperty.call(inputs, "transcriptStore");
  const t = inputs.transcriptStore;
  const refuse = (why: string): never => {
    throw new Error(`96bulls: ${stage} is a transcript-store stage: ${why}. Nothing was created.`);
  };
  if (stage !== TRANSCRIPT_STAGE) {
    if (hasTranscriptStore) refuse(`transcriptStore is reserved for ${TRANSCRIPT_STAGE}`);
    return;
  }
  if (!hasTranscriptStore) refuse("transcriptStore is required; production may not fall through to the legacy AWS baseline");
  if (t === null || typeof t !== "object" || Array.isArray(t) || Object.getPrototypeOf(t) !== Object.prototype)
    refuse("transcriptStore must be a plain object");
  const store = t as TranscriptStoreInputs;
  if (inputs.accountId !== TRANSCRIPT_ACCOUNT_ID) refuse(`accountId must be exactly ${TRANSCRIPT_ACCOUNT_ID}, got ${JSON.stringify(inputs.accountId)}`);
  if (inputs.region !== TRANSCRIPT_REGION) refuse(`transcript content must stay in ${TRANSCRIPT_REGION} (migration plan, regional boundaries), got ${inputs.region}`);
  if (inputs.partition !== TRANSCRIPT_PARTITION) refuse(`partition must be exactly ${TRANSCRIPT_PARTITION}, got ${JSON.stringify(inputs.partition)}`);
  for (const k of Object.keys(store))
    if (k !== "managementEvents" && k !== "auditPrincipalArn" && k !== "inboxAuthorityKeyRoot" && k !== "uploadControlRoleArn" && k !== "uploadOrgFenceAuthority" && k !== "uploadInboxSse" && k !== "uploadAdmission" && k !== "uploadPresignIssuer" && k !== "sessionPipeline" && k !== "sessionReadApi" && k !== "bufferedGcRoleArn" && k !== "crossAccountWorkerRoleArn" && k !== "rearmSweeperRoleArn" && k !== "sessionAnalysisRunnerRoleArn" && k !== "backlogOpsRoles" && k !== "inboxBridgeUserArn" && k !== "uploadInboxLifecycle" && k !== "adoptIdentities") refuse(`transcriptStore.${k} is not a known setting`);
  assertBufferedGcRoleArn(store.bufferedGcRoleArn, inputs.accountId);
  if (store.crossAccountWorkerRoleArn !== undefined) assertCrossAccountWorkerRoleArn(store.crossAccountWorkerRoleArn, inputs.accountId);
  if (store.rearmSweeperRoleArn !== undefined) assertRearmSweeperRoleArn(store.rearmSweeperRoleArn);
  if (store.sessionAnalysisRunnerRoleArn !== undefined) assertSessionAnalysisRunnerRoleArn(store.sessionAnalysisRunnerRoleArn);
  if (store.backlogOpsRoles !== undefined) assertBacklogOpsRoles(store.backlogOpsRoles, inputs.accountId, stage);
  if (store.uploadInboxLifecycle !== undefined) {
    if (store.uploadInboxLifecycle !== true) refuse("transcriptStore.uploadInboxLifecycle must be true (omit for off)");
    if (store.uploadAdmission === undefined) refuse("transcriptStore.uploadInboxLifecycle needs the upload inbox (transcriptStore.uploadAdmission)");
  }
  if (store.inboxBridgeUserArn !== undefined) {
    assertInboxBridgeUserArn(store.inboxBridgeUserArn, inputs.accountId, stage);
    // The wall and its key grants exist only with the upload inbox: a bridge principal without it would be inert.
    if (store.uploadAdmission === undefined) refuse("transcriptStore.inboxBridgeUserArn needs the upload inbox (transcriptStore.uploadAdmission)");
  }
  assertStoreAdoptIdentities(store, stage, inputs.accountId, inputs.region, refuse);
  assertInboxAuthorityKeyRoot(store.inboxAuthorityKeyRoot, refuse);
  assertUploadControlRoleArn(store.uploadControlRoleArn, refuse);
  if (store.uploadOrgFenceAuthority !== undefined) {
    if (store.uploadOrgFenceAuthority !== true) refuse("transcriptStore.uploadOrgFenceAuthority must be true (omit for off)");
    if (store.uploadControlRoleArn === undefined || store.uploadAdmission === undefined)
      refuse("transcriptStore.uploadOrgFenceAuthority needs the upload inbox and its Control role");
    controlFenceRoleAccount(store.uploadControlRoleArn);
  }
  assertHostedUploadInboxSse(store.uploadInboxSse, false, refuse);
  assertUploadAdmissionInputs(store.uploadAdmission, false, refuse);
  if (store.uploadPresignIssuer !== undefined && store.uploadPresignIssuer !== true) refuse("transcriptStore.uploadPresignIssuer must be true (omit for off)");
  if (store.sessionPipeline !== undefined) assertSessionPipelineInputs(store.sessionPipeline, refuse);
  if (store.sessionReadApi !== undefined) assertSessionReadApiInputs(store.sessionReadApi, refuse);
  if (store.managementEvents !== undefined && typeof store.managementEvents !== "boolean") refuse("transcriptStore.managementEvents must be a boolean");
  if (store.auditPrincipalArn !== undefined && !new RegExp(`^arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/[A-Za-z0-9_+=,.@/-]+$`).test(store.auditPrincipalArn))
    refuse(`transcriptStore.auditPrincipalArn must be a named IAM role in account ${TRANSCRIPT_ACCOUNT_ID} in partition aws`);
  if (stage.startsWith("aws-sandbox-") || inputs.pippenSandbox) refuse("a sandbox account never holds transcripts");
  // S3 only: production AWS is S3 (decision 0001), and nothing here may empty a bucket.
  for (const k of ["eks", "supabase", "teardown", "accountShared", "lockerNoncurrentVersionDays", "hoopdbSecretArn"] as const)
    if (inputs[k] !== undefined) refuse(`${k} is not allowed (S3 only; never purged on destroy)`);
}

/** adoptIdentities, and never with the stack's own presigned issuer: one live user may not be declared twice. */
function assertStoreAdoptIdentities(store: TranscriptStoreInputs, stage: string, accountId: string, region: string, refuse: (why: string) => never) {
  const n = transcriptNames(stage, accountId);
  const adopt = assertAdoptIdentitiesInputs(store.adoptIdentities, { accountId, region, bucketName: n.bucket }, refuse);
  if (adopt?.uploadPresignIssuer && store.uploadPresignIssuer !== undefined)
    refuse("transcriptStore.adoptIdentities.uploadPresignIssuer and transcriptStore.uploadPresignIssuer declare the same user: set one");
  // The bridge the grants name and the bridge adopted are one user.
  if (adopt?.inboxBridge && store.inboxBridgeUserArn !== undefined && store.inboxBridgeUserArn !== `arn:aws:iam::${accountId}:user/${inboxBridgeUserName(stage)}`)
    refuse("transcriptStore.inboxBridgeUserArn must name the adopted bridge user (adoptIdentities.inboxBridge)");
  return adopt;
}

const TRANSCRIPT_RESOURCES = [
  "access-logs", "budget", "trail", "trail-key", "trail-key-alias", "trail-logs",
  "transcript-eraser", "transcript-reader", "transcript-srv-writer", "transcript-writer", "transcripts",
  "transcripts-key", "transcripts-key-alias",
] as const;

export type TranscriptStorePlanPhase =
  | "initial"
  | "principal-propagation recovery"
  | "post-merge policy remediation"
  | "srv-writer addition"
  | "srv-writer propagation recovery"
  | "srv-writer inbox policy update"
  | "srv-writer marker read update"
  | "post-apply"
  | "session pipeline rollout"
  | "session pipeline update"
  | "session read api rollout"
  | "session read api update"
  | "session brief rollout"
  | "session brief update"
  | "session analysis cache rollout"
  | "session analysis cache update"
  | "session semantic copy rollout"
  | "session semantic copy update"
  | "session analysis jobs rollout"
  | "session analysis jobs update"
  | "session buffered search feed rollout"
  | "session buffered search feed update"
  | "session buffered erasure delete rollout"
  | "session buffered erasure delete update"
  | "session low priority queue rollout"
  | "session low priority queue update"
  | "session search jobs rollout"
  | "session search jobs update"
  | "repo tag rename"
  | "upload inbox rollout"
  | "upload inbox update"
  | "upload inbox lifecycle"
  | "control org fence authority grants"
  | "cross-account worker grants"
  | "session analysis runner grants"
  | "rearm sweeper grants"
  | "backlog ops key grants"
  | "inbox bridge grants"
  | "adopt identities";

/**
 * The read API's own phases (session-read-api.ts). It touches nothing else: no
 * key, bucket, queue or pipeline resource may change in the same plan. Rollout:
 * its resources are created (all, or the rest after a partial apply). Update:
 * they change in place (code, env such as `origin`, settings). Never a
 * replacement or deletion.
 */
function sessionReadApiPhase(operations: ReadonlyMap<string, string>): TranscriptStorePlanPhase | undefined {
  const api = SESSION_READ_API_RESOURCES.map((r) => operations.get(r));
  const others = [...operations].filter(([r]) => !(SESSION_READ_API_RESOURCES as readonly string[]).includes(r));
  if (!others.every(([, a]) => a === "noop")) return undefined;
  if (api.every((a) => a === "create" || a === "noop") && api.some((a) => a === "create")) return "session read api rollout";
  if (api.every((a) => a === "update" || a === "noop") && api.some((a) => a === "update")) return "session read api update";
  return undefined;
}

/**
 * The read API rollout, while the session pipeline carries an unapplied code-only update: main
 * moved since the pipeline's last deploy, and the read API's failed first apply left its errors
 * alarm in state, so neither can be planned alone. The compact shape: `session-read-api` is
 * created (never updated: the function's first apply did not complete in state), the other read
 * API resources are created or noop, `session-pipeline` and all five ROLE_GRANT_RESOURCES update,
 * and every other resource is noop. The detailed plan must then show `session-pipeline` with no
 * declared property changes and each grant as exactly the role-ARN cascade
 * (assertPipelineRoleCascadeDiff, unchanged).
 */
function isReadApiRolloutWithPipelineCascade(operations: ReadonlyMap<string, string>): boolean {
  const readApi = SESSION_READ_API_RESOURCES as readonly string[];
  const grants = ROLE_GRANT_RESOURCES as readonly string[];
  if (operations.get("session-read-api") !== "create") return false;
  if (!readApi.every((r) => operations.get(r) === "create" || operations.get(r) === "noop")) return false;
  if (operations.get("session-pipeline") !== "update" || !grants.every((r) => operations.get(r) === "update")) return false;
  return [...operations].every(([r, a]) => readApi.includes(r) || grants.includes(r) || r === "session-pipeline" || a === "noop");
}

/**
 * The session pipeline's own phases (session-pipeline.ts). Rollout: the pipeline's
 * resources are created (all, or the rest after a partial apply), and the store
 * changes only by the two grants it needs: the transcripts key policy (decrypt via
 * S3) and the bucket policy (list, read). Update: an existing pipeline changes in
 * place (code, env, settings). The five resources that name the pipeline's role
 * (ROLE_GRANT_RESOURCES) may update only by the role-ARN cascade, checked against
 * the detailed plan in assertPipelineRoleCascadeDiff. Never a replacement or
 * deletion, and every other store resource stays `noop`.
 */
function sessionPipelinePhase(operations: ReadonlyMap<string, string>): TranscriptStorePlanPhase | undefined {
  if (!SESSION_PIPELINE_RESOURCES.some((r) => operations.has(r))) return undefined;
  const pipeline = SESSION_PIPELINE_RESOURCES.map((r) => operations.get(r));
  const store = (r: string) => operations.get(r);
  const othersNoop = TRANSCRIPT_RESOURCES.filter((r) => r !== "transcripts" && r !== "transcripts-key").every((r) => store(r) === "noop");
  if (!othersNoop) return undefined;
  const grants = ["transcripts", "transcripts-key"].map(store);
  if (pipeline.every((a) => a === "create" || a === "noop") && grants.every((a) => a === "update" || a === "noop")) {
    if (pipeline.some((a) => a === "create")) return "session pipeline rollout";
    if (grants.some((a) => a === "update")) return "session pipeline rollout";
  }
  if (grants.every((a) => a === "update" || a === "noop") && pipeline.every((a) => a === "update" || a === "noop") && pipeline.some((a) => a === "update"))
    return "session pipeline update";
  return undefined;
}

/**
 * The brief schedule's own phases (session-pipeline.ts SESSION_BRIEF_RESOURCES). Rollout: its
 * resources are created (all, or the rest after a partial apply). Update: only the rule
 * changes in place (its state when `briefs.enabled` flips); the permission stays noop.
 * In either, the rest of the plan is
 * all noop, or exactly a session pipeline update (the function's env, plus the role-ARN
 * cascade, checked by assertPipelineRoleCascadeDiff); the read API stays noop, or changes by
 * exactly its code-only cascade (assertReadApiCodeOnlyCascade). Undefined
 * when every brief resource is noop: the plan is then judged as before.
 */
function sessionBriefPhase(
  operations: ReadonlyMap<string, string>,
  detailedPlanText: string,
  stateSnapshotText: string | undefined,
  refuse: (why: string) => never,
): TranscriptStorePlanPhase | undefined {
  // Absent (a plan captured before briefs) or all noop: not a brief phase. expectedResources
  // already refused a plan that lists some brief resources but not all.
  const [schedule, permission] = SESSION_BRIEF_RESOURCES.map((r) => operations.get(r) ?? "noop");
  const brief = [schedule, permission];
  if (brief.every((a) => a === "noop")) return undefined;
  if(SESSION_ANALYSIS_CACHE_RESOURCES.some(r=>operations.has(r)&&operations.get(r)!=="noop"))return refuse("session brief and analysis cache schedules require separate reviewed phases");
  const changes = () => [...operations].filter(([, a]) => a !== "noop").map(([r, a]) => `${r}:${a}`).join(", ");
  const phase: TranscriptStorePlanPhase | undefined =
    brief.every((a) => a === "create" || a === "noop")
      ? "session brief rollout"
      : schedule === "update" && permission === "noop"
        ? "session brief update"
        : undefined;
  // The EventBridge permission is create-once. Enabling or disabling briefs changes only
  // the schedule state; an in-place permission edit could widen the invoking principal.
  if (!phase) return refuse(`session brief resources have an unsafe action combination: ${changes()}`);
  // The read API stays noop, except for the code-only cascade a shared-code change on main
  // causes (assertReadApiCodeOnlyCascade): it is then judged on its own and left out of the rest.
  const readApi = SESSION_READ_API_RESOURCES as readonly string[];
  if (!readApi.every((r) => !operations.has(r) || operations.get(r) === "noop")) {
    if (!readApiCodeOnlyShape(operations))
      return refuse(`${phase}: the read api may not change in the same plan: ${changes()}`);
    assertReadApiCodeOnlyCascade(detailedPlanText, stateSnapshotText, (why) => refuse(`${phase}: ${why}`));
  }
  const rest = new Map(
    [...operations].filter(([r]) => !(SESSION_BRIEF_RESOURCES as readonly string[]).includes(r) && !readApi.includes(r)),
  );
  if ([...rest.values()].every((a) => a === "noop")) return phase;
  if (sessionPipelinePhase(rest) !== "session pipeline update")
    return refuse(`${phase}: the rest of the plan must be noop or a session pipeline update: ${changes()}`);
  assertPipelineRoleCascadeDiff(rest, detailedPlanText, stateSnapshotText, refuse);
  return phase;
}

function sessionAnalysisCachePhase(
  operations: ReadonlyMap<string, string>,
  detailedPlanText: string,
  stateSnapshotText: string | undefined,
  refuse: (why: string) => never,
): TranscriptStorePlanPhase | undefined {
  // Absent (a plan captured before briefs) or all noop: not an analysis cache phase. expectedResources
  // already refused a plan that lists some analysis cache resources but not all.
  const [schedule, permission,reconcileSchedule,reconcilePermission] = SESSION_ANALYSIS_CACHE_RESOURCES.map((r) => operations.get(r) ?? "noop");
  const brief = [schedule, permission,reconcileSchedule,reconcilePermission];
  if (brief.every((a) => a === "noop")) return undefined;
  if(SESSION_BRIEF_RESOURCES.some(r=>operations.has(r)&&operations.get(r)!=="noop"))return refuse("brief and analysis cache schedules require separate reviewed phases");
  const changes = () => [...operations].filter(([, a]) => a !== "noop").map(([r, a]) => `${r}:${a}`).join(", ");
  const analysisPhase: TranscriptStorePlanPhase | undefined =
    brief.every((a) => a === "create" || a === "noop")
      ? "session analysis cache rollout"
      : permission === "noop" && reconcilePermission === "noop" && [schedule,reconcileSchedule].every(a=>a==="update"||a==="noop") && [schedule,reconcileSchedule].some(a=>a==="update")
        ? "session analysis cache update"
        : undefined;
  // The EventBridge permission is create-once. Enabling or disabling briefs changes only
  // the schedule state; an in-place permission edit could widen the invoking principal.
  if (!analysisPhase) return refuse(`session analysis cache resources have an unsafe action combination: ${changes()}`);
  // The read API stays noop, except for the code-only cascade a shared-code change on main
  // causes (assertReadApiCodeOnlyCascade): it is then judged on its own and left out of the analysisRest.
  const analysisReadApi = SESSION_READ_API_RESOURCES as readonly string[];
  if (!analysisReadApi.every((r) => !operations.has(r) || operations.get(r) === "noop")) {
    if (!readApiCodeOnlyShape(operations))
      return refuse(`${analysisPhase}: the read api may not change in the same plan: ${changes()}`);
    assertReadApiCodeOnlyCascade(detailedPlanText, stateSnapshotText, (why) => refuse(`${analysisPhase}: ${why}`));
  }
  const analysisRest = new Map(
    [...operations].filter(([r]) => !(SESSION_ANALYSIS_CACHE_RESOURCES as readonly string[]).includes(r) && !analysisReadApi.includes(r)),
  );
  if ([...analysisRest.values()].every((a) => a === "noop")) return analysisPhase;
  if (sessionPipelinePhase(analysisRest) !== "session pipeline update")
    return refuse(`${analysisPhase}: the analysisRest of the plan must be noop or a session pipeline update: ${changes()}`);
  assertPipelineRoleCascadeDiff(analysisRest, detailedPlanText, stateSnapshotText, refuse);
  return analysisPhase;
}

/** The analysis-job schedule (lane F1): its own reviewed phase, exactly as the semantic copier's. */
function sessionAnalysisJobPhase(operations:ReadonlyMap<string,string>,detailedPlanText:string,stateSnapshotText:string|undefined,refuse:(why:string)=>never):TranscriptStorePlanPhase|undefined{
 const [schedule,permission]=SESSION_ANALYSIS_JOB_RESOURCES.map(r=>operations.get(r)??"noop");
 if(schedule==="noop"&&permission==="noop")return undefined;
 const phase:TranscriptStorePlanPhase|undefined=[schedule,permission].every(a=>a==="create"||a==="noop")?"session analysis jobs rollout":schedule==="update"&&permission==="noop"?"session analysis jobs update":undefined;
 if(!phase)return refuse("analysis job resources have an unsafe action combination");
 // Enabling the jobs also adds the pipeline role's analysis-result bucket and key statements:
 // the bucket and key may update in this phase only when the detailed plan names those Sids.
 const storeUpdates=["transcripts","transcripts-key"].filter(r=>operations.get(r)==="update");
 for(const r of storeUpdates){
  const sids=r==="transcripts"?["SessionPipelineWritesAnalysisResults","SessionReadApiReadsAnalysisResults"]:["SessionPipelineEncryptsAnalysisResultsViaS3","SessionReadApiDecryptsAnalysisResultsViaS3"];
  if(!sids.some(sid=>detailedPlanText.includes(sid)))return refuse(`analysis jobs: ${r} may update only to add ${sids.join(" or ")}`);
 }
 const allowed=new Set<string>([...SESSION_ANALYSIS_JOB_RESOURCES,...SESSION_PIPELINE_RESOURCES,...ROLE_GRANT_RESOURCES,...SESSION_READ_API_RESOURCES,...storeUpdates]);
 if([...operations].some(([r,a])=>a!=="noop"&&!allowed.has(r)))return refuse("analysis jobs require a separate reviewed phase");
 const readApi=SESSION_READ_API_RESOURCES as readonly string[];
 if(!readApi.every(r=>!operations.has(r)||operations.get(r)==="noop")){
  if(!readApiCodeOnlyShape(operations))return refuse("analysis jobs: read api may not change in same plan");
  assertReadApiCodeOnlyCascade(detailedPlanText,stateSnapshotText,why=>refuse("analysis jobs: "+why));
 }
 const rest=new Map([...operations].filter(([r])=>!(SESSION_ANALYSIS_JOB_RESOURCES as readonly string[]).includes(r)&&!readApi.includes(r)&&!storeUpdates.includes(r)));
 if([...rest.values()].every(a=>a==="noop"))return phase;
 if(sessionPipelinePhase(rest)!=="session pipeline update")return refuse("analysis jobs: rest must be noop or session pipeline update");
 assertPipelineRoleCascadeDiff(rest,detailedPlanText,stateSnapshotText,refuse);
 return phase;
}

/** The copier schedule is a separately reviewed phase, never a mixed rollout. */
function sessionSemanticCopyPhase(operations:ReadonlyMap<string,string>,detailedPlanText:string,stateSnapshotText:string|undefined,refuse:(why:string)=>never):TranscriptStorePlanPhase|undefined{
 const [semanticSchedule,semanticPermission]=SESSION_SEMANTIC_COPY_RESOURCES.map(r=>operations.get(r)??"noop");
 if(semanticSchedule==="noop"&&semanticPermission==="noop")return undefined;
 const semanticPhase:TranscriptStorePlanPhase|undefined=[semanticSchedule,semanticPermission].every(a=>a==="create"||a==="noop")?"session semantic copy rollout":semanticSchedule==="update"&&semanticPermission==="noop"?"session semantic copy update":undefined;
 if(!semanticPhase)return refuse("semantic copy resources have an unsafe action combination");
 const allowed=new Set<string>([...SESSION_SEMANTIC_COPY_RESOURCES,...SESSION_PIPELINE_RESOURCES,...ROLE_GRANT_RESOURCES,...SESSION_READ_API_RESOURCES]);
 if([...operations].some(([r,a])=>a!=="noop"&&!allowed.has(r)))return refuse("semantic copy requires a separate reviewed phase");
 const semanticReadApi=SESSION_READ_API_RESOURCES as readonly string[];
 if(!semanticReadApi.every(r=>!operations.has(r)||operations.get(r)==="noop")){
  if(!readApiCodeOnlyShape(operations))return refuse("semantic copy: read api may not change in same plan");
  assertReadApiCodeOnlyCascade(detailedPlanText,stateSnapshotText,why=>refuse("semantic copy: "+why));
 }
 const semanticRest=new Map([...operations].filter(([r])=>!(SESSION_SEMANTIC_COPY_RESOURCES as readonly string[]).includes(r)&&!semanticReadApi.includes(r)));
 if([...semanticRest.values()].every(a=>a==="noop"))return semanticPhase;
 if(sessionPipelinePhase(semanticRest)!=="session pipeline update")return refuse("semantic copy: rest must be noop or session pipeline update");
 assertPipelineRoleCascadeDiff(semanticRest,detailedPlanText,stateSnapshotText,refuse);
 return semanticPhase;
}

/** The buffered feed schedule is its own reviewed phase, never a mixed rollout. */
function sessionBufferedSearchFeedPhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, stateSnapshotText: string | undefined, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const [schedule, permission] = SESSION_BUFFERED_SEARCH_FEED_RESOURCES.map((r) => operations.get(r) ?? "noop");
  if (schedule === "noop" && permission === "noop") return undefined;
  const phase: TranscriptStorePlanPhase | undefined = [schedule, permission].every((a) => a === "create" || a === "noop")
    ? "session buffered search feed rollout"
    : schedule === "update" && permission === "noop"
      ? "session buffered search feed update"
      : undefined;
  if (!phase) return refuse("buffered search feed resources have an unsafe action combination");
  const allowed = new Set<string>([...SESSION_BUFFERED_SEARCH_FEED_RESOURCES, ...SESSION_PIPELINE_RESOURCES, ...ROLE_GRANT_RESOURCES, ...SESSION_READ_API_RESOURCES]);
  if ([...operations].some(([r, a]) => a !== "noop" && !allowed.has(r))) return refuse("buffered search feed requires a separate reviewed phase");
  const readApi = SESSION_READ_API_RESOURCES as readonly string[];
  if (!readApi.every((r) => !operations.has(r) || operations.get(r) === "noop")) {
    if (!readApiCodeOnlyShape(operations)) return refuse("buffered search feed: read api may not change in same plan");
    assertReadApiCodeOnlyCascade(detailedPlanText, stateSnapshotText, (why) => refuse("buffered search feed: " + why));
  }
  const feedRest = new Map([...operations].filter(([r]) => !(SESSION_BUFFERED_SEARCH_FEED_RESOURCES as readonly string[]).includes(r) && !readApi.includes(r)));
  if ([...feedRest.values()].every((a) => a === "noop")) return phase;
  if (sessionPipelinePhase(feedRest) !== "session pipeline update") return refuse("buffered search feed: rest must be noop or session pipeline update");
  assertPipelineRoleCascadeDiff(feedRest, detailedPlanText, stateSnapshotText, refuse);
  return phase;
}

/** The buffered erasure delete schedule is its own reviewed phase, never a mixed rollout. */
function sessionBufferedErasureDeletePhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, stateSnapshotText: string | undefined, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const [schedule, permission] = SESSION_BUFFERED_ERASURE_DELETE_RESOURCES.map((r) => operations.get(r) ?? "noop");
  if (schedule === "noop" && permission === "noop") return undefined;
  const phase: TranscriptStorePlanPhase | undefined = [schedule, permission].every((a) => a === "create" || a === "noop")
    ? "session buffered erasure delete rollout"
    : schedule === "update" && permission === "noop"
      ? "session buffered erasure delete update"
      : undefined;
  if (!phase) return refuse("buffered erasure delete resources have an unsafe action combination");
  const allowed = new Set<string>([...SESSION_BUFFERED_ERASURE_DELETE_RESOURCES, ...SESSION_PIPELINE_RESOURCES, ...ROLE_GRANT_RESOURCES, ...SESSION_READ_API_RESOURCES]);
  if ([...operations].some(([r, a]) => a !== "noop" && !allowed.has(r))) return refuse("buffered erasure delete requires a separate reviewed phase");
  const readApi = SESSION_READ_API_RESOURCES as readonly string[];
  if (!readApi.every((r) => !operations.has(r) || operations.get(r) === "noop")) {
    if (!readApiCodeOnlyShape(operations)) return refuse("buffered erasure delete: read api may not change in same plan");
    assertReadApiCodeOnlyCascade(detailedPlanText, stateSnapshotText, (why) => refuse("buffered erasure delete: " + why));
  }
  const erasureRest = new Map([...operations].filter(([r]) => !(SESSION_BUFFERED_ERASURE_DELETE_RESOURCES as readonly string[]).includes(r) && !readApi.includes(r)));
  if ([...erasureRest.values()].every((a) => a === "noop")) return phase;
  if (sessionPipelinePhase(erasureRest) !== "session pipeline update") return refuse("buffered erasure delete: rest must be noop or session pipeline update");
  assertPipelineRoleCascadeDiff(erasureRest, detailedPlanText, stateSnapshotText, refuse);
  return phase;
}

/** The search-jobs minute rule is its own reviewed phase, never a mixed rollout. */
function sessionSearchJobsPhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, stateSnapshotText: string | undefined, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const [schedule, permission] = SESSION_SEARCH_JOBS_RESOURCES.map((r) => operations.get(r) ?? "noop");
  if (schedule === "noop" && permission === "noop") return undefined;
  const phase: TranscriptStorePlanPhase | undefined = [schedule, permission].every((a) => a === "create" || a === "noop")
    ? "session search jobs rollout"
    : schedule === "update" && permission === "noop"
      ? "session search jobs update"
      : undefined;
  if (!phase) return refuse("search jobs resources have an unsafe action combination");
  const allowed = new Set<string>([...SESSION_SEARCH_JOBS_RESOURCES, ...SESSION_PIPELINE_RESOURCES, ...ROLE_GRANT_RESOURCES, ...SESSION_READ_API_RESOURCES]);
  if ([...operations].some(([r, a]) => a !== "noop" && !allowed.has(r))) return refuse("search jobs require a separate reviewed phase");
  const readApi = SESSION_READ_API_RESOURCES as readonly string[];
  if (!readApi.every((r) => !operations.has(r) || operations.get(r) === "noop")) {
    if (!readApiCodeOnlyShape(operations)) return refuse("search jobs: read api may not change in same plan");
    assertReadApiCodeOnlyCascade(detailedPlanText, stateSnapshotText, (why) => refuse("search jobs: " + why));
  }
  const rest = new Map([...operations].filter(([r]) => !(SESSION_SEARCH_JOBS_RESOURCES as readonly string[]).includes(r) && !readApi.includes(r)));
  if ([...rest.values()].every((a) => a === "noop")) return phase;
  if (sessionPipelinePhase(rest) !== "session pipeline update") return refuse("search jobs: rest must be noop or session pipeline update");
  assertPipelineRoleCascadeDiff(rest, detailedPlanText, stateSnapshotText, refuse);
  return phase;
}
/**
 * The low-priority lane (sessionPipeline.lowPriorityQueue) is its own reviewed phase, never a mixed rollout.
 * Rollout: its resources are created (all, or the rest after a partial apply). Update: only the event source
 * mapping changes in place (enabled, or its cap); the queues and the alarm stay noop, so neither queue policy can
 * widen in an update. The rest of the plan is noop, or exactly a session pipeline update (the function's env when
 * `enabled` flips), checked as the other phases check it.
 */
function sessionLowPriorityQueuePhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, stateSnapshotText: string | undefined, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const low = SESSION_LOW_PRIORITY_RESOURCES as readonly string[];
  const actions = low.map((r) => operations.get(r) ?? "noop");
  if (actions.every((a) => a === "noop")) return undefined;
  const phase: TranscriptStorePlanPhase | undefined = actions.every((a) => a === "create" || a === "noop")
    ? "session low priority queue rollout"
    : low.every((r) => (operations.get(r) ?? "noop") === (r === "session-events-low-mapping" ? "update" : "noop"))
      ? "session low priority queue update"
      : undefined;
  if (!phase) return refuse("low priority queue resources have an unsafe action combination");
  const allowed = new Set<string>([...low, ...SESSION_PIPELINE_RESOURCES, ...ROLE_GRANT_RESOURCES, ...SESSION_READ_API_RESOURCES]);
  if ([...operations].some(([r, a]) => a !== "noop" && !allowed.has(r))) return refuse("low priority queue requires a separate reviewed phase");
  const mappingAction = operations.get("session-events-low-mapping") ?? "noop";
  if (mappingAction !== "noop") assertLowPriorityMappingDiff(detailedPlanText, mappingAction, refuse);
  const readApi = SESSION_READ_API_RESOURCES as readonly string[];
  if (!readApi.every((r) => !operations.has(r) || operations.get(r) === "noop")) {
    if (!readApiCodeOnlyShape(operations)) return refuse("low priority queue: read api may not change in same plan");
    assertReadApiCodeOnlyCascade(detailedPlanText, stateSnapshotText, (why) => refuse("low priority queue: " + why));
  }
  const rest = new Map([...operations].filter(([r]) => !low.includes(r) && !readApi.includes(r)));
  if ([...rest.values()].every((a) => a === "noop")) return phase;
  if (sessionPipelinePhase(rest) !== "session pipeline update") return refuse("low priority queue: rest must be noop or session pipeline update");
  assertPipelineRoleCascadeDiff(rest, detailedPlanText, stateSnapshotText, refuse);
  return phase;
}

/** The low-priority lane's concurrency bounds (session-pipeline.ts assertSessionPipelineInputs lowPriorityQueue.maxConcurrency). */
const LOW_PRIORITY_MIN_CONCURRENCY = 2, LOW_PRIORITY_MAX_CONCURRENCY = 10;

/**
 * The low mapping's detailed block, held to the lane's intent whatever the typed inputs said. Both sides of the
 * rendered property document are parsed back into typed YAML (parsePlanYaml, as the srv-writer guard does): the
 * PLANNED side (create: the document; update: its unchanged and `+` lines) and, for an update, the PRIOR side (its
 * unchanged and `-` lines). The planned `properties` must hold a real `scalingConfig` object whose only key is
 * `MaximumConcurrency`, an integer within 2-10, whether added, changed or left as it was (a key literally named
 * "scalingConfig.MaximumConcurrency" is not that object: the provider reads props.scalingConfig), and a boolean
 * `enabled`. An update must also change something, and only `enabled` and `scalingConfig`, compared property by
 * property on the parsed values: never the queue it reads, the function, the batch shape or tags. An update with no
 * declared change, or text the parser does not know, refuses.
 */
function assertLowPriorityMappingDiff(detailedPlanText: string, action: string, refuse: (why: string) => never) {
  const label = "low priority queue: session-events-low-mapping";
  const lines = detailedPlanText.split(/\r?\n/).map((line) => line.replace(/\x1b\[[0-9;]*m/g, ""));
  // A header may carry a suffix after its action (a mode or a "(renamed from …)" note): match it, and end the
  // block at the next header whatever follows its action.
  const header = `[session-events-low-mapping] ${action}`;
  const start = lines.findIndex((line) => line.trim() === header || line.trim().startsWith(`${header} `));
  if (start < 0) return refuse(`${label} ${action} is missing from the detailed plan`);
  const rest = lines.slice(start + 1);
  const end = rest.findIndex((line) => /^\s*\[[^\]]+\]\s+\S+(?:\s.*)?$/.test(line));
  const block = (end < 0 ? rest : rest.slice(0, end)).filter((line) => line.trim() !== "");
  if (block.length === 1 && block[0]!.trim() === "no declared property changes")
    return refuse(`${label} ${action} declares no property changes`);
  // formatPlanLines indents every document line by two spaces; a change line is `- ` or `+ ` after that margin.
  const side = (keep: "-" | "+") => block.flatMap((line) => {
    const change = /^  ([+-]) (.*)$/.exec(line);
    if (change) return change[1] === keep ? [change[2]!] : [];
    if (!line.startsWith("  ")) refuse(`${label} ${action}: a line outside the rendered properties`);
    return [line.slice(2)];
  });
  type Props = { [key: string]: PlanYaml };
  const isMap = (value: unknown): value is Props => value !== null && typeof value === "object" && !Array.isArray(value);
  const properties = (which: "planned" | "prior", source: string[]): Props => {
    const tree = parsePlanYaml(source, (why) => refuse(`${label} ${action}: the ${which} properties cannot be read (${why})`));
    if (!isMap(tree) || JSON.stringify(Object.keys(tree)) !== JSON.stringify(["properties"]) || !isMap(tree.properties))
      return refuse(`${label} ${action}: the ${which} side is not one properties mapping`);
    // A key holding "." or "[" reads like a nested path ("scalingConfig.MaximumConcurrency") without being one:
    // none of this mapping's real props has one, so refuse it at any depth rather than reason about it.
    const keys = (value: PlanYaml): string[] => Array.isArray(value) ? value.flatMap(keys)
      : isMap(value) ? Object.entries(value).flatMap(([key, inner]) => [key, ...keys(inner)]) : [];
    const odd = keys(tree.properties).filter((key) => key.includes(".") || key.includes("["));
    if (odd.length > 0) return refuse(`${label} ${action}: the ${which} properties hold a key with "." or "[": ${odd.map((k) => JSON.stringify(k)).join(", ")}`);
    return tree.properties;
  };
  const planned = properties("planned", side("+"));
  const scaling = planned.scalingConfig;
  if (!isMap(scaling) || JSON.stringify(Object.keys(scaling)) !== JSON.stringify(["MaximumConcurrency"]))
    return refuse(`${label} ${action} must plan a scalingConfig object holding exactly MaximumConcurrency`);
  const cap = scaling.MaximumConcurrency;
  if (typeof cap !== "number" || !Number.isInteger(cap) || cap < LOW_PRIORITY_MIN_CONCURRENCY || cap > LOW_PRIORITY_MAX_CONCURRENCY)
    return refuse(`${label}: MaximumConcurrency ${JSON.stringify(cap)} is outside ${LOW_PRIORITY_MIN_CONCURRENCY}-${LOW_PRIORITY_MAX_CONCURRENCY}`);
  if (typeof planned.enabled !== "boolean") return refuse(`${label} ${action} must plan a boolean enabled (found ${JSON.stringify(planned.enabled) ?? "none"})`);
  if (action === "create") return;
  const prior = properties("prior", side("-"));
  const changed = [...new Set([...Object.keys(prior), ...Object.keys(planned)])]
    .filter((key) => JSON.stringify(prior[key]) !== JSON.stringify(planned[key]));
  if (changed.length === 0) return refuse(`${label} update declares no enabled or MaximumConcurrency change`);
  const other = changed.filter((key) => key !== "enabled" && key !== "scalingConfig");
  if (other.length > 0) refuse(`${label} may change only enabled and scalingConfig.MaximumConcurrency, not ${other.map((k) => JSON.stringify(k)).join(", ")}`);
}

const TRANSCRIPT_PLAN_PHASES: ReadonlyArray<{ name: TranscriptStorePlanPhase; actions: Readonly<Record<string, "create" | "update">> }> = [
  { name: "initial", actions: Object.fromEntries(TRANSCRIPT_RESOURCES.map((resource) => [resource, "create"])) },
  { name: "principal-propagation recovery", actions: { transcripts: "create", "transcripts-key": "create", "transcripts-key-alias": "create" } },
  // One capture-bound exception for the policies hardened after the first production apply.
  // The other resources must be noop, and a subsequent capture must be all-noop.
  { name: "post-merge policy remediation", actions: { "trail-key": "update", "trail-logs": "update" } },
  // Adding the relayhistory-api live writer to the applied store: the new user, and the key policy that names it.
  { name: "srv-writer addition", actions: { "transcript-srv-writer": "create", "transcripts-key": "update" } },
  // The srv-writer addition's own recovery: the user was created (now noop, so it exists in state) but
  // KMS refused the key policy because the new principal had not propagated. Only the key policy update
  // that adds the srv-writer's statement is accepted (assertSrvWriterRecoveryDiff).
  { name: "srv-writer propagation recovery", actions: { "transcripts-key": "update" } },
  // Default-off inbox authority activation changes only the existing srv-writer's inline policy.
  // The detailed plan must add exactly the two reviewed object roots to both Get and Put.
  // The same lone update is also the fence-authority marker read ("srv-writer marker read update"):
  // srvWriterPolicyUpdatePhase tells the two apart and holds each to its exact diff.
  { name: "srv-writer inbox policy update", actions: { "transcript-srv-writer": "update" } },
  { name: "post-apply", actions: {} },
];

export interface TranscriptStorePlanCapture {
  detailedPlanText: string;
  provenanceText: string;
  /**
   * The read-only state snapshot the capture planned against (capture only). The deploy has no
   * snapshot; it is bound to the same state by the capture's version digest (capture-verify.ts).
   */
  stateSnapshotText?: string;
  /**
   * The stage's upload inputs (transcriptStore). A plan with the upload inbox but without `desktop-upload-role` is
   * accepted only when these say it should be: uploadPresignIssuer true and uploadControlRoleArn unset. The rearm
   * sweeper grants are accepted only for the rearmSweeperRoleArn set here (and removed only while it is unset).
   */
  uploadInputs?: { uploadOrgFenceAuthority?: unknown; uploadControlRoleArn?: unknown; uploadPresignIssuer?: unknown; rearmSweeperRoleArn?: unknown; sessionAnalysisRunnerRoleArn?: unknown };
}

/**
 * The resources a plan must list: the store's resources, plus every pipeline resource
 * once any of them appears, plus every read API resource once any of those does, plus
 * every brief resource once any of those does (and then the pipeline's too).
 */
function expectedResources(names: Iterable<string>): readonly string[] {
  const list = [...names];
  const pipeline = new Set<string>(SESSION_PIPELINE_RESOURCES);
  const readApi = new Set<string>(SESSION_READ_API_RESOURCES);
  const brief = new Set<string>(SESSION_BRIEF_RESOURCES);
  const withBrief = list.some((n) => brief.has(n));
  const analysis=new Set<string>(SESSION_ANALYSIS_CACHE_RESOURCES);const withAnalysis=list.some(n=>analysis.has(n));
  const withSemantic=list.some(n=>(SESSION_SEMANTIC_COPY_RESOURCES as readonly string[]).includes(n));
  const withAnalysisJobs=list.some(n=>(SESSION_ANALYSIS_JOB_RESOURCES as readonly string[]).includes(n));
  const withBufferedFeed = list.some((n) => (SESSION_BUFFERED_SEARCH_FEED_RESOURCES as readonly string[]).includes(n));
  const withBufferedErasure = list.some((n) => (SESSION_BUFFERED_ERASURE_DELETE_RESOURCES as readonly string[]).includes(n));
  const withLowPriority = list.some((n) => (SESSION_LOW_PRIORITY_RESOURCES as readonly string[]).includes(n));
  const withSearchJobs = list.some((n) => (SESSION_SEARCH_JOBS_RESOURCES as readonly string[]).includes(n));
  return [
    ...TRANSCRIPT_RESOURCES,
    ...(withBrief || withAnalysis || withSemantic || withAnalysisJobs || withBufferedFeed || withBufferedErasure || withLowPriority || withSearchJobs || list.some((n) => pipeline.has(n)) ? SESSION_PIPELINE_RESOURCES : []),
    ...(withBrief ? SESSION_BRIEF_RESOURCES : []),
    ...(withAnalysis ? SESSION_ANALYSIS_CACHE_RESOURCES : []),
    ...(withSemantic?SESSION_SEMANTIC_COPY_RESOURCES:[]),
    ...(withAnalysisJobs?SESSION_ANALYSIS_JOB_RESOURCES:[]),
    ...(withBufferedFeed ? SESSION_BUFFERED_SEARCH_FEED_RESOURCES : []),
    ...(withBufferedErasure ? SESSION_BUFFERED_ERASURE_DELETE_RESOURCES : []),
    ...(withLowPriority ? SESSION_LOW_PRIORITY_RESOURCES : []),
    ...(withSearchJobs ? SESSION_SEARCH_JOBS_RESOURCES : []),
    ...(list.some((n) => readApi.has(n)) ? SESSION_READ_API_RESOURCES : []),
    ...(list.some((n) => (UPLOAD_INBOX_RESOURCES as readonly string[]).includes(n)) ? uploadInboxExpected(list) : []),
    // Optional on top of the upload inbox (uploadPresignIssuer): expected only once listed.
    ...(list.includes(PRESIGN_ISSUER_RESOURCE) ? [PRESIGN_ISSUER_RESOURCE] : []),
    // Adopted identities (adoptIdentities): a group's resources are planned together, once any is listed.
    ...Object.values(ADOPTED_IDENTITY_GROUPS).flatMap((group): readonly string[] => (group.some((r: string) => list.includes(r)) ? group : [])),
  ];
}

/**
 * The upload inbox's resources a plan must list. Two shapes: with the desktop-upload role (STS credentials vended by
 * relay-control: uploadControlRoleArn), every UPLOAD_INBOX_RESOURCES entry; presign-only (hosted Cloud:
 * uploadPresignIssuer and no uploadControlRoleArn), every entry but `desktop-upload-role`, and then the presigned
 * issuer user is required. A plan without the role and without the issuer still misses `desktop-upload-role`.
 */
function uploadInboxExpected(list: readonly string[]): readonly string[] {
  const presignOnly = !list.includes(UPLOAD_INBOX_DESKTOP_ROLE_RESOURCE) && list.includes(PRESIGN_ISSUER_RESOURCE);
  return presignOnly ? UPLOAD_INBOX_RESOURCES.filter((r) => r !== UPLOAD_INBOX_DESKTOP_ROLE_RESOURCE) : UPLOAD_INBOX_RESOURCES;
}
const UPLOAD_INBOX_DESKTOP_ROLE_RESOURCE = "desktop-upload-role";

/** The three users whose inline policies gain the DenyUploadInbox wall when the upload inbox is declared. */
const UPLOAD_INBOX_WALLED_USERS = ["transcript-writer", "transcript-reader", "transcript-srv-writer"] as const;

/**
 * The upload inbox's own phases (decision 0004, upload-inbox.ts; HISTORY_UPLOAD_DIRECT_INFRA=on), judged
 * before every other phase and never mixed with one:
 *
 *   rollout  every UPLOAD_INBOX_RESOURCES entry is created or noop (at least one created: the first apply, or
 *            the rest after a partial one); the store changes only by the policies that name the new
 *            principals: the bucket policy (wall + consumer grants), the key policy (encrypt / decrypt via
 *            S3), and the writer, reader and srv-writer users (DenyUploadInbox). Every other resource,
 *            the session pipeline and read API included, is noop. With the desktop-upload role (STS
 *            shape) an updated bucket or key policy must name relay-control's privacy-journal read
 *            (CONTROL_JOURNAL_BUCKET_SIDS, CONTROL_JOURNAL_KEY_SIDS) in its detailed block.
 *   update   the consumer function changes in place (code, HISTORY_UPLOAD_DIRECT, allowlist): `upload-admission`
 *            updates; the mapping, queues and alarms update or stay noop; the desktop-upload role is noop; and
 *            each resource that names the function's Alchemy-owned role (UPLOAD_ADMISSION_ROLE_GRANT_RESOURCES)
 *            updates only by the role-ARN cascade, checked against the detailed plan (one role, the function's
 *            role in the capture's state snapshot). Every other resource is noop.
 *
 * Returns undefined when no upload resource is listed or all are noop (the rest of the contract then judges
 * the plan, with every upload resource noop). Never a replacement or deletion (transcriptPlanOperations).
 */
function uploadInboxPhase(
  operations: ReadonlyMap<string, string>,
  detailedPlanText: string,
  stateSnapshotText: string | undefined,
  refuse: (why: string) => never,
): TranscriptStorePlanPhase | undefined {
  // The presigned issuer user is judged with the inbox: created in a rollout (with or after it), noop otherwise.
  // Only the upload resources this plan lists (expectedResources already required the shape's full set).
  const upload: readonly string[] = [...UPLOAD_INBOX_RESOURCES, PRESIGN_ISSUER_RESOURCE].filter((r) => operations.has(r));
  if (operations.has(PRESIGN_ISSUER_RESOURCE) && !UPLOAD_INBOX_RESOURCES.some((r) => operations.has(r))) refuse(`${PRESIGN_ISSUER_RESOURCE} without the upload inbox`);
  if (!upload.some((r) => operations.has(r))) return undefined;
  if (upload.every((r) => operations.get(r) === "noop")) return undefined;
  const changes = () => [...operations].filter(([, a]) => a !== "noop").map(([r, a]) => `${r}:${a}`).join(", ");
  const at = (r: string) => operations.get(r) ?? "noop";
  const uploadActions = upload.map(at);
  if (uploadActions.every((a) => a === "create" || a === "noop")) {
    const mayUpdate = new Set<string>(["transcripts", "transcripts-key", ...UPLOAD_INBOX_WALLED_USERS]);
    for (const [r, a] of operations) {
      if (upload.includes(r)) continue;
      if (a === "noop") continue;
      if (a === "update" && mayUpdate.has(r)) continue;
      refuse(`upload inbox rollout: ${r} may not ${a} in the same plan (the upload inbox rolls out alone): ${changes()}`);
    }
    // STS shape (the desktop-upload role, so uploadControlRoleArn is set): relay-control's role reads privacy journals
    // cross-account, so a bucket or key policy rendered in this rollout must name its journal-read statements.
    if (operations.has(UPLOAD_INBOX_DESKTOP_ROLE_RESOURCE)) {
      const lines = detailedPlanText.split(/\r?\n/);
      for (const [r, sids] of [["transcripts", CONTROL_JOURNAL_BUCKET_SIDS], ["transcripts-key", CONTROL_JOURNAL_KEY_SIDS]] as const) {
        if (at(r) !== "update") continue;
        const block = planResourceBlock(lines, r);
        const missing = sids.filter((sid) => !block.some((line) => line.includes(`Sid: ${sid}`)));
        if (missing.length) refuse(`upload inbox rollout: ${r} must carry relay-control's privacy-journal read (${missing.join(", ")}) with the desktop-upload role: ${changes()}`);
      }
    }
    return "upload inbox rollout";
  }
  const label = "upload inbox update";
  if (at("upload-admission") !== "update") refuse(`${label}: upload resources change without an upload-admission function update: ${changes()}`);
  if (at("desktop-upload-role") !== "noop") refuse(`${label}: the desktop-upload role changes only in a reviewed rollout: ${changes()}`);
  if (at(PRESIGN_ISSUER_RESOURCE) !== "noop") refuse(`${label}: the presigned issuer changes only in a reviewed rollout: ${changes()}`);
  const grants = UPLOAD_ADMISSION_ROLE_GRANT_RESOURCES as readonly string[];
  for (const [r, a] of operations) {
    if (a === "noop" || r === "upload-admission" || grants.includes(r)) continue;
    if (upload.includes(r) && a === "update") continue;
    refuse(`${label}: ${r} may not ${a} in the same plan: ${changes()}`);
  }
  const updated = grants.filter((r) => at(r) === "update");
  for (const r of grants) if (at(r) !== "update" && at(r) !== "noop") refuse(`${label}: ${r} may only update by the role-ARN cascade`);
  if (updated.length > 0) {
    const roleArn = stateSnapshotText === undefined ? undefined : roleArnFromState(stateSnapshotText, "upload-admission", label, refuse);
    const lines = detailedPlanText.split(/\r?\n/);
    const replaced = new Set<string>();
    for (const r of updated) for (const arn of roleArnCascade(lines, r, roleArn, label, "the upload-admission function's role", refuse, UPLOAD_ROLE_ARN_LINE)) replaced.add(arn);
    assertOneAccountRole(replaced, label, refuse);
  }
  return label;
}

function transcriptPlanOperations(text: string, label: "compact" | "detailed", refuse: (why: string) => never) {
  const summaries = text.split(/\r?\n/).filter((line) => line.startsWith("Plan:"));
  if (summaries.length !== 1) refuse(`${label} plan: expected exactly one Plan: summary, found ${summaries.length}`);
  const operations = new Map<string, string>();
  for (const line of text.split(/\r?\n/)) {
    const m = /^\s*\[([^\]]+)\]\s+(\S+)\s*$/.exec(line);
    if (!m) continue;
    const [, resource, action] = m;
    if (operations.has(resource!)) refuse(`${label} plan: resource ${resource} appears more than once`);
    operations.set(resource!, action!);
  }
  const expected = new Set<string>(expectedResources(operations.keys()));
  for (const resource of operations.keys()) if (!expected.has(resource)) refuse(`${label} plan: unexpected resource ${resource}`);
  for (const resource of expected) if (!operations.has(resource)) refuse(`${label} plan: missing resource ${resource}`);
  // `adopted` only for the adopted identities (judged by adoptIdentitiesPhase); everywhere else it is forbidden.
  for (const [resource, action] of operations)
    if (action !== "create" && action !== "update" && action !== "noop" && !(action === "adopted" && ADOPTED_IDENTITY_RESOURCES.includes(resource)))
      refuse(`${label} plan: ${resource} has forbidden action ${action}`);

  const actualCounts = new Map<string, number>();
  for (const action of operations.values()) if (action !== "noop") actualCounts.set(action, (actualCounts.get(action) ?? 0) + 1);
  const summary = summaries[0]!;
  const clauses = [...summary.matchAll(/(\d+) to ([a-z-]+)/g)].map((m) => ({ count: Number(m[1]), action: m[2]! }));
  if (clauses.length === 0) {
    if (!/^Plan:\s*(?:0 changes|no changes)\s*$/i.test(summary)) refuse(`${label} plan: unrecognized summary ${JSON.stringify(summary)}`);
    if (actualCounts.size !== 0) refuse(`${label} plan: summary says no changes but resource lines contain changes`);
  } else {
    if (!/^Plan:\s*\d+ to [a-z-]+(?:,\s*\d+ to [a-z-]+)*\s*$/.test(summary))
      refuse(`${label} plan: unrecognized summary ${JSON.stringify(summary)}`);
    const seen = new Set<string>();
    for (const clause of clauses) {
      if (seen.has(clause.action)) refuse(`${label} plan: summary repeats ${clause.action}`);
      seen.add(clause.action);
      const actual = actualCounts.get(clause.action) ?? 0;
      if (clause.count !== actual) refuse(`${label} plan: summary says ${clause.count} ${clause.action} but resource lines contain ${actual}`);
    }
    for (const [action, count] of actualCounts) if (!seen.has(action)) refuse(`${label} plan: summary omits ${count} ${action}`);
  }
  return { summary, operations };
}

/**
 * Exact production contract for initial creation, partial recovery, the one
 * capture-bound post-merge policy repair, and final all-noop evidence. Both
 * compact and detailed plan bytes must be the exact files hashed by the bound
 * provenance record.
 */
export function assertTranscriptStorePlanContract(planText: string, capture: TranscriptStorePlanCapture): TranscriptStorePlanPhase {
  const refuse = (why: string): never => {
    throw new Error(`96bulls: ${TRANSCRIPT_STAGE} plan contract refused: ${why}. Nothing was changed.`);
  };
  const compact = transcriptPlanOperations(planText, "compact", refuse);
  const detailed = transcriptPlanOperations(capture.detailedPlanText, "detailed", refuse);
  // The presign-only shape (no desktop-upload-role) only for a stage whose inputs ask for it.
  const ops = compact.operations;
  if (UPLOAD_INBOX_RESOURCES.some((r) => ops.has(r)) && !ops.has(UPLOAD_INBOX_DESKTOP_ROLE_RESOURCE) && ops.has(PRESIGN_ISSUER_RESOURCE)) {
    const u = capture.uploadInputs;
    if (!u || u.uploadControlRoleArn !== undefined || u.uploadPresignIssuer !== true)
      refuse("the plan has the upload inbox without desktop-upload-role, but the inputs do not have uploadPresignIssuer true with uploadControlRoleArn unset");
  }
  if (compact.summary !== detailed.summary) refuse("compact and detailed plan summaries differ");
  for (const resource of expectedResources(compact.operations.keys()))
    if (compact.operations.get(resource) !== detailed.operations.get(resource))
      refuse(`compact and detailed plans disagree on ${resource}`);

  let provenance: Provenance;
  try {
    provenance = JSON.parse(capture.provenanceText) as Provenance;
  } catch {
    return refuse("provenance is not valid JSON");
  }
  const planPath = `docs/plans/${TRANSCRIPT_STAGE}.plan.txt`;
  const detailedPath = `docs/plans/${TRANSCRIPT_STAGE}.plan.detailed.txt`;
  if (provenance?.schema !== 1 || provenance.stage !== TRANSCRIPT_STAGE) refuse(`provenance must be schema 1 for ${TRANSCRIPT_STAGE}`);
  if (provenance.outputs?.plan?.path !== planPath) refuse(`provenance compact plan path must be exactly ${planPath}`);
  if (provenance.outputs?.detailed?.path !== detailedPath) refuse(`provenance detailed plan path must be exactly ${detailedPath}`);
  if (provenance.outputs.plan.sha256 !== sha256(planText)) refuse("compact plan does not match its provenance sha256");
  if (provenance.outputs.detailed.sha256 !== sha256(capture.detailedPlanText)) refuse("detailed plan does not match its provenance sha256");
  if (provenance.summary !== compact.summary) refuse("provenance summary does not match the plan summary");

  // Adopted identities: `adopted` alone, before any other phase; otherwise they must be noop.
  const adoptPhase = adoptIdentitiesPhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, provenance, refuse);
  if (adoptPhase) return adoptPhase;
  // The repository rename re-tags the stack: judged on its own (assertRepoTagRenameDiff), before any other phase.
  if (planTouchesRepoTag(capture.detailedPlanText)) {
    assertRepoTagRenameDiff(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
    return "repo tag rename";
  }
  const controlFencePhase = controlFenceGrantsPhase(compact.operations, capture.detailedPlanText, capture.uploadInputs, refuse);
  if (controlFencePhase) return controlFencePhase;
  const analysisRunnerPhase = sessionAnalysisRunnerGrantsPhase(
    compact.operations,
    capture.detailedPlanText,
    capture.uploadInputs?.sessionAnalysisRunnerRoleArn,
    refuse,
  );
  if (analysisRunnerPhase) return analysisRunnerPhase;
  // The cross-account worker's grants (crossAccountWorkerRoleArn) are added alone: only the bucket
  // and key policies update, and only by appending exactly its reviewed statements.
  const workerGrantPhase = crossAccountWorkerGrantsPhase(compact.operations, capture.detailedPlanText, refuse);
  if (workerGrantPhase) return workerGrantPhase;
  // The rearm sweeper's grants (rearmSweeperRoleArn) are added alone too, and only for the role the inputs name.
  const rearmPhase = rearmSweeperGrantsPhase(compact.operations, capture.detailedPlanText, capture.uploadInputs?.rearmSweeperRoleArn, refuse);
  if (rearmPhase) return rearmPhase;
  // The backlog-ops roles' key statements (backlogOpsRoles) are added alone too: only the key policy updates.
  const backlogOpsPhase = backlogOpsKeyGrantsPhase(compact.operations, capture.detailedPlanText, refuse);
  if (backlogOpsPhase) return backlogOpsPhase;
  // The inbox bridge's wall entry and key statements (inboxBridgeUserArn) are added alone too.
  const inboxBridgePhase = inboxBridgeGrantsPhase(compact.operations, capture.detailedPlanText, refuse);
  if (inboxBridgePhase) return inboxBridgePhase;
  // The inbox prefix's lifecycle rule: exactly as built, alone, after the consumer with the read deadline.
  const lifecyclePhase = uploadInboxLifecyclePhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
  if (lifecyclePhase) return lifecyclePhase;
  // The upload inbox (HISTORY_UPLOAD_DIRECT_INFRA=on) rolls out and updates alone.
  const uploadPhase = uploadInboxPhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
  if (uploadPhase) return uploadPhase;
  // The brief schedule changes alone, or with exactly a session pipeline update.
  const semanticPhase=sessionSemanticCopyPhase(compact.operations,capture.detailedPlanText,capture.stateSnapshotText,refuse);
  if(semanticPhase)return semanticPhase;
  const analysisJobPhase=sessionAnalysisJobPhase(compact.operations,capture.detailedPlanText,capture.stateSnapshotText,refuse);
  if(analysisJobPhase)return analysisJobPhase;
  const bufferedFeedPhase = sessionBufferedSearchFeedPhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
  if (bufferedFeedPhase) return bufferedFeedPhase;
  const bufferedErasurePhase = sessionBufferedErasureDeletePhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
  if (bufferedErasurePhase) return bufferedErasurePhase;
  const lowPriorityPhase = sessionLowPriorityQueuePhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
  if (lowPriorityPhase) return lowPriorityPhase;
  const searchJobsPhase = sessionSearchJobsPhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
  if (searchJobsPhase) return searchJobsPhase;
  const briefPhase = sessionBriefPhase(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
  const analysisPhase=sessionAnalysisCachePhase(compact.operations,capture.detailedPlanText,capture.stateSnapshotText,refuse);
  if(analysisPhase)return analysisPhase;
  if (briefPhase) return briefPhase;
  // The read API changes alone (or, in its rollout, with the pipeline's exact code-only cascade);
  // once it is all noop, the rest of the plan is judged as before.
  if (SESSION_READ_API_RESOURCES.some((r) => compact.operations.has(r))) {
    const readApiPhase = sessionReadApiPhase(compact.operations);
    if (readApiPhase) return readApiPhase;
    if (isReadApiRolloutWithPipelineCascade(compact.operations)) {
      const lines = capture.detailedPlanText.split(/\r?\n/);
      if (!pipelineHasNoDeclaredChanges(lines))
        refuse("session read api rollout with the pipeline cascade: session-pipeline may update only with no declared property changes");
      const pipelineOnly = new Map([...compact.operations].filter(([r]) => !(SESSION_READ_API_RESOURCES as readonly string[]).includes(r)));
      assertPipelineRoleCascadeDiff(pipelineOnly, capture.detailedPlanText, capture.stateSnapshotText, refuse);
      return "session read api rollout";
    }
    if (!SESSION_READ_API_RESOURCES.every((r) => compact.operations.get(r) === "noop")) {
      const changes = [...compact.operations].filter(([, action]) => action !== "noop").map(([resource, action]) => `${resource}:${action}`);
      return refuse(`action set does not match the session read api rollout or update phase (the read api changes alone): ${changes.join(", ")}`);
    }
  }
  const withPipeline = SESSION_PIPELINE_RESOURCES.some((r) => compact.operations.has(r));
  const changes = [...compact.operations].filter(([, action]) => action !== "noop");
  if (withPipeline && changes.length === 1 && changes[0]![0] === "transcript-srv-writer" && changes[0]![1] === "update")
    return srvWriterPolicyUpdatePhase(capture.detailedPlanText, refuse);
  if (withPipeline) {
    if (SESSION_PIPELINE_RESOURCES.every((r) => compact.operations.get(r) === "noop") && TRANSCRIPT_RESOURCES.every((r) => compact.operations.get(r) === "noop"))
      return "post-apply";
    const pipelinePhase = sessionPipelinePhase(compact.operations);
    if (pipelinePhase === "session pipeline update")
      assertPipelineRoleCascadeDiff(compact.operations, capture.detailedPlanText, capture.stateSnapshotText, refuse);
    if (pipelinePhase) return pipelinePhase;
    const describedChanges = changes.map(([resource, action]) => `${resource}:${action}`);
    return refuse(`action set does not match the session pipeline rollout, update or post-apply phase: ${describedChanges.join(", ") || "(none)"}`);
  }
  const phase = TRANSCRIPT_PLAN_PHASES.find((candidate) =>
    TRANSCRIPT_RESOURCES.every((resource) => compact.operations.get(resource) === (candidate.actions[resource] ?? "noop")),
  );
  if (!phase) {
    const changes = [...compact.operations].filter(([, action]) => action !== "noop").map(([resource, action]) => `${resource}:${action}`);
    return refuse(`action set does not match initial, recovery, exact two-policy remediation, srv-writer addition/recovery/inbox-policy update, or post-apply phase: ${changes.join(", ") || "(none)"}`);
  }
  if (phase.name === "srv-writer propagation recovery") assertSrvWriterRecoveryDiff(capture.detailedPlanText, capture.stateSnapshotText, refuse);
  if (phase.name === "srv-writer inbox policy update") return srvWriterPolicyUpdatePhase(capture.detailedPlanText, refuse);
  return phase.name;
}

/** A default-off, isolated two-policy change. Any unrelated delta, partial grant,
 * in-place edit or unbound input fails closed; no deployment flag is selected. */
function controlFenceGrantsPhase(
  operations: ReadonlyMap<string, string>, detailedPlanText: string,
  inputs: TranscriptStorePlanCapture["uploadInputs"], refuse: (why: string) => never,
): TranscriptStorePlanPhase | undefined {
  const resources = ["transcripts", "transcripts-key"] as const;
  const lines = detailedPlanText.split(/\r?\n/);
  const say = (why: string): never => refuse(`control org fence authority grants: ${why}`);
  // New grants never ride inside an initial/create plan or a different operation.
  for (const resource of resources) {
    if (operations.get(resource) === "update" || operations.get(resource) === "noop") continue;
    const start = lines.findIndex((line) => line.trim().startsWith(`[${resource}] `));
    if (start < 0) continue;
    const rest = lines.slice(start + 1), end = rest.findIndex((line) => /^\s*\[[^\]]+\]\s+\S+\s*$/.test(line));
    if ((end < 0 ? rest : rest.slice(0, end)).some((line) => /Sid:\s*["']?ControlOrgFence/.test(line)))
      say("grants require existing bucket and key policy updates, never creation");
  }
  const blocks = new Map(resources.map((r) => [r, planResourceBlock(lines, r)]));
  const parsed = new Map<string, ReturnType<typeof policyDiffSides>>();
  const touched = resources.filter((r) => {
    const block = blocks.get(r)!;
    if (!block.some((line) => /Sid:\s*["\']?ControlOrgFence/.test(line))) return false;
    const sides = policyDiffSides(block, say);
    parsed.set(r, sides);
    const own = (side: PolicyDiffSide) => [...side.bySid].filter(([sid]) => sid.startsWith("ControlOrgFence")).sort();
    return JSON.stringify(own(sides.live)) !== JSON.stringify(own(sides.planned));
  });
  if (touched.length === 0) return undefined;
  if (touched.length !== 2 || resources.some((r) => operations.get(r) !== "update"))
    say("bucket and key policies must update together; partial recovery requires a separately reviewed plan");
  if ([...operations].some(([r, a]) => a !== "noop" && !(resources as readonly string[]).includes(r)))
    say("must deploy alone; no unrelated resource may change");
  const bucket = parsed.get("transcripts")!;
  const encryption = bucket.live.bySid.get("SseHeaderMustNameThisKey") ?? "";
  const keyMatches = [...unquoteYaml(encryption).matchAll(/^\s*s3:x-amz-server-side-encryption-aws-kms-key-id:\s*(arn:aws:kms:[^\s]+)\s*$/gm)];
  if (keyMatches.length !== 1) say("live bucket policy must identify its existing encryption key");
  const keyArn = keyMatches[0]![1]!;
  const roleArn = inputs?.uploadControlRoleArn;
  try { controlFenceRoleAccount(roleArn); } catch { return say("inputs must name the exact Control role"); }
  const n = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID);
  const builds = {
    transcripts: controlFenceBucketStatements({ bucketArn: n.bucketArn, keyArn, roleArn: roleArn as string }),
    "transcripts-key": controlFenceKeyStatements({ region: TRANSCRIPT_REGION, bucketName: n.bucket, roleArn: roleArn as string }),
  };
  let direction: boolean | undefined;
  for (const r of resources) {
    const { live, planned } = parsed.get(r)!;
    if (live.header !== planned.header) say(`${r}: only policy statements may change`);
    const expected: readonly string[] = r === "transcripts" ? CONTROL_FENCE_BUCKET_SIDS : CONTROL_FENCE_KEY_SIDS;
    const added = [...planned.bySid.keys()].filter((sid) => !live.bySid.has(sid)).sort();
    const removed = [...live.bySid.keys()].filter((sid) => !planned.bySid.has(sid)).sort();
    const all = JSON.stringify([...expected].sort());
    const add = removed.length === 0 && JSON.stringify(added) === all;
    const remove = added.length === 0 && JSON.stringify(removed) === all;
    if (!add && !remove) say(`${r}: must add or remove exactly all reviewed Control statements`);
    if (direction !== undefined && direction !== add) say("bucket and key must change in the same direction");
    direction = add;
    for (const [sid, text] of live.bySid) {
      if (planned.bySid.has(sid) ? planned.bySid.get(sid) !== text : !expected.includes(sid))
        say(`${r}: existing statement ${sid} must stay byte-identical`);
    }
    const active = add ? planned : live;
    for (const statement of builds[r]) {
      const text = active.bySid.get(statement.Sid);
      if (text === undefined || unquoteYaml(text) !== planYaml([statement], active.itemIndent).join("\n"))
        say(`${r}: ${statement.Sid} must be exactly the reviewed statement for the configured role and existing key`);
    }
  }
  if (direction ? inputs?.uploadOrgFenceAuthority !== true : inputs?.uploadOrgFenceAuthority !== undefined)
    say("the input must be true when adding and omitted when revoking");
  return "control org fence authority grants";
}

/**
 * The cross-account worker grants phase: everything noop except `transcripts` and/or `transcripts-key`
 * updates, and each update's detailed diff is the live policy (-) and the planned policy (+) where every
 * other statement is unchanged and the only difference is that resource's worker Sids, all of them, added
 * (crossAccountWorkerRoleArn set) or removed (unset again: the revocation path). Added statements must be
 * byte-for-byte what cross-account-worker-policy.ts builds for the one role they name.
 *
 * It also guards every other phase: a plan whose bucket or key diff adds, removes or changes a worker
 * statement is refused unless it is exactly this phase (the grant deploys alone), so the worker Sids can
 * never ride along in a phase that does not inspect those policies (srv-writer addition, upload inbox rollout).
 * Returns undefined when the plan does not touch the worker statements at all.
 */
function crossAccountWorkerGrantsPhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const lines = detailedPlanText.split(/\r?\n/);
  const say = (r: string) => (why: string): never => refuse(`cross-account worker grants: ${r}: ${why}`);
  const updated = WORKER_POLICY_RESOURCES.filter((r) => operations.get(r) === "update");
  const touched = updated.filter((r) => {
    const block = planResourceBlock(lines, r);
    if (!block.some((l) => WORKER_SID_LINE.test(l))) return false;
    const { live, planned } = policyDiffSides(block, say(r));
    const worker = (m: Map<string, string>) => [...m].filter(([sid]) => sid.startsWith(WORKER_SID_PREFIX)).sort(([a], [b]) => (a < b ? -1 : 1));
    // Worker statements re-rendered unchanged on both sides (another phase's cascade): not touched.
    return JSON.stringify(worker(live.bySid)) !== JSON.stringify(worker(planned.bySid));
  });
  if (touched.length === 0) return undefined;
  const changed = [...operations].filter(([, a]) => a !== "noop");
  if (!changed.every(([r, a]) => (WORKER_POLICY_RESOURCES as readonly string[]).includes(r) && a === "update"))
    return refuse(`cross-account worker grants must deploy alone (only transcripts and transcripts-key may update): ${changed.map(([r, a]) => `${r}:${a}`).join(", ")}`);
  // One role per plan: the bucket and key grants must name the same worker.
  const roles = new Set(updated.map((r) => assertWorkerGrantDiff(planResourceBlock(lines, r), r, say(r))).filter((v): v is string => v !== undefined));
  if (roles.size > 1) return refuse("cross-account worker grants: the bucket and key policies must name the same role");
  return "cross-account worker grants";
}

/**
 * The adopt identities phase (adopt-identities.ts): every listed adopted-identity resource is `adopted` or noop (at
 * least one adopted: the first apply, or the rest after a partial one), and every other resource is noop. Alchemy
 * plans an adoption against the declaration itself, so the plan cannot show live drift: the phase is accepted only
 * with the capture's live diff recorded clean in the provenance (`adoptIdentities.preApplySha256`,
 * adopt-identities-live.ts), and the deploy re-runs that diff and refuses unless it is clean with the same hash.
 * In the detailed plan each adopted resource shows no declared property changes.
 *
 * Recovery: an apply interrupted mid-adoption leaves the resource `updating` (adopting) in state, and the next plan
 * shows it as `update`. That update is accepted here, as the same phase, only when the capture's state snapshot has
 * the resource exactly so and its detailed block shows no declared property changes.
 *
 * Outside this phase an adopted-identity resource may only be noop (or, in a repo tag rename, a tag-only update):
 * never created (that would mean the live identity is gone), updated, replaced or deleted (un-adopting is its own
 * reviewed change). Undefined when nothing is adopted.
 */
function adoptIdentitiesPhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, stateSnapshotText: string | undefined, provenance: Provenance & { adoptIdentities?: { preApplySha256?: unknown } }, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const listed = ADOPTED_IDENTITY_RESOURCES.filter((r) => operations.has(r));
  const describe = () => [...operations].filter(([, a]) => a !== "noop").map(([r, a]) => `${r}:${a}`).join(", ");
  // A reviewed repo tag rename re-tags them in place too: assertRepoTagRenameDiff judges those updates (tags only).
  const retag = planTouchesRepoTag(detailedPlanText);
  const resumed = listed.filter((r) => operations.get(r) === "update" && !retag);
  for (const r of listed) {
    const a = operations.get(r)!;
    if (a !== "noop" && a !== "adopted" && a !== "update") refuse(`adopt identities: ${r} may only be adopted (in its own phase) or noop, not ${a}`);
  }
  for (const r of resumed)
    if (stateSnapshotText !== undefined && !adoptionInterrupted(stateSnapshotText, r))
      refuse(`adopt identities: ${r} may only be adopted (in its own phase) or noop, not update (only an interrupted adoption resumes as an update)`);
  const adopted = listed.filter((r) => operations.get(r) === "adopted");
  if (adopted.length === 0 && resumed.length === 0) return undefined;
  const ours = [...adopted, ...resumed];
  for (const [r, a] of operations) if (a !== "noop" && !ours.includes(r)) refuse(`adopt identities must deploy alone (every other resource noop): ${describe()}`);
  const lines = detailedPlanText.split(/\r?\n/);
  for (const r of ours) {
    const action = operations.get(r)!;
    const start = lines.findIndex((l) => new RegExp(`^\\s*\\[${r.replace(/[-]/g, "\\-")}\\]\\s+${action}\\s*$`).test(l));
    if (start < 0) refuse(`adopt identities: the detailed plan has no ${action} block for ${r}`);
    const rest = lines.slice(start + 1);
    const end = rest.findIndex((l) => /^\s*\[[^\]]+\]\s+\S+\s*$/.test(l));
    const body = (end < 0 ? rest : rest.slice(0, end)).filter((l) => l.trim() !== "");
    if (body.length !== 1 || body[0]!.trim() !== "no declared property changes")
      refuse(`adopt identities: ${r} must adopt with no declared property changes (the declaration is what is live)`);
  }
  if (typeof provenance.adoptIdentities?.preApplySha256 !== "string" || !/^[0-9a-f]{64}$/.test(provenance.adoptIdentities.preApplySha256))
    refuse("adopt identities: the provenance has no clean live diff (adoptIdentities.preApplySha256): capture with the inputs' adoptIdentities set");
  return "adopt identities";
}

/** The capture's state snapshot has `resource` mid-adoption: `updating` with `adopting` set (an interrupted apply). */
function adoptionInterrupted(stateSnapshotText: string, resource: string): boolean {
  try {
    const objects = (JSON.parse(stateSnapshotText) as { objects?: Array<{ key: string; text: string }> }).objects ?? [];
    const hits = objects.filter((o) => o.key === `${alchemyStatePrefix(TRANSCRIPT_STAGE)}/${resource}.json`);
    if (hits.length !== 1) return false;
    const row = JSON.parse(hits[0]!.text) as { status?: unknown; adopting?: unknown };
    return row.status === "updating" && row.adopting === true;
  } catch {
    return false;
  }
}

const WORKER_POLICY_RESOURCES = ["transcripts", "transcripts-key"] as const;
const WORKER_SID_PREFIX = "SessionsWorker";
const WORKER_SID_LINE = /^ {2}[+-]\s+(?:- )?Sid:\s*SessionsWorker/;

function planResourceBlock(lines: readonly string[], resource: string): string[] {
  const start = lines.findIndex((line) => new RegExp(`^\\s*\\[${resource.replace(/[-]/g, "\\-")}\\]\\s+update\\s*$`).test(line));
  if (start < 0) return [];
  const rest = lines.slice(start + 1);
  const end = rest.findIndex((line) => /^\s*\[[^\]]+\]\s+\S+\s*$/.test(line));
  return end < 0 ? rest : rest.slice(0, end);
}

type PolicyDiffSide = { header: string; itemIndent: number; bySid: Map<string, string> };

/** Splits one side of a policy diff into header lines and statement items keyed by direct Sid. */
function policyDiffSide(side: string[], refuse: (why: string) => never): PolicyDiffSide {
  const dashIndents = side.map((l) => /^( *)- /.exec(l)?.[1]?.length).filter((n): n is number => n !== undefined);
  if (dashIndents.length === 0) return refuse("policy diff has no statements");
  const itemIndent = Math.min(...dashIndents);
  const header: string[] = [];
  const items: string[][] = [];
  for (const l of side) {
    const indent = /^( *)/.exec(l)![1]!.length;
    if (indent === itemIndent && l.slice(indent).startsWith("- ")) items.push([l]);
    else if (indent > itemIndent && items.length > 0) items[items.length - 1]!.push(l);
    else header.push(l);
  }
  const bySid = new Map<string, string>();
  const direct = new RegExp(`^ {${itemIndent + 2}}Sid:\\s*([A-Za-z][A-Za-z0-9]*)\\s*$`);
  for (const item of items) {
    const sids = item.map((l, i) => direct.exec(i === 0 ? l.replace("- ", "  ") : l)?.[1]).filter((v): v is string => v !== undefined);
    if (sids.length !== 1) refuse("every statement must have exactly one direct Sid");
    if (bySid.has(sids[0]!)) refuse(`duplicate Sid ${sids[0]}`);
    bySid.set(sids[0]!, item.join("\n"));
  }
  return { header: header.join("\n"), itemIndent, bySid };
}

function policyDiffSides(block: readonly string[], refuse: (why: string) => never) {
  // Alchemy marks a changed line in column 3 ("  - " / "  + "); unchanged lines are indented past it.
  const marked = block.filter((l) => /^ {2}[+-] /.test(l));
  if (marked.length === 0) refuse("the detailed plan must show the policy diff (no declared property changes is not reviewable)");
  const side = (m: "+" | "-") => marked.filter((l) => l[2] === m).map((l) => l.slice(3));
  return { live: policyDiffSide(side("-"), refuse), planned: policyDiffSide(side("+"), refuse) };
}

/** Alchemy's plan YAML for a statement: sorted keys, `- ` items, a map item's first key on the dash line. */
function planYaml(v: unknown, indent: number): string[] {
  const pad = " ".repeat(indent);
  if (Array.isArray(v)) return v.flatMap((item) => {
    if (item !== null && typeof item === "object") { const [first, ...rest] = planYaml(item, indent + 2); return [`${pad}- ${first!.trimStart()}`, ...rest]; }
    return [`${pad}- ${String(item)}`];
  });
  return Object.keys(v as object).sort().flatMap((k) => {
    const x = (v as Record<string, unknown>)[k];
    return x !== null && typeof x === "object" ? [`${pad}${k}:`, ...planYaml(x, indent + 2)] : [`${pad}${k}: ${String(x)}`];
  });
}

/** Plan YAML quotes some scalars ("*", digit strings); compare values unquoted, line for line. */
const unquoteYaml = (text: string) => text.split("\n").map((l) => l.replace(/^(\s*(?:- )?(?:[^\s"][^"]*?: )?)("(?:[^"\\]|\\.)*")\s*$/, (_, head: string, q: string) => head + JSON.parse(q))).join("\n");

const ANALYSIS_RUNNER_POLICY_RESOURCES = ["transcripts", "transcripts-key"] as const;
const ANALYSIS_RESULT_DENY_SID = "OnlyTheEraserOrAnalysisWorkerDeletesAnalysisResults";
const ERASER_DENY_SID = "OnlyTheEraserDeletes";

function policyArns(text: string, kind: "iam" | "s3"): string[] {
  const clean = unquoteYaml(text);
  const pattern = kind === "iam" ? /arn:aws:iam::[^\s]+/g : /arn:aws:s3:::[^\s]+/g;
  return [...clean.matchAll(pattern)].map((m) => m[0]!);
}

function exactResultDeleteDeny(text: string, indent: number, refuse: (why: string) => never): string[] {
  const principals = policyArns(text, "iam");
  if (principals.length < 2 || new Set(principals).size !== principals.length)
    refuse(`${ANALYSIS_RESULT_DENY_SID} must name a unique eraser plus at least one analysis deleter`);
  const statement = {
    Sid: ANALYSIS_RESULT_DENY_SID,
    Effect: "Deny" as const,
    Principal: "*",
    Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"],
    Resource: [`${transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID).bucketArn}/${ANALYSIS_RESULT_OBJECT_GLOB}`],
    Condition: { ArnNotEquals: { "aws:PrincipalArn": principals } },
  };
  if (unquoteYaml(text) !== planYaml([statement], indent).join("\n"))
    refuse(`${ANALYSIS_RESULT_DENY_SID} must retain the exact reviewed action, result prefix and principal condition`);
  return principals;
}

function exactEraserDeny(text: string, indent: number, refuse: (why: string) => never) {
  const principals = policyArns(text, "iam");
  const resources = policyArns(text, "s3");
  if (principals.length === 0 || resources.length === 0) refuse(`${ERASER_DENY_SID} must name its principals and resources`);
  const not = unquoteYaml(text).includes("\n  NotResource:") || unquoteYaml(text).includes("\n    NotResource:") || unquoteYaml(text).includes("NotResource:");
  const statement = {
    Sid: ERASER_DENY_SID,
    Effect: "Deny" as const,
    Principal: "*",
    Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"],
    ...(not ? { NotResource: resources } : { Resource: resources }),
    Condition: { ArnNotEquals: { "aws:PrincipalArn": principals.length === 1 ? principals[0]! : principals } },
  };
  if (unquoteYaml(text) !== planYaml([statement], indent).join("\n"))
    refuse(`${ERASER_DENY_SID} must retain the exact reviewed delete deny`);
  return { principals, resources, not };
}

function assertSessionAnalysisRunnerGrantDiff(
  block: readonly string[],
  resource: (typeof ANALYSIS_RUNNER_POLICY_RESOURCES)[number],
  add: boolean,
  roleArn: string,
  refuse: (why: string) => never,
) {
  const expected = resource === "transcripts" ? SESSION_ANALYSIS_RUNNER_BUCKET_SIDS : SESSION_ANALYSIS_RUNNER_KEY_SIDS;
  const { live, planned } = policyDiffSides(block, refuse);
  if (live.header !== planned.header) refuse("only policy statements may change");
  const before = add ? live : planned;
  const after = add ? planned : live;
  const added = [...after.bySid.keys()].filter((sid) => !before.bySid.has(sid)).sort();
  const runnerAdded = added.filter((sid) => (expected as readonly string[]).includes(sid)).sort();
  if (JSON.stringify(runnerAdded) !== JSON.stringify([...expected].sort()))
    refuse(`must add all reviewed runner statements; got ${runnerAdded.join(", ") || "(none)"}`);

  const allowedAdded = new Set<string>([...expected, ...(resource === "transcripts" ? [ANALYSIS_RESULT_DENY_SID] : [])]);
  if (added.some((sid) => !allowedAdded.has(sid))) refuse(`unreviewed statement added: ${added.filter((sid) => !allowedAdded.has(sid)).join(", ")}`);
  for (const [sid, text] of before.bySid) {
    if (!after.bySid.has(sid)) refuse(`existing statement ${sid} may not be removed`);
    if (text !== after.bySid.get(sid) && !(resource === "transcripts" && (sid === ERASER_DENY_SID || sid === ANALYSIS_RESULT_DENY_SID)))
      refuse(`existing statement ${sid} must stay byte-identical`);
  }

  const names = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID);
  const wanted = resource === "transcripts"
    ? sessionAnalysisRunnerBucketStatements({ bucketArn: names.bucketArn, roleArn })
    : sessionAnalysisRunnerKeyStatements({ region: TRANSCRIPT_REGION, bucketName: names.bucket, roleArn });
  for (const statement of wanted) {
    const got = after.bySid.get(statement.Sid);
    if (!got || unquoteYaml(got) !== planYaml([statement], after.itemIndent).join("\n"))
      refuse(`${statement.Sid} must be exactly the reviewed statement`);
  }
  if (resource !== "transcripts") return;

  const oldEraser = before.bySid.get(ERASER_DENY_SID);
  const newEraser = after.bySid.get(ERASER_DENY_SID);
  if (!oldEraser || !newEraser) refuse(`${ERASER_DENY_SID} must exist on both sides`);
  const oldEraserShape = exactEraserDeny(oldEraser, before.itemIndent, refuse);
  const newEraserShape = exactEraserDeny(newEraser, after.itemIndent, refuse);
  if (JSON.stringify(oldEraserShape.principals) !== JSON.stringify(newEraserShape.principals))
    refuse(`${ERASER_DENY_SID} principals may not change`);
  const resultArn = `${names.bucketArn}/${ANALYSIS_RESULT_OBJECT_GLOB}`;
  const oldResult = before.bySid.get(ANALYSIS_RESULT_DENY_SID);
  if (!oldResult && oldEraserShape.not && oldEraserShape.resources.includes(resultArn))
    refuse(`${ERASER_DENY_SID} cannot retain the analysis-result carve-out without ${ANALYSIS_RESULT_DENY_SID}`);
  if (!oldEraserShape.not && JSON.stringify(oldEraserShape.resources) !== JSON.stringify([`${names.bucketArn}/*`]))
    refuse(`${ERASER_DENY_SID} Resource must remain exactly the full bucket object scope`);
  const expectedResources = oldEraserShape.not
    ? oldEraserShape.resources.includes(resultArn) ? oldEraserShape.resources : [resultArn, ...oldEraserShape.resources]
    : [resultArn];
  if (!newEraserShape.not || JSON.stringify(newEraserShape.resources) !== JSON.stringify(expectedResources))
    refuse(`${ERASER_DENY_SID} must carve out exactly the analysis-result prefix`);

  const newResult = after.bySid.get(ANALYSIS_RESULT_DENY_SID);
  if (!newResult) refuse(`${ANALYSIS_RESULT_DENY_SID} must exist with the runner enabled`);
  const nextPrincipals = exactResultDeleteDeny(newResult, after.itemIndent, refuse);
  if (nextPrincipals.at(-1) !== roleArn || nextPrincipals.filter((p) => p === roleArn).length !== 1)
    refuse(`${ANALYSIS_RESULT_DENY_SID} must append exactly the runner role`);
  if (oldResult) {
    const priorPrincipals = exactResultDeleteDeny(oldResult, before.itemIndent, refuse);
    if (JSON.stringify(nextPrincipals) !== JSON.stringify([...priorPrincipals, roleArn]))
      refuse(`${ANALYSIS_RESULT_DENY_SID} may add only the runner role`);
  } else {
    // The first result-prefix deny inherits every live delete principal except
    // the rearm sweeper, whose delete grant is deliberately canonical-only.
    // Never derive this trust boundary from the proposed result deny itself.
    const rearmPrincipals = new Set(
      REARM_SWEEPER_BUCKET_SIDS.flatMap((sid) => policyArns(before.bySid.get(sid) ?? "", "iam")),
    );
    if (rearmPrincipals.size > 1) refuse("rearm sweeper statements must name one role");
    const inheritedPrincipals = oldEraserShape.principals.filter((principal) => !rearmPrincipals.has(principal));
    if (inheritedPrincipals[0] !== `arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:user/96bulls/transcript-eraser`)
      refuse(`${ANALYSIS_RESULT_DENY_SID} must retain the transcript eraser`);
    if (JSON.stringify(nextPrincipals) !== JSON.stringify([...inheritedPrincipals, roleArn]))
      refuse(`${ANALYSIS_RESULT_DENY_SID} must inherit the live eraser and GC principals, then append the runner role`);
  }
}

function sessionAnalysisRunnerGrantsPhase(
  operations: ReadonlyMap<string, string>,
  detailedPlanText: string,
  inputRoleArn: unknown,
  refuse: (why: string) => never,
): TranscriptStorePlanPhase | undefined {
  const lines = detailedPlanText.split(/\r?\n/);
  const blocks = new Map(ANALYSIS_RUNNER_POLICY_RESOURCES.map((r) => [r, planResourceBlock(lines, r)]));
  const parsed = new Map<(typeof ANALYSIS_RUNNER_POLICY_RESOURCES)[number], ReturnType<typeof policyDiffSides>>();
  const touched = ANALYSIS_RUNNER_POLICY_RESOURCES.filter((r) => {
    const sids: readonly string[] = r === "transcripts" ? SESSION_ANALYSIS_RUNNER_BUCKET_SIDS : SESSION_ANALYSIS_RUNNER_KEY_SIDS;
    if (!blocks.get(r)!.some((line) => sids.some((sid) => line.includes(`Sid: ${sid}`)))) return false;
    const sides = policyDiffSides(blocks.get(r)!, (why) => refuse(`session analysis runner grants: ${r}: ${why}`));
    parsed.set(r, sides);
    return sids.some((sid) => sides.live.bySid.get(sid) !== sides.planned.bySid.get(sid));
  });
  if (touched.length === 0) return undefined;
  if (touched.length !== ANALYSIS_RUNNER_POLICY_RESOURCES.length || ANALYSIS_RUNNER_POLICY_RESOURCES.some((r) => operations.get(r) !== "update"))
    refuse("session analysis runner grants: bucket and key policies must update together");
  for (const [resource, action] of operations) {
    if (action === "noop" || (ANALYSIS_RUNNER_POLICY_RESOURCES as readonly string[]).includes(resource)) continue;
    const body = planResourceBlock(lines, resource).map((l) => l.trim()).filter(Boolean);
    if (action !== "update" || body.length !== 1 || body[0] !== "no declared property changes")
      refuse(`session analysis runner grants: unrelated resource ${resource}:${action} has a declared change`);
  }

  const directions = touched.map((r) => {
    const { live, planned } = parsed.get(r)!;
    const sids = r === "transcripts" ? SESSION_ANALYSIS_RUNNER_BUCKET_SIDS : SESSION_ANALYSIS_RUNNER_KEY_SIDS;
    const before = sids.filter((sid) => live.bySid.has(sid)).length;
    const after = sids.filter((sid) => planned.bySid.has(sid)).length;
    if (before === 0 && after === sids.length) return true;
    if (before === sids.length && after === 0) return false;
    return refuse(`session analysis runner grants: ${r}: all runner statements must change in one direction`);
  });
  if (new Set(directions).size !== 1) refuse("session analysis runner grants: bucket and key must change in the same direction");
  const add = directions[0]!;
  if (add) {
    try { assertSessionAnalysisRunnerRoleArn(inputRoleArn); }
    catch { return refuse("session analysis runner grants: inputs must name the exact dedicated runner role"); }
  } else if (inputRoleArn !== undefined) refuse("session analysis runner grants: cannot remove grants while the input remains set");
  for (const r of touched)
    assertSessionAnalysisRunnerGrantDiff(blocks.get(r)!, r, add, SESSION_ANALYSIS_RUNNER_ROLE_ARN, (why) => refuse(`session analysis runner grants: ${r}: ${why}`));
  return "session analysis runner grants";
}

/** Returns the role an added grant names (undefined for a revocation). */
function assertWorkerGrantDiff(block: readonly string[], resource: (typeof WORKER_POLICY_RESOURCES)[number], refuse: (why: string) => never): string | undefined {
  const expected: readonly string[] = resource === "transcripts" ? CROSS_ACCOUNT_WORKER_BUCKET_SIDS : CROSS_ACCOUNT_WORKER_KEY_SIDS;
  const { live, planned } = policyDiffSides(block, refuse);
  if (live.header !== planned.header) refuse("only policy statements may change");
  const added = [...planned.bySid.keys()].filter((sid) => !live.bySid.has(sid)).sort();
  const removed = [...live.bySid.keys()].filter((sid) => !planned.bySid.has(sid)).sort();
  for (const [sid, text] of live.bySid) {
    if (planned.bySid.has(sid) ? planned.bySid.get(sid) !== text : !expected.includes(sid)) refuse(`existing statement ${sid} must stay byte-identical`);
  }
  const exact = JSON.stringify([...expected].sort());
  const adds = removed.length === 0 && JSON.stringify(added) === exact;
  const removes = added.length === 0 && JSON.stringify(removed) === exact;
  if (!adds && !removes) refuse(`must add (or, to revoke, remove) exactly ${expected.join(", ")}; adds ${added.join(", ") || "(none)"}, removes ${removed.join(", ") || "(none)"}`);
  if (!adds) return undefined;
  // The added bodies are exactly what the builder makes for the one role they name (srv-writer recovery precedent).
  const principals = new Set(added.map((sid) => [...planned.bySid.get(sid)!.matchAll(/^\s*AWS:\s*(\S+)\s*$/gm)].map((m) => m[1]!)).flat());
  if (principals.size !== 1) refuse("the worker statements must name exactly one role");
  const roleArn = unquoteYaml(`AWS: ${[...principals][0]!}`).slice(5);
  try { assertCrossAccountWorkerRoleArn(roleArn, TRANSCRIPT_ACCOUNT_ID); } catch { refuse("the worker statements must name an exact role in another account"); }
  const n = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID);
  const want = resource === "transcripts"
    ? crossAccountWorkerBucketStatements({ bucketAccountId: TRANSCRIPT_ACCOUNT_ID, bucketArn: n.bucketArn, roleArn })
    : crossAccountWorkerKeyStatements({ bucketAccountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, bucketName: n.bucket, roleArn });
  for (const statement of want) {
    const got = planned.bySid.get(statement.Sid)!;
    if (unquoteYaml(got) !== planYaml([statement], planned.itemIndent).join("\n")) refuse(`${statement.Sid} must be exactly the reviewed statement`);
  }
  return roleArn;
}

/**
 * The rearm sweeper grants phase, the worker grants' shape: everything noop except `transcripts` and/or
 * `transcripts-key` updates, every other statement unchanged, and the only difference that resource's rearm Sids,
 * all of them, added or removed, plus, in the bucket, OnlyTheEraserDeletes gaining (or, revoking, losing) exactly
 * one line: the same role as the last `aws:PrincipalArn` item (denyGainsExactlyTheSweeper). Adds are accepted only
 * when the stage's rearmSweeperRoleArn is set and names the same role, byte-for-byte as rearm-sweeper-policy.ts
 * builds them; removals (the revocation path) only while it is unset. Guards every other phase like the worker grants: a plan that touches a rearm statement is refused unless it
 * is exactly this phase. Undefined when the plan does not touch the rearm statements at all.
 */
function rearmSweeperGrantsPhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, inputRoleArn: unknown, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const lines = detailedPlanText.split(/\r?\n/);
  const say = (r: string) => (why: string): never => refuse(`rearm sweeper grants: ${r}: ${why}`);
  const updated = WORKER_POLICY_RESOURCES.filter((r) => operations.get(r) === "update");
  const touched = updated.filter((r) => {
    const block = planResourceBlock(lines, r);
    if (!block.some((l) => REARM_SID_LINE.test(l))) return false;
    const { live, planned } = policyDiffSides(block, say(r));
    const rearm = (m: Map<string, string>) => [...m].filter(([sid]) => sid.startsWith(REARM_SID_PREFIX)).sort(([a], [b]) => (a < b ? -1 : 1));
    // Rearm statements re-rendered unchanged on both sides (another phase's cascade): not touched.
    return JSON.stringify(rearm(live.bySid)) !== JSON.stringify(rearm(planned.bySid));
  });
  if (touched.length === 0) return undefined;
  const changed = [...operations].filter(([, a]) => a !== "noop");
  if (!changed.every(([r, a]) => (WORKER_POLICY_RESOURCES as readonly string[]).includes(r) && a === "update"))
    return refuse(`rearm sweeper grants must deploy alone (only transcripts and transcripts-key may update): ${changed.map(([r, a]) => `${r}:${a}`).join(", ")}`);
  if (inputRoleArn !== undefined) {
    try { assertRearmSweeperRoleArn(inputRoleArn); } catch { return refuse("rearm sweeper grants: the inputs' rearmSweeperRoleArn is not an exact role ARN"); }
  }
  for (const r of updated) {
    const role = assertRearmSweeperGrantDiff(planResourceBlock(lines, r), r, say(r));
    if (role === undefined) {
      if (inputRoleArn !== undefined) say(r)("removes the rearm statements while transcriptStore.rearmSweeperRoleArn is set");
    } else if (inputRoleArn === undefined) say(r)("adds the rearm statements but transcriptStore.rearmSweeperRoleArn is unset");
    else if (role !== inputRoleArn) say(r)("the rearm statements must name exactly transcriptStore.rearmSweeperRoleArn");
  }
  return "rearm sweeper grants";
}

const REARM_SID_PREFIX = "RearmSweeper";
const REARM_DENY_SID = "OnlyTheEraserDeletes";

/**
 * True when `after` is exactly `before` with one `- <roleArn>` list item inserted right after the last item of
 * its one `aws:PrincipalArn` list. Every other line is compared byte for byte; only the inserted value is
 * unquoted. A single-string `aws:PrincipalArn` (no list) never matches: the stage always has the GC, a list.
 */
function denyGainsExactlyTheSweeper(before: string, after: string, roleArn: string): boolean {
  const b = before.split("\n"), a = after.split("\n");
  const keys = b.flatMap((l, i) => (/^\s*aws:PrincipalArn:\s*$/.test(l) ? [i] : []));
  if (keys.length !== 1 || a.length !== b.length + 1) return false;
  const keyIndent = /^ */.exec(b[keys[0]!]!)![0].length;
  let end = keys[0]! + 1;
  while (end < b.length && /^ */.exec(b[end]!)![0].length > keyIndent && /^\s*- /.test(b[end]!)) end++;
  if (end === keys[0]! + 1) return false;
  const itemPrefix = /^\s*- /.exec(b[end - 1]!)![0];
  const same = (x: readonly string[], y: readonly string[]) => x.length === y.length && x.every((l, i) => l === y[i]);
  return same(a.slice(0, end), b.slice(0, end)) && same(a.slice(end + 1), b.slice(end)) && unquoteYaml(a[end]!) === `${itemPrefix}${roleArn}`;
}
const REARM_SID_LINE = /^ {2}[+-]\s+(?:- )?Sid:\s*RearmSweeper/;

/** Returns the role an added rearm grant names (undefined for a revocation, whose deny line is checked too). */
function assertRearmSweeperGrantDiff(block: readonly string[], resource: (typeof WORKER_POLICY_RESOURCES)[number], refuse: (why: string) => never): string | undefined {
  const expected: readonly string[] = resource === "transcripts" ? REARM_SWEEPER_BUCKET_SIDS : REARM_SWEEPER_KEY_SIDS;
  const { live, planned } = policyDiffSides(block, refuse);
  if (live.header !== planned.header) refuse("only policy statements may change");
  const added = [...planned.bySid.keys()].filter((sid) => !live.bySid.has(sid)).sort();
  const removed = [...live.bySid.keys()].filter((sid) => !planned.bySid.has(sid)).sort();
  // The bucket's eraser-only deny exempts the sweeper too: it changes, by exactly one line, checked below.
  const deny = resource === "transcripts" && live.bySid.has(REARM_DENY_SID) && planned.bySid.has(REARM_DENY_SID) ? REARM_DENY_SID : undefined;
  for (const [sid, text] of live.bySid) {
    if (sid === deny) continue;
    if (planned.bySid.has(sid) ? planned.bySid.get(sid) !== text : !expected.includes(sid)) refuse(`existing statement ${sid} must stay byte-identical`);
  }
  const exact = JSON.stringify([...expected].sort());
  const adds = removed.length === 0 && JSON.stringify(added) === exact;
  const removes = added.length === 0 && JSON.stringify(removed) === exact;
  if (!adds && !removes) refuse(`must add (or, to revoke, remove) exactly ${expected.join(", ")}; adds ${added.join(", ") || "(none)"}, removes ${removed.join(", ") || "(none)"}`);
  // The one role the added (or, revoking, removed) statements name.
  const side = adds ? planned : live;
  const principals = new Set((adds ? added : removed).map((sid) => [...side.bySid.get(sid)!.matchAll(/^\s*AWS:\s*(\S+)\s*$/gm)].map((m) => m[1]!)).flat());
  if (principals.size !== 1) refuse("the rearm statements must name exactly one role");
  const roleArn = unquoteYaml(`AWS: ${[...principals][0]!}`).slice(5);
  try { assertRearmSweeperRoleArn(roleArn); } catch { refuse("the rearm statements must name an exact role"); }
  if (resource === "transcripts") {
    if (deny === undefined) refuse(`${REARM_DENY_SID} must be in the bucket policy on both sides`);
    // Adding, the deny gains exactly the role's list item, last; revoking, it loses exactly that line.
    const [before, after] = adds ? [live.bySid.get(deny)!, planned.bySid.get(deny)!] : [planned.bySid.get(deny)!, live.bySid.get(deny)!];
    if (!denyGainsExactlyTheSweeper(before, after, roleArn))
      refuse(adds
        ? `${REARM_DENY_SID} must change by exactly one added line, the rearm sweeper role as the last aws:PrincipalArn item`
        : `${REARM_DENY_SID} must lose exactly one line, the rearm sweeper role as the last aws:PrincipalArn item`);
  }
  if (!adds) return undefined;
  const n = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID);
  const want = resource === "transcripts"
    ? rearmSweeperBucketStatements({ bucketArn: n.bucketArn, roleArn })
    : [rearmSweeperKeyStatement({ region: TRANSCRIPT_REGION, bucketName: n.bucket, roleArn })];
  for (const statement of want) {
    const got = planned.bySid.get(statement.Sid)!;
    if (unquoteYaml(got) !== planYaml([statement], planned.itemIndent).join("\n")) refuse(`${statement.Sid} must be exactly the reviewed statement`);
  }
  return roleArn;
}

/**
 * The backlog-ops key grants phase: everything noop except `transcripts-key`, whose detailed diff is the live
 * policy (-) and the planned policy (+) where every other statement is unchanged and the only difference is
 * both backlog-ops Sids added (backlogOpsRoles set) or both removed (unset again: the revocation path). The
 * added statements must be byte-for-byte what backlog-ops-key-policy.ts builds for this stage's two exact roles.
 * Like the worker grants it also guards every other phase: a key diff that adds, removes or changes a
 * backlog-ops statement is refused unless it is exactly this phase. Undefined when the plan does not touch them.
 */
function backlogOpsKeyGrantsPhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  if (operations.get("transcripts-key") !== "update") return undefined;
  const say = (why: string): never => refuse(`backlog ops key grants: ${why}`);
  const block = planResourceBlock(detailedPlanText.split(/\r?\n/), "transcripts-key");
  if (!block.some((l) => BACKLOG_OPS_SID_LINE.test(l))) return undefined;
  const { live, planned } = policyDiffSides(block, say);
  const ours = (m: Map<string, string>) => [...m].filter(([sid]) => sid.startsWith(BACKLOG_OPS_SID_PREFIX)).sort(([a], [b]) => (a < b ? -1 : 1));
  // Statements re-rendered unchanged on both sides (another phase's cascade): not touched.
  if (JSON.stringify(ours(live.bySid)) === JSON.stringify(ours(planned.bySid))) return undefined;
  const changed = [...operations].filter(([, a]) => a !== "noop");
  if (!changed.every(([r, a]) => r === "transcripts-key" && a === "update"))
    return refuse(`backlog ops key grants must deploy alone (only transcripts-key may update): ${changed.map(([r, a]) => `${r}:${a}`).join(", ")}`);
  if (live.header !== planned.header) say("only policy statements may change");
  const expected: readonly string[] = BACKLOG_OPS_KEY_SIDS;
  for (const [sid, text] of live.bySid)
    if (planned.bySid.has(sid) ? planned.bySid.get(sid) !== text : !expected.includes(sid)) say(`existing statement ${sid} must stay byte-identical`);
  const added = [...planned.bySid.keys()].filter((sid) => !live.bySid.has(sid)).sort();
  const removed = [...live.bySid.keys()].filter((sid) => !planned.bySid.has(sid)).sort();
  const exact = JSON.stringify([...expected].sort());
  const adds = removed.length === 0 && JSON.stringify(added) === exact;
  const removes = added.length === 0 && JSON.stringify(removed) === exact;
  if (!adds && !removes) say(`must add (or, to revoke, remove) exactly ${expected.join(", ")}; adds ${added.join(", ") || "(none)"}, removes ${removed.join(", ") || "(none)"}`);
  if (adds) {
    // Rebuilt from the stage's exact role names, not from what the plan names.
    const want = backlogOpsKeyStatements({ accountId: TRANSCRIPT_ACCOUNT_ID, stage: TRANSCRIPT_STAGE, region: TRANSCRIPT_REGION, roles: backlogOpsRoleArns(TRANSCRIPT_ACCOUNT_ID, TRANSCRIPT_STAGE) });
    for (const statement of want)
      if (unquoteYaml(planned.bySid.get(statement.Sid)!) !== planYaml([statement], planned.itemIndent).join("\n")) say(`${statement.Sid} must be exactly the reviewed statement`);
  }
  return "backlog ops key grants";
}

/**
 * The inbox bridge grants phase: everything noop except `transcripts` and `transcripts-key`, both updated. The
 * bucket diff changes only the inbox wall (UploadInboxOnlyItsRoles), by exactly one ArnNotEquals entry: this
 * stage's bridge user, added (inboxBridgeUserArn set) or removed (unset again: the revocation path); every other
 * statement is byte-identical. The key diff adds (or removes) exactly the three InboxBridge Sids, byte-for-byte
 * what upload-inbox.ts inboxBridgeKeyStatements builds for that user. Both move in the same direction.
 *
 * It guards every other phase too: a plan that changes the number of bridge entries on the wall, or any
 * InboxBridge key statement, is refused unless it is exactly this phase, so the bridge never rides along in an
 * upload inbox rollout or update. A wall re-rendered with the bridge already on it (the consumer's role-ARN
 * cascade) is not this phase. Undefined when the plan does not touch the bridge.
 */
function inboxBridgeGrantsPhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  const lines = detailedPlanText.split(/\r?\n/);
  const say = (r: string) => (why: string): never => refuse(`inbox bridge grants: ${r}: ${why}`);
  const want = inboxBridgeUserArn(TRANSCRIPT_ACCOUNT_ID, TRANSCRIPT_STAGE);
  const bridgeLines = (text: string | undefined) => (text === undefined ? [] : unquoteYaml(text).split("\n").filter((l) => INBOX_BRIDGE_ENTRY.test(l)));
  const block = (r: string) => (operations.get(r) === "update" ? planResourceBlock(lines, r) : []);
  const bucketBlock = block("transcripts"), keyBlock = block("transcripts-key");
  // Marked (changed) lines only, as the other grant phases: an update that leaves the policy unchanged prints it
  // unmarked, and with the bridge already live that must not be judged here.
  const bucket = bucketBlock.some((l) => /^ {2}[+-] /.test(l) && l.includes("-inbox-bridge")) ? policyDiffSides(bucketBlock, say("transcripts")) : undefined;
  const key = keyBlock.some((l) => INBOX_BRIDGE_SID_LINE.test(l)) ? policyDiffSides(keyBlock, say("transcripts-key")) : undefined;
  const ours = (m: Map<string, string>) => JSON.stringify([...m].filter(([sid]) => sid.startsWith(INBOX_BRIDGE_SID_PREFIX)).sort(([a], [b]) => (a < b ? -1 : 1)));
  const wallLive = bucket?.live.bySid.get(INBOX_WALL_SID), wallPlanned = bucket?.planned.bySid.get(INBOX_WALL_SID);
  const bucketTouched = bucket !== undefined && bridgeLines(wallLive).length !== bridgeLines(wallPlanned).length;
  const keyTouched = key !== undefined && ours(key.live.bySid) !== ours(key.planned.bySid);
  if (!bucketTouched && !keyTouched) return undefined;
  const changed = [...operations].filter(([, a]) => a !== "noop");
  if (!changed.every(([r, a]) => (r === "transcripts" || r === "transcripts-key") && a === "update"))
    return refuse(`inbox bridge grants must deploy alone (only transcripts and transcripts-key may update): ${changed.map(([r, a]) => `${r}:${a}`).join(", ")}`);
  if (!bucketTouched || !keyTouched) return refuse("inbox bridge grants: the wall entry and the key statements change together");

  // Bucket: one wall entry, nothing else.
  const b = bucket!, sayB = say("transcripts");
  if (b.live.header !== b.planned.header) sayB("only policy statements may change");
  if (JSON.stringify([...b.live.bySid.keys()].sort()) !== JSON.stringify([...b.planned.bySid.keys()].sort())) sayB("no statement may be added or removed");
  for (const [sid, text] of b.live.bySid) if (sid !== INBOX_WALL_SID && b.planned.bySid.get(sid) !== text) sayB(`existing statement ${sid} must stay byte-identical`);
  const liveWall = unquoteYaml(wallLive!).split("\n"), plannedWall = unquoteYaml(wallPlanned!).split("\n");
  const adds = bridgeLines(wallLive).length === 0 && bridgeLines(wallPlanned).length === 1;
  const removes = bridgeLines(wallLive).length === 1 && bridgeLines(wallPlanned).length === 0;
  if (!adds && !removes) sayB("the wall must gain (or, to revoke, lose) exactly one bridge entry");
  const [longer, shorter] = adds ? [plannedWall, liveWall] : [liveWall, plannedWall];
  const entry = longer.find((l) => INBOX_BRIDGE_ENTRY.test(l))!;
  if (entry.trim() !== `- ${want}`) sayB(`the bridge entry must be exactly ${want}`);
  if (JSON.stringify(longer.filter((l) => l !== entry)) !== JSON.stringify(shorter)) sayB(`${INBOX_WALL_SID} may change only by the bridge entry`);

  // Key: exactly the three statements, in the same direction.
  const k = key!, sayK = say("transcripts-key");
  if (k.live.header !== k.planned.header) sayK("only policy statements may change");
  const expected: readonly string[] = INBOX_BRIDGE_KEY_SIDS;
  for (const [sid, text] of k.live.bySid)
    if (k.planned.bySid.has(sid) ? k.planned.bySid.get(sid) !== text : !expected.includes(sid)) sayK(`existing statement ${sid} must stay byte-identical`);
  const added = [...k.planned.bySid.keys()].filter((sid) => !k.live.bySid.has(sid)).sort();
  const removed = [...k.live.bySid.keys()].filter((sid) => !k.planned.bySid.has(sid)).sort();
  const exact = JSON.stringify([...expected].sort());
  const keyAdds = removed.length === 0 && JSON.stringify(added) === exact;
  const keyRemoves = added.length === 0 && JSON.stringify(removed) === exact;
  if (!(adds ? keyAdds : keyRemoves)) sayK(`must ${adds ? "add" : "remove"} exactly ${expected.join(", ")} with the wall entry; adds ${added.join(", ") || "(none)"}, removes ${removed.join(", ") || "(none)"}`);
  if (adds) {
    const n = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID);
    for (const statement of inboxBridgeKeyStatements({ accountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, bucketName: n.bucket, inboxBridgeArn: want }))
      if (unquoteYaml(k.planned.bySid.get(statement.Sid)!) !== planYaml([statement], k.planned.itemIndent).join("\n")) sayK(`${statement.Sid} must be exactly the reviewed statement`);
  }
  return "inbox bridge grants";
}

const INBOX_WALL_SID = "UploadInboxOnlyItsRoles";
const INBOX_BRIDGE_SID_PREFIX = "InboxBridge";
const INBOX_BRIDGE_SID_LINE = /^ {2}[+-]\s+(?:- )?Sid:\s*InboxBridge/;
/** Any stage's or account's bridge user in a list entry: the guard counts them all, the check then pins this stage's. */
const INBOX_BRIDGE_ENTRY = /^\s*(?:[+-]\s+)?- arn:aws:iam::\d{12}:user\/96bulls-[a-z0-9-]+-inbox-bridge\s*$/;

/**
 * The upload inbox lifecycle phase (decision 0004; upload-inbox.ts uploadInboxLifecycleRule; transcriptStore
 * .uploadInboxLifecycle). The transcripts bucket's `lifecycleRules` gain the inbox rule (or move an earlier version
 * of it to the current one): the planned rules must be exactly transcriptLifecycleRules({ uploadInbox: true }), and
 * the live side exactly the three bucket-wide rules, in place, with at most an earlier inbox rule after them.
 *
 * Consumer first, enforced: the phase deploys alone (everything else noop, `lifecycleRules` the only changed property
 * of `transcripts`), never inside the upload inbox rollout or an update, and the capture's state snapshot must show
 * the upload-admission consumer applied with the read deadline in its environment
 * (UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS_VAR = the deadline in days, which the handler refuses to run against if it
 * disagrees with its own). So the lifecycle can never reach an object a deployed consumer would still promote. The
 * deploy has no snapshot; it is bound to the capture's state by the capture's version digest (capture-verify.ts).
 *
 * Removing the rule is never a phase (the planned side must carry it). Undefined when no changed line of the
 * transcripts block names the inbox rule.
 */
function uploadInboxLifecyclePhase(operations: ReadonlyMap<string, string>, detailedPlanText: string, stateSnapshotText: string | undefined, refuse: (why: string) => never): TranscriptStorePlanPhase | undefined {
  if (operations.get("transcripts") !== "update") return undefined;
  const block = planResourceBlock(detailedPlanText.split(/\r?\n/), "transcripts");
  if (!block.some((l) => /^ {2}[+-] /.test(l) && l.includes(UPLOAD_INBOX_LIFECYCLE_RULE_ID))) return undefined;
  const say = (why: string): never => refuse(`upload inbox lifecycle: ${why}`);
  const live = changedProperties(block, "-", say), planned = changedProperties(block, "+", say);
  const liveRules = live.properties.get("lifecycleRules"), plannedRules = planned.properties.get("lifecycleRules");
  if (liveRules === undefined || plannedRules === undefined) return say("the detailed plan must show the lifecycleRules diff on both sides");
  const render = (rules: unknown[], indent: number) => [`${" ".repeat(indent)}lifecycleRules:`, ...planYaml(rules, indent + 2)].join("\n");
  const withInbox = transcriptLifecycleRules({ uploadInbox: true }), base = transcriptLifecycleRules();
  if (unquoteYaml(plannedRules) !== render(withInbox, planned.indent))
    say(`the planned lifecycle rules must be exactly the three bucket-wide rules and ${UPLOAD_INBOX_LIFECYCLE_RULE_ID} as built (removing or changing it otherwise is not a phase)`);
  const liveText = unquoteYaml(liveRules);
  if (liveText === render(withInbox, live.indent)) return undefined;
  const baseText = render(base, live.indent);
  // The live rules: the three bucket-wide ones, byte-identical and first, then nothing or one earlier inbox rule.
  const item = `${" ".repeat(live.indent + 2)}- `;
  const earlier = liveText.startsWith(`${baseText}\n`) ? liveText.slice(baseText.length + 1).split("\n") : undefined;
  const earlierInbox = earlier !== undefined && earlier[0]!.startsWith(item) && earlier.slice(1).every((l) => !l.startsWith(item)) &&
    earlier.some((l) => l.trim() === `ID: ${UPLOAD_INBOX_LIFECYCLE_RULE_ID}` || l.trim() === `- ID: ${UPLOAD_INBOX_LIFECYCLE_RULE_ID}`);
  if (liveText !== baseText && !earlierInbox) say("the bucket-wide lifecycle rules must stay byte-identical and in place");
  const changes = () => [...operations].filter(([, a]) => a !== "noop").map(([r, a]) => `${r}:${a}`).join(", ");
  if ([...UPLOAD_INBOX_RESOURCES, PRESIGN_ISSUER_RESOURCE].some((r) => (operations.get(r) ?? "noop") !== "noop"))
    say(`the lifecycle rule follows a deployed consumer: never inside the upload inbox rollout or an update (deploy those first): ${changes()}`);
  if ([...operations].some(([r, a]) => r !== "transcripts" && a !== "noop")) say(`must deploy alone (only transcripts may update): ${changes()}`);
  if (live.properties.size !== 1 || planned.properties.size !== 1) say("lifecycleRules must be the only changed property of transcripts");
  if (stateSnapshotText !== undefined) assertConsumerCarriesReadDeadline(stateSnapshotText, say);
  return "upload inbox lifecycle";
}

/** The capture's state has the upload-admission consumer applied (created/updated) with the read deadline in its env. */
function assertConsumerCarriesReadDeadline(stateSnapshotText: string, refuse: (why: string) => never): void {
  let objects: Array<{ key: string; text: string }>;
  try {
    objects = (JSON.parse(stateSnapshotText) as { objects: Array<{ key: string; text: string }> }).objects ?? [];
  } catch {
    return refuse("the state snapshot is not valid JSON");
  }
  const hits = objects.filter((o) => o.key === `${alchemyStatePrefix(TRANSCRIPT_STAGE)}/upload-admission.json`);
  if (hits.length !== 1) return refuse(`consumer first: the state snapshot has ${hits.length} upload-admission records (deploy the consumer with the read deadline first)`);
  let fn: { status?: unknown; props?: { env?: Record<string, unknown> } };
  try {
    fn = JSON.parse(hits[0]!.text) as typeof fn;
  } catch {
    return refuse("the upload-admission state record is not valid JSON");
  }
  if (fn.status !== "created" && fn.status !== "updated") refuse("consumer first: upload-admission is not applied in state (created or updated)");
  if (fn.props?.env?.[UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS_VAR] !== UPLOAD_INBOX_READ_DEADLINE_DAYS)
    refuse(`consumer first: the applied upload-admission consumer does not carry the read deadline (${UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS_VAR}=${UPLOAD_INBOX_READ_DEADLINE_DAYS}); deploy it (upload inbox update) and verify it live first`);
}

/** One side of a resource block's changed lines, split by top-level property (name -> its lines, header included). */
function changedProperties(block: readonly string[], m: "+" | "-", refuse: (why: string) => never): { indent: number; properties: Map<string, string> } {
  // Alchemy prints a property at 4 spaces unmarked, and "  - " / "  + " plus 2 spaces when it changed; a nested
  // change under an unmarked property marks only the nested lines. Each changed line belongs to the top-level
  // property above it, marked or not, so a change nested in another property never joins the one before it.
  const properties = new Map<string, string[]>();
  let current: string | undefined;
  for (const l of block) {
    const marked = /^ {2}[+-] /.test(l);
    const normal = marked ? l.slice(4) : l.slice(2);
    if (/^ {2}\S/.test(normal)) {
      current = /^ {2}([A-Za-z][A-Za-z0-9]*):/.exec(normal)?.[1];
      if (current === undefined) return refuse("the diff has an unparseable property");
      if (marked && l[2] === m && properties.has(current)) return refuse(`the diff repeats ${current}`);
    }
    if (!marked || l[2] !== m) continue;
    if (current === undefined) return refuse("the diff has a changed line outside any property");
    properties.set(current, [...(properties.get(current) ?? []), l.slice(3)]);
  }
  if (properties.size === 0) return refuse(`the ${m === "-" ? "live" : "planned"} side of the diff is empty`);
  // The changed lines' indent: a property header printed as changed sits at 3 once its marker is cut.
  return { indent: 3, properties: new Map([...properties].map(([k, v]) => [k, v.join("\n")])) };
}

const BACKLOG_OPS_SID_PREFIX = "BacklogOps";
const BACKLOG_OPS_SID_LINE = /^ {2}[+-]\s+(?:- )?Sid:\s*BacklogOps/;

/**
 * The resources whose policies name the session pipeline's execution role. A pipeline
 * update (any change to the function) re-plans the function's `roleArn` output as
 * `(known after apply)`: Alchemy's Lambda provider keeps `roleName` stable but not
 * `roleArn`. So every one of them shows an update in which the role's ARN becomes
 * `(known after apply)`, though the role, and so the ARN, does not change.
 */
export const ROLE_GRANT_RESOURCES = ["session-events", "session-pipeline-secret", "session-reconcile-continue", "transcripts", "transcripts-key"] as const;
const KNOWN_AFTER_APPLY = "(known after apply)";
/** The two keys that hold the role ARN: a policy statement's `Principal.AWS`, and the permission's `principal`. */
const ROLE_ARN_LINE = /^(\s*(?:AWS|principal): )(.*)$/;
/**
 * The upload consumer's role also appears as an `aws:PrincipalArn` condition value (the inbox wall and the
 * consumer's bucket deny), as a scalar or as one item of a list. Any other rendering refuses (fail closed).
 */
const UPLOAD_ROLE_ARN_LINE = /^(\s*(?:AWS|principal|aws:PrincipalArn): |\s*- )(arn:aws:iam::\d{12}:role\/[A-Za-z0-9_+=,.@\/-]+)$/;

/** One resource's lines in a detailed plan, between its `[resource] action` line and the next. */
function detailedBlock(lines: readonly string[], resource: string): string[] {
  const start = lines.findIndex((line) => line.trim() === `[${resource}] update`);
  if (start < 0) return [];
  const rest = lines.slice(start + 1);
  const end = rest.findIndex((line) => /^\s*\[[^\]]+\]\s+\S+\s*$/.test(line));
  return end < 0 ? rest : rest.slice(0, end);
}

type SrvWriterStatementLine = { index: number; value: string };
type SrvWriterStatementShape = { sid: string; effect: string; actions: string[]; resources: SrvWriterStatementLine[] };

/** The srv-writer update's rendered old (`  - `) and new (`  + `) policy lines, from Alchemy's native diff. */
function srvWriterPolicyDiffSides(detailedPlanText: string, label: string, refuse: (why: string) => never): { oldLines: string[]; newLines: string[] } {
  const block = detailedBlock(detailedPlanText.split(/\r?\n/), "transcript-srv-writer");
  const marked = block.map((line, index) => {
    const change = /^  ([+-]) (.*)$/.exec(line);
    return change ? { index, kind: change[1]!, payload: change[2]! } : undefined;
  }).filter((entry): entry is { index: number; kind: string; payload: string } => entry !== undefined);
  const oldLines = marked.filter(({ kind }) => kind === "-").map(({ payload }) => payload);
  const newLines = marked.filter(({ kind }) => kind === "+").map(({ payload }) => payload);
  if (oldLines.length === 0 || newLines.length === 0)
    refuse(`${label}: expected Alchemy's native old/new policy statement diff`);
  return { oldLines, newLines };
}

/** One side's statements: each one's direct Sid, Effect, Action values and Resource values (with their line indexes). */
function parseSrvWriterStatements(lines: string[], side: "old" | "new", label: string, refuse: (why: string) => never): SrvWriterStatementShape[] {
  const indent = (line: string) => line.search(/\S|$/);
  const starts = lines.map((line, index) => {
    const action = /^(\s*)-\s+Action:\s*$/.exec(line);
    return action ? { index, indent: action[1]!.length } : undefined;
  }).filter((entry): entry is { index: number; indent: number } => entry !== undefined);
  const statementIndent = Math.min(...starts.map(({ indent: width }) => width));
  if (!Number.isFinite(statementIndent)) refuse(`${label}: ${side} policy has no native Statement array`);
  if (starts.some(({ indent: width }) => width !== statementIndent))
    refuse(`${label}: ${side} policy has a nested Action masquerading as a statement`);
  const propertyIndent = statementIndent + 2;
  const statements = starts.map((start, ordinal): SrvWriterStatementShape => {
    const end = starts[ordinal + 1]?.index ?? lines.length;
    const body = lines.slice(start.index, end).map((line, offset) => ({ line, index: start.index + offset }));
    const direct = (pattern: RegExp) => body.filter(({ line }) => indent(line) === propertyIndent && pattern.test(line));
    const sidFields = body.filter(({ line }) => /^\s*Sid:\s+/.test(line));
    if (sidFields.some(({ line }) => indent(line) !== propertyIndent))
      refuse(`${label}: ${side} policy has a nested Sid field`);
    const sids = direct(/^\s*Sid:\s+([A-Za-z][A-Za-z0-9]*)\s*$/);
    if (sids.length !== 1) refuse(`${label}: ${side} statement must have exactly one direct Sid`);
    const sid = /^\s*Sid:\s+([A-Za-z][A-Za-z0-9]*)\s*$/.exec(sids[0]!.line)![1]!;
    const effects = direct(/^\s*Effect:\s+(Allow|Deny)\s*$/);
    if (effects.length !== 1) refuse(`${label}: ${side} ${sid} must have exactly one direct Effect`);
    const effect = /^\s*Effect:\s+(Allow|Deny)\s*$/.exec(effects[0]!.line)![1]!;
    const actionEndOffset = lines.slice(start.index + 1, end).findIndex((line) => indent(line) <= propertyIndent);
    const actionEnd = actionEndOffset < 0 ? end : start.index + 1 + actionEndOffset;
    const actions = lines.slice(start.index + 1, actionEnd)
      .filter((line) => indent(line) === propertyIndent + 2)
      .map((line) => /^\s*-\s+(\S+)\s*$/.exec(line)?.[1])
      .filter((value): value is string => value !== undefined);
    if (actions.length === 0) refuse(`${label}: ${side} ${sid} has no direct Action values`);
    const resources = direct(/^\s*Resource:\s*$/);
    if (resources.length !== 1) refuse(`${label}: ${side} ${sid} must have exactly one direct Resource`);
    const resourceStart = resources[0]!.index;
    const resourceEndOffset = lines.slice(resourceStart + 1, end).findIndex((line) => indent(line) <= propertyIndent);
    const resourceEnd = resourceEndOffset < 0 ? end : resourceStart + 1 + resourceEndOffset;
    const resourceValues = lines.slice(resourceStart + 1, resourceEnd).map((line, offset) => ({ line, index: resourceStart + 1 + offset }))
      .filter(({ line }) => indent(line) === propertyIndent + 2)
      .map(({ line, index }) => ({ index, value: /^\s*-\s+(\S+)\s*$/.exec(line)?.[1] }))
      .filter((entry): entry is SrvWriterStatementLine => entry.value !== undefined);
    if (resourceValues.length === 0) refuse(`${label}: ${side} ${sid} has no direct Resource values`);
    return { sid, effect, actions, resources: resourceValues };
  });
  if (new Set(statements.map(({ sid }) => sid)).size !== statements.length)
    refuse(`${label}: ${side} policy statement Sids must be unique`);
  return statements;
}

/**
 * A lone srv-writer policy update is one of two reviewed changes, each judged alone and exactly. The dormant-to-enabled
 * inbox expansion always appends the fixed candidate root, so a diff whose new side names that root more often than its
 * old side is the inbox expansion (assertSrvWriterInboxPolicyDiff, unchanged). Every other srv-writer update is held to
 * the fence-authority marker read (assertSrvWriterMarkerReadDiff), which admits one appended resource and nothing else.
 */
function srvWriterPolicyUpdatePhase(detailedPlanText: string, refuse: (why: string) => never): "srv-writer inbox policy update" | "srv-writer marker read update" {
  const lines = detailedBlock(detailedPlanText.split(/\r?\n/), "transcript-srv-writer");
  const candidate = `${transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID).bucketArn}/${INBOX_CANDIDATE_KEY_ROOT}/*`;
  const mentions = (mark: "+" | "-") => lines.filter((line) => line.startsWith(`  ${mark} `) && line.includes(candidate)).length;
  if (mentions("+") > mentions("-")) {
    assertSrvWriterInboxPolicyDiff(detailedPlanText, refuse);
    assertSrvWriterPlannedPoliciesFit(detailedPlanText, "srv-writer inbox policy update", refuse);
    return "srv-writer inbox policy update";
  }
  assertSrvWriterMarkerReadDiff(detailedPlanText, refuse);
  assertSrvWriterPlannedPoliciesFit(detailedPlanText, "srv-writer marker read update", refuse);
  return "srv-writer marker read update";
}

/**
 * The planned srv-writer user's inline policies must fit IAM's user cap (assertSrvWriterInlinePoliciesFit). The
 * planned side of the user's update block is every unchanged context line plus every `+` line; it is parsed back
 * (parsePlanYaml) and read as the user's declared props: `properties.inlinePolicies`, a non-empty map, and every entry
 * in it, changed or not, is sized. An entry is a structured policy document (a mapping of Version, Statement and
 * optionally Id; isResolvedIdentityPolicyDocument), or that document as JSON text (parsed, then sized as the larger of
 * its compact JSON and its own text without whitespace). Anything else refuses as `srv_writer_policy_unparsed`: text
 * the parser does not know, a missing or empty map, an opaque or non-JSON entry, a statement outside the strict shape,
 * and any unknown plan value inside a document. Other properties are ignored: only inlinePolicies is sized, and a
 * Statement elsewhere is never counted. A size that cannot be computed is not admitted.
 */
function assertSrvWriterPlannedPoliciesFit(detailedPlanText: string, label: string, refuse: (why: string) => never): void {
  const say = (why: string): never => refuse(`${label}: ${why}`);
  const planned: string[] = [];
  for (const line of detailedBlock(detailedPlanText.split(/\r?\n/), "transcript-srv-writer")) {
    if (line.trim() === "") continue;
    const marked = /^  ([+-]) (.*)$/.exec(line);
    if (marked) { if (marked[1] === "+") planned.push(marked[2]!); continue; }
    if (!line.startsWith("  ")) say("srv_writer_policy_unparsed: an unmarked line outside the rendered properties");
    planned.push(line.slice(2));
  }
  const unparsed = (why: string): never => say(`srv_writer_policy_unparsed: ${why}`);
  const tree = parsePlanYaml(planned, unparsed);
  const isMap = (value: unknown): value is { [key: string]: PlanYaml } => value !== null && typeof value === "object" && !Array.isArray(value);
  if (!isMap(tree) || JSON.stringify(Object.keys(tree)) !== JSON.stringify(["properties"]) || !isMap(tree.properties))
    unparsed("the user's update block is not one properties mapping");
  const properties = (tree as { properties: { [key: string]: PlanYaml } }).properties;
  const policies = properties.inlinePolicies;
  if (!isMap(policies) || Object.keys(policies).length === 0) return unparsed("no inlinePolicies map on the planned user");
  // Only inlinePolicies counts toward the cap: every other property (tags, path, a key or value named Statement) is
  // ignored, never sized and never taken as a policy.
  let total = 0;
  for (const [name, entry] of Object.entries(policies)) {
    if (typeof entry === "string") {
      let parsed: unknown;
      try { parsed = JSON.parse(entry); } catch { return unparsed(`inline policy ${JSON.stringify(name)} is not JSON`); }
      if (!isResolvedIdentityPolicyDocument(parsed)) unparsed(`inline policy ${JSON.stringify(name)} is not a policy document`);
      total += Math.max(iamPolicyChars(parsed), entry.replace(/\s/g, "").length);
    } else if (isResolvedIdentityPolicyDocument(entry)) {
      total += iamPolicyChars(entry);
    } else {
      unparsed(`inline policy ${JSON.stringify(name)} is not a policy document`);
    }
  }
  assertSrvWriterPolicyCharsFit(total, say);
}

/**
 * The values Alchemy's plan renderer (alchemy/Cli/PropertyDiff toYamlDisplayValue) prints in place of a value it does
 * not know at plan time: a secret, an output, an effect or function, undefined, non-plain data, a cycle. A document
 * holding one has an unknown real size, so it is never sized.
 */
const PLAN_UNKNOWN_MARKERS = ["(redacted)", "(known after apply)", "(computed)", "(undefined)", "(opaque)", "(circular)"] as const;

/**
 * A fully resolved IAM identity policy document, typed strictly: Version ("2012-10-17" or "2008-10-17"), optional Id,
 * and Statement, a non-empty list of statements, each with exactly the keys Effect (Allow | Deny), Action or NotAction,
 * Resource or NotResource, and optionally Sid and Condition. Action, NotAction, Resource and NotResource are a string or
 * a non-empty list of strings; Condition maps operators to maps of keys to a string, number or boolean, or a non-empty
 * list of them. No Principal (an identity policy names none), nothing else, and no string anywhere carrying a plan
 * renderer's unknown marker (PLAN_UNKNOWN_MARKERS).
 */
function isResolvedIdentityPolicyDocument(value: unknown): boolean {
  const isMap = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
  const resolved = (v: string) => !PLAN_UNKNOWN_MARKERS.some((marker) => v.includes(marker));
  const text = (v: unknown): v is string => typeof v === "string" && v !== "" && resolved(v);
  const texts = (v: unknown) => text(v) || (Array.isArray(v) && v.length > 0 && v.every(text));
  const conditionScalar = (v: unknown) => text(v) || typeof v === "boolean" || (typeof v === "number" && Number.isFinite(v));
  const onlyKeys = (v: Record<string, unknown>, allowed: readonly string[]) => Object.keys(v).every((key) => allowed.includes(key));
  const exactlyOne = (v: Record<string, unknown>, a: string, b: string) => Object.hasOwn(v, a) !== Object.hasOwn(v, b);
  const condition = (v: unknown) => isMap(v) && Object.keys(v).length > 0 && Object.entries(v).every(([operator, keys]) =>
    resolved(operator) && isMap(keys) && Object.keys(keys).length > 0 && Object.entries(keys).every(([key, values]) =>
      resolved(key) && (conditionScalar(values) || (Array.isArray(values) && values.length > 0 && values.every(conditionScalar)))));
  const statement = (v: unknown) => isMap(v)
    && onlyKeys(v, ["Sid", "Effect", "Action", "NotAction", "Resource", "NotResource", "Condition"])
    && (v.Effect === "Allow" || v.Effect === "Deny")
    && exactlyOne(v, "Action", "NotAction") && texts(v.Action ?? v.NotAction)
    && exactlyOne(v, "Resource", "NotResource") && texts(v.Resource ?? v.NotResource)
    && (!Object.hasOwn(v, "Sid") || (typeof v.Sid === "string" && /^[A-Za-z0-9]*$/.test(v.Sid)))
    && (!Object.hasOwn(v, "Condition") || condition(v.Condition));
  return isMap(value)
    && onlyKeys(value, ["Version", "Id", "Statement"])
    && (value.Version === "2012-10-17" || value.Version === "2008-10-17")
    && (!Object.hasOwn(value, "Id") || text(value.Id))
    && Array.isArray(value.Statement) && value.Statement.length > 0 && value.Statement.every(statement);
}

type PlanYaml = string | number | boolean | null | PlanYaml[] | { [key: string]: PlanYaml };

/**
 * The block YAML Alchemy renders in a detailed plan (yaml `stringify`, lineWidth 0: block mappings and sequences,
 * plain, single- and double-quoted scalars, `[]` and `{}`), parsed back with the YAML 1.2 core schema. Anything else
 * (flow collections with content, block scalars, anchors, aliases, tags, comments, tabs, duplicate keys) refuses.
 */
function parsePlanYaml(source: readonly string[], refuse: (why: string) => never): PlanYaml {
  const lines = source.map((text) => {
    if (/\t/.test(text)) refuse("tab");
    const indent = text.search(/\S/);
    return { indent, content: text.slice(indent) };
  });
  if (lines.length === 0) refuse("empty document");
  const isSeq = (content: string) => content === "-" || content.startsWith("- ");
  const scalar = (text: string): PlanYaml => {
    if (text.startsWith("\"")) {
      if (!/^"(?:[^"\\]|\\.)*"$/.test(text)) refuse("unterminated double-quoted scalar");
      try { return JSON.parse(text) as string; } catch { return refuse("double-quoted scalar"); }
    }
    if (text.startsWith("'")) {
      const quoted = /^'((?:[^']|'')*)'$/.exec(text);
      if (!quoted) refuse("unterminated single-quoted scalar");
      return quoted![1]!.replace(/''/g, "'");
    }
    if (text === "[]") return [];
    if (text === "{}") return {};
    if (/^[[\]{}&*!|>%@`#,?]/.test(text) || / #/.test(text) || text.startsWith(": ")) refuse("unsupported scalar");
    if (/^(?:~|null|Null|NULL)$/.test(text)) return null;
    if (/^(?:true|True|TRUE)$/.test(text)) return true;
    if (/^(?:false|False|FALSE)$/.test(text)) return false;
    if (/^[-+]?[0-9]+$/.test(text) || /^[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?$/.test(text)) return Number(text);
    if (/^(?:0o[0-7]+|0x[0-9a-fA-F]+|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$/.test(text)) refuse("unsupported number");
    return text;
  };
  /** `key: value` or `key:`; undefined when the text is not a mapping entry. */
  const entry = (text: string): { key: string; value?: string } | undefined => {
    let key: string, rest: string;
    if (text.startsWith("\"")) {
      const m = /^("(?:[^"\\]|\\.)*"):(.*)$/.exec(text);
      if (!m) return undefined;
      try { key = JSON.parse(m[1]!) as string; } catch { return refuse("double-quoted key"); }
      rest = m[2]!;
    } else if (text.startsWith("'")) {
      const m = /^'((?:[^']|'')*)':(.*)$/.exec(text);
      if (!m) return undefined;
      key = m[1]!.replace(/''/g, "'"); rest = m[2]!;
    } else {
      const at = text.indexOf(": ");
      if (at >= 0) { key = text.slice(0, at); rest = text.slice(at + 1); }
      else if (text.endsWith(":")) { key = text.slice(0, -1); rest = ""; }
      else return undefined;
      if (key === "" || /^[-?:,[\]{}#&*!|>'"%@`]/.test(key)) refuse("unsupported key");
    }
    if (rest !== "" && !rest.startsWith(" ")) return undefined;
    const value = rest.trim();
    return value === "" ? { key } : { key, value };
  };
  let i = 0;
  const node = (indent: number): PlanYaml => {
    if (i >= lines.length || lines[i]!.indent !== indent) refuse("indentation");
    return isSeq(lines[i]!.content) ? seq(indent) : map(indent);
  };
  const seq = (indent: number): PlanYaml[] => {
    const items: PlanYaml[] = [];
    while (i < lines.length && lines[i]!.indent === indent && isSeq(lines[i]!.content)) {
      const rest = lines[i]!.content === "-" ? "" : lines[i]!.content.slice(2).replace(/^ +/, "");
      const inner = indent + (lines[i]!.content.length - lines[i]!.content.slice(1).trimStart().length);
      if (rest === "") {
        i++;
        if (i < lines.length && lines[i]!.indent > indent) items.push(node(lines[i]!.indent));
        else items.push(null);
      } else if (isSeq(rest) || entry(rest)) {
        lines[i] = { indent: inner, content: rest };
        items.push(node(inner));
      } else {
        items.push(scalar(rest));
        i++;
      }
    }
    if (i < lines.length && lines[i]!.indent > indent) refuse("indentation");
    return items;
  };
  const map = (indent: number): { [key: string]: PlanYaml } => {
    const out: { [key: string]: PlanYaml } = {};
    while (i < lines.length && lines[i]!.indent === indent && !isSeq(lines[i]!.content)) {
      const e = entry(lines[i]!.content);
      if (!e) return refuse("not a mapping entry");
      if (Object.hasOwn(out, e.key) || e.key === "__proto__") refuse("duplicate or reserved key");
      i++;
      let value: PlanYaml;
      if (e.value !== undefined) value = scalar(e.value);
      else if (i < lines.length && (lines[i]!.indent > indent || (lines[i]!.indent === indent && isSeq(lines[i]!.content)))) value = node(lines[i]!.indent);
      else value = null;
      Object.defineProperty(out, e.key, { value, enumerable: true, writable: true, configurable: true });
    }
    if (i < lines.length && lines[i]!.indent > indent) refuse("indentation");
    return out;
  };
  const root = node(lines[0]!.indent);
  if (i !== lines.length) refuse("trailing content");
  return root;
}

/**
 * The one permitted srv-writer policy expansion. The rendered diff must add the
 * same reviewed authority and candidate object ARNs once to Get and once to
 * Put, without removing or changing any other property/action/condition.
 * ReadLiveObjects' baseline carries the fence-authority markers (srvWriterReadObjects):
 * the marker read lands first, alone (assertSrvWriterMarkerReadDiff).
 */
function assertSrvWriterInboxPolicyDiff(detailedPlanText: string, refuse: (why: string) => never): void {
  const label = "srv-writer inbox policy update";
  const { oldLines, newLines } = srvWriterPolicyDiffSides(detailedPlanText, label, refuse);
  const oldStatements = parseSrvWriterStatements(oldLines, "old", label, refuse);
  const newStatements = parseSrvWriterStatements(newLines, "new", label, refuse);
  const one = (statements: SrvWriterStatementShape[], sid: string, side: "old" | "new") => {
    const matches = statements.filter((statement) => statement.sid === sid);
    if (matches.length !== 1) refuse(`${label}: expected exactly one ${side} ${sid} statement`);
    return matches[0]!;
  };

  const bucketArn = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID).bucketArn;
  const addedResourceIndexes = new Set<number>();
  let authority: string | undefined;
  const verifyTarget = (sid: string, action: string, baseline: readonly string[]) => {
    const oldStatement = one(oldStatements, sid, "old");
    const newStatement = one(newStatements, sid, "new");
    if (oldStatement.effect !== "Allow" || newStatement.effect !== "Allow")
      refuse(`${label}: ${sid} must remain Effect Allow`);
    if (oldStatement.actions.length !== 1 || oldStatement.actions[0] !== action || newStatement.actions.length !== 1 || newStatement.actions[0] !== action)
      refuse(`${label}: ${sid} must remain exactly action ${action}`);
    const oldResources = oldStatement.resources.map(({ value }) => value);
    const newResources = newStatement.resources.map(({ value }) => value);
    if (JSON.stringify(oldResources) !== JSON.stringify(baseline))
      refuse(`${label}: old ${sid} resources do not match the dormant srv-writer baseline`);
    if (newResources.length !== baseline.length + 2 || JSON.stringify(newResources.slice(0, baseline.length)) !== JSON.stringify(baseline))
      refuse(`${label}: new ${sid} must append exactly authority and candidate resources`);
    const nextAuthority = newResources[baseline.length]!;
    const candidate = newResources[baseline.length + 1]!;
    if (candidate !== `${bucketArn}/${INBOX_CANDIDATE_KEY_ROOT}/*`)
      refuse(`${label}: ${sid} must append the fixed candidate resource last`);
    if (authority !== undefined && authority !== nextAuthority)
      refuse(`${label}: read and write must append the same authority resource`);
    authority = nextAuthority;
    addedResourceIndexes.add(newStatement.resources[baseline.length]!.index);
    addedResourceIndexes.add(newStatement.resources[baseline.length + 1]!.index);
  };
  verifyTarget("ReadLiveObjects", "s3:GetObject", srvWriterReadObjects(bucketArn));
  verifyTarget("WriteLiveObjectsSseKmsOnly", "s3:PutObject", srvWriterObjects(bucketArn));
  if (addedResourceIndexes.size !== 4)
    refuse(`${label}: expected exactly four appended resource lines`);
  const newWithoutAdditions = newLines.filter((_, index) => !addedResourceIndexes.has(index));
  if (JSON.stringify(newWithoutAdditions) !== JSON.stringify(oldLines))
    refuse(`${label}: the policy changes more than the four reviewed Resource additions`);
  const prefix = `${bucketArn}/`;
  const line = authority ?? "";
  if (!line.startsWith(prefix) || !line.endsWith("/*"))
    refuse(`${label}: the authority resource must be an object ARN in the transcripts bucket`);
  const keyRoot = line.slice(prefix.length, -2);
  if (!validInboxAuthorityKeyRoot(keyRoot))
    refuse(`${label}: the authority resource is not an isolated reviewed key root`);
}

/**
 * The srv-writer's fence-authority marker read (bridge-by-marker, decision 0005), alone. The rendered diff must add
 * exactly one line: the marker resource (fenceAuthorityMarkerObjects, `<bucket>/96bulls/.ledger/fence-authority/*.json`)
 * into ReadLiveObjects (Allow, exactly s3:GetObject before and after), right after its three live prefixes, the place
 * srvWriterReadObjects puts it. The old policy must not grant it anywhere, the statements and their order are the same
 * on both sides, and the new policy with that one line removed is the old policy line for line: no other statement,
 * action, resource, condition, Sid or Version changes, whether the inbox expansion is dormant or already enabled.
 * Any other srv-writer update (a wider pattern, another action, an extra resource, the marker in the write statement)
 * is refused here. Another principal cannot ride along: the phase is a lone `transcript-srv-writer` update.
 */
function assertSrvWriterMarkerReadDiff(detailedPlanText: string, refuse: (why: string) => never): void {
  const label = "srv-writer marker read update";
  const { oldLines, newLines } = srvWriterPolicyDiffSides(detailedPlanText, label, refuse);
  const oldStatements = parseSrvWriterStatements(oldLines, "old", label, refuse);
  const newStatements = parseSrvWriterStatements(newLines, "new", label, refuse);
  if (JSON.stringify(oldStatements.map(({ sid }) => sid)) !== JSON.stringify(newStatements.map(({ sid }) => sid)))
    refuse(`${label}: the policy must keep exactly the same statements in the same order`);
  const bucketArn = transcriptNames(TRANSCRIPT_STAGE, TRANSCRIPT_ACCOUNT_ID).bucketArn;
  const [marker] = fenceAuthorityMarkerObjects(bucketArn) as [string];
  if (oldLines.some((line) => line.includes("/.ledger/")))
    refuse(`${label}: the live policy already grants a .ledger resource`);
  const [oldRead] = oldStatements.filter(({ sid }) => sid === "ReadLiveObjects");
  const [newRead] = newStatements.filter(({ sid }) => sid === "ReadLiveObjects");
  if (!oldRead || !newRead) return refuse(`${label}: expected exactly one ReadLiveObjects statement on both sides`);
  for (const statement of [oldRead, newRead]) {
    if (statement.effect !== "Allow") refuse(`${label}: ReadLiveObjects must remain Effect Allow`);
    if (statement.actions.length !== 1 || statement.actions[0] !== "s3:GetObject") refuse(`${label}: ReadLiveObjects must remain exactly action s3:GetObject`);
  }
  const live = srvWriterObjects(bucketArn);
  const oldResources = oldRead.resources.map(({ value }) => value);
  const newResources = newRead.resources.map(({ value }) => value);
  if (JSON.stringify(oldResources.slice(0, live.length)) !== JSON.stringify(live))
    refuse(`${label}: old ReadLiveObjects resources do not start with the srv-writer live prefixes`);
  const expected = [...oldResources.slice(0, live.length), marker, ...oldResources.slice(live.length)];
  if (JSON.stringify(newResources) !== JSON.stringify(expected))
    refuse(`${label}: new ReadLiveObjects must insert exactly ${marker} after the live prefixes`);
  const added = newRead.resources[live.length]!.index;
  if (newLines.length !== oldLines.length + 1 || JSON.stringify(newLines.filter((_, index) => index !== added)) !== JSON.stringify(oldLines))
    refuse(`${label}: the policy changes more than the one reviewed Resource addition`);
}

/** Whether the detailed plan's `session-pipeline` update block is exactly "no declared property changes". */
function pipelineHasNoDeclaredChanges(lines: readonly string[]): boolean {
  const body = detailedBlock(lines, "session-pipeline").map((l) => l.trim()).filter(Boolean);
  return body.length === 1 && body[0] === "no declared property changes";
}

/**
 * In a session pipeline update, each ROLE_GRANT_RESOURCES update must be exactly the role-ARN
 * cascade. Alchemy prints a changed key as its whole old value (`  - ` lines) followed by its whole
 * new value (`  + ` lines). Each such run must have as many `-` as `+` lines, and the i-th `-` line
 * must equal the i-th `+` line except where the `-` line is `AWS: <role>` or `principal: <role>` and
 * the `+` line is the same key with `(known after apply)`, at least once per updated resource.
 * <role> is the function's roleArn in the capture's state snapshot. The deploy has no snapshot; it is
 * bound to the captured state by the version digest, and here every replaced ARN must be one role
 * in the production account. The function itself must update, and nothing else may change.
 */
function assertPipelineRoleCascadeDiff(
  operations: ReadonlyMap<string, string>,
  detailedPlanText: string,
  stateSnapshotText: string | undefined,
  refuse: (why: string) => never,
) {
  const updated = ROLE_GRANT_RESOURCES.filter((r) => operations.get(r) === "update");
  if (updated.length === 0) return;
  if (operations.get("session-pipeline") !== "update")
    refuse(`session pipeline update: ${updated.join(", ")} update but session-pipeline does not`);
  const cascade = new Set<string>(["session-pipeline", ...updated]);
  const others = [...operations].filter(([r, a]) => a !== "noop" && !cascade.has(r)).map(([r, a]) => `${r}:${a}`);
  if (others.length) refuse(`session pipeline update: the role-ARN cascade comes with other changes: ${others.join(", ")}`);
  const roleArn = stateSnapshotText === undefined ? undefined : roleArnFromState(stateSnapshotText, "session-pipeline", "session pipeline update", refuse);
  const lines = detailedPlanText.split(/\r?\n/);
  const replaced = new Set<string>();
  for (const resource of updated)
    for (const arn of roleArnCascade(lines, resource, roleArn, "session pipeline update", "the session pipeline's role", refuse)) replaced.add(arn);
  assertOneAccountRole(replaced, "session pipeline update", refuse);
}

/**
 * One updated resource's detailed block must be exactly the role-ARN cascade (see
 * assertPipelineRoleCascadeDiff), at least once. Returns the role ARNs it replaces; each must be
 * `roleArn` when the capture's state snapshot gives it.
 */
function roleArnCascade(
  lines: readonly string[],
  resource: string,
  roleArn: string | undefined,
  label: string,
  roleName: string,
  refuse: (why: string) => never,
  arnLine: RegExp = ROLE_ARN_LINE,
): Set<string> {
  const block = detailedBlock(lines, resource);
  const marked = block.map((line) => /^  ([+-]) (.*)$/.exec(line));
  const replaced = new Set<string>();
  let cascades = 0;
  for (let i = 0; i < block.length; ) {
    if (!marked[i]) {
      i++;
      continue;
    }
    let j = i;
    while (j < block.length && marked[j]?.[1] === "-") j++;
    let k = j;
    while (k < block.length && marked[k]?.[1] === "+") k++;
    const minus = marked.slice(i, j).map((m) => m![2]!);
    const plus = marked.slice(j, k).map((m) => m![2]!);
    if (minus.length === 0 || minus.length !== plus.length)
      refuse(`${label}: ${resource} adds or removes lines (${minus.length} - / ${plus.length} +), not only the role-ARN cascade`);
    for (let n = 0; n < minus.length; n++) {
      if (minus[n] === plus[n]) continue;
      const old = arnLine.exec(minus[n]!);
      if (!old || plus[n] !== `${old[1]}${KNOWN_AFTER_APPLY}`)
        refuse(`${label}: ${resource} changes ${JSON.stringify(minus[n]!.trim())} to ${JSON.stringify(plus[n]!.trim())}, not only the role-ARN cascade`);
      if (roleArn !== undefined && old[2] !== roleArn)
        refuse(`${label}: ${resource} replaces ${old[2]}, which is not ${roleName} ${roleArn}`);
      replaced.add(old[2]!);
      cascades++;
    }
    i = k;
  }
  if (cascades === 0) refuse(`${label}: ${resource} updates without the role-ARN cascade`);
  return replaced;
}

function assertOneAccountRole(replaced: ReadonlySet<string>, label: string, refuse: (why: string) => never) {
  const role = new RegExp(`^arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/[A-Za-z0-9_+=,.@-]+$`);
  if (replaced.size !== 1 || ![...replaced].every((arn) => role.test(arn)))
    refuse(`${label}: the cascade must replace exactly one role ARN in ${TRANSCRIPT_ACCOUNT_ID}, found ${[...replaced].join(", ")}`);
}

/**
 * The read API's code-only shape: `session-read-api` updates, `session-read-api-secret` updates or
 * is noop, and both alarms are noop. Nothing is created, so a first rollout never rides along.
 */
function readApiCodeOnlyShape(operations: ReadonlyMap<string, string>): boolean {
  if (operations.get("session-read-api") !== "update") return false;
  const secret = operations.get("session-read-api-secret") ?? "noop";
  if (secret !== "update" && secret !== "noop") return false;
  return SESSION_READ_API_RESOURCES.filter((r) => r !== "session-read-api" && r !== "session-read-api-secret").every(
    (r) => (operations.get(r) ?? "noop") === "noop",
  );
}

/**
 * The read API's code-only cascade: shared code changed on main, so its bundle (and Alchemy's
 * view of its role ARN) changes while none of its settings do. `session-read-api` must show
 * exactly "no declared property changes", and a `session-read-api-secret` update must be exactly
 * the role-ARN cascade for the read API's own role (from the state snapshot when there is one),
 * never the pipeline's.
 */
function assertReadApiCodeOnlyCascade(detailedPlanText: string, stateSnapshotText: string | undefined, refuse: (why: string) => never) {
  const label = "read api code-only update";
  const lines = detailedPlanText.split(/\r?\n/);
  const body = detailedBlock(lines, "session-read-api").map((l) => l.trim()).filter(Boolean);
  if (body.length !== 1 || body[0] !== "no declared property changes")
    refuse(`${label}: session-read-api may update only with no declared property changes`);
  if (!lines.some((l) => l.trim() === "[session-read-api-secret] update")) return;
  const roleArn = stateSnapshotText === undefined ? undefined : roleArnFromState(stateSnapshotText, "session-read-api", label, refuse);
  const replaced = roleArnCascade(lines, "session-read-api-secret", roleArn, label, "the read api's role", refuse);
  assertOneAccountRole(replaced, label, refuse);
  const pipelineRole = stateSnapshotText === undefined ? undefined : roleArnFromState(stateSnapshotText, "session-pipeline", label, refuse);
  if (pipelineRole !== undefined && replaced.has(pipelineRole))
    refuse(`${label}: session-read-api-secret replaces the session pipeline's role`);
}

/** A function's execution role ARN, as the capture's state snapshot records it. */
function roleArnFromState(stateSnapshotText: string, resource: string, label: string, refuse: (why: string) => never): string {
  let objects: Array<{ key: string; text: string }>;
  try {
    objects = (JSON.parse(stateSnapshotText) as { objects: Array<{ key: string; text: string }> }).objects;
  } catch {
    return refuse(`${label}: state snapshot is not valid JSON`);
  }
  const hits = (objects ?? []).filter((o) => o.key === `${alchemyStatePrefix(TRANSCRIPT_STAGE)}/${resource}.json`);
  if (hits.length !== 1) refuse(`${label}: state snapshot has ${hits.length} ${resource} records`);
  let fn: { status?: string; attr?: { roleArn?: unknown } };
  try {
    fn = JSON.parse(hits[0]!.text) as typeof fn;
  } catch {
    return refuse(`${label}: the ${resource} state record is not valid JSON`);
  }
  if ((fn.status !== "created" && fn.status !== "updated") || typeof fn.attr?.roleArn !== "string" || !fn.attr.roleArn)
    refuse(`${label}: ${resource} is not created in state with a roleArn`);
  return fn.attr!.roleArn as string;
}

/**
 * The one accepted change of the stack-wide `96bulls:repo` tag: the repository rename to
 * AgentWorkforce/sessions-pipeline (3f8494c). Hard-coded, so no later tag change rides through.
 */
export const REPO_TAG_RENAME = { from: "AgentWorkforce/96BullSessions", to: "AgentWorkforce/sessions-pipeline" } as const;
const REPO_TAG_KEY = "96bulls:repo:";
/** A changed (`  - ` / `  + `) line of the detailed plan whose key is the repo tag. */
const REPO_TAG_DIFF_LINE = /^  [+-] \s*96bulls:repo:/;
/** A repo tag line (without its diff marker): indentation, value. */
const REPO_TAG_LINE = /^(\s*)96bulls:repo: (.*)$/;

/** Whether any resource in the detailed plan changes, adds or removes the repo tag. */
function planTouchesRepoTag(detailedPlanText: string): boolean {
  return detailedPlanText.split(/\r?\n/).some((line) => REPO_TAG_DIFF_LINE.test(line));
}

/**
 * The repo tag rename: every resource re-tagged `96bulls:repo` from REPO_TAG_RENAME.from to
 * REPO_TAG_RENAME.to, and nothing else. The plan may only update in place (no create, so the read
 * API rollout is its own, later capture). Each updated resource's detailed diff is read as runs of
 * `  - ` lines followed by as many `  + ` lines; the i-th `-` line must equal the i-th `+` line,
 * except:
 *   - the repo tag pair, `<indent>96bulls:repo: <from>` to the same `<indent>96bulls:repo: <to>`,
 *     exactly once per resource (a tag-less grant, session-reconcile-continue, may have none); and
 *   - in ROLE_GRANT_RESOURCES only, and only while session-pipeline updates, the role-ARN cascade
 *     pair (assertPipelineRoleCascadeDiff): `AWS:` / `principal:` <the function's role> to
 *     `(known after apply)`, with the role read from the capture's state snapshot when it has one,
 *     and one role ARN in the production account across the plan.
 * session-pipeline itself may update only with "no declared property changes". Every other updated
 * resource must show the tag pair (or, for a grant, the cascade).
 */
function assertRepoTagRenameDiff(
  operations: ReadonlyMap<string, string>,
  detailedPlanText: string,
  stateSnapshotText: string | undefined,
  refuse: (why: string) => never,
) {
  const why = (s: string): never => refuse(`repo tag rename: ${s}`);
  const notUpdate = [...operations].filter(([, a]) => a !== "update" && a !== "noop").map(([r, a]) => `${r}:${a}`);
  if (notUpdate.length) why(`only in-place updates may come with the rename, found ${notUpdate.join(", ")}; apply the rename alone first`);
  const updated = [...operations].filter(([, a]) => a === "update").map(([r]) => r);
  const lines = detailedPlanText.split(/\r?\n/);
  const pipelineUpdates = operations.get("session-pipeline") === "update";
  if (pipelineUpdates) {
    const body = detailedBlock(lines, "session-pipeline").map((l) => l.trim()).filter(Boolean);
    if (body.length !== 1 || body[0] !== "no declared property changes") why("session-pipeline may update only with no declared property changes");
  }
  let stateRole: string | undefined;
  let renamed = 0;
  const cascadeArns = new Set<string>();
  for (const resource of updated) {
    if (resource === "session-pipeline") continue;
    const grant = (ROLE_GRANT_RESOURCES as readonly string[]).includes(resource);
    const block = detailedBlock(lines, resource);
    const diff = block.map((line) => /^  ([+-]) (.*)$/.exec(line));
    let tags = 0;
    let cascade = 0;
    let at = 0;
    while (at < block.length) {
      if (!diff[at]) {
        at++;
        continue;
      }
      const runStart = at;
      while (at < block.length && diff[at]?.[1] === "-") at++;
      const plusStart = at;
      while (at < block.length && diff[at]?.[1] === "+") at++;
      const removed = diff.slice(runStart, plusStart).map((m) => m![2]!);
      const added = diff.slice(plusStart, at).map((m) => m![2]!);
      if (removed.length !== added.length || removed.length === 0)
        why(`${resource} adds or removes lines (${removed.length} - / ${added.length} +), not only the tag rename`);
      removed.forEach((was, n) => {
        const now = added[n]!;
        if (was === now) return;
        const tag = REPO_TAG_LINE.exec(was);
        if (tag) {
          if (tag[2] !== REPO_TAG_RENAME.from || now !== `${tag[1]}${REPO_TAG_KEY} ${REPO_TAG_RENAME.to}`)
            why(`${resource} changes ${JSON.stringify(was.trim())} to ${JSON.stringify(now.trim())}, not exactly ${REPO_TAG_RENAME.from} to ${REPO_TAG_RENAME.to}`);
          tags++;
          return;
        }
        const principal = ROLE_ARN_LINE.exec(was);
        if (grant && pipelineUpdates && principal && now === principal[1] + KNOWN_AFTER_APPLY) {
          if (stateSnapshotText !== undefined) stateRole ??= roleArnFromState(stateSnapshotText, "session-pipeline", "session pipeline update", refuse);
          if (stateRole !== undefined && principal[2] !== stateRole)
            why(`${resource} replaces ${principal[2]}, which is not the session pipeline's role ${stateRole}`);
          cascadeArns.add(principal[2]!);
          cascade++;
          return;
        }
        why(`${resource} changes ${JSON.stringify(was.trim())} to ${JSON.stringify(now.trim())}, not only the tag rename${grant ? " (and the role-ARN cascade)" : ""}`);
      });
    }
    if (tags > 1) why(`${resource} renames the repo tag ${tags} times`);
    renamed += tags;
    if (tags === 0 && !(grant && cascade > 0)) why(`${resource} updates without the repo tag rename`);
  }
  const accountRole = new RegExp(`^arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/[A-Za-z0-9_+=,.@-]+$`);
  if (cascadeArns.size > 1 || [...cascadeArns].some((arn) => !accountRole.test(arn)))
    why(`the role-ARN cascade must replace one role ARN in ${TRANSCRIPT_ACCOUNT_ID}, found ${[...cascadeArns].join(", ")}`);
  // Every changed repo tag line in the plan is one side of a pair checked above (none outside an updated resource).
  const tagLines = lines.filter((line) => REPO_TAG_DIFF_LINE.test(line)).length;
  if (renamed === 0 || tagLines !== 2 * renamed) why(`the plan changes ${tagLines} repo tag lines, but only ${renamed} resources rename the tag`);
}

const SRV_WRITER_KEY_SID = "SrvWriterEncryptsAndReadsViaS3";

/**
 * A lone transcripts-key update is the srv-writer recovery only in one of two forms:
 *   - the detailed plan shows the live policy without the srv-writer's statement and the planned
 *     policy with exactly one; or
 *   - Alchemy persisted the failed update (state `updating`), so the plan shows "no declared property
 *     changes" and the update re-applies the stored props. Then the capture's state snapshot must show
 *     those props are exactly the previous props plus the one srv-writer statement naming the
 *     srv-writer user. The deploy is bound to that same state by the capture's version digest.
 * Any other lone key-policy update stays refused.
 */
function assertSrvWriterRecoveryDiff(detailedPlanText: string, stateSnapshotText: string | undefined, refuse: (why: string) => never) {
  const lines = detailedPlanText.split(/\r?\n/);
  const start = lines.findIndex((line) => /^\s*\[transcripts-key\]\s+update\s*$/.test(line));
  if (start < 0) refuse("srv-writer recovery: detailed plan has no transcripts-key update");
  const rest = lines.slice(start + 1);
  const end = rest.findIndex((line) => /^\s*\[[^\]]+\]\s+\S+\s*$/.test(line));
  const block = end < 0 ? rest : rest.slice(0, end);
  const body = block.map((line) => line.trim()).filter(Boolean);
  if (body.length === 1 && body[0] === "no declared property changes") {
    if (stateSnapshotText !== undefined) assertPendingSrvWriterKeyUpdate(stateSnapshotText, refuse);
    return;
  }
  const sid = new RegExp(`^\\s*([+-])\\s+Sid:\\s*${SRV_WRITER_KEY_SID}\\s*$`);
  const marks = block.map((line) => sid.exec(line)?.[1]).filter(Boolean);
  if (marks.includes("-")) refuse(`srv-writer recovery: the live key policy already has ${SRV_WRITER_KEY_SID}`);
  if (marks.filter((m) => m === "+").length !== 1) refuse(`srv-writer recovery: the key policy update must add exactly one ${SRV_WRITER_KEY_SID} statement`);
}

type PolicyStatement = { Sid?: string; Principal?: { AWS?: unknown } } & Record<string, unknown>;
type KeyState = { status?: string; props?: { policy?: { Statement?: PolicyStatement[] } & Record<string, unknown> } & Record<string, unknown>; old?: KeyState };

const stableJson = (value: unknown): string =>
  Array.isArray(value)
    ? `[${value.map(stableJson).join(",")}]`
    : value !== null && typeof value === "object"
      ? `{${Object.keys(value).sort().map((k) => `${JSON.stringify(k)}:${stableJson((value as Record<string, unknown>)[k])}`).join(",")}}`
      : JSON.stringify(value);

/** The persisted transcripts-key update adds exactly the srv-writer statement and changes nothing else. */
function assertPendingSrvWriterKeyUpdate(stateSnapshotText: string, refuse: (why: string) => never) {
  let objects: Array<{ key: string; text: string }>;
  try {
    objects = (JSON.parse(stateSnapshotText) as { objects: Array<{ key: string; text: string }> }).objects;
  } catch {
    return refuse("srv-writer recovery: state snapshot is not valid JSON");
  }
  const read = <T>(name: string): T => {
    const hits = objects.filter((o) => o.key === `${alchemyStatePrefix(TRANSCRIPT_STAGE)}/${name}.json`);
    if (hits.length !== 1) refuse(`srv-writer recovery: state snapshot has ${hits.length} ${name} records`);
    return JSON.parse(hits[0]!.text) as T;
  };
  const key = read<KeyState>("transcripts-key");
  const user = read<{ status?: string; attr?: { userArn?: string } }>("transcript-srv-writer");
  if (key.status !== "updating" || key.old?.status !== "created") refuse("srv-writer recovery: transcripts-key is not a persisted pending update");
  if (user.status !== "created" || !user.attr?.userArn) refuse("srv-writer recovery: transcript-srv-writer is not created in state");
  const planned = key.props?.policy?.Statement ?? [];
  const previous = key.old?.props?.policy?.Statement ?? [];
  const added = planned.filter((s) => s.Sid === SRV_WRITER_KEY_SID);
  if (added.length !== 1 || previous.some((s) => s.Sid === SRV_WRITER_KEY_SID))
    refuse(`srv-writer recovery: the pending key policy must add exactly one ${SRV_WRITER_KEY_SID} statement`);
  if (stableJson(added[0]!.Principal) !== stableJson({ AWS: user.attr!.userArn }))
    refuse(`srv-writer recovery: ${SRV_WRITER_KEY_SID} must name the srv-writer user`);
  const strip = (k: KeyState | undefined, keep: PolicyStatement[]) => stableJson({ ...k?.props, policy: { ...k?.props?.policy, Statement: keep } });
  if (strip(key, planned.filter((s) => s.Sid !== SRV_WRITER_KEY_SID)) !== strip(key.old, previous))
    refuse("srv-writer recovery: the pending key update changes more than the srv-writer statement");
}

/**
 * Lifecycle for the transcripts bucket. A deleted or overwritten object becomes
 * a noncurrent version and expires after NONCURRENT_VERSION_DAYS; S3 rounds the
 * due time up to the next 00:00 UTC, so a version is due at most
 * 24 h * (days + 1) = 48 h after it became noncurrent. Lifecycle execution is
 * asynchronous, so it is the backstop: the erasure job deletes every version
 * explicitly (DeleteObjectVersion), which is immediate.
 *
 * With the upload inbox declared (historyUploadDirectInfra) and transcriptStore.uploadInboxLifecycle set, a fourth
 * rule, last, expires the inbox prefix's current objects too (upload-inbox.ts uploadInboxLifecycleRule, decision
 * 0004). Without it the rules are byte-identical to before. The plan contract accepts that rule's change only as
 * "upload inbox lifecycle", alone, consumer first, and only exactly as built here.
 */
export function transcriptLifecycleRules(opts: { uploadInbox?: boolean } = {}) {
  return [
    { ID: "expire-noncurrent-versions", Status: "Enabled", Filter: { Prefix: "" }, NoncurrentVersionExpiration: { NoncurrentDays: NONCURRENT_VERSION_DAYS } },
    { ID: "remove-expired-delete-markers", Status: "Enabled", Filter: { Prefix: "" }, Expiration: { ExpiredObjectDeleteMarker: true } },
    { ID: "abort-incomplete-uploads", Status: "Enabled", Filter: { Prefix: "" }, AbortIncompleteMultipartUpload: { DaysAfterInitiation: ABORT_INCOMPLETE_UPLOAD_DAYS } },
    ...(opts.uploadInbox === true ? [uploadInboxLifecycleRule()] : []),
  ];
}

export function accessLogLifecycleRules() {
  return [
    { ID: "expire-access-logs", Status: "Enabled", Filter: { Prefix: "" }, Expiration: { Days: ACCESS_LOG_RETENTION_DAYS } },
    { ID: "expire-noncurrent-versions", Status: "Enabled", Filter: { Prefix: "" }, NoncurrentVersionExpiration: { NoncurrentDays: NONCURRENT_VERSION_DAYS } },
    { ID: "abort-incomplete-uploads", Status: "Enabled", Filter: { Prefix: "" }, AbortIncompleteMultipartUpload: { DaysAfterInitiation: ABORT_INCOMPLETE_UPLOAD_DAYS } },
  ];
}

export function trailLifecycleRules() {
  return [
    { ID: "expire-trail-logs", Status: "Enabled", Filter: { Prefix: "" }, Expiration: { Days: TRAIL_LOG_RETENTION_DAYS } },
    { ID: "expire-noncurrent-versions", Status: "Enabled", Filter: { Prefix: "" }, NoncurrentVersionExpiration: { NoncurrentDays: 30 } },
    { ID: "abort-incomplete-uploads", Status: "Enabled", Filter: { Prefix: "" }, AbortIncompleteMultipartUpload: { DaysAfterInitiation: 7 } },
  ];
}

/**
 * Bucket policy for the transcripts bucket (statements only, as AWS.S3.Bucket takes them):
 * TLS (1.2+) only; the eraser deletes objects/versions and configured GC may delete
 * buffered versions only, preserving its current barrier. A configured rearm sweeper is
 * exempt from the eraser-only deny too (its own grants bound it to canonical versions). A PUT that sends
 * any encryption header other than SSE-KMS naming this bucket's key is refused,
 * including `aws:kms` without a key id (S3 would use `aws/s3`). SSE-C is blocked
 * separately by the encryption configuration.
 */
export function transcriptBucketPolicy(i: { controlOrgFenceAuthorityRoleArn?: string; bucketArn: string; keyArn: string; eraserArn: string; accountId?: string; bufferedGcRoleArn?: string; crossAccountWorkerRoleArn?: string; rearmSweeperRoleArn?: string; analysisDeleterArn?: string; sessionAnalysisRunnerRoleArn?: string; uploadInbox?: { uploadRoleArn?: string; consumerRoleArn: string; presignIssuerArn?: string; inboxBridgeArn?: string; controlRoleArn?: string } }) {
  if (i.bufferedGcRoleArn !== undefined) assertBufferedGcRoleArn(i.bufferedGcRoleArn, i.accountId ?? "");
  if (i.rearmSweeperRoleArn !== undefined) assertRearmSweeperRoleArn(i.rearmSweeperRoleArn);
  if (i.sessionAnalysisRunnerRoleArn !== undefined) assertSessionAnalysisRunnerRoleArn(i.sessionAnalysisRunnerRoleArn);
  // The eraser+GC principal list is shared by the analysis-on and analysis-off variants of
  // the eraser-only deny below: a single control point, covered by the hardening mutations.
  const eraserGcOnly = i.bufferedGcRoleArn ? [i.eraserArn, i.bufferedGcRoleArn] : i.eraserArn;
  // The rearm sweeper deletes canonical versions (RearmSweeperDeletesCanonicalVersions), so set, it is exempt
  // too: always a list, the sweeper last after the eraser and the GC, as live. Unset: byte-identical.
  const eraserAndGcPrincipals = i.rearmSweeperRoleArn !== undefined ? [...[eraserGcOnly].flat(), i.rearmSweeperRoleArn] : eraserGcOnly;
  // historyUploadDirectInfra on: the upload inbox leaves the eraser-only deny and gets its own
  // (uploadInboxBucketStatements: eraser or consumer). Off: the deny below is unchanged.
  const inboxCarveOut = i.uploadInbox ? [uploadInboxObjects(i.bucketArn)] : [];
  const analysisResultDeleters = [
    ...(i.analysisDeleterArn ? [i.analysisDeleterArn] : []),
    ...(i.sessionAnalysisRunnerRoleArn ? [i.sessionAnalysisRunnerRoleArn] : []),
  ];
  const analysisResultsEnabled = analysisResultDeleters.length > 0;
  return [
    ...denyInsecureTransport(i.bucketArn),
    {
      Sid: "DenyTlsBelow12",
      Effect: "Deny" as const,
      Principal: "*",
      Action: ["s3:*"],
      Resource: [i.bucketArn, `${i.bucketArn}/*`],
      Condition: { NumericLessThan: { "s3:TlsVersion": "1.2" } },
    },
    // Lane F1 (analysisJobs on): the session-analysis worker (the pipeline role) erases its own
    // result objects, so the eraser-only deny excludes exactly that object root, and a second
    // deny on that root alone exempts the eraser, the buffered GC and the pipeline role.
    analysisResultsEnabled
      ? {
          Sid: "OnlyTheEraserDeletes",
          Effect: "Deny" as const,
          Principal: "*",
          Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"],
          NotResource: [`${i.bucketArn}/${ANALYSIS_RESULT_OBJECT_GLOB}`, ...inboxCarveOut],
          Condition: { ArnNotEquals: { "aws:PrincipalArn": eraserAndGcPrincipals } },
        }
      : i.uploadInbox
        ? {
            Sid: "OnlyTheEraserDeletes",
            Effect: "Deny" as const,
            Principal: "*",
            Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"],
            NotResource: inboxCarveOut,
            Condition: { ArnNotEquals: { "aws:PrincipalArn": eraserAndGcPrincipals } },
          }
        : {
            Sid: "OnlyTheEraserDeletes",
            Effect: "Deny" as const,
            Principal: "*",
            Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"],
            Resource: [`${i.bucketArn}/*`],
            Condition: { ArnNotEquals: { "aws:PrincipalArn": eraserAndGcPrincipals } },
          },
    ...(analysisResultsEnabled
      ? [{
          Sid: "OnlyTheEraserOrAnalysisWorkerDeletesAnalysisResults",
          Effect: "Deny" as const,
          Principal: "*",
          Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"],
          Resource: [`${i.bucketArn}/${ANALYSIS_RESULT_OBJECT_GLOB}`],
          Condition: { ArnNotEquals: { "aws:PrincipalArn": [i.eraserArn, ...(i.bufferedGcRoleArn ? [i.bufferedGcRoleArn] : []), ...analysisResultDeleters] } },
        }]
      : []),
    {
      Sid: "DenyOtherEncryption",
      Effect: "Deny" as const,
      Principal: "*",
      Action: ["s3:PutObject"],
      Resource: [`${i.bucketArn}/*`],
      Condition: { StringNotEquals: { "s3:x-amz-server-side-encryption": "aws:kms" }, Null: { "s3:x-amz-server-side-encryption": "false" } },
    },
    {
      // A request that sends `x-amz-server-side-encryption` overrides the bucket default. With
      // `aws:kms` and no key id S3 uses the AWS managed `aws/s3` key, which this key policy does
      // not govern, so any SSE header must also name this key. A PUT with no SSE header gets the
      // bucket default (this key): that is how the Worker writes (PIPELINE_RAW_S3_SSE unset).
      Sid: "SseHeaderMustNameThisKey",
      Effect: "Deny" as const,
      Principal: "*",
      Action: ["s3:PutObject"],
      Resource: [`${i.bucketArn}/*`],
      Condition: { Null: { "s3:x-amz-server-side-encryption": "false" }, StringNotEqualsIfExists: { "s3:x-amz-server-side-encryption-aws-kms-key-id": i.keyArn } },
    },
    ...(i.bufferedGcRoleArn ? bufferedGcBucketStatements({ accountId: i.accountId!, bucketArn: i.bucketArn, roleArn: i.bufferedGcRoleArn }) : []),
    ...(i.uploadInbox ? uploadInboxBucketStatements({ bucketArn: i.bucketArn, eraserArn: i.eraserArn, ...i.uploadInbox }) : []),
    ...(i.crossAccountWorkerRoleArn !== undefined ? crossAccountWorkerBucketStatements({ bucketAccountId: i.accountId ?? "", bucketArn: i.bucketArn, roleArn: i.crossAccountWorkerRoleArn }) : []),
    ...(i.sessionAnalysisRunnerRoleArn !== undefined ? sessionAnalysisRunnerBucketStatements({ bucketArn: i.bucketArn, roleArn: i.sessionAnalysisRunnerRoleArn }) : []),
    ...(i.controlOrgFenceAuthorityRoleArn !== undefined ? controlFenceBucketStatements({ bucketArn: i.bucketArn, keyArn: i.keyArn, roleArn: i.controlOrgFenceAuthorityRoleArn }) : []),
  ];
}

/** S3 server access logs into the log bucket, from the transcripts bucket only. */
export function accessLogBucketPolicy(i: { logBucketArn: string; sourceBucketArn: string; accountId: string }) {
  return [
    ...denyInsecureTransport(i.logBucketArn),
    {
      Sid: "S3ServerAccessLogsFromTranscripts",
      Effect: "Allow" as const,
      Principal: { Service: "logging.s3.amazonaws.com" },
      Action: ["s3:PutObject"],
      Resource: `${i.logBucketArn}/${ACCESS_LOG_PREFIX}*`,
      Condition: { ArnLike: { "aws:SourceArn": i.sourceBucketArn }, StringEquals: { "aws:SourceAccount": i.accountId } },
    },
  ];
}

/** CloudTrail may inspect and write only for this exact trail and account. */
export function trailLogBucketPolicy(i: { bucketArn: string; trailArn: string; accountId: string }) {
  const source = { "aws:SourceArn": i.trailArn, "aws:SourceAccount": i.accountId };
  return [
    ...denyInsecureTransport(i.bucketArn),
    {
      Sid: "AWSCloudTrailAclCheck",
      Effect: "Allow" as const,
      Principal: { Service: "cloudtrail.amazonaws.com" },
      Action: ["s3:GetBucketAcl"],
      Resource: i.bucketArn,
      Condition: { StringEquals: source },
    },
    {
      Sid: "AWSCloudTrailWrite",
      Effect: "Allow" as const,
      Principal: { Service: "cloudtrail.amazonaws.com" },
      Action: ["s3:PutObject"],
      Resource: `${i.bucketArn}/AWSLogs/${i.accountId}/*`,
      Condition: { StringEquals: { ...source, "s3:x-amz-acl": "bucket-owner-full-control" } },
    },
  ];
}

/**
 * The transcripts CMK's policy. The account root administers the key and cannot
 * use it (no `kms:*`). The writer, srv-writer, reader and configured pipeline may use it only through S3 in
 * this region, only from this account, and only for objects under `96bulls/` in
 * this bucket (the S3 encryption context, per object since bucket keys are off).
 * Configured GC has the separately bounded buffered-object grant and explicit canonical deny.
 * The eraser and every other operator role have no use of it: deleting needs no key,
 * and nobody reads transcripts with the console.
 */
export function transcriptKeyPolicy(i: { controlOrgFenceAuthorityRoleArn?: string; accountId: string; region: string; bucketName: string; writerArn: string; srvWriterArn: string; readerArn: string; pipelineRoleArn?: string; bufferedGcRoleArn?: string; crossAccountWorkerRoleArn?: string; rearmSweeperRoleArn?: string; sessionAnalysisRunnerRoleArn?: string; backlogOps?: { stage: string; roles: BacklogOpsRoles }; analysisResults?: boolean; overlapAlerts?: boolean; readApiRoleArn?: string; uploadInbox?: { uploadRoleArn?: string; consumerRoleArn: string; presignIssuerArn?: string; inboxBridgeArn?: string; controlRoleArn?: string } }) {
  if (i.bufferedGcRoleArn !== undefined) assertBufferedGcRoleArn(i.bufferedGcRoleArn, i.accountId);
  if (i.sessionAnalysisRunnerRoleArn !== undefined) assertSessionAnalysisRunnerRoleArn(i.sessionAnalysisRunnerRoleArn);
  const via = {
    StringEquals: { "kms:ViaService": `s3.${i.region}.amazonaws.com`, "kms:CallerAccount": i.accountId },
    StringLike: { "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${i.bucketName}/${TENANT_KEY_BASE}/*` },
  };
  // The rearm sweeper's statement sits after the upload inbox's own and before the inbox bridge's (or last in that
  // block without the bridge), as it is live; unset, the policy is byte-identical.
  const uploadKey = i.uploadInbox ? uploadInboxKeyStatements({ accountId: i.accountId, region: i.region, bucketName: i.bucketName, ...i.uploadInbox }) : [];
  if (i.rearmSweeperRoleArn !== undefined) {
    const bridgeAt = uploadKey.findIndex((s) => (INBOX_BRIDGE_KEY_SIDS as readonly string[]).includes(s.Sid));
    uploadKey.splice(bridgeAt < 0 ? uploadKey.length : bridgeAt, 0, rearmSweeperKeyStatement({ region: i.region, bucketName: i.bucketName, roleArn: i.rearmSweeperRoleArn }) as never);
  }
  return {
    Version: "2012-10-17" as const,
    Statement: [
      { Sid: "AccountAdministersKey", Effect: "Allow" as const, Principal: { AWS: `arn:aws:iam::${i.accountId}:root` }, Action: [...KMS_ADMIN_ACTIONS], Resource: "*" },
      { Sid: "WriterEncryptsAndReadsViaS3", Effect: "Allow" as const, Principal: { AWS: i.writerArn }, Action: ["kms:GenerateDataKey", "kms:Decrypt"], Resource: "*", Condition: via },
      { Sid: "SrvWriterEncryptsAndReadsViaS3", Effect: "Allow" as const, Principal: { AWS: i.srvWriterArn }, Action: ["kms:GenerateDataKey", "kms:Decrypt"], Resource: "*", Condition: via },
      { Sid: "ReaderDecryptsViaS3", Effect: "Allow" as const, Principal: { AWS: i.readerArn }, Action: ["kms:Decrypt"], Resource: "*", Condition: via },
      ...(i.pipelineRoleArn ? [pipelineKeyStatement({ accountId: i.accountId, region: i.region, bucketName: i.bucketName, roleArn: i.pipelineRoleArn })] : []),
      ...(i.pipelineRoleArn && i.analysisResults ? [pipelineAnalysisKeyStatement({ accountId: i.accountId, region: i.region, bucketName: i.bucketName, roleArn: i.pipelineRoleArn })] : []),
      ...(i.pipelineRoleArn && i.overlapAlerts ? [pipelineOverlapAlertsKeyStatement({ accountId: i.accountId, region: i.region, bucketName: i.bucketName, roleArn: i.pipelineRoleArn })] : []),
      ...(i.readApiRoleArn ? [readApiAnalysisKeyStatement({ accountId: i.accountId, region: i.region, bucketName: i.bucketName, roleArn: i.readApiRoleArn, glob: ANALYSIS_RESULT_OBJECT_GLOB })] : []),
      ...(i.bufferedGcRoleArn ? bufferedGcKeyStatements({ accountId: i.accountId, region: i.region, bucketName: i.bucketName, roleArn: i.bufferedGcRoleArn }) : []),
      ...uploadKey,
      ...(i.crossAccountWorkerRoleArn !== undefined ? crossAccountWorkerKeyStatements({ bucketAccountId: i.accountId, region: i.region, bucketName: i.bucketName, roleArn: i.crossAccountWorkerRoleArn }) : []),
      ...(i.backlogOps !== undefined ? backlogOpsKeyStatements({ accountId: i.accountId, stage: i.backlogOps.stage, region: i.region, roles: i.backlogOps.roles }) : []),
      ...(i.sessionAnalysisRunnerRoleArn !== undefined ? sessionAnalysisRunnerKeyStatements({ region: i.region, bucketName: i.bucketName, roleArn: i.sessionAnalysisRunnerRoleArn }) : []),
      ...(i.controlOrgFenceAuthorityRoleArn !== undefined ? controlFenceKeyStatements({ region: i.region, bucketName: i.bucketName, roleArn: i.controlOrgFenceAuthorityRoleArn }) : []),
    ],
  };
}

/** HEAD on a missing key answers 404 only with s3:ListBucket (hardening.ts listBucket); keys, never content. */
const listBucket = (bucketArn: string) => ({ Sid: "ListForMissingKeySemantics", Effect: "Allow" as const, Action: ["s3:ListBucket"], Resource: [bucketArn] });

/** Writer and reader never delete, never read old versions (that would undo a logical delete), never change the bucket. */
const noDeleteNoHistory = (bucketArn: string, extra: string[] = []) => ({
  Sid: "NoDeleteNoHistoryNoAdmin",
  Effect: "Deny" as const,
  Action: [
    "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:GetObjectVersion", "s3:ListBucketVersions",
    "s3:PutBucketPolicy", "s3:DeleteBucketPolicy", "s3:PutLifecycleConfiguration", "s3:PutEncryptionConfiguration",
    "s3:PutBucketVersioning", "s3:PutObjectAcl", "s3:PutBucketAcl", "s3:DeleteBucket",
    ...extra,
  ],
  Resource: [bucketArn, `${bucketArn}/*`],
});

/** The RelayHistory Worker: read session objects; write raw chunks, manifests and encrypted summaries. */
export function transcriptWriterPolicy(bucketArn: string, o: { denyUploadInbox?: boolean } = {}) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      listBucket(bucketArn),
      { Sid: "ReadSessionObjects", Effect: "Allow" as const, Action: ["s3:GetObject"], Resource: [sessionObjects(bucketArn, "")] },
      {
        Sid: "WriteRawChunksManifestsSummaries",
        Effect: "Allow" as const,
        Action: ["s3:PutObject"],
        Resource: [sessionObjects(bucketArn, "/raw/*"), sessionObjects(bucketArn, "/manifest.json"), sessionObjects(bucketArn, "/summary/*")],
      },
      noDeleteNoHistory(bucketArn),
      ...(o.denyUploadInbox ? [denyUploadInboxStatement(bucketArn)] : []),
    ],
  };
}

/**
 * The relayhistory-api Worker's live writer: read and write only server-side
 * machine sessions (`96bulls/<org>/v1/ws=<ws>/m=srv_<hash>/...`) and the
 * `live-sessions/` and `live-batches/` prefixes. Every PUT must name SSE-KMS and
 * a key in this account and region; the bucket policy's SseHeaderMustNameThisKey
 * narrows that to exactly the transcripts CMK. (The key ARN cannot appear here:
 * the key policy names this user, so the user exists before the key.) Key use is
 * granted by the key policy; this identity grant is scoped to the key's alias and
 * to S3 in this region. ListBucket on the bucket (missing keys must 404, see
 * below); no delete, no old versions, no bucket changes.
 */
export function transcriptSrvWriterPolicy(i: { bucketArn: string; accountId: string; region: string; keyAlias: string; inboxAuthorityKeyRoot?: string; denyUploadInbox?: boolean }) {
  const objects = srvWriterObjects(i.bucketArn, i.inboxAuthorityKeyRoot);
  return {
    Version: "2012-10-17" as const,
    Statement: [
      // Reads also cover the per-org fence-authority markers (fenceAuthorityMarkerObjects): a denied marker GET makes the
      // Worker answer 503 on the signed upload routes once INGEST bridge-by-marker is on, so the grant must be live
      // before that flag is. One appended resource, not its own statement: a separate statement does not fit the IAM
      // user's 2,048-character inline policy cap (SRV_WRITER_POLICY_MAX_CHARS). The plan contract admits the change
      // alone (assertSrvWriterMarkerReadDiff).
      { Sid: "ReadLiveObjects", Effect: "Allow" as const, Action: ["s3:GetObject"], Resource: srvWriterReadObjects(i.bucketArn, i.inboxAuthorityKeyRoot) },
      {
        Sid: "WriteLiveObjectsSseKmsOnly",
        Effect: "Allow" as const,
        Action: ["s3:PutObject"],
        Resource: objects,
        Condition: {
          StringEquals: { "s3:x-amz-server-side-encryption": "aws:kms" },
          StringLike: { "s3:x-amz-server-side-encryption-aws-kms-key-id": `arn:aws:kms:${i.region}:${i.accountId}:key/*` },
        },
      },
      {
        Sid: "UseTranscriptKeyViaS3",
        Effect: "Allow" as const,
        Action: ["kms:GenerateDataKey", "kms:Decrypt"],
        Resource: [`arn:aws:kms:${i.region}:${i.accountId}:key/*`],
        Condition: {
          StringEquals: { "kms:ViaService": `s3.${i.region}.amazonaws.com` },
          "ForAnyValue:StringEquals": { "kms:ResourceAliases": i.keyAlias },
        },
      },
      // A missing key must answer 404, not 403: the Worker's create-only
      // pointer, manifest and batch-marker reads depend on it. S3 decides that
      // with s3:ListBucket on the bucket, and HEAD/GET carry no s3:prefix, so
      // the grant cannot be prefix-scoped (hardening.ts listBucket): it is the
      // same unconditional grant the transcript writer holds. Key names only;
      // object reads stay limited to the srv_ and live prefixes above.
      listBucket(i.bucketArn),
      noDeleteNoHistory(i.bucketArn),
      ...(i.denyUploadInbox ? [denyUploadInboxStatement(i.bucketArn)] : []),
    ],
  };
}

/** The history indexer: list and read session objects, nothing else. */
export function transcriptReaderPolicy(bucketArn: string, o: { denyUploadInbox?: boolean } = {}) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      listBucket(bucketArn),
      { Sid: "ReadSessionObjects", Effect: "Allow" as const, Action: ["s3:GetObject"], Resource: [sessionObjects(bucketArn, "")] },
      noDeleteNoHistory(bucketArn, ["s3:PutObject"]),
      ...(o.denyUploadInbox ? [denyUploadInboxStatement(bucketArn)] : []),
    ],
  };
}

/**
 * The erasure job: list every version under `96bulls/` and delete them. No
 * content access (no GetObject, no key use) and no writes.
 */
export function transcriptEraserPolicy(bucketArn: string) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      {
        Sid: "ListVersionsUnderPrefix",
        Effect: "Allow" as const,
        Action: ["s3:ListBucket", "s3:ListBucketVersions"],
        Resource: [bucketArn],
        Condition: { StringLike: { "s3:prefix": [`${TENANT_KEY_BASE}/*`] } },
      },
      { Sid: "DeleteEveryVersion", Effect: "Allow" as const, Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"], Resource: [allObjects(bucketArn)] },
      {
        Sid: "NoContentNoWrites",
        Effect: "Deny" as const,
        Action: ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:PutBucketPolicy", "s3:PutLifecycleConfiguration", "s3:PutBucketVersioning", "s3:DeleteBucket"],
        Resource: [bucketArn, `${bucketArn}/*`],
      },
    ],
  };
}

/** Management events (unless another trail has them) and S3 data events for the transcripts bucket only. */
export function transcriptTrailSelectors(bucketName: string, managementEvents: boolean) {
  return [
    ...(managementEvents ? [{ name: "management-events", fieldSelectors: [{ field: "eventCategory", equals: ["Management"] }] }] : []),
    {
      name: "transcript-object-events",
      fieldSelectors: [
        { field: "eventCategory", equals: ["Data"] },
        { field: "resources.type", equals: ["AWS::S3::Object"] },
        { field: "resources.ARN", startsWith: [`arn:aws:s3:::${bucketName}/`] },
      ],
    },
  ];
}

const PUBLIC_ACCESS_BLOCK = { blockPublicAcls: true, ignorePublicAcls: true, blockPublicPolicy: true, restrictPublicBuckets: true } as const;

export interface TranscriptStageInputs {
  stage: string;
  accountId: string;
  region: string;
  budgetUsd: number;
  budgetEmail: string;
  transcriptStore: TranscriptStoreInputs;
  /** Default off. HISTORY_UPLOAD_DIRECT_INFRA=on: the direct-to-S3 upload inbox (see the header). */
  historyUploadDirectInfra?: boolean;
  tags: (component: string) => Record<string, string>;
}

/** Declares the transcript store. Production stages are never destroyed (deploy-guard NON_DESTROYABLE). */
export const transcriptStoreStage = (i: TranscriptStageInputs) =>
  Effect.gen(function* () {
    // Defense in depth for direct callers: refuse before declaring the first resource.
    if (i.stage === TRANSCRIPT_STAGE || i.transcriptStore.bufferedGcRoleArn !== undefined)
      assertBufferedGcRoleArn(i.transcriptStore.bufferedGcRoleArn, i.accountId);
    if (i.transcriptStore.crossAccountWorkerRoleArn !== undefined) assertCrossAccountWorkerRoleArn(i.transcriptStore.crossAccountWorkerRoleArn, i.accountId);
    if (i.transcriptStore.rearmSweeperRoleArn !== undefined) assertRearmSweeperRoleArn(i.transcriptStore.rearmSweeperRoleArn);
    if (i.transcriptStore.sessionAnalysisRunnerRoleArn !== undefined) assertSessionAnalysisRunnerRoleArn(i.transcriptStore.sessionAnalysisRunnerRoleArn);
    if (i.transcriptStore.backlogOpsRoles !== undefined) assertBacklogOpsRoles(i.transcriptStore.backlogOpsRoles, i.accountId, i.stage);
    assertInboxAuthorityKeyRoot(i.transcriptStore.inboxAuthorityKeyRoot, (why) => { throw new Error(why); });
    const adopt = assertStoreAdoptIdentities(i.transcriptStore, i.stage, i.accountId, i.region, (why) => { throw new Error(`96bulls: ${i.stage}: ${why}. Nothing was created.`); });
    const uploadDirect = i.historyUploadDirectInfra === true;
    if (i.historyUploadDirectInfra !== undefined && typeof i.historyUploadDirectInfra !== "boolean")
      throw new Error("96bulls: historyUploadDirectInfra must be a boolean. Nothing was created.");
    if (i.transcriptStore.inboxBridgeUserArn !== undefined) {
      assertInboxBridgeUserArn(i.transcriptStore.inboxBridgeUserArn, i.accountId, i.stage);
      // The wall and the key grants it joins exist only with the upload inbox and one of its principals.
      if (!uploadDirect || (i.transcriptStore.uploadControlRoleArn === undefined && i.transcriptStore.uploadPresignIssuer !== true))
        throw new Error("96bulls: transcriptStore.inboxBridgeUserArn needs the upload inbox (historyUploadDirectInfra on, with a presigned issuer or an upload role). Nothing was created.");
    }
    if (uploadDirect) {
      const refuse = (why: string): never => { throw new Error(`96bulls: ${i.stage} historyUploadDirectInfra is on: ${why}. Nothing was created.`); };
      assertUploadControlRoleArn(i.transcriptStore.uploadControlRoleArn, refuse);
      // Desktops upload either with STS credentials from the desktop-upload role (relay-control vends them:
      // uploadControlRoleArn is the only principal it trusts) or with presigned URLs signed by the issuer user
      // (uploadPresignIssuer; hosted Cloud). With the issuer only, no desktop-upload role is created.
      if (i.transcriptStore.uploadControlRoleArn === undefined && i.transcriptStore.uploadPresignIssuer !== true)
        refuse("transcriptStore.uploadControlRoleArn is required (the only principal the desktop-upload role trusts) unless transcriptStore.uploadPresignIssuer is true");
      if (i.transcriptStore.sessionPipeline === undefined) refuse("transcriptStore.sessionPipeline is required (one notification configuration carries both queue rules)");
      assertHostedUploadInboxSse(i.transcriptStore.uploadInboxSse, true, refuse);
      assertUploadAdmissionInputs(i.transcriptStore.uploadAdmission, true, refuse);
    } else {
      // Inert while off, but a hosted input never names anything but aws:kms, and a consumer setting is well formed.
      const refuseOff = (why: string): never => { throw new Error(`96bulls: ${i.stage}: ${why}. Nothing was created.`); };
      if (i.transcriptStore.uploadInboxSse !== undefined) assertHostedUploadInboxSse(i.transcriptStore.uploadInboxSse, false, refuseOff);
      assertUploadAdmissionInputs(i.transcriptStore.uploadAdmission, false, refuseOff);
    }
    if (i.transcriptStore.uploadPresignIssuer !== undefined && i.transcriptStore.uploadPresignIssuer !== true)
      throw new Error(`96bulls: ${i.stage}: transcriptStore.uploadPresignIssuer must be true (omit for off). Nothing was created.`);
    if (i.transcriptStore.uploadOrgFenceAuthority !== undefined && i.transcriptStore.uploadOrgFenceAuthority !== true)
      throw new Error("96bulls: uploadOrgFenceAuthority must be true (omit for off). Nothing was created.");
    if (i.transcriptStore.uploadOrgFenceAuthority === true && (!uploadDirect || i.transcriptStore.uploadControlRoleArn === undefined))
      throw new Error("96bulls: uploadOrgFenceAuthority requires historyUploadDirectInfra on and its Control role. Nothing was created.");
    if (i.transcriptStore.uploadOrgFenceAuthority === true) controlFenceRoleAccount(i.transcriptStore.uploadControlRoleArn);
    const controlFenceGrant = i.transcriptStore.uploadOrgFenceAuthority === true
      ? { controlOrgFenceAuthorityRoleArn: i.transcriptStore.uploadControlRoleArn! } : {};
    const n = transcriptNames(i.stage, i.accountId);
    const eraserArn = userArn(i.accountId, n.userPath, n.eraser);
    const u = uploadInboxNames(i.stage, i.accountId, i.region);
    const wall = uploadDirect ? { denyUploadInbox: true } : {};
    const user = (id: string, userName: string, purpose: string, policy: object) =>
      AWS.IAM.User(id, {
        userName,
        path: n.userPath,
        inlinePolicies: { transcripts: policy as never },
        tags: { ...i.tags("iam"), "96bulls:purpose": purpose },
      });

    // Principals first: the key policy names them, and KMS refuses a principal that does not exist (yet).
    const writer = yield* user("transcript-writer", n.writer, "relayhistory-worker-writes-transcripts", transcriptWriterPolicy(n.bucketArn, wall));
    const reader = yield* user("transcript-reader", n.reader, "history-indexer-reads-transcripts", transcriptReaderPolicy(n.bucketArn, wall));
    const eraser = yield* user("transcript-eraser", n.eraser, "erasure-job-deletes-versions", transcriptEraserPolicy(n.bucketArn));
    const srvWriter = yield* user(
      "transcript-srv-writer",
      n.srvWriter,
      "relayhistory-api-worker-writes-live-transcripts",
      transcriptSrvWriterPolicy({
        bucketArn: n.bucketArn,
        accountId: i.accountId,
        region: i.region,
        keyAlias: n.keyAlias,
        inboxAuthorityKeyRoot: i.transcriptStore.inboxAuthorityKeyRoot,
        ...wall,
      }),
    );

    // historyUploadDirectInfra: the desktop-upload role, before the key and bucket whose policies name it.
    const role = (id: string, roleName: string, purpose: string, trust: object, policy: object) =>
      AWS.IAM.Role(id, {
        roleName,
        path: u.rolePath,
        assumeRolePolicyDocument: trust as never,
        inlinePolicies: { "upload-inbox": policy as never },
        tags: { ...i.tags("iam"), "96bulls:purpose": purpose },
      } as never);
    const uploadRole = uploadDirect && i.transcriptStore.uploadControlRoleArn !== undefined
      ? yield* role(
          "desktop-upload-role",
          u.uploadRole,
          "relay-control-vends-desktop-upload-credentials",
          desktopUploadTrustPolicy({ controlRoleArn: i.transcriptStore.uploadControlRoleArn! }),
          desktopUploadPolicy({ bucketArn: n.bucketArn, accountId: i.accountId, region: i.region, keyAlias: n.keyAlias }),
        )
      : undefined;
    // CloudTrail into its own bucket and key, as in the baseline (hardening.ts trailKeyPolicy).
    const trailKey = yield* AWS.KMS.Key("trail-key", {
      description: `96bulls ${i.stage}: CloudTrail log files`,
      enableKeyRotation: true,
      deletionWindow: "30 days",
      policy: JSON.stringify(trailKeyPolicy(i.accountId, i.region, n.trail, i.transcriptStore.auditPrincipalArn ?? null)),
      tags: i.tags("cloudtrail"),
    });
    yield* AWS.KMS.Alias("trail-key-alias", { aliasName: n.trailKeyAlias, targetKeyId: trailKey.keyId });
    const trailArn = `arn:aws:s3:::${n.trailBucket}`;
    const trailBucket = yield* AWS.S3.Bucket("trail-logs", {
      bucketName: n.trailBucket,
      versioning: "Enabled",
      encryption: { sseAlgorithm: "aws:kms", kmsMasterKeyId: trailKey.keyArn, bucketKeyEnabled: true, blockedEncryptionTypes: ["SSE-C"] },
      publicAccessBlock: PUBLIC_ACCESS_BLOCK,
      objectOwnership: "BucketOwnerEnforced",
      policy: trailLogBucketPolicy({ bucketArn: trailArn, trailArn: `arn:aws:cloudtrail:${i.region}:${i.accountId}:trail/${n.trail}`, accountId: i.accountId }) as never,
      lifecycleRules: trailLifecycleRules() as never,
      tags: i.tags("cloudtrail"),
    });
    const trail = yield* AWS.CloudTrail.Trail("trail", {
      trailName: n.trail,
      s3BucketName: trailBucket.bucketName,
      isMultiRegionTrail: true,
      enableLogFileValidation: true,
      kmsKeyId: trailKey.keyArn as unknown as string,
      isLogging: true,
      advancedEventSelectors: transcriptTrailSelectors(n.bucket, i.transcriptStore.managementEvents ?? true),
      tags: i.tags("cloudtrail"),
    });

    // The session pipeline's function (and so its Alchemy-owned execution role) comes before the key
    // and the bucket, whose policies grant that role read access (session-pipeline.ts).
    const pipeline = i.transcriptStore.sessionPipeline;
    const pipelineFn = pipeline
      ? yield* sessionPipelineFunction({ stage: i.stage, accountId: i.accountId, region: i.region, p: pipeline, tags: i.tags, bucket: n.bucket })
      : undefined;
    const pipelineRoleArn = pipelineFn ? ((pipelineFn as unknown as { roleArn: string }).roleArn) : undefined;

    // historyUploadDirectInfra: the upload-admission consumer (and so its Alchemy-owned role, the consumer
    // principal every inbox grant names) comes before the key and the bucket, as the pipeline's does.
    const uploadFn = uploadDirect
      ? yield* AWS.Lambda.Function("upload-admission", uploadAdmissionFunctionProps({ stage: i.stage, bucket: n.bucket, names: u, p: i.transcriptStore.uploadAdmission!, sse: i.transcriptStore.uploadInboxSse! }) as never)
      : undefined;
    // The hosted presigned issuer (opt-in on top of the flag): a principal the wall and the key policy name.
    const presignIssuer = uploadFn && i.transcriptStore.uploadPresignIssuer === true
      ? yield* user(PRESIGN_ISSUER_RESOURCE, presignIssuerUserName(i.stage), "cloud-presigns-desktop-uploads", uploadPresignIssuerPolicy({ bucketArn: n.bucketArn, accountId: i.accountId, region: i.region, keyAlias: n.keyAlias }))
      : undefined;
    const uploadInboxRoles =
      uploadFn && (uploadRole || presignIssuer)
        ? {
            ...(uploadRole ? { uploadRoleArn: (uploadRole as unknown as { roleArn: string }).roleArn } : {}),
            consumerRoleArn: (uploadFn as unknown as { roleArn: string }).roleArn,
            ...(presignIssuer ? { presignIssuerArn: presignIssuer.userArn as unknown as string } : {}),
            ...(i.transcriptStore.inboxBridgeUserArn !== undefined ? { inboxBridgeArn: i.transcriptStore.inboxBridgeUserArn } : {}),
            // STS uploads only: relay-control's role reads privacy journals (controlJournalBucketStatements).
            ...(uploadRole && i.transcriptStore.uploadControlRoleArn !== undefined ? { controlRoleArn: i.transcriptStore.uploadControlRoleArn } : {}),
          }
        : undefined;

    // Lane F1: with analysisBucket on, the read API (and so its role) comes before the key and the
    // bucket, whose policies then grant that role GetObject/Decrypt on the analysis results only.
    const readApiInputs = i.transcriptStore.sessionReadApi;
    const readApiEarly = readApiInputs?.analysisBucket
      ? yield* sessionReadApi({ stage: i.stage, p: readApiInputs, tags: i.tags, analysisBucketName: n.bucket })
      : null;
    const readApiRoleArn = readApiEarly ? (readApiEarly.roleArn as unknown as string) : undefined;

    const key = yield* AWS.KMS.Key("transcripts-key", {
      description: `96bulls ${i.stage}: transcript objects (SSE-KMS, per-object data keys)`,
      enableKeyRotation: true,
      deletionWindow: "30 days",
      policy: transcriptKeyPolicy({
        ...controlFenceGrant,
        accountId: i.accountId,
        region: i.region,
        bucketName: n.bucket,
        writerArn: writer.userArn as unknown as string,
        srvWriterArn: srvWriter.userArn as unknown as string,
        readerArn: reader.userArn as unknown as string,
        bufferedGcRoleArn: i.transcriptStore.bufferedGcRoleArn,
        ...(i.transcriptStore.crossAccountWorkerRoleArn !== undefined ? { crossAccountWorkerRoleArn: i.transcriptStore.crossAccountWorkerRoleArn } : {}),
        ...(i.transcriptStore.rearmSweeperRoleArn !== undefined ? { rearmSweeperRoleArn: i.transcriptStore.rearmSweeperRoleArn } : {}),
        ...(i.transcriptStore.sessionAnalysisRunnerRoleArn !== undefined ? { sessionAnalysisRunnerRoleArn: i.transcriptStore.sessionAnalysisRunnerRoleArn } : {}),
        ...(i.transcriptStore.backlogOpsRoles !== undefined ? { backlogOps: { stage: i.stage, roles: i.transcriptStore.backlogOpsRoles } } : {}),
        ...(pipelineRoleArn ? { pipelineRoleArn } : {}),
        ...(pipeline?.analysisJobs?.enabled ? { analysisResults: true } : {}),
        ...(pipeline?.overlapAlerts ? { overlapAlerts: true } : {}),
        ...(readApiRoleArn ? { readApiRoleArn } : {}),
        ...(uploadInboxRoles ? { uploadInbox: uploadInboxRoles } : {}),
      }) as never,
      // Also orders the key after the trail: the trail audits its use from the first call, and the
      // trail chain gives IAM time to propagate the new users KMS validates as principals.
      tags: { ...i.tags("kms"), "96bulls:audit-trail": trail.trailName as unknown as string },
    });
    yield* AWS.KMS.Alias("transcripts-key-alias", { aliasName: n.keyAlias, targetKeyId: key.keyId });

    // adoptIdentities: the hand-made identities, adopted in place (after the key: the bridge's policy names it).
    if (adopt)
      yield* declareAdoptedIdentities(
        adoptedIdentities(adopt, { stage: i.stage, accountId: i.accountId, region: i.region, bucketName: n.bucket, keyAlias: n.keyAlias, keyArn: key.keyArn as unknown as string }),
        i.tags,
      );

    const accessLogs = yield* AWS.S3.Bucket("access-logs", {
      bucketName: n.accessLogBucket,
      versioning: "Enabled",
      // S3 server access logging delivers only to SSE-S3 buckets.
      encryption: { sseAlgorithm: "AES256", blockedEncryptionTypes: ["SSE-C"] },
      publicAccessBlock: PUBLIC_ACCESS_BLOCK,
      objectOwnership: "BucketOwnerEnforced",
      policy: accessLogBucketPolicy({ logBucketArn: `arn:aws:s3:::${n.accessLogBucket}`, sourceBucketArn: n.bucketArn, accountId: i.accountId }) as never,
      lifecycleRules: accessLogLifecycleRules() as never,
      tags: i.tags("access-logs"),
    });

    const transcripts = yield* AWS.S3.Bucket("transcripts", {
      bucketName: n.bucket,
      // No force-destroy, no Object Lock: erasure must be able to remove every version.
      objectLockEnabled: false,
      versioning: "Enabled",
      encryption: { sseAlgorithm: "aws:kms", kmsMasterKeyId: key.keyArn, bucketKeyEnabled: false, blockedEncryptionTypes: ["SSE-C"] },
      publicAccessBlock: PUBLIC_ACCESS_BLOCK,
      objectOwnership: "BucketOwnerEnforced",
      policy: [
        ...transcriptBucketPolicy({ ...controlFenceGrant, bucketArn: n.bucketArn, keyArn: key.keyArn as unknown as string, eraserArn, accountId: i.accountId, bufferedGcRoleArn: i.transcriptStore.bufferedGcRoleArn, ...(i.transcriptStore.crossAccountWorkerRoleArn !== undefined ? { crossAccountWorkerRoleArn: i.transcriptStore.crossAccountWorkerRoleArn } : {}), ...(i.transcriptStore.rearmSweeperRoleArn !== undefined ? { rearmSweeperRoleArn: i.transcriptStore.rearmSweeperRoleArn } : {}), ...(i.transcriptStore.sessionAnalysisRunnerRoleArn !== undefined ? { sessionAnalysisRunnerRoleArn: i.transcriptStore.sessionAnalysisRunnerRoleArn } : {}), ...(pipelineRoleArn && pipeline?.analysisJobs?.enabled ? { analysisDeleterArn: pipelineRoleArn } : {}), ...(uploadInboxRoles ? { uploadInbox: uploadInboxRoles } : {}) }),
        ...(pipelineRoleArn ? pipelineBucketStatements({ bucketArn: n.bucketArn, roleArn: pipelineRoleArn, analysisResults: pipeline?.analysisJobs?.enabled === true, ...(pipeline?.overlapAlerts ? { overlapAlerts: true } : {}) }) : []),
        ...(readApiRoleArn ? [readApiAnalysisBucketStatement({ bucketArn: n.bucketArn, roleArn: readApiRoleArn, glob: ANALYSIS_RESULT_OBJECT_GLOB })] : []),
        ...(uploadInboxRoles ? uploadAdmissionBucketStatements({ bucketArn: n.bucketArn, consumerRoleArn: uploadInboxRoles.consumerRoleArn, promotionObjects: srvWriterObjects(n.bucketArn, i.transcriptStore.inboxAuthorityKeyRoot), ledgerLogCommit: i.transcriptStore.uploadAdmission?.ledgerLogCommit === "on" }) : []),
        // Last, as live: the rearm sweeper's five statements (unset, the policy is byte-identical).
        ...(i.transcriptStore.rearmSweeperRoleArn !== undefined ? rearmSweeperBucketStatements({ bucketArn: n.bucketArn, roleArn: i.transcriptStore.rearmSweeperRoleArn }) : []),
      ] as never,
      lifecycleRules: transcriptLifecycleRules({ uploadInbox: uploadInboxRoles !== undefined && i.transcriptStore.uploadInboxLifecycle === true }) as never,
      logging: { targetBucket: accessLogs.bucketName as unknown as string, targetPrefix: ACCESS_LOG_PREFIX, targetObjectKeyFormat: { PartitionedPrefix: { PartitionDateSource: "EventTime" } } as never },
      tags: i.tags("transcripts"),
    });

    // historyUploadDirectInfra: S3 (this bucket only) -> upload-admission queue -> the consumer
    // Lambda. Same shape as the session-events queue (session-pipeline.ts).
    let uploadInbox: { queueUrl: string; queueArn: unknown; dlqArn: unknown; uploadRoleArn?: string; consumerRoleArn: string; functionName: string; secretName: string; mappingUuid: unknown; presignIssuerUser?: string; consumerEnvironment: ReturnType<typeof uploadAdmissionEnvironment> } | undefined;
    if (uploadInboxRoles && uploadFn) {
      const uploadDlq = yield* AWS.SQS.Queue("upload-admission-dlq", {
        queueName: u.dlq,
        messageRetentionPeriod: UPLOAD_ADMISSION_DLQ_RETENTION,
        sqsManagedSseEnabled: true,
        policy: uploadAdmissionDlqPolicy({ dlqArn: u.dlqArn }),
        tags: i.tags("upload-inbox"),
      } as never);
      const uploadQueue = yield* AWS.SQS.Queue("upload-admission-events", {
        queueName: u.queue,
        visibilityTimeout: `${UPLOAD_ADMISSION_VISIBILITY_TIMEOUT_SECONDS} seconds`,
        messageRetentionPeriod: UPLOAD_ADMISSION_QUEUE_RETENTION,
        receiveMessageWaitTime: "20 seconds",
        sqsManagedSseEnabled: true,
        redrivePolicy: { deadLetterTargetArn: uploadDlq.queueArn as unknown as string, maxReceiveCount: UPLOAD_ADMISSION_MAX_RECEIVE_COUNT },
        policy: uploadAdmissionQueuePolicy({ queueArn: u.queueArn, bucketArn: n.bucketArn, accountId: i.accountId, consumerRoleArn: uploadInboxRoles.consumerRoleArn }),
        tags: i.tags("upload-inbox"),
      } as never);
      const alarm = (id: string, props: Record<string, unknown>) =>
        AWS.CloudWatch.Alarm(id, { ActionsEnabled: false, TreatMissingData: "notBreaching", ...props, tags: i.tags("upload-inbox") } as never);
      yield* alarm("upload-admission-dlq-alarm", {
        name: `${u.dlq}-not-empty`,
        AlarmDescription: "Desktop uploads exhausted their admission retries: unscrubbed-at-rest bytes wait in the upload inbox.",
        Namespace: "AWS/SQS",
        MetricName: "ApproximateNumberOfMessagesVisible",
        Dimensions: [{ Name: "QueueName", Value: u.dlq }],
        Statistic: "Maximum",
        Period: 300,
        EvaluationPeriods: 1,
        Threshold: 0,
        ComparisonOperator: "GreaterThanThreshold",
      });
      yield* alarm("upload-admission-age-alarm", {
        name: `${u.queue}-backlog-age`,
        AlarmDescription: "Oldest upload-admission event is older than 15 minutes: the consumer is behind or failing.",
        Namespace: "AWS/SQS",
        MetricName: "ApproximateAgeOfOldestMessage",
        Dimensions: [{ Name: "QueueName", Value: u.queue }],
        Statistic: "Maximum",
        Period: 300,
        EvaluationPeriods: 3,
        Threshold: 900,
        ComparisonOperator: "GreaterThanThreshold",
      });
      yield* alarm("upload-admission-errors-alarm", {
        name: `${u.function}-errors`,
        AlarmDescription: "Upload-admission invocations are failing (init, timeouts, crashes).",
        Namespace: "AWS/Lambda",
        MetricName: "Errors",
        Dimensions: [{ Name: "FunctionName", Value: u.function }],
        Statistic: "Sum",
        Period: 300,
        EvaluationPeriods: 3,
        Threshold: 0,
        ComparisonOperator: "GreaterThanThreshold",
      });
      // A container only: the operator sets the value from 1Password (UPLOAD_WITNESS_KEY and the Cloudflare
      // Queues token, upload-admission-hosted.ts). Alchemy state never holds it.
      yield* AWS.SecretsManager.Secret("upload-admission-secret", {
        name: u.secret,
        description: "96bulls upload admission: upload witness key and Cloudflare admission-queue token (JSON)",
        resourcePolicy: uploadAdmissionSecretPolicy({ roleArn: uploadInboxRoles.consumerRoleArn }),
        recoveryWindowInDays: 7,
        tags: i.tags("upload-inbox"),
      } as never);
      const mapping = yield* AWS.Lambda.EventSourceMapping("upload-admission-mapping", uploadAdmissionMappingProps({
        functionName: (uploadFn as unknown as { functionName: string }).functionName,
        queueArn: uploadQueue.queueArn as unknown as string,
        tags: i.tags("upload-inbox"),
      }) as never);
      uploadInbox = {
        queueUrl: u.queueUrl,
        queueArn: uploadQueue.queueArn,
        dlqArn: uploadDlq.queueArn,
        ...(uploadInboxRoles.uploadRoleArn ? { uploadRoleArn: uploadInboxRoles.uploadRoleArn } : {}),
        consumerRoleArn: uploadInboxRoles.consumerRoleArn,
        functionName: u.function,
        secretName: u.secret,
        mappingUuid: (mapping as unknown as { uuid: string }).uuid,
        ...(uploadInboxRoles.presignIssuerArn ? { presignIssuerUser: presignIssuerUserName(i.stage) } : {}),
        // The consumer function's environment carries this (uploadAdmissionFunctionEnv): HISTORY_UPLOAD_INBOX_SSE=aws:kms.
        consumerEnvironment: uploadAdmissionEnvironment(i.transcriptStore.uploadInboxSse!),
      };
    }

    const sessionPipeline =
      pipeline && pipelineFn
        ? yield* sessionPipelineWiring({
            stage: i.stage,
            accountId: i.accountId,
            region: i.region,
            p: pipeline,
            tags: i.tags,
            bucketArn: n.bucketArn,
            fn: pipelineFn as unknown as { functionName: unknown; functionArn: unknown; roleArn: unknown },
            ...(uploadInbox ? { uploadQueueArn: u.queueArn } : {}),
          })
        : null;

    const readApi = readApiEarly ?? (readApiInputs ? yield* sessionReadApi({ stage: i.stage, p: readApiInputs, tags: i.tags }) : null);

    yield* AWS.Budgets.Budget("budget", {
      budgetName: n.budget,
      budgetType: "COST",
      timeUnit: "MONTHLY",
      budgetLimit: { amount: String(i.budgetUsd), unit: "USD" },
      notifications: [
        { notificationType: "ACTUAL", comparisonOperator: "GREATER_THAN", threshold: Math.round(i.budgetUsd * 0.8), thresholdType: "ABSOLUTE_VALUE", subscribers: [{ subscriptionType: "EMAIL", address: i.budgetEmail }] },
        { notificationType: "FORECASTED", comparisonOperator: "GREATER_THAN", threshold: i.budgetUsd, thresholdType: "ABSOLUTE_VALUE", subscribers: [{ subscriptionType: "EMAIL", address: i.budgetEmail }] },
      ],
    });

    return {
      bucket: transcripts.bucketName,
      kmsKeyArn: key.keyArn,
      kmsKeyAlias: n.keyAlias,
      keyPrefix: TENANT_KEY_BASE,
      accessLogBucket: accessLogs.bucketName,
      trail: trail.trailName,
      writerUser: writer.userName,
      readerUser: reader.userName,
      eraserUser: eraser.userName,
      srvWriterUser: srvWriter.userName,
      sessionPipeline,
      sessionReadApi: readApi,
      ...(uploadInbox ? { uploadInbox } : {}),
    };
  });
