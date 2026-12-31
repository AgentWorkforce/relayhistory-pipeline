/**
 * The sessions-prod session read API (src/session-read-api): one Lambda behind
 * its Function URL, serving relayhistory's /v1 event reads from ClickHouse
 * `transcript_events` with Supabase for erasure. Declared inside the
 * `aws-sessions-prod` transcript-store stage, opt-in with
 * `transcriptStore.sessionReadApi`.
 *
 *   Cloud Worker --HTTPS, Bearer RelayAuth assertion (aud = this origin)--> Function URL
 *       --> Lambda session-read-api --> ClickHouse Cloud (SELECT-only user)
 *                                   --> Supabase (bulls96_read_api role)
 *
 * The Function URL is `authType: NONE` because the caller is a Cloudflare
 * Worker with no AWS identity; every /v1 request is authenticated by the
 * application (RS256 RelayAuth assertion bound to this exact origin). Until
 * `origin` is set (a second apply, once the URL exists) every request is 401.
 *
 * The function reads no bucket, key or queue: its only grant is the secret's
 * resource policy (GetSecretValue for the function's own role). The role
 * Alchemy creates gets nothing else. The one exception is opt-in: with
 * `analysisBucket: true` (lane F1) the transcript bucket and key policies let
 * this role GetObject/Decrypt the session-analysis result objects only
 * (96bulls/<org>/v1/.../normalized/session-analysis-v2/*), and the function gets
 * READ_API_ANALYSIS_BUCKET. It is enabled in the same reviewed plan phase as
 * `sessionPipeline.analysisJobs` (transcript-store.ts sessionAnalysisJobPhase).
 */
import * as AWS from "@alchemy.run/aws";
import * as Effect from "effect/Effect";
import { isWorkGroupsWorkspaceList, READ_API_WORK_GROUPS_WORKSPACES } from "../../src/session-read-api/config.ts";

export interface SessionReadApiInputs {
  /**
   * ISO timestamp from which ClickHouse holds complete history (the backfill
   * start), or "epoch" once backfill is proven complete. Older reads get 501
   * and the caller falls back.
   */
  completeSince: string;
  /** This function's URL origin (https://<id>.lambda-url.us-east-1.on.aws). Omit on the first apply. */
  origin?: string;
  /**
   * Reserved concurrency (an integer 2-50). Default 10.
   *
   * `"none"` reserves nothing: the function runs from the account's unreserved
   * pool. It exists only for an account whose Lambda concurrency quota is below
   * the default (a new account starts at 10, and AWS keeps 10 unreserved, so any
   * reservation is refused). It is never the default, and must be removed once
   * the quota is raised. Throttles are alarmed either way
   * (`session-read-api-throttles-alarm`).
   */
  reservedConcurrency?: number | "none";
  /** Lane F1: serve GET/POST /v1/sessions/:id/analysis from the transcript bucket. Default off. */
  analysisBucket?: boolean;
  /**
   * Serve the native session summary reads (GET /v1/sessions/:id/summary and the summary activity; the function
   * gets READ_API_BRIEF_SUMMARY_ENABLED=true). Default off: absent, the env is unchanged and those reads stay 501
   * `summary_not_configured`. Needs sessions.session_briefs and 20261105056000 applied, or those reads 501 anyway.
   */
  briefSummary?: boolean;
  /**
   * Serve GET /v1/sessions?includeShortSummary=recorded (READ_API_LIST_SHORT_SUMMARY_ENABLED=true). Default off:
   * absent, the param stays 501 `param_includeShortSummary` and the list shape is unchanged either way.
   */
  listShortSummary?: boolean;
  /**
   * Serve GET /v1/sessions?includeReadiness=true and ?readyOnly=true (READ_API_LIST_READINESS_ENABLED=true). Default
   * off: absent, the env is unchanged, either param stays 501 `param_includeReadiness` / `param_readyOnly`, and the
   * list is unchanged either way. Needs 20261105062200 applied, or those requests answer 501 `directory_not_migrated`.
   */
  listReadiness?: boolean;
  /**
   * Serve GET /v1/relayfacts and GET /v1/relayfacts/:topic (READ_API_RELAYFACTS_ENABLED=true; docs/relayfacts.md).
   * Default off: absent, the env is unchanged and both routes stay 501 `relayfacts_disabled`. Needs 062080 and
   * 062090 applied, and each workspace still needs the `relayfacts` canary.
   */
  relayfacts?: boolean;
  /**
   * Serve GET /v1/session-intel/work-groups (READ_API_WORK_GROUPS_ENABLED=true). Default off. The separately
   * provisioned session-read-api secret must contain work_groups_cursor_key before this can return pages.
   */
  workGroups?: boolean;
  /** Serve POST /v1/sessions/visibility (READ_API_SESSION_VISIBILITY_ENABLED=true). Default off. */
  sessionVisibility?: boolean;
  /** Comma-separated workspace IDs or "*". Absent or empty denies every workspace. */
  workGroupsWorkspaces?: string;
}

export const SESSION_READ_API_RESOURCES = [
  "session-read-api",
  "session-read-api-secret",
  "session-read-api-errors-alarm",
  "session-read-api-throttles-alarm",
] as const;

export const READ_API_TIMEOUT_SECONDS = 10;
export const READ_API_MEMORY_MB = 1024;

export interface SessionReadApiNames {
  function: string;
  secret: string;
}

export function sessionReadApiNames(stage: string): SessionReadApiNames {
  return { function: `96bulls-${stage}-session-read-api`, secret: `96bulls/${stage}/session-read-api` };
}

const ORIGIN = /^https:\/\/[a-z0-9]{32}\.lambda-url\.us-east-1\.on\.aws$/;

export function assertSessionReadApiInputs(p: unknown, refuse: (why: string) => never): asserts p is SessionReadApiInputs {
  if (p === null || typeof p !== "object" || Array.isArray(p) || Object.getPrototypeOf(p) !== Object.prototype)
    refuse("transcriptStore.sessionReadApi must be a plain object");
  const v = p as Record<string, unknown>;
  for (const k of Object.keys(v))
    if (k !== "completeSince" && k !== "origin" && k !== "reservedConcurrency" && k !== "analysisBucket" && k !== "briefSummary" && k !== "listShortSummary" && k !== "listReadiness" && k !== "relayfacts" && k !== "workGroups" && k !== "sessionVisibility" && k !== "workGroupsWorkspaces")
      refuse(`transcriptStore.sessionReadApi.${k} is not a known setting`);
  if (typeof v.completeSince !== "string" || (v.completeSince !== "epoch" && !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/.test(v.completeSince)))
    refuse('transcriptStore.sessionReadApi.completeSince must be an ISO UTC timestamp or "epoch"');
  if (v.origin !== undefined && (typeof v.origin !== "string" || !ORIGIN.test(v.origin)))
    refuse("transcriptStore.sessionReadApi.origin must be this function's us-east-1 Function URL origin (no path)");
  if (v.analysisBucket !== undefined && typeof v.analysisBucket !== "boolean")
    refuse("transcriptStore.sessionReadApi.analysisBucket must be a boolean");
  for (const k of ["briefSummary", "listShortSummary", "listReadiness", "relayfacts", "workGroups", "sessionVisibility"] as const)
    if (v[k] !== undefined && typeof v[k] !== "boolean") refuse(`transcriptStore.sessionReadApi.${k} must be a boolean`);
  if (v.workGroupsWorkspaces !== undefined &&
      (typeof v.workGroupsWorkspaces !== "string" || (v.workGroupsWorkspaces.trim() && !isWorkGroupsWorkspaceList(v.workGroupsWorkspaces))))
    refuse('transcriptStore.sessionReadApi.workGroupsWorkspaces must be empty, "*" or comma-separated workspace IDs');
  if (v.reservedConcurrency !== undefined && v.reservedConcurrency !== "none" && !(Number.isInteger(v.reservedConcurrency) && (v.reservedConcurrency as number) >= 2 && (v.reservedConcurrency as number) <= 50))
    refuse('transcriptStore.sessionReadApi.reservedConcurrency must be an integer from 2 to 50, or "none" (only below the default account quota)');
}

/** Only the read API's role reads its secret. */
export function sessionReadApiSecretPolicy(i: { roleArn: string }) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      { Sid: "SessionReadApiReads", Effect: "Allow" as const, Principal: { AWS: i.roleArn }, Action: "secretsmanager:GetSecretValue", Resource: "*" },
    ],
  };
}

/** Production RelayAuth endpoints the read API verifies Cloud's assertions against. */
export const RELAYAUTH_PROD_JWKS_URL = "https://api.relayauth.dev/.well-known/jwks.json";
export const RELAYAUTH_PROD_ISSUER = "https://relayauth.dev";

/** Lane F1: the result object root the read API may GetObject/Decrypt (session-pipeline.ts ANALYSIS_RESULT_OBJECT_GLOB). */
export function readApiAnalysisBucketStatement(i: { bucketArn: string; roleArn: string; glob: string }) {
  return { Sid: "SessionReadApiReadsAnalysisResults", Effect: "Allow" as const, Principal: { AWS: i.roleArn }, Action: ["s3:GetObject"], Resource: [`${i.bucketArn}/${i.glob}`] };
}
export function readApiAnalysisKeyStatement(i: { accountId: string; region: string; bucketName: string; roleArn: string; glob: string }) {
  return {
    Sid: "SessionReadApiDecryptsAnalysisResultsViaS3",
    Effect: "Allow" as const,
    Principal: { AWS: i.roleArn },
    Action: ["kms:Decrypt"],
    Resource: "*",
    Condition: {
      StringEquals: { "kms:ViaService": `s3.${i.region}.amazonaws.com`, "kms:CallerAccount": i.accountId },
      StringLike: { "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${i.bucketName}/${i.glob}` },
    },
  };
}

export function sessionReadApiEnv(i: { stage: string; names: SessionReadApiNames; p: SessionReadApiInputs; analysisBucketName?: string }) {
  return {
    DEPLOYMENT: i.stage,
    DEPLOYMENT_ID: i.stage,
    OTEL_SERVICE_NAME: "96bulls-session-read-api",
    SESSION_READ_API_SECRET_ARN: i.names.secret,
    READ_API_COMPLETE_SINCE: i.p.completeSince,
    // Empty until the second apply: the app then refuses every token.
    READ_API_ORIGIN: i.p.origin ?? "",
    // Production RelayAuth (the values relayhistory-cloud deploys with, repo vars RELAYAUTH_*).
    // The shared verifier's fallback JWKS, https://relayauth.dev/.well-known/jwks.json, does not
    // resolve, so without this every token failed the JWKS fetch and Cloud saw only 401s.
    RELAYAUTH_JWKS_URL: RELAYAUTH_PROD_JWKS_URL,
    RELAYAUTH_ISSUER: RELAYAUTH_PROD_ISSUER,
    // Lane F1: present only when analysisBucket is on, so existing deploys see no env change.
    ...(i.p.analysisBucket && i.analysisBucketName ? { READ_API_ANALYSIS_BUCKET: i.analysisBucketName } : {}),
    // Summary reads: present only when switched on (exactly "true", src/session-read-api/config.ts), so existing
    // deploys see no env change; switching either on is a "session read api update" phase on its own.
    ...(i.p.briefSummary === true ? { READ_API_BRIEF_SUMMARY_ENABLED: "true" } : {}),
    ...(i.p.listShortSummary === true ? { READ_API_LIST_SHORT_SUMMARY_ENABLED: "true" } : {}),
    ...(i.p.listReadiness === true ? { READ_API_LIST_READINESS_ENABLED: "true" } : {}),
    ...(i.p.relayfacts === true ? { READ_API_RELAYFACTS_ENABLED: "true" } : {}),
    ...(i.p.workGroups === true ? { READ_API_WORK_GROUPS_ENABLED: "true" } : {}),
    ...(i.p.sessionVisibility === true ? { READ_API_SESSION_VISIBILITY_ENABLED: "true" } : {}),
    ...(i.p.workGroupsWorkspaces?.trim() ? { [READ_API_WORK_GROUPS_WORKSPACES]: i.p.workGroupsWorkspaces } : {}),
    NODE_OPTIONS: "--enable-source-maps",
  };
}

/**
 * The read API function's props. Unlike the session pipeline (`functionUrl:
 * false`), this function is reached through its Function URL by design
 * (docs/session-read-api-design.md section 1): the caller is a Cloudflare Worker
 * with no AWS identity, so `AWS_IAM` URL auth cannot be used, and every `/v1`
 * request is authenticated in the application (RS256 RelayAuth assertion bound
 * to this exact origin, src/session-read-api/auth.ts). Alchemy grants
 * the URL invoke action to `*` for an `authType: "NONE"` URL and
 * `lambda:InvokeFunction` to `*` only with `InvokedViaFunctionUrl`, so the
 * Invoke API stays closed. Explicit, buffered, and no CORS (no browser caller).
 */
export function sessionReadApiFunctionProps(i: { stage: string; names: SessionReadApiNames; p: SessionReadApiInputs; analysisBucketName?: string }) {
  return {
    functionName: i.names.function,
    main: "src/session-read-api/lambda.ts",
    handler: "handler",
    runtime: "nodejs24.x",
    architecture: "arm64",
    memorySize: READ_API_MEMORY_MB,
    timeout: `${READ_API_TIMEOUT_SECONDS} seconds`,
    // "none": the key is absent, so Alchemy sets no function-level reservation.
    ...(i.p.reservedConcurrency === "none" ? {} : { reservedConcurrentExecutions: i.p.reservedConcurrency ?? 10 }),
    env: sessionReadApiEnv(i),
    functionUrl: { authType: "NONE" as const, invokeMode: "BUFFERED" as const },
    logging: { retention: "30 days" },
    build: { tsconfig: "tsconfig.json" },
  };
}

/**
 * The read API's alarms (tags are added at declaration). Errors: invocations
 * failing. Throttles: invocations refused for concurrency, by the function's
 * reservation or, with `reservedConcurrency: "none"`, by the account pool it
 * then shares with the session pipeline.
 */
export function sessionReadApiAlarms(names: SessionReadApiNames) {
  const lambda = { Namespace: "AWS/Lambda", Dimensions: [{ Name: "FunctionName", Value: names.function }], Statistic: "Sum", Threshold: 0, ComparisonOperator: "GreaterThanThreshold" };
  return [
    ["session-read-api-errors-alarm", {
      ActionsEnabled: false,
      TreatMissingData: "notBreaching",
      name: `${names.function}-errors`,
      AlarmDescription: "Session read API invocations are failing (init, timeouts, crashes); Cloud falls back to relayhistory meanwhile.",
      ...lambda,
      MetricName: "Errors",
      Period: 300,
      EvaluationPeriods: 2,
    }],
    ["session-read-api-throttles-alarm", {
      ActionsEnabled: false,
      TreatMissingData: "notBreaching",
      name: `${names.function}-throttles`,
      AlarmDescription: "Session read API invocations are throttled (reserved concurrency or the account pool); Cloud falls back to relayhistory meanwhile.",
      ...lambda,
      MetricName: "Throttles",
      Period: 300,
      EvaluationPeriods: 1,
    }],
  ] as const;
}

export interface SessionReadApiStageInputs {
  stage: string;
  p: SessionReadApiInputs;
  /** The transcript bucket, for READ_API_ANALYSIS_BUCKET when analysisBucket is on. */
  analysisBucketName?: string;
  tags: (component: string) => Record<string, string>;
}

export const sessionReadApi = (i: SessionReadApiStageInputs) =>
  Effect.gen(function* () {
    const names = sessionReadApiNames(i.stage);
    const fn = yield* AWS.Lambda.Function("session-read-api", sessionReadApiFunctionProps({ stage: i.stage, names, p: i.p, ...(i.analysisBucketName ? { analysisBucketName: i.analysisBucketName } : {}) }) as never);
    const roleArn = (fn as unknown as { roleArn: string }).roleArn;
    // A container only: the lead sets the value from 1Password (runbook). Alchemy state never holds it.
    yield* AWS.SecretsManager.Secret("session-read-api-secret", {
      name: names.secret,
      description: "96bulls session read API: ClickHouse SELECT-only user and Supabase bulls96_read_api URL (JSON)",
      resourcePolicy: sessionReadApiSecretPolicy({ roleArn }),
      recoveryWindowInDays: 7,
      tags: i.tags("session-read-api"),
    } as never);
    for (const [id, props] of sessionReadApiAlarms(names)) yield* AWS.CloudWatch.Alarm(id, { ...props, tags: i.tags("session-read-api") } as never);
    return {
      roleArn,
      functionName: names.function,
      functionUrl: (fn as unknown as { functionUrl: string | undefined }).functionUrl,
      secretName: names.secret,
    };
  });
