import { createHash } from "node:crypto";
import {createSemanticClickHouseClient} from "../search-features/semantic-copy-ch.ts";
import {SemanticPostgresExecutor} from "../search-features/semantic-copy-postgres.ts";
import { largeReadJobState, routeLargeRead } from "./large-read-worker.ts";
import { captureLargeReadSource, enqueueLargeRead, enqueueLargeReadExpected, largeReadProgress } from "./search-deadline-isolation.ts";
/**
 * AWS Lambda entry for the sessions-prod session pipeline
 * (stacks/aws/session-pipeline.ts, sessions-pipeline-cloud:hosted-ops/preserved/runbooks/sessions-prod-session-pipeline.md).
 *
 *   SQS batch (S3 object events, reconcile items) -> processBatch -> partial batch response
 *   EventBridge schedule {"reconcile": true}      -> list recent manifests -> SQS
 *   EventBridge schedule {"brief": true}          -> one session-brief tick (src/session-brief)
 *   schedule {"bufferedSearchFeed": true}         -> one bounded buffered-stage feed run (default off)
 *   schedule {"bufferedErasureDelete": true}      -> one bounded later-erasure delete pass over buffered rows (default off)
 *   invoke {"briefDocuments": true}               -> one bounded session_brief_documents publication run (default off)
 *   schedule {"searchJobs": true}                 -> claim and run up to SEARCH_JOBS_CLAIM search-index jobs (default off)
 *
 * Configuration: plain env for ids and switches; credentials only from one
 * Secrets Manager secret (`SESSION_PIPELINE_SECRET_ARN`), read once per
 * sandbox with the execution role. The secret holds JSON:
 *
 *   { "hoopdb_url": "postgresql://…",           Supabase, the hoopdb runtime role
 *     "clickhouse": { "url", "user", "password", "database" },   optional
 *     "openai_api_key": "…" }                    optional: session brief model calls
 *
 * Switches (env): SEARCH_INDEX_ENABLED=1 turns the ClickHouse stage on (off by
 * default, so the pointer stage can go live first); PIPELINE_FANOUT=postgres
 * enqueues the index's summary/state fan-out on `sessions.pipeline_jobs`
 * (default off: no consumer runs in production yet, and Bob Costas's sweep
 * rebuilds missing summaries when it does). SUMMARY_DECISION_RECORDS_ENABLED=true (exactly
 * "true"; default off) writes each completed session analysis's decisions as relayfacts
 * decision records (docs/relayfacts.md). SESSION_BRIEF_ENABLED=true arms brief
 * wakeups as sessions index and lets the brief schedule run; with no
 * `openai_api_key` a brief tick claims nothing (src/session-brief/config.ts).
 * SESSION_DESKTOP_CATALOG_ENABLED=1 (only the literal "1"; default off) switches the
 * search stage from the pre-#182 catalog writer to the complete desktop catalog writer
 * (migration 20261105022000 columns); SEARCH_INDEX_ENABLED alone never does
 * (docs/session-desktop-catalog.md, Activation blockers).
 * SEARCH_INDEX_OUTPUT_FACTS=1 (only the literal "1"; default off; needs
 * SEARCH_INDEX_ENABLED=1) also reconciles the Output/digest fact tables in the same
 * pass (output-facts.ts); it needs the owner-applied output-facts DDL first.
 * INGEST_BUFFERED_SEARCH_FEED=on (only the literal "on"; default "off", anything else refuses)
 * feeds accepted buffered stages into transcript_events (buffered-search-feed.ts); it is refused
 * unless BUFFERED_SEARCH_FEED_GATE_DECLARED equals the read gate's contract id
 * SEARCH_JOBS_ENABLED=1 (only the literal "1"; default off; needs SEARCH_INDEX_ENABLED=1) runs the committed search
 * wake's consumer (docs/handoffs/incremental-search-indexing.md §5.1, search-jobs.ts): after every SQS batch the
 * invocation claims (one at a time, through claim_search_jobs_v1) and runs up to SEARCH_JOBS_CLAIM (1-20, default 5)
 * open `search-index` jobs, settling each through settle_search_job_v1, then (time permitting) one extra probe of a
 * held scope (claim_search_probe_v1, fleet-bucket bounded); the {"searchJobs": true} schedule probes first, then
 * runs the same ordinary passes, without SQS traffic. Those three RPCs are its only search SQL. Hosted
 * once-a-minute recovery of held scopes depends on that schedule rule being provisioned and enabled (its own go). SEARCH_WAKE_ENQUEUE=1 (only "1"; default off)
 * writes the managed wake in the publication-authority transaction (migration 20261105062300 and the owner's
 * EXECUTE grant first). Off, neither touches the stage.
 * (BUFFERED_SEARCH_GATE_CONTRACT, "buffered-search-gate/v1"; the read Worker deploys with
 * READ_API_BUFFERED_SEARCH_GATE=on first), and needs SEARCH_INDEX_ENABLED=1 on the ClickHouse backend, the feed RPCs
 * (migration 20261105043870) and the origin columns (docs/proposals/buffered-search-feed.clickhouse.draft.sql) applied.
 * It also needs its own login: the secret fields buffered_search_feed_database_url and
 * buffered_search_feed_database_ca_pem (the buffered_search_feed_runtime LOGIN, buffered-feed-login.ts). Without
 * them, or if malformed, the feed stays off; every pooled backend passes the live login check before its first feed
 * RPC, and a refusal indexes nothing. Provisioning that LOGIN and credential needs Khaliq's explicit OK.
 * INGEST_BUFFERED_ERASURE_DELETE=on (only the literal "on"; default "off", anything else refuses) runs the
 * later-erasure delete lane (buffered-erasure-delete.ts): it re-checks buffered rows' stages through the same
 * feed RPC (`stage` only) and deletes, through deleteBufferedRows only, buffered rows whose stage is gone or
 * refused and whose records retention no longer keeps; it never matches canonical rows. Same ordering guard
 * (BUFFERED_SEARCH_FEED_GATE_DECLARED), same feeder login and ClickHouse prerequisites as the feed; the flag is
 * checked before any secret lookup, pool or ClickHouse access. Bounds: INGEST_BUFFERED_ERASURE_PAGE (1-200,
 * default 25), INGEST_BUFFERED_ERASURE_RATE (stage checks/s, 1-20, default 2), INGEST_BUFFERED_ERASURE_BUDGET_MS
 * (5000-240000, default 40000).
 */
import pg from "pg";
import {
  createS3Store,
  objectStoreManifestReader,
  postgresPipelineQueue,
  prefixAllowed,
  prefixOrgResolver,
  objectKey,
  parseSessionKey,
  type ObjectStore,
  type PipelineQueue,
  type SessionLocation,
} from "../shared/vendor.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { HoopDb } from "../shared/db.ts";
import { errorFields, log } from "../shared/log.ts";
import { awsJsonCall, invokeAsync, lambdaCredentials, type AwsSessionCredentials } from "./aws-json.ts";
import { createClickHouseClient } from "./vendor/search-index/clickhouse.ts";
import { processBatch, RETRY_VISIBILITY_TIMEOUT_MS, type BatchResponse, type ConsumerDeps, type QueueRecord } from "./consumer.ts";
import { droppedFanout, scopeLockKey, type ScopeLock } from "./pointer.ts";
import { STREAM_MIN_START_MS, searchIndexLimits, searchIndexStreamChFromEnv, type SearchIndexDeps, type SearchIndexStreamCh } from "./search-index.ts";
import { claimSearchJobs, claimSearchProbe, runSearchJob, searchJobLogFields, searchSettlementFor, settleSearchJob, SEARCH_JOBS_DEFAULT_CLAIM, type ClaimedSearchJob, type SearchSql } from "./search-jobs.ts";
import { BufferedFeedError, bufferedFeedConfig, bufferedFeedQueryField, bufferedFeedTimingFields, emptyBufferedFeedTimings, bufferedFeedGateRefusal, bufferedFeedVersionRefusal, clickhouseTieLedger, runBufferedFeed, sqlBufferedFeedSource, type BufferedFeedConfig, type BufferedFeedDeps, type TimedSqlExecutor } from "./buffered-search-feed.ts";
import { bufferedErasureConfig, runBufferedErasureDelete, type BufferedErasureConfig, type BufferedErasureDeps } from "./buffered-erasure-delete.ts";
import { parseQueueBody, RECONCILE_BODY_KEY, requeueBody } from "./s3-events.ts";
import { revisionEventsFromEnv, sendRevisions, sqsRevisionSender, type RevisionEventsConfig, type RevisionSender } from "./revision-events.ts";
import { dispatchSqsBatch, type RevisionWiring, type SqsRecord } from "./revision-dispatch.ts";
import { BUFFERED_FEED_CA_FIELD, BUFFERED_FEED_URL_FIELD, bufferedFeedClientConfig, loginCheckedFeedExecutor } from "./buffered-feed-login.ts";
import { postgresConnectionString, postgresTlsOptions } from "../shared/postgres-tls.ts";
import { composeSearchService, searchSecret, type SearchComposition } from "../shared/search-composition.ts";
import type { PipelineRuntimeRegistry } from "@rhc/adapters/defaults.ts";
import { dispatchRegisteredLambda, type PipelineLambdaEvent } from "./lambda-runtime.ts";
import { writerTransactionSql } from "./transaction-sql.ts";
import { briefConfig, modelKey } from "../session-brief/config.ts";
import { createAnalysisTransport } from "../session-brief/engine/transport.ts";
import {checkedAnalysisCursor,reconcileAnalysisPage} from "./analysis-reconcile.ts";
import {analysisRefreshTick,enqueueAnalysisScope,type AnalysisRefreshDeps} from "./analysis-refresh.ts";
import {readonlyAnalysisPool,readonlyAnalysisSource} from "./analysis-snapshot.ts";
import { briefTick } from "../session-brief/worker.ts";
import { BriefDocumentError, publishBriefDocumentsTick } from "./brief-documents.ts";
import { briefRegenFromEnv } from "../session-brief/regen.ts";
import { analysisConfig, analysisTick } from "../session-analysis/worker.ts";
import { analysisTickDeps, type AnalysisRuntimeInputs, type AnalysisTickDeps } from "../session-analysis/runtime-deps.ts";
import { readerMaxRuleset } from "../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts";
import{derivedSchemaAssets}from "./derived-schema.ts";
import { validateAdapterEnv } from "@rhc/adapters/registry.ts";
import {runSemanticCopyTick,semanticFailureReason} from "../search-features/semantic-copy-job.ts";
import {semanticReadonlyPool,semanticFeatureReader,semanticMetadataPool} from "../search-features/semantic-copy-source-pool.ts";
import {assertNoNeonEdge,neonExitProfile} from "../shared/neon-exit.ts";
import { MESSAGE_ORIGIN_LABELS_VAR, messageOriginLabelsEnabled } from "../../packages/pipeline/src/lib/pipeline/message-origin.ts";

interface PipelineSecret {
  hoopdb_url: string;
  /**
   * Separate least-privilege READ ONLY legacy source, never exposed to Worker.
   * Deliberately unchecked here: only the analysis branch validates it, and only
   * when SESSION_ANALYSIS_CACHE_ENABLED=1, so a staged or malformed field can never
   * stop the shared runtime that serves SQS/search invocations.
   */
  analysis_source_readonly_url?: unknown;
  clickhouse?: { url: string; user: string; password: string; database: string };
  openai_api_key?: string;
  search?: unknown;
  /**
   * The buffered search feeder's own login (buffered_search_feed_runtime) and its CA. Carried raw and
   * validated only when INGEST_BUFFERED_SEARCH_FEED=on (buffered-feed-login.ts); absent leaves the feed
   * off. Provisioning the LOGIN and this credential needs Khaliq's explicit OK; no deploy wiring sets it.
   */
  buffered_search_feed_database_url?: unknown;
  buffered_search_feed_database_ca_pem?: unknown;
}

export interface LambdaEnv {
  searchBackend?: string;
  adapterEnv?: Readonly<Record<string, string | undefined>>;
  postgresTls?: ReturnType<typeof postgresTlsOptions>;
  region: string;
  bucket: string;
  keyPrefix: string;
  secretArn: string;
  queueUrl: string;
  searchEnabled: boolean;
  replayPagesEnabled: boolean;
  largeScopeHandoffEnabled?: boolean;
  analysisCacheEnabled: boolean;
  /** SESSION_DESKTOP_CATALOG_ENABLED=1: the search stage writes the complete desktop catalog; off (default): the pre-#182 writer. */
  desktopCatalogEnabled: boolean;
  /** SEARCH_INDEX_OUTPUT_FACTS=1: the search stage also writes the Output/digest facts. */
  outputFactsEnabled?: boolean;
  /** MESSAGE_ORIGIN_LABELS_ENABLED=true: index rows label who wrote each event (message-origin.ts). Default off. */
  originLabelsEnabled?: boolean;
  /** SEARCH_INDEX_SKIP_CURRENT_ENABLED=true: skip a pass a complete pass already covers (search-index.ts alreadyCurrent). Default off. */
  skipCurrentEnabled?: boolean;
  /**
   * SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED=true (default off; same grammar as on the backport lineage): a
   * scope whose last S3-event pass ended incomplete for relayhistory_acceptance_missing alone, over the same
   * pointer set, returns that outcome again before any manifest read (search-index.ts acceptance stamp). The
   * managed search-jobs pass never skips. Absent: as before.
   */
  searchSkipAcceptanceMissing?: true;
  /**
   * SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true (default off; same grammar as on the backport lineage): a scope whose
   * stored pointer sizes and search state already show the size refusal at its current revision returns before
   * any manifest read (search-index.ts overBoundBeforeRead). The managed search-jobs pass never skips. Absent: as
   * before.
   */
  searchSkipOverBound?: true;
  /**
   * SEARCH_INDEX_DEADLINE_ISOLATION_ENABLED=true (default off; needs SEARCH_INDEX_ENABLED=1, SEARCH_INDEX_STREAMING_CH=1 and
   * SESSION_LARGE_READ_HANDOFF_ENABLED=1): a scope whose S3-event pass hit the stream deadline is marked and sent to the
   * large-read job instead of streaming inline again (search-deadline-isolation.ts). Absent: as before.
   */
  searchDeadlineIsolation?: true;
  /** SEARCH_INDEX_PREREAD_ENABLED=true: read a legacy ClickHouse whole scope before its search lock. Default off. */
  searchPreReadEnabled?: boolean;
  /** SESSION_POINTER_PREREAD_ENABLED=true: the pointer stage reads before its scope lock (pointer.ts indexPreRead). Default off. */
  pointerPreReadEnabled?: boolean;
  /** SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED=true: the pointer stage ignores h=_none/s=_origin keys (pointer.ts). Default off. */
  pointerSkipOriginBucketEnabled?: boolean;
  /**
   * SEARCH_INDEX_STREAMING_CH=1 (default off): a scope past the whole-read bound is reconciled by the
   * streaming reader on the ClickHouse binding within these budgets, stopping at the invocation's
   * remaining time less `deadlineMarginMs`. Absent: such a scope is marked partial exactly as before.
   */
  searchStreamCh?: SearchIndexStreamCh;
  semanticCopyEnabled?: boolean;
  semanticSourceId?: string;
  /** Explicitly identifies analysis_source_readonly_url as the frozen Supabase legacy copy. */
  legacyReadSource?: "frozen-supabase";
  /** SESSIONS_NEON_EXIT=true: legacy source readers require legacyReadSource=frozen-supabase. */
  neonExit?: boolean;
  fanout: "off" | "postgres";
  reconcileLookbackMinutes: number;
  dbPoolMax: number;
  /** INGEST_BUFFERED_SEARCH_FEED*: absent or `enabled: false` (default) builds nothing. */
  bufferedSearchFeed?: BufferedFeedConfig;
  /** INGEST_BUFFERED_ERASURE_*: absent or `enabled: false` (default) builds nothing. */
  bufferedErasureDelete?: BufferedErasureConfig;
  /** READER_MAX_RULESET: absent (default) keeps legacy sealed reads; set, every raw reader built here enforces it. */
  readerMaxRuleset?: number;
  /** SEARCH_JOBS_ENABLED=1: the search-index consumer (follow-on claim and schedule), `claim` jobs per run. Absent (default): off. */
  searchJobs?: { claim: number };
  /** SEARCH_WAKE_ENQUEUE=1: the authority transaction writes the managed search-index wake. Absent (default): off. */
  searchWakeEnqueue?: true;
  /**
   * SESSION_PIPELINE_RETRY_VISIBILITY_S=<1..43200> (unset, "" or "0": off; 60 is the intended value; the backport
   * lineage's grammar): a message whose pointer stage failed only with pointer_move_pending is redelivered after
   * this many seconds instead of the queue's visibility timeout (consumer.ts retryVisibility). Needs
   * sqs:ChangeMessageVisibility on the source queue for the Lambda role; without it the call fails, a warn is
   * logged, and the message keeps the full timeout. Absent: as before.
   */
  retryVisibilityS?: number;
  /** SESSION_REVISION_QUEUE_URL (+ SESSION_EVENTS_MODE): the per-session FIFO revision queue (revision-events.ts). Absent (default): off. */
  revisionEvents?: RevisionEventsConfig;
}

/**
 * The buffered feed's settings without risk to the shared runtime: a malformed value disarms the
 * feed (logged by code) instead of failing init for SQS/search/reconcile. A typo never arms it.
 */
function bufferedFeedEnv(env: NodeJS.ProcessEnv): BufferedFeedConfig | undefined {
  try { return bufferedFeedConfig(env); }
  catch (error) {
    // Refused, not degraded: nothing is written, and every scheduled run reports ok=false.
    log.error("buffered search feed refused", { stage: "buffered-search-feed", reason: error instanceof BufferedFeedError ? error.code : "config_invalid" });
    return undefined;
  }
}

/** The erasure lane's settings, disarmed (logged by code) instead of failing the shared runtime. */
function bufferedErasureEnv(env: NodeJS.ProcessEnv): BufferedErasureConfig | undefined {
  try { return bufferedErasureConfig(env); }
  catch (error) {
    log.error("buffered erasure delete refused", { stage: "buffered-erasure-delete", reason: error instanceof BufferedFeedError ? error.code : "config_invalid" });
    return undefined;
  }
}

export function lambdaEnv(env: NodeJS.ProcessEnv = process.env, composition?: SearchComposition): LambdaEnv {
  const need = (name: string) => {
    const value = env[name];
    if (!value) throw new Error(`session pipeline: ${name} is not set`);
    return value;
  };
  const fanout = env.PIPELINE_FANOUT ?? "off";
  if (fanout !== "off" && fanout !== "postgres") throw new Error("session pipeline: PIPELINE_FANOUT must be off or postgres");
  // This entry point is the lambda runtime with the ClickHouse stage. Unset
  // selection variables (today's stack) resolve to exactly that; anything else
  // is a misconfiguration (docs/search-and-runtime-adapters.md).
  const selected = validateAdapterEnv(env, { runtime: ["lambda"], runtimeDefault: "lambda", search: ["clickhouse", ...(composition?.registry.registered().filter(name => name !== "clickhouse") ?? [])], searchDefault: "clickhouse" });
  if (env.PIPELINE_ORG_FROM_PREFIX !== "true") throw new Error("session pipeline: PIPELINE_ORG_FROM_PREFIX must be true (org-prefix layout)");
  const legacyReadSource = legacyReadSourceFromEnv(env);
  const neonExit = neonExitProfile(env);
  assertNoNeonEdge(neonExit, "the session pipeline", {
    "SESSION_ANALYSIS_CACHE_ENABLED=1": env.SESSION_ANALYSIS_CACHE_ENABLED === "1" && legacyReadSource !== "frozen-supabase",
    "SESSION_SEMANTIC_COPY_ENABLED=1": env.SESSION_SEMANTIC_COPY_ENABLED === "1" && legacyReadSource !== "frozen-supabase",
  });
  if (env.SEARCH_INDEX_OUTPUT_FACTS === "1" && env.SEARCH_INDEX_ENABLED !== "1")
    throw new Error("session pipeline: SEARCH_INDEX_OUTPUT_FACTS=1 needs SEARCH_INDEX_ENABLED=1");
  // The fact tables are ClickHouse DDL: a portable search backend has nowhere to put them.
  if (env.SEARCH_INDEX_OUTPUT_FACTS === "1" && selected.search !== "clickhouse")
    throw new Error("session pipeline: SEARCH_INDEX_OUTPUT_FACTS=1 needs the clickhouse search backend");
  // Hosted streaming reconcile: its own flag; the self-host SEARCH_INDEX_STREAMING_ENABLED is never read here.
  const searchStreamCh = searchIndexStreamChFromEnv(env, searchIndexLimits(env.SESSION_REPLAY_PAGES_ENABLED === "1"));
  if (searchStreamCh && env.SEARCH_INDEX_ENABLED !== "1")
    throw new Error("session pipeline: SEARCH_INDEX_STREAMING_CH=1 needs SEARCH_INDEX_ENABLED=1");
  if (searchStreamCh && selected.search !== "clickhouse")
    throw new Error("session pipeline: SEARCH_INDEX_STREAMING_CH=1 needs the clickhouse search backend");
  // The facts are built from a whole read; the streamed path never writes them.
  // The backport's start minimum must be reachable: a fresh invocation (the function timeout) less the margin must
  // leave STREAM_MIN_START_MS, or no stream could ever start.
  if (searchStreamCh && searchStreamCh.deadlineMarginMs + STREAM_MIN_START_MS > LAMBDA_FUNCTION_TIMEOUT_MS)
    throw new Error(`session pipeline: SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MS must be at most ${LAMBDA_FUNCTION_TIMEOUT_MS - STREAM_MIN_START_MS} (the ${LAMBDA_FUNCTION_TIMEOUT_MS / 1000} s function timeout less the ${STREAM_MIN_START_MS / 1000} s stream start minimum)`);
  if (searchStreamCh && env.SEARCH_INDEX_OUTPUT_FACTS === "1")
    throw new Error("session pipeline: SEARCH_INDEX_STREAMING_CH=1 cannot be combined with SEARCH_INDEX_OUTPUT_FACTS=1");
  // SEARCH_INDEX_SKIP_CURRENT_ENABLED: strict grammar, default off; on needs the search stage.
  const skipCurrent = searchIndexSkipCurrentFromEnv(env);
  if (skipCurrent && env.SEARCH_INDEX_ENABLED !== "1")
    throw new Error("session pipeline: SEARCH_INDEX_SKIP_CURRENT_ENABLED=true needs SEARCH_INDEX_ENABLED=1");
  // SEARCH_INDEX_PREREAD_ENABLED: strict grammar, default off; on needs the search stage.
  const searchPreRead = searchIndexPreReadFromEnv(env);
  if (searchPreRead && env.SEARCH_INDEX_ENABLED !== "1")
    throw new Error("session pipeline: SEARCH_INDEX_PREREAD_ENABLED=true needs SEARCH_INDEX_ENABLED=1");
  // SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED: strict grammar, default off; on needs the search stage.
  const skipAcceptanceMissing = searchIndexSkipAcceptanceMissingFromEnv(env);
  if (skipAcceptanceMissing && env.SEARCH_INDEX_ENABLED !== "1")
    throw new Error("session pipeline: SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED=true needs SEARCH_INDEX_ENABLED=1");
  // SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED: strict grammar, default off; on needs the search stage.
  const skipOverBound = searchIndexSkipOverBoundFromEnv(env);
  if (skipOverBound && env.SEARCH_INDEX_ENABLED !== "1")
    throw new Error("session pipeline: SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true needs SEARCH_INDEX_ENABLED=1");
  // SEARCH_INDEX_DEADLINE_ISOLATION_ENABLED: strict grammar, default off; on needs streaming on ClickHouse and the large handoff.
  const deadlineIsolation = searchIndexDeadlineIsolationFromEnv(env);
  if (deadlineIsolation && (env.SEARCH_INDEX_ENABLED !== "1" || !searchStreamCh || env.SESSION_LARGE_READ_HANDOFF_ENABLED !== "1"))
    throw new Error("session pipeline: SEARCH_INDEX_DEADLINE_ISOLATION_ENABLED=true needs SEARCH_INDEX_ENABLED=1, SEARCH_INDEX_STREAMING_CH=1 and SESSION_LARGE_READ_HANDOFF_ENABLED=1");
  // SESSION_POINTER_PREREAD_ENABLED: strict grammar, default off.
  const pointerPreRead = pointerPreReadFromEnv(env);
  // SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: strict grammar, default off.
  const pointerSkipOriginBucket = pointerSkipOriginBucketFromEnv(env);
  // Unset is undefined (legacy reads, no field); a malformed value refuses init, as briefConfig() already does.
  const maximum = readerMaxRuleset(env);
  // SEARCH_JOBS_ENABLED / SEARCH_WAKE_ENQUEUE: default off; on, the consumer needs the search stage.
  const searchJobs = searchJobsFromEnv(env);
  if (searchJobs && env.SEARCH_INDEX_ENABLED !== "1")
    throw new Error("session pipeline: SEARCH_JOBS_ENABLED=1 needs SEARCH_INDEX_ENABLED=1");
  const searchWakeEnqueue = flagOne(env, "SEARCH_WAKE_ENQUEUE");
  const retryVisibilityS = retryVisibilityFromEnv(env);
  const revisionEvents = revisionEventsFromEnv(env);
  return {
    searchBackend: selected.search,
    adapterEnv: Object.freeze(Object.fromEntries(Object.entries(env).filter(([key]) => key.startsWith("SEARCH_INDEX_") || ["PIPELINE_RUNTIME", "AWS_REGION", "READ_API_COMPLETE_SINCE"].includes(key)))),
    postgresTls: postgresTlsOptions(env),
    region: need("AWS_REGION"),
    bucket: need("PIPELINE_RAW_S3_BUCKET"),
    keyPrefix: need("PIPELINE_KEY_PREFIX").replace(/^\/+|\/+$/g, ""),
    secretArn: need("SESSION_PIPELINE_SECRET_ARN"),
    queueUrl: need("SESSION_PIPELINE_QUEUE_URL"),
    searchEnabled: env.SEARCH_INDEX_ENABLED === "1",
    bufferedSearchFeed: bufferedFeedEnv(env),
    bufferedErasureDelete: bufferedErasureEnv(env),
    replayPagesEnabled: env.SESSION_REPLAY_PAGES_ENABLED === "1",
    largeScopeHandoffEnabled: env.SESSION_LARGE_READ_HANDOFF_ENABLED === "1",
    analysisCacheEnabled: env.SESSION_ANALYSIS_CACHE_ENABLED === "1",
    desktopCatalogEnabled: env.SESSION_DESKTOP_CATALOG_ENABLED === "1",
    outputFactsEnabled: env.SEARCH_INDEX_OUTPUT_FACTS === "1",
    originLabelsEnabled: messageOriginLabelsEnabled(env[MESSAGE_ORIGIN_LABELS_VAR]),
    ...(skipCurrent ? { skipCurrentEnabled: true } : {}),
    ...(searchPreRead ? { searchPreReadEnabled: true } : {}),
    ...(skipAcceptanceMissing ? { searchSkipAcceptanceMissing: true as const } : {}),
    ...(skipOverBound ? { searchSkipOverBound: true as const } : {}),
    ...(deadlineIsolation ? { searchDeadlineIsolation: true as const } : {}),
    ...(pointerPreRead ? { pointerPreReadEnabled: true } : {}),
    ...(pointerSkipOriginBucket ? { pointerSkipOriginBucketEnabled: true } : {}),
    ...(searchStreamCh ? { searchStreamCh } : {}),
    semanticCopyEnabled: env.SESSION_SEMANTIC_COPY_ENABLED === "1",
    semanticSourceId: env.SESSION_SEARCH_FEATURE_SOURCE_ID,
    ...(legacyReadSource === "frozen-supabase" ? { legacyReadSource } : {}),
    ...(neonExit.enabled ? { neonExit: true } : {}),
    fanout,
    reconcileLookbackMinutes: Number(env.PIPELINE_RECONCILE_LOOKBACK_MINUTES ?? "30") || 30,
    dbPoolMax: Number(env.HOOPDB_POOL_MAX ?? "4") || 4,
    ...(maximum === undefined ? {} : { readerMaxRuleset: maximum }),
    ...(searchJobs ? { searchJobs } : {}),
    ...(searchWakeEnqueue ? { searchWakeEnqueue: true as const } : {}),
    ...(retryVisibilityS ? { retryVisibilityS } : {}),
    ...(revisionEvents ? { revisionEvents } : {}),
  };
}

/**
 * The consumer's `requeue` dep: one SQS SendMessage of the requeue body (the key, the `requeued` marker, and the
 * oldest upload event time when known; s3-events.ts requeueBody) with the fixed delay. `call` and `credentials`
 * are injectable for tests.
 */
export function sqsRequeue(
  env: Pick<LambdaEnv, "region" | "queueUrl">,
  call: typeof awsJsonCall = awsJsonCall,
  credentials: () => AwsSessionCredentials = () => lambdaCredentials(),
): NonNullable<ConsumerDeps["requeue"]> {
  return async (manifestKey, oldestEventTime, hold) => {
    await call({
      service: "sqs",
      target: "AmazonSQS.SendMessage",
      region: env.region,
      body: { QueueUrl: env.queueUrl, MessageBody: requeueBody(manifestKey, oldestEventTime, hold), DelaySeconds: BUSY_REQUEUE_DELAY_SECONDS },
      credentials: credentials(),
    });
  };
}

/** SESSION_PIPELINE_RETRY_VISIBILITY_S: unset, "" and "0" are off (0); else an integer 1..43200, or init fails naming the variable. */
export function retryVisibilityFromEnv(env: Record<string, string | undefined>): number {
  const value = env.SESSION_PIPELINE_RETRY_VISIBILITY_S;
  if (value === undefined || value === "" || value === "0") return 0;
  const n = /^[0-9]{1,5}$/.test(value) ? Number(value) : NaN;
  if (!Number.isInteger(n) || n < 1 || n > 43_200) throw new Error("session pipeline: SESSION_PIPELINE_RETRY_VISIBILITY_S must be an integer from 0 to 43200");
  return n;
}

/**
 * The consumer's `retryVisibility.change` dep: one SQS ChangeMessageVisibility on the pipeline queue
 * (SESSION_PIPELINE_QUEUE_URL, the queue `requeue` and the reconcile already send to), bounded by the caller's
 * timeout and never more than RETRY_VISIBILITY_TIMEOUT_MS. Requires sqs:ChangeMessageVisibility on that queue
 * for the Lambda role. `call` and `credentials` are injectable for tests.
 */
export function sqsChangeVisibility(
  env: Pick<LambdaEnv, "region" | "queueUrl">,
  call: typeof awsJsonCall = awsJsonCall,
  credentials: () => AwsSessionCredentials = () => lambdaCredentials(),
): NonNullable<ConsumerDeps["retryVisibility"]>["change"] {
  return async (receiptHandle, seconds, timeoutMs) => {
    await call({
      service: "sqs",
      target: "AmazonSQS.ChangeMessageVisibility",
      region: env.region,
      body: { QueueUrl: env.queueUrl, ReceiptHandle: receiptHandle, VisibilityTimeout: seconds },
      credentials: credentials(),
      timeoutMs: Math.min(timeoutMs, RETRY_VISIBILITY_TIMEOUT_MS),
    });
  };
}

type LambdaSqsRecord = { messageId: string; body: string; receiptHandle?: unknown; attributes?: { SentTimestamp?: unknown } | null };

/**
 * The consumer's view of the Lambda's SQS records: the message id and body, and the receipt handle only with
 * `withReceiptHandle` (retryVisibility armed). Off: exactly the records as before.
 */
export function queueRecords(records: readonly LambdaSqsRecord[], withReceiptHandle = false): QueueRecord[] {
  return records.map((r) => ({
    messageId: r.messageId,
    body: r.body,
    // Of the message attributes only SentTimestamp is passed on (the event_age_ms log field).
    ...(r.attributes?.SentTimestamp !== undefined ? { sentTimestamp: r.attributes.SentTimestamp } : {}),
    ...(withReceiptHandle && typeof r.receiptHandle === "string" ? { receiptHandle: r.receiptHandle } : {}),
  }));
}

/** A strict "1" switch: unset, "" and "0" are off; "1" is on; anything else fails init naming the variable. */
function flagOne(env: NodeJS.ProcessEnv, name: string): boolean {
  const value = env[name];
  if (value === undefined || value === "" || value === "0") return false;
  if (value === "1") return true;
  throw new Error(`session pipeline: ${name} must be 1 or 0`);
}

/** SEARCH_JOBS_ENABLED and SEARCH_JOBS_CLAIM (1-20, default 5); undefined when off. */
export function searchJobsFromEnv(env: NodeJS.ProcessEnv): { claim: number } | undefined {
  if (!flagOne(env, "SEARCH_JOBS_ENABLED")) return undefined;
  const raw = env.SEARCH_JOBS_CLAIM;
  const claim = raw === undefined || raw === "" ? SEARCH_JOBS_DEFAULT_CLAIM : Number(raw);
  if (!Number.isSafeInteger(claim) || claim < 1 || claim > 20) throw new Error("session pipeline: SEARCH_JOBS_CLAIM must be an integer from 1 to 20");
  return { claim };
}

export function legacyReadSourceFromEnv(env: NodeJS.ProcessEnv): "legacy" | "frozen-supabase" {
  const value = env.SESSION_LEGACY_READ_SOURCE;
  if (value === undefined || value === "") return "legacy";
  if (value === "frozen-supabase") return value;
  throw new Error('session pipeline: SESSION_LEGACY_READ_SOURCE must be "frozen-supabase" or unset');
}

/** Parse and check the secret's shape. Never echoes a value. */
export function parseSecret(text: string): PipelineSecret {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new Error("session pipeline secret is not JSON");
  }
  const v = value as Partial<PipelineSecret> | null;
  if (!v || typeof v.hoopdb_url !== "string" || !/^postgres(ql)?:\/\//.test(v.hoopdb_url))
    throw new Error("session pipeline secret has no hoopdb_url");
  if (v.clickhouse !== undefined) {
    const c = v.clickhouse;
    for (const k of ["url", "user", "password", "database"] as const)
      if (!c || typeof c[k] !== "string" || !c[k]) throw new Error(`session pipeline secret clickhouse.${k} is missing`);
  }
  if (v.openai_api_key !== undefined && (typeof v.openai_api_key !== "string" || !v.openai_api_key.trim()))
    throw new Error("session pipeline secret openai_api_key must be a non-empty string when present");
  return v as PipelineSecret;
}

/**
 * The feeder's pinned login config, or undefined (feed disarmed, logged by reason, never a value):
 * both secret fields absent is "feeder_login_absent"; anything malformed is "feeder_login_invalid".
 */
function bufferedFeedLogin(secret: PipelineSecret): pg.ClientConfig | undefined {
  const url = secret.buffered_search_feed_database_url, ca = secret.buffered_search_feed_database_ca_pem;
  if (url === undefined && ca === undefined) {
    log.warn("buffered search feed disarmed", { stage: "buffered-search-feed", reason: "feeder_login_absent" });
    return undefined;
  }
  try { return bufferedFeedClientConfig(url, ca); }
  catch (error) {
    const msg = error instanceof Error ? error.message : "";
    const field = msg.includes(BUFFERED_FEED_CA_FIELD) ? BUFFERED_FEED_CA_FIELD : msg.includes(BUFFERED_FEED_URL_FIELD) ? BUFFERED_FEED_URL_FIELD : "unknown";
    log.error("buffered search feed disarmed", { stage: "buffered-search-feed", reason: "feeder_login_invalid", error_code: field });
    return undefined;
  }
}

/**
 * Validate the readonly analysis source field. Called only from the analysis
 * branch with the flag on; never echoes the value.
 */
export function analysisSourceReadonlyUrl(
  value: unknown,
  source: "legacy" | "frozen-supabase" = "legacy",
): string {
  if (value === undefined || value === null || value === "")
    throw new Error("analysis cache enabled without readonly source configuration (secret analysis_source_readonly_url is missing)");
  if (typeof value !== "string" || !/^postgres(ql)?:\/\//u.test(value))
    throw new Error("session pipeline secret analysis_source_readonly_url must be a postgres URL");
  if (source === "frozen-supabase") {
    let url: URL, database: string;
    try {
      url = new URL(postgresConnectionString(value));
      database = decodeURIComponent(url.pathname).replace(/^\//u, "");
    } catch {
      throw new Error("session pipeline frozen legacy source is invalid");
    }
    const host = url.hostname.replace(/\.$/u, "").toLowerCase();
    if (
      !(host.endsWith(".supabase.co") || host.endsWith(".pooler.supabase.com")) ||
      database !== "relayhistory_legacy"
    )
      throw new Error("session pipeline frozen legacy source must select Supabase relayhistory_legacy");
  }
  return value;
}

/**
 * The environment half of startup-option smuggling: node-pg resolves a
 * missing pool `options` from process.env.PGOPTIONS, so ambient PGOPTIONS can
 * smuggle session GUCs (role, search_path, timeouts) past authentication into
 * every pooled connection. Pool creation refuses a set PGOPTIONS loudly.
 * Supavisor drops startup options; operational guarantees use explicit
 * in-session transaction statements. PGlite never reads this variable.
 * Accepts an env for tests; defaults to the process environment.
 */
export function refuseEnvOptions(env: NodeJS.ProcessEnv = process.env): void {
  if (env.PGOPTIONS !== undefined && env.PGOPTIONS !== "")
    throw new Error("pipeline consumer: refusing PGOPTIONS environment fallback (pool options are pinned)");
}

/**
 * How long a pool checkout may wait, for a free client or for a new connection, before it fails (the backport
 * lineage's 6d88b638, same constant and value). Without it a stalled pooler holds the invocation until the Lambda
 * timeout (300 s) and the whole batch times out. With it the checkout fails after 10 s, the message is reported
 * as failed and SQS redelivers it.
 */
export const HOOPDB_CONNECT_TIMEOUT_MS = 10_000;

/**
 * The buffered search feeder's own pool: one pinned connection, with the same checkout bound as the shared pool, so a
 * stalled feeder connection fails its checkout in 10 s instead of holding the invocation (and every record in its
 * batch) until the Lambda timeout.
 */
/**
 * The feed's two SQL sources over one login-checked executor. `keepUp` (deps.bufferedFeed: the SQS staged-object
 * keep-up path in consumer.ts) always runs at the login's own statement timeout; `scheduled` (Runtime.scheduledFeed:
 * the {"bufferedSearchFeed":true} run only) runs each RPC under cfg.statementTimeoutMs when that differs from it.
 */
export function bufferedFeedSources(executor: TimedSqlExecutor, cfg: Pick<BufferedFeedConfig, "secondVersion" | "statementTimeoutMs">) {
  const base = cfg.secondVersion ? { secondVersion: true } : {};
  return {
    keepUp: sqlBufferedFeedSource(executor, base),
    scheduled: sqlBufferedFeedSource(executor, { ...base, statementTimeoutMs: cfg.statementTimeoutMs }),
  };
}

export function bufferedFeedPoolOptions<T extends object>(feedConfig: T) {
  return { ...feedConfig, max: 1, idleTimeoutMillis: 60_000, connectionTimeoutMillis: HOOPDB_CONNECT_TIMEOUT_MS };
}

export function supabasePool(url: string, max: number, tls = postgresTlsOptions()): HoopDb {
  refuseEnvOptions();
  const pool = new pg.Pool({
    connectionString: postgresConnectionString(url),
    max,
    application_name: "96bulls-session-pipeline",
    ssl: tls,
    idleTimeoutMillis: 60_000,
    connectionTimeoutMillis: HOOPDB_CONNECT_TIMEOUT_MS,
  });
  pool.on("error", (err) => log.error("hoopdb pool error", { error_code: (err as { code?: string }).code ?? "pool_error" }));
  return {
    pool,
    async query<R = Record<string, unknown>>(text: string, params?: unknown[]) {
      const r = await pool.query(text, params as unknown[]);
      return { rows: r.rows as R[] };
    },
    end: () => pool.end(),
  };
}

/**
 * One transaction on one checked-out client. `guarded` (SEARCH_INDEX_STREAMING_CH=1, the search stage only; the
 * backport lineage's 6264d119 / 51f876b6): pg-pool drops its idle 'error' listener at checkout, and pg's client
 * emits 'error' when its connection ends, also between statements, so a streamed pass holding the client for
 * minutes would crash the invocation with an uncaught exception. Guarded, a per-checkout listener keeps the error:
 * the next statement (the pass's keepalive, its lock check, COMMIT) rejects with it, the transaction fails as a
 * normal rejected promise (the batch fails that scope's messages for redelivery), the listener is removed and the
 * broken client is destroyed (`release(err)`), not returned to the pool. Unguarded: the same statements as before.
 */
export async function transaction<T>(db: HoopDb, work: (tx: SqlExecutor) => Promise<T>, guarded = false): Promise<T> {
  const client = await db.pool.connect();
  let broken: Error | undefined;
  const onError = (error: Error) => {
    broken ??= error;
  };
  if (guarded) client.on("error", onError);
  const query = async (text: string, params?: unknown[]) => {
    if (broken) throw broken;
    return client.query(text, params as unknown[]);
  };
  try {
    await query("BEGIN");
    await query("SET LOCAL statement_timeout = '60s'");
    const result = await work({
      async query<R = Record<string, unknown>>(text: string, params?: unknown[]) {
        const r = await query(text, params);
        return { rows: r.rows as R[] };
      },
    });
    await query("COMMIT");
    return result;
  } catch (error) {
    await query("ROLLBACK").catch(() => {});
    throw error;
  } finally {
    if (guarded) client.removeListener("error", onError);
    if (broken) client.release(broken);
    else client.release();
  }
}

/** The search stage's transaction: guarded (transaction() above) exactly when streaming is armed. */
export function searchTransaction(db: HoopDb, env: Pick<LambdaEnv, "searchStreamCh">, wrap: (tx: SqlExecutor, work: () => Promise<unknown>) => Promise<unknown> = (_tx, work) => work()): SearchIndexDeps["transact"] {
  return (work) => transaction(db, (tx) => wrap(tx, () => work(tx)) as never, env.searchStreamCh !== undefined);
}

/** The function timeout (stacks/aws/session-pipeline.ts FUNCTION_TIMEOUT_SECONDS; pinned equal by a test). */
export const LAMBDA_FUNCTION_TIMEOUT_MS = 300_000;

/**
 * Whether a search-jobs invocation must stop claiming (SEARCH_INDEX_STREAMING_CH=1 only): its stream slot is used or
 * less than STREAM_MIN_START_MS is left before its stream deadline, so a job that needs a stream could only be
 * deferred. Not claimed, a job keeps its attempts and lease state on the server exactly as it was.
 */
export function searchJobsStreamExhausted(search: SearchIndexDeps): boolean {
  if (!search.stream) return false;
  if (search.streamSlot?.used) return true;
  const d = search.streamDeadline;
  return d !== undefined && d.at - (d.now ?? Date.now)() < STREAM_MIN_START_MS;
}

/** A search pass that found its session busy runs again this much later. */
export const BUSY_REQUEUE_DELAY_SECONDS = 60;

export interface Runtime {
  env: LambdaEnv;
  deps: ConsumerDeps;
  brief: ReturnType<typeof briefTick>;
  /** Session analysis jobs (lane F1); claims nothing unless enabled AND a model key is set. */
  sessionAnalysis: ReturnType<typeof analysisTick>;
  store: ReturnType<typeof createS3Store>;
  /** Raw, unvalidated secret field; see analysisDeps(). */
  analysisSourceUrl?: unknown;
  /** Built on first analysis invocation with the flag on, never in shared init. */
  analysis?: AnalysisRefreshDeps;
  /** Raw secret fields for the semantic copier, carried only with its flag on; see semanticCopyDeps(). */
  semanticSecret?: { hoopdbUrl: string; clickhouse?: PipelineSecret["clickhouse"]; sourceUrl?: unknown };
  /** Built on first semantic-copy invocation with the flag on, never in shared init. */
  semanticCopy?: () => Promise<SemanticCopyStats>;
  /** INGEST_BUFFERED_ERASURE_DELETE=on only: the later-erasure lane over the feeder login's pool. */
  bufferedErasure?: BufferedErasureDeps;
  /**
   * The scheduled feed run's deps: deps.bufferedFeed with a source that runs each RPC under
   * INGEST_BUFFERED_SEARCH_FEED_STATEMENT_TIMEOUT_MS. Only the {"bufferedSearchFeed":true} schedule uses it; the SQS
   * keep-up path (consumer.ts, deps.bufferedFeed) and the erasure lane keep the login's own 5s.
   */
  scheduledFeed?: BufferedFeedDeps;
}

type SemanticCopyStats = Awaited<ReturnType<typeof runSemanticCopyTick>>;

async function init(composition?: SearchComposition): Promise<Runtime> {
  const env = lambdaEnv(process.env, composition);
  const publicationSchema=await derivedSchemaAssets();
  const { SecretString } = await awsJsonCall<{ SecretString?: string }>({
    service: "secretsmanager",
    target: "secretsmanager.GetSecretValue",
    region: env.region,
    body: { SecretId: env.secretArn },
    credentials: lambdaCredentials(),
  });
  if (!SecretString) throw new Error("session pipeline secret has no value yet");
  return runtimeFromSecret(env, SecretString, publicationSchema.expected.generation, composition);
}

/**
 * The Lambda's analysisTick deps: the shared builder over this runtime's pool, bucket and
 * execution-role credentials. Exported so the EKS runner's parity test can compare the two
 * (`ports.eraserFactory` is that test's port only; runtimeFromSecret never passes it).
 */
export function lambdaAnalysisDeps(env: Pick<LambdaEnv, "bucket" | "region" | "keyPrefix" | "readerMaxRuleset">, db: HoopDb, store: ObjectStore, key: string | null,
  ports: Pick<AnalysisRuntimeInputs, "eraserFactory"> = {}): AnalysisTickDeps {
  return analysisTickDeps({
    db,
    transact: (work) => transaction(db, work),
    store,
    bucket: env.bucket,
    region: env.region,
    keyPrefix: env.keyPrefix,
    readerMaxRuleset: env.readerMaxRuleset,
    modelKey: key,
    credentials: () => lambdaCredentials(),
    ...(ports.eraserFactory ? { eraserFactory: ports.eraserFactory } : {}),
  });
}

/**
 * The shared runtime for every invocation kind. Network-free: pools and clients
 * connect lazily. The analysis source field is carried raw and not validated here.
 */
export function runtimeFromSecret(env: LambdaEnv, secretText: string, schemaGeneration: string, composition?: SearchComposition): Runtime {
  const secret = parseSecret(secretText);
  const db = supabasePool(secret.hoopdb_url, env.dbPoolMax, env.postgresTls ?? postgresTlsOptions());
  const store = createS3Store({ bucket: env.bucket, region: env.region, credentials: async () => lambdaCredentials() });
  const reader = objectStoreManifestReader(store, { provider: "s3", bucket: env.bucket });
  const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: env.keyPrefix };
  const fanout: PipelineQueue = env.fanout === "postgres" ? postgresPipelineQueue(db) : droppedFanout;
  const lock: ScopeLock = (scope, work) =>
    transaction(db, async (tx) => {
      await tx.query("SET LOCAL lock_timeout = '30s'");
      await tx.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [scopeLockKey(scope)]);
      return work();
    });
  const deps: ConsumerDeps = {
    pointer: {
      db,
      lock,
      reader,
      exists: async (key) => (await store.head(objectKey(key))) !== undefined,
      orgs: prefixOrgResolver,
      allowPrefix: (prefix, orgId) => prefixAllowed(bindings, prefix, orgId),
      fanout,
      // The managed search wake: off unless SEARCH_WAKE_ENQUEUE=1 (hoopdb/index.ts writes it only for exactly true).
      publication:{schemaGeneration,enqueueSearchWake:env.searchWakeEnqueue===true,transact:work=>transaction(db,async tx=>{
        await tx.query("SET LOCAL statement_timeout='5s';SET LOCAL lock_timeout='1s'");return work(tx);
      })},
      // Default off; on, the object-store reads run before the scope lock and the lock holds SQL only.
      ...(env.pointerPreReadEnabled ? { preRead: true as const } : {}),
      // Default off; on, a sessionless per-origin bucket key (h=_none/s=_origin) is ignored before any lookup.
      ...(env.pointerSkipOriginBucketEnabled ? { skipOriginBucket: true as const } : {}),
    },
    requeue: sqsRequeue(env),
    // Default off (SESSION_PIPELINE_RETRY_VISIBILITY_S).
    ...(env.retryVisibilityS ? { retryVisibility: { seconds: env.retryVisibilityS, change: sqsChangeVisibility(env) } } : {}),
  };
  if (env.searchEnabled) {
    const portable = env.searchBackend && env.searchBackend !== "clickhouse";
    if (portable && !composition) throw new Error("search service composition is not registered");
    if (!portable && !secret.clickhouse) throw new Error("SEARCH_INDEX_ENABLED=1 but the secret has no clickhouse block");
    // Portable SQL joins the pass's metadata transaction. External indexes
    // retain their own service-native commit/rollback semantics.
    const writerSql = portable ? writerTransactionSql(db) : undefined;
    const binding = portable ? composeSearchService(composition!, { env: { ...env.adapterEnv, SEARCH_INDEX_BACKEND: env.searchBackend }, sql: writerSql!.sql, secrets: searchSecret(secret.search) }, "writer") : undefined;
    deps.search = {
      // Guarded only when SEARCH_INDEX_STREAMING_CH=1: unarmed, the search transaction is exactly as before.
      transact: searchTransaction(db, env, (tx, work) => (writerSql ? writerSql.run(tx, work) : work())),
      reader,
      store,
      ...(binding ? { adapter: binding } : { ch: createClickHouseClient(secret.clickhouse!) }),
      prefixFor: (orgId) => `${env.keyPrefix}/${orgId}`,
      readerMaxRuleset: env.readerMaxRuleset,
      // Raised to the replay producer's source bound only when that stage is on.
      limits: searchIndexLimits(env.replayPagesEnabled),
      // Default off and separate from SEARCH_INDEX_ENABLED: off keeps the pre-#182 catalog
      // writer; the desktop catalog writer waits on migration 20261105031000 (docs/session-desktop-catalog.md).
      ...(env.desktopCatalogEnabled ? { desktopCatalog: true as const } : {}),
      // Default off; the fact tables are owner-applied DDL (output-facts-schema.ts).
      ...(env.outputFactsEnabled ? { outputFacts: true as const } : {}),
      // Default off; on, each scope's next pass rewrites its labelled rows once (new fingerprints).
      ...(env.originLabelsEnabled ? { originLabels: true as const } : {}),
      // Default off; on, a pass the session directory proves current returns before any read (already_current).
      ...(env.skipCurrentEnabled ? { skipCurrent: true as const } : {}),
      ...(env.searchPreReadEnabled ? { preRead: true as const } : {}),
      // Default off (SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED=true, ClickHouse only).
      ...(env.searchSkipAcceptanceMissing && !binding ? { skipAcceptanceMissing: true as const } : {}),
      // Default off (SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true, ClickHouse only).
      ...(env.searchSkipOverBound && !binding ? { skipOverBound: true as const } : {}),
      // Default off (SEARCH_INDEX_STREAMING_CH=1, ClickHouse only); the deadline is set per invocation.
      ...(env.searchStreamCh && !binding ? { stream: { maxReadBytes: env.searchStreamCh.maxReadBytes, maxReadEvents: env.searchStreamCh.maxReadEvents } } : {}),
    };
  }
  let bufferedErasure: BufferedErasureDeps | undefined;
  let scheduledFeed: BufferedFeedDeps | undefined;
  if (env.bufferedSearchFeed?.enabled || env.bufferedErasureDelete?.enabled) {
    // Writes the legacy transcript_events table only; a portable search backend has no buffered feed.
    // Missing prerequisites disarm only this feed, never the shared runtime.
    // The feed RPCs admit only the buffered_search_feed_runtime login, so the feed never runs on the shared
    // hoopdb pool: it gets its own pinned single-connection pool, and every backend passes the login check
    // (buffered-feed-login.ts) before its first feed RPC. No login fields: the feed stays off.
    // The erasure lane calls only the `stage` RPC and shares that one pool.
    const feedConfig = deps.search?.ch ? bufferedFeedLogin(secret) : undefined;
    if (!deps.search?.ch) log.warn("buffered search feed disarmed", { stage: "buffered-search-feed", reason: "clickhouse_search_required" });
    else if (feedConfig) {
      const feedPool = new pg.Pool(bufferedFeedPoolOptions(feedConfig));
      feedPool.on("error", (err) => log.error("buffered search feed pool error", { stage: "buffered-search-feed", error_code: (err as { code?: string }).code ?? "pool_error" }));
      const feedExecutor = loginCheckedFeedExecutor(feedPool);
      if (env.bufferedSearchFeed?.enabled) {
        const secondVersion = env.bufferedSearchFeed.secondVersion;
        const sources = bufferedFeedSources(feedExecutor, env.bufferedSearchFeed);
        deps.bufferedFeed = { source: sources.keepUp, store, ch: deps.search.ch, keyRoot: env.keyPrefix,
          ...(secondVersion ? { secondVersion: { ledger: clickhouseTieLedger(deps.search.ch) } } : {}),
          // Same labels as the canonical indexer, so buffered and canonical rows of one event agree.
          ...(env.originLabelsEnabled ? { originLabels: true as const } : {}) };
        // The scheduled run alone gets INGEST_BUFFERED_SEARCH_FEED_STATEMENT_TIMEOUT_MS (SET LOCAL per RPC); default: the login's 5s.
        scheduledFeed = { ...deps.bufferedFeed, source: sources.scheduled };
      }
      // The erasure lane reads only `stage` status and retention, never sameSecond or createdAt, so it keeps the
      // legacy (non-strict) source: its deletes do not depend on 045010 or the version flag.
      if (env.bufferedErasureDelete?.enabled) bufferedErasure = { source: sqlBufferedFeedSource(feedExecutor), ch: deps.search.ch };
    }
  }
  if (env.replayPagesEnabled) {
    // This stage needs scoped Put/Get on normalized read artifacts in addition to raw reads.
    // Wiring code does not grant that permission or enable this default-off flag.
    deps.replay = { db, store, provider: "s3", bucket: env.bucket, prefix: bindings, readerMaxRuleset: env.readerMaxRuleset };
  }
  if(env.largeScopeHandoffEnabled&&(env.searchEnabled||env.replayPagesEnabled))deps.large={route:scope=>routeLargeRead(db,scope),jobState:scope=>largeReadJobState(db,scope)};
  // Default off (SEARCH_INDEX_DEADLINE_ISOLATION_ENABLED=true); the env check above guarantees streaming and the handoff.
  if (env.searchDeadlineIsolation && deps.search?.ch && deps.search.stream && deps.large)
    deps.deadlineIsolation = { ch: deps.search.ch, enqueue: (scope) => enqueueLargeRead(db, scope), jobState: (scope) => largeReadJobState(db, scope),
      progress: (scope) => largeReadProgress(db, scope), current: (scope) => captureLargeReadSource(db, scope),
      // Hold-only deliveries act only on their exact existing job (migration 20261105062410).
      enqueueExpected: (scope, expected) => enqueueLargeReadExpected(db, scope, expected) };
  // The key comes from the secret only; "-disabled" or blank means no model, as in config.ts.
  const key = modelKey({ OPENAI_API_KEY: secret.openai_api_key });
  const briefSettings = briefConfig();
  const brief = briefTick({
    reader,
    store,
    transport: key ? createAnalysisTransport({ apiKey: () => key }) : null,
    config: briefSettings,
    // Summaries regeneration flags (default off: null, today's behaviour).
    regen: briefRegenFromEnv(briefSettings.model, key),
  });
  // Session analysis (lane F1): the same secret-only model key; no key = no claim. The deps come from
  // the builder the EKS runner shares (src/session-analysis/runtime-deps.ts), so both run one path.
  const sessionAnalysis = analysisTick(lambdaAnalysisDeps(env, db, store, key));
  log.info("session pipeline ready", { stage: "init", ok: true, state: env.searchEnabled ? "search_on" : "search_off" });
  // Semantic copier fields are carried raw and validated only in semanticCopyDeps().
  const semanticSecret = env.semanticCopyEnabled ? { hoopdbUrl: secret.hoopdb_url, clickhouse: secret.clickhouse, sourceUrl: secret.analysis_source_readonly_url } : undefined;
  // Under Neon exit, carry the source only when the explicit frozen-Supabase selector passed startup.
  return { env, deps, brief, sessionAnalysis, store, analysisSourceUrl: env.neonExit && env.legacyReadSource !== "frozen-supabase" ? undefined : secret.analysis_source_readonly_url, semanticSecret, ...(bufferedErasure ? { bufferedErasure } : {}), ...(scheduledFeed ? { scheduledFeed } : {}) };
}

/**
 * The semantic copier, validated and built on first use from the semantic-copy
 * branch. Incomplete or malformed config fails only that invocation; the shared
 * runtime (SQS/search/reconcile/brief) is unaffected and not invalidated.
 */
export function semanticCopyDeps(rt: Runtime): () => Promise<SemanticCopyStats> {
  if (!rt.env.semanticCopyEnabled || !rt.semanticSecret) throw new Error("semantic copier unavailable");
  if (!rt.semanticCopy) {
    const { hoopdbUrl, clickhouse, sourceUrl } = rt.semanticSecret, sourceId = rt.env.semanticSourceId;
    // Reason codes only: URL parse errors can carry the URL, so their text is never surfaced.
    if (!clickhouse || !sourceUrl || !sourceId) throw Object.assign(new Error("semantic copier configuration incomplete"), { reason: "config_incomplete" });
    let source: SemanticPostgresExecutor, db: SemanticPostgresExecutor;
    try {
      source = semanticFeatureReader(semanticReadonlyPool(analysisSourceReadonlyUrl(sourceUrl, rt.env.legacyReadSource ?? "legacy")));
      db = new SemanticPostgresExecutor(semanticMetadataPool(hoopdbUrl));
    } catch { throw Object.assign(new Error("semantic copier configuration invalid"), { reason: "config_invalid" }); }
    const ch = createSemanticClickHouseClient(clickhouse), endpoint = clickhouse.url;
    rt.semanticCopy = () => runSemanticCopyTick({ db, source, ch, sourceId, endpoint });
  }
  return rt.semanticCopy;
}

/**
 * Analysis-only dependencies, validated and built on first use from the analysis
 * branches. A missing or malformed source field fails only that invocation; the
 * shared runtime (SQS/search/reconcile/brief) is unaffected and not invalidated.
 */
export function analysisDeps(rt: Runtime): AnalysisRefreshDeps {
  if (!rt.env.analysisCacheEnabled) throw new Error("analysis cache runtime unavailable");
  if (!rt.analysis) {
    const url = analysisSourceReadonlyUrl(rt.analysisSourceUrl, rt.env.legacyReadSource ?? "legacy");
    rt.analysis = { db: rt.deps.pointer.db, store: rt.store, source: readonlyAnalysisSource(readonlyAnalysisPool(url, code => log.error("analysis source pool error", { stage: "analysis-cache", error_code: code }))) };
  }
  return rt.analysis;
}


export interface ReconcileSummary {
  listed: number;
  recent: number;
  enqueued: number;
  pages: number;
  /** Live pointers indexed in the window whose manifest was checked, and how many were gone. */
  pointersChecked: number;
  pointersGone: number;
  /** Where the listing stopped at the deadline; the next link of the chain starts here. */
  nextCursor?: string;
  complete: boolean;
  /** Leg 3 durable cursor: the lap, scopes deferred as poison this link, whether a lap wrapped and was complete, a lost CAS. */
  projectionLap?: number;
  projectionDeferred?: number;
  projectionLapWrapped?: boolean;
  projectionLapComplete?: boolean;
  projectionStaleCursor?: boolean;
  /** Leg 3 (search enabled only): live scopes examined, found not current, and hinted; its resume point. */
  projectionScanned?: number;
  projectionStale?: number;
  nextProjectionCursor?: string;
  projectionComplete?: boolean;
}

/** Stop listing this long before the function timeout (300 s), leaving time to hand off. */
export const RECONCILE_DEADLINE_MS = 240_000;

export interface ReconcileDeps {
  store: Pick<ObjectStore, "list" | "head">;
  db: SqlExecutor;
  keyPrefix: string;
  send(body: string): Promise<void>;
  /** Lower bound of "recent", fixed for a whole chain. */
  since: Date;
  cursor?: string;
  maxPages?: number;
  deadlineMs?: number;
  now?: () => number;
  /**
   * Leg 3, set when search indexing is enabled (T124/T126 default recovery, Pipeline decision 89e060b9fcc4): rediscover
   * every live scope whose search projection is missing, incomplete or stale for its CURRENT source, even when its
   * pointer ETag matches. `cursor` resumes a chain; `pageSize` bounds one query (default 500 scopes).
   */
  /** `seed` (32 hex): where a FRESH chain starts in md5 order; default md5(since), so it rotates per schedule. */
  projection?: {
    cursor?: string; pageSize?: number; seed?: string;
    /**
     * The DURABLE cursor (design docs/handoffs/t126-projection-recovery-cursor.md; offline prototype SQL until a slot):
     * persisted per `namespace`, advanced only by generation compare-and-set. `attempt` identifies this link (since#link)
     * for distinct-attempt failure counting; `checkpointEvery` (K, default 50) bounds replay after a crash.
     */
    durable?: { namespace: string; attempt: string; checkpointEvery?: number; skipAfter?: number };
  };
  /** A chain link that only continues leg 3 (no listing cursor left): legs 1 and 2 already completed this chain. */
  projectionOnly?: boolean;
}

/**
 * Leg 3's cursor (JSON): the rotation seed, the phase, and the last scope actually PROCESSED (its hint sent).
 * Scopes are scanned in md5 order of their key, starting just after `seed` (phase 0: h > seed) and wrapping
 * (phase 1: h <= seed), so each fresh schedule starts at a different point of the keyspace: a chain cut off by
 * MAX_RECONCILE_LINKS never starves the same tail. `last` = [h, org, workspace, harness, canonical session].
 */
interface ProjectionCursor { seed: string; phase: 0 | 1; last?: [string, string, string, string, string] }
function projectionCursor(raw: string | undefined, seed: string): ProjectionCursor {
  if (!raw) return { seed, phase: 0 };
  const v = JSON.parse(raw) as Partial<ProjectionCursor>;
  const okLast = v.last === undefined || (Array.isArray(v.last) && v.last.length === 5 && v.last.every((x) => typeof x === "string"));
  if (typeof v.seed !== "string" || !/^[0-9a-f]{32}$/.test(v.seed) || (v.phase !== 0 && v.phase !== 1) || !okLast)
    throw new Error("reconcile: invalid projection cursor");
  return v as ProjectionCursor;
}

/**
 * The safety net for lost or raced notifications, in two legs (three with search enabled).
 *
 * 1. Live pointers indexed since `since` (first link only): HEAD each
 *    manifest; a gone one is enqueued, and the queue path tombstones it under
 *    the session lock. This repairs a delete that was lost or raced.
 * 2. Manifests modified since `since`: enqueue those whose pointer row is
 *    missing, deleted or names another ETag. No manifest body is read here.
 *
 * 3. (deps.projection: search enabled) Every LIVE scope, in key order from
 *    a cursor (not a time window, so stale work cannot age out), whose search
 *    projection is not current for its live pointer set: no live directory
 *    row, not ready, another projection version, or sources that differ from
 *    the live manifest->revision map (the same evidence skip-current uses). One
 *    hint per scope (a live manifest key, no ETag); the pickup re-reads the
 *    live scope under the pointer and search locks, so replacement converges on
 *    the current source and a deleted scope takes the erase path. Independent
 *    of the pointer ETag, SEARCH_JOBS_ENABLED and SEARCH_WAKE_ENQUEUE.
 *
 * The listing stops at the deadline and returns `nextCursor`; the caller
 * hands it to the next link (an async self-invocation), so a bucket of any
 * size is covered within one chain instead of being cut off at the timeout.
 */
export async function reconcileRecent(deps: ReconcileDeps): Promise<ReconcileSummary> {
  const now = deps.now ?? Date.now;
  const since = deps.since.getTime();
  const deadline = now() + (deps.deadlineMs ?? RECONCILE_DEADLINE_MS);
  const summary: ReconcileSummary = { listed: 0, recent: 0, enqueued: 0, pages: 0, pointersChecked: 0, pointersGone: 0, complete: false };

  if (deps.projectionOnly) {
    if (deps.projection) await (deps.projection.durable ? reconcileProjectionsDurable : reconcileProjections)(deps, summary, deadline, now);
    summary.complete = true;
    return summary;
  }
  if (deps.cursor === undefined) {
    const { rows } = await deps.db.query<{ manifest_key: string }>(
      `SELECT manifest_key FROM sessions.session_index
        WHERE deleted_at IS NULL AND indexed_at >= $1::timestamptz AND manifest_key LIKE $2
        ORDER BY indexed_at LIMIT 5000`,
      [deps.since.toISOString(), `${deps.keyPrefix}/%`],
    );
    for (const { manifest_key } of rows) {
      if (now() > deadline) break;
      summary.pointersChecked += 1;
      if (await deps.store.head(objectKey(manifest_key))) continue;
      summary.pointersGone += 1;
      await deps.send(JSON.stringify({ [RECONCILE_BODY_KEY]: { key: manifest_key } }));
      summary.enqueued += 1;
    }
  }

  let cursor = deps.cursor;
  do {
    const page = await deps.store.list(objectKey(deps.keyPrefix), cursor);
    summary.pages += 1;
    const recent: { key: string; etag?: string; version?: string; loc: SessionLocation }[] = [];
    for (const item of page.items) {
      const key = String(item.key);
      if (!key.endsWith("/manifest.json")) continue;
      summary.listed += 1;
      if (item.lastModified.getTime() < since) continue;
      const loc = parseSessionKey(key);
      if (!loc || loc.rest !== "manifest.json" || !loc.prefix) continue;
      recent.push({ key, ...(item.version.eTag ? { etag: item.version.eTag.replace(/^"|"$/g, "") } : {}), ...(item.version.version ? { version: item.version.version } : {}), loc });
    }
    summary.recent += recent.length;
    if (recent.length > 0) {
      const { rows } = await deps.db.query<{ manifest_key: string; manifest_etag: string | null; deleted: boolean }>(
        `SELECT s.manifest_key, s.manifest_etag, s.deleted_at IS NOT NULL AS deleted
           FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[]) AS k(o, w, h, s, m)
           JOIN sessions.session_index s
             ON s.org_id = k.o AND s.workspace_id = k.w AND s.harness = k.h AND s.session_id = k.s AND s.machine_id = k.m`,
        [
          recent.map((r) => r.loc.prefix!.split("/").pop()!),
          recent.map((r) => r.loc.workspaceId),
          recent.map((r) => r.loc.harness),
          recent.map((r) => r.loc.sessionId),
          recent.map((r) => r.loc.machineId),
        ],
      );
      const indexed = new Map(rows.map((r) => [r.manifest_key, r]));
      for (const r of recent) {
        const row = indexed.get(r.key);
        if (row && !row.deleted && row.manifest_etag && row.manifest_etag === r.etag) continue;
        await deps.send(JSON.stringify({ [RECONCILE_BODY_KEY]: { key: r.key, etag: r.etag, version: r.version } }));
        summary.enqueued += 1;
      }
    }
    cursor = page.nextCursor;
  } while (cursor && summary.pages < (deps.maxPages ?? 5_000) && now() < deadline);
  summary.complete = !cursor;
  if (cursor) summary.nextCursor = cursor;
  if (deps.projection) await (deps.projection.durable ? reconcileProjectionsDurable : reconcileProjections)(deps, summary, deadline, now);
  return summary;
}

/** Leg 3 with the DURABLE cursor: PK keyset order, generation CAS checkpoints, failure and deferral bookkeeping. */
async function reconcileProjectionsDurable(deps: ReconcileDeps, summary: ReconcileSummary, deadline: number, now: () => number): Promise<void> {
  const d = deps.projection!.durable!;
  const pageSize = deps.projection!.pageSize ?? 500;
  const K = d.checkpointEvery ?? 50;
  const skipAfter = d.skipAfter ?? 3;
  const read = (await deps.db.query<{ c: Record<string, unknown> }>("SELECT sessions.t126_projection_cursor_read($1) c", [d.namespace])).rows[0]!.c;
  let gen = Number(read.generation);
  let tuple: [string, string, string, string] = [String(read.org_id), String(read.workspace_id), String(read.harness), String(read.session_id)];
  const stuck = Array.isArray(read.stuck_tuple) ? (read.stuck_tuple as string[]).join("\u001f") : undefined;
  const stuckCount = Number(read.stuck_count ?? 0);
  summary.projectionLap = Number(read.lap);
  summary.projectionScanned = 0;
  summary.projectionStale = 0;
  summary.projectionDeferred = 0;
  /** Commit the processed prefix by CAS; false: another writer moved the generation (stop, send nothing more). */
  const commit = async (opts: { lapDone?: boolean; failure?: string[]; skipped?: boolean } = {}): Promise<Record<string, unknown> | false> => {
    const r = (await deps.db.query<{ r: Record<string, unknown> | null }>(
      "SELECT sessions.t126_projection_cursor_advance($1, $2, $3::text[], $4, $5::jsonb, $6) r",
      [d.namespace, gen, tuple, opts.lapDone === true, opts.failure ? JSON.stringify({ tuple: opts.failure, attempt: d.attempt }) : null, opts.skipped === true])).rows[0]!.r;
    if (!r) { summary.projectionStaleCursor = true; return false; }
    gen = Number(r.generation);
    return r;
  };
  let sinceCommit = 0;
  for (;;) {
    if (now() > deadline) { await commit(); summary.projectionComplete = false; return; }
    const { rows } = await deps.db.query<{ org_id: string; workspace_id: string; harness: string; session_id: string; key: string; stale: boolean }>(
      `WITH page AS (
         SELECT DISTINCT p.org_id, p.workspace_id, p.harness, p.session_id
           FROM sessions.session_index p
          WHERE p.deleted_at IS NULL AND p.manifest_key LIKE $5
            AND (p.org_id, p.workspace_id, p.harness, p.session_id) > ($1, $2, $3, $4)
          ORDER BY 1, 2, 3, 4
          LIMIT $6),
       scoped AS (
         SELECT g.*, (SELECT min(x.manifest_key) FROM sessions.session_index x
                       WHERE x.org_id = g.org_id AND x.workspace_id = g.workspace_id AND x.harness = g.harness AND x.session_id = g.session_id
                         AND x.deleted_at IS NULL) AS key,
                coalesce((SELECT max(x.canonical_session_id) FROM sessions.session_index x
                           WHERE x.org_id = g.org_id AND x.workspace_id = g.workspace_id AND x.harness = g.harness AND x.session_id = g.session_id
                             AND x.deleted_at IS NULL), g.session_id) AS canonical
           FROM page g)
       SELECT s.org_id, s.workspace_id, s.harness, s.session_id, s.key,
              NOT EXISTS (SELECT 1 FROM sessions.session_directory dd
                           WHERE dd.org_id = s.org_id AND dd.workspace_id = s.workspace_id AND dd.harness = s.harness AND dd.session_id = s.canonical
                             AND dd.deleted_at IS NULL AND dd.event_projection_ready AND dd.event_projection_version = 1
                             AND dd.event_projection_sources = (
                               SELECT jsonb_object_agg(y.manifest_key, y.revision::text) FROM sessions.session_index y
                                WHERE y.org_id = s.org_id AND y.workspace_id = s.workspace_id AND y.harness = s.harness
                                  AND coalesce(y.canonical_session_id, y.session_id) = s.canonical AND y.deleted_at IS NULL)) AS stale
         FROM scoped s
        ORDER BY 1, 2, 3, 4`,
      [...tuple, `${deps.keyPrefix}/%`, pageSize],
    );
    for (const r of rows) {
      const here: [string, string, string, string] = [r.org_id, r.workspace_id, r.harness, r.session_id];
      if (now() > deadline) { if ((await commit()) === false) return; summary.projectionComplete = false; return; }
      // A scope that failed on `skipAfter` DISTINCT attempts is deferred (not recovered): advance past it, retried next lap.
      if (stuck === here.join("\u001f") && stuckCount >= skipAfter) {
        tuple = here;
        if ((await commit({ skipped: true })) === false) return;
        summary.projectionDeferred += 1;
        log.warn("projection recovery skipped", { stage: "reconcile", reason: "deferred_after_failures", count: stuckCount });
        sinceCommit = 0;
        continue;
      }
      summary.projectionScanned += 1;
      if (r.stale) {
        summary.projectionStale += 1;
        try {
          await deps.send(JSON.stringify({ [RECONCILE_BODY_KEY]: { key: r.key } }));
        } catch (error) {
          // The successful PREFIX and the exact failing tuple, under ONE generation check; the link stops here.
          await commit({ failure: here });
          summary.projectionComplete = false;
          log.warn("projection recovery send failed", { stage: "reconcile", ...errorFields(error) });
          return;
        }
        summary.enqueued += 1;
      }
      tuple = here;
      sinceCommit += 1;
      if (sinceCommit >= K) { if ((await commit()) === false) return; sinceCommit = 0; }
    }
    if (rows.length < pageSize) {
      tuple = [tuple[0], tuple[1], tuple[2], tuple[3]];
      const r = await commit({ lapDone: true });
      if (r === false) return;
      summary.projectionLapWrapped = true;
      summary.projectionLapComplete = Number(r.lap_skipped_before ?? 0) === 0;
      summary.projectionComplete = summary.projectionLapComplete;
      return;
    }
  }
}

/**
 * Leg 3 (see reconcileRecent). Bounded: pageSize per query, and the link deadline checked BEFORE EVERY hint; on expiry
 * the cursor names the last scope whose hint was sent, so the next link resumes with exactly the remainder.
 */
async function reconcileProjections(deps: ReconcileDeps, summary: ReconcileSummary, deadline: number, now: () => number): Promise<void> {
  const pageSize = deps.projection!.pageSize ?? 500;
  const seed = deps.projection!.seed ?? createHash("md5").update(deps.since.toISOString()).digest("hex");
  const c = projectionCursor(deps.projection!.cursor, seed);
  summary.projectionScanned = 0;
  summary.projectionStale = 0;
  const stop = () => { summary.nextProjectionCursor = JSON.stringify(c); summary.projectionComplete = false; };
  for (;;) {
    if (now() > deadline) return stop();
    const last = c.last ?? ["", "", "", "", ""];
    const { rows } = await deps.db.query<{ h: string; org_id: string; workspace_id: string; harness: string; sid: string; key: string; stale: boolean }>(
      `WITH live AS (
         SELECT p.org_id, p.workspace_id, p.harness, coalesce(p.canonical_session_id, p.session_id) AS sid,
                min(p.manifest_key) AS key, jsonb_object_agg(p.manifest_key, p.revision::text) AS sources
           FROM sessions.session_index p
          WHERE p.deleted_at IS NULL AND p.manifest_key LIKE $1
          GROUP BY 1, 2, 3, 4),
       hashed AS (
         SELECT l.*, md5(l.org_id || chr(31) || l.workspace_id || chr(31) || l.harness || chr(31) || l.sid) AS h FROM live l),
       page AS (
         SELECT * FROM hashed
          WHERE (CASE WHEN $2::int = 0 THEN h > $3 ELSE h <= $3 END)
            AND (h, org_id, workspace_id, harness, sid) > ($4, $5, $6, $7, $8)
          ORDER BY h, org_id, workspace_id, harness, sid
          LIMIT $9)
       SELECT g.h, g.org_id, g.workspace_id, g.harness, g.sid, g.key,
              NOT EXISTS (SELECT 1 FROM sessions.session_directory d
                           WHERE d.org_id = g.org_id AND d.workspace_id = g.workspace_id AND d.harness = g.harness AND d.session_id = g.sid
                             AND d.deleted_at IS NULL AND d.event_projection_ready AND d.event_projection_version = 1
                             AND d.event_projection_sources = g.sources) AS stale
         FROM page g
        ORDER BY g.h, g.org_id, g.workspace_id, g.harness, g.sid`,
      [`${deps.keyPrefix}/%`, c.phase, c.seed, ...last, pageSize],
    );
    for (const r of rows) {
      // The deadline is checked before every hint, so a slow page never runs the link past its timeout.
      if (r.stale && now() > deadline) return stop();
      summary.projectionScanned += 1;
      if (r.stale) {
        summary.projectionStale += 1;
        await deps.send(JSON.stringify({ [RECONCILE_BODY_KEY]: { key: r.key } }));
        summary.enqueued += 1;
      }
      // Advanced only after this row is fully processed (its hint sent, or nothing to send).
      c.last = [r.h, r.org_id, r.workspace_id, r.harness, r.sid];
    }
    if (rows.length < pageSize) {
      if (c.phase === 0) { c.phase = 1; c.last = undefined; continue; }
      summary.projectionComplete = true;
      return;
    }
  }
}

interface ReconcileEvent {
  reconcile: true;
  cursor?: string;
  /** Leg 3's resume point (reconcileRecent ReconcileDeps.projection.cursor). */
  projectionCursor?: string;
  since?: string;
  /** Links already run in this chain. */
  link?: number;
}

/** A chain never outlives two cadences of listing: a runaway is cut off, the next schedule starts over. */
export const MAX_RECONCILE_LINKS = 24;

/** The FIFO wiring for this env, or undefined (SESSION_REVISION_QUEUE_URL unset: the previous behaviour). */
export function revisionWiring(env: Pick<LambdaEnv, "revisionEvents" | "region">, call = (target: string, body: Record<string, unknown>) =>
  awsJsonCall({ service: "sqs", target, region: env.region, body, credentials: lambdaCredentials() })): RevisionWiring | undefined {
  const config = env.revisionEvents;
  if (!config) return undefined;
  return {
    config,
    sender: sqsRevisionSender(config.queueUrl, call),
    changeVisibility: async (handles, seconds) => {
      for (let i = 0; i < handles.length; i += 10)
        await call("AmazonSQS.ChangeMessageVisibilityBatch", { QueueUrl: config.queueUrl,
          Entries: handles.slice(i, i + 10).map((ReceiptHandle, n) => ({ Id: String(i + n), ReceiptHandle, VisibilityTimeout: seconds })) });
    },
  };
}

/**
 * In forward mode the reconcile net sends to the FIFO queue too (same group, versionId/ETag dedup),
 * so a manifest whose commit succeeded but whose notification or enqueue was lost re-enters its
 * session's group in order. A send that fails throws, so the reconcile run reports it.
 */
export async function sendReconcileRevision(sender: RevisionSender, body: string, nonce: string): Promise<void> {
  const parsed = parseQueueBody(body);
  if (parsed.kind !== "events") throw new Error("reconcile body unreadable");
  const { failed } = await sendRevisions(sender, parsed.events.map((e) => ({ key: e.key, ...(e.etag ? { etag: e.etag } : {}),
    ...(e.version ? { version: e.version } : {}), nonce, source: "reconcile" as const })));
  if (failed.length) throw new Error("reconcile revision enqueue failed");
}

async function runReconcile(rt: Runtime, event: ReconcileEvent) {
  const { env } = rt;
  const since = event.since ? new Date(event.since) : new Date(Date.now() - env.reconcileLookbackMinutes * 60_000);
  if (!Number.isFinite(since.getTime())) throw new Error("reconcile: invalid since");
  const summary = await reconcileRecent({
    store: createS3Store({ bucket: env.bucket, region: env.region, credentials: async () => lambdaCredentials() }),
    db: rt.deps.pointer.db,
    keyPrefix: env.keyPrefix,
    since,
    ...(event.cursor ? { cursor: event.cursor } : {}),
    // Leg 3 whenever search indexing is enabled (rt.deps.search): default recovery of missing or stale projections.
    ...(rt.deps.search ? { projection: { ...(event.projectionCursor ? { cursor: event.projectionCursor } : {}) } } : {}),
    ...(event.projectionCursor && !event.cursor ? { projectionOnly: true } : {}),
    send: async (body) => {
      const wiring = revisionWiring(env);
      // One recovery hint per key per chain link (revision-events.ts RevisionEvent.nonce).
      if (wiring?.config.mode === "forward") return sendReconcileRevision(wiring.sender, body, `${since.toISOString()}#${event.link ?? 0}`);
      await awsJsonCall({
        service: "sqs",
        target: "AmazonSQS.SendMessage",
        region: env.region,
        body: { QueueUrl: env.queueUrl, MessageBody: body },
        credentials: lambdaCredentials(),
      });
    },
  });
  const link = (event.link ?? 0) + 1;
  if ((summary.nextCursor || summary.nextProjectionCursor) && link < MAX_RECONCILE_LINKS) {
    const next: ReconcileEvent = { reconcile: true, ...(summary.nextCursor ? { cursor: summary.nextCursor } : {}),
      ...(summary.nextProjectionCursor ? { projectionCursor: summary.nextProjectionCursor } : {}), since: since.toISOString(), link };
    await invokeAsync({
      region: env.region,
      functionName: process.env.AWS_LAMBDA_FUNCTION_NAME ?? "",
      payload: JSON.stringify(next),
      credentials: lambdaCredentials(),
    });
  }
  return { ...summary, link };
}

export function semanticTickState(stats:{failed:number;eventComplete:boolean;briefComplete:boolean;reasons:{event:string;brief:string}}):"failed"|"complete"|"idle"|"continuation"{
  if(stats.failed>0)return "failed";
  if(stats.eventComplete&&stats.briefComplete)return "complete";
  const quiet=(r:string)=>r==="idle"||r==="complete";
  return quiet(stats.reasons.event)&&quiet(stats.reasons.brief)?"idle":"continuation";
}



/** The part of the Lambda context the pipeline reads. */
export interface LambdaInvocationContext {
  getRemainingTimeInMillis(): number;
}

/**
 * The consumer deps for one SQS batch: unchanged unless streaming is armed and the invocation has a
 * context, then the search stage stops streaming at the remaining time less the configured margin,
 * and streams at most one scope of the batch (`streamSlot`): a second scope that would stream is
 * requeued, so the margin only has to cover the batch's whole reads and replay, never another stream.
 */
export function invocationDeps(rt: Pick<Runtime, "env" | "deps">, context?: LambdaInvocationContext, now: () => number = Date.now): ConsumerDeps {
  const deps = retryDeadlineDeps(streamDeps(rt, context, now), context);
  // SEARCH_JOBS_ENABLED (default off): the §5.1 follow-on claim after the batch. Off: the deps are unchanged.
  if (!rt.env.searchJobs || !deps.search) return deps;
  const search = deps.search;
  return { ...deps, searchJobs: { drain: () => drainSearchJobs({ sql: searchJobsSql(rt.deps.pointer.db), search, claim: rt.env.searchJobs!.claim, deadline: searchJobsDeadline(rt.env, context) }) } };
}

/**
 * SESSION_PIPELINE_RETRY_VISIBILITY_S armed and a Lambda context (streaming or not): the consumer reads the
 * invocation's remaining time right before its ChangeMessageVisibility calls. Otherwise `deps` itself.
 */
function retryDeadlineDeps(deps: ConsumerDeps, context?: LambdaInvocationContext): ConsumerDeps {
  if (!deps.retryVisibility || typeof context?.getRemainingTimeInMillis !== "function") return deps;
  return { ...deps, retryVisibility: { ...deps.retryVisibility, remainingMs: () => context.getRemainingTimeInMillis() } };
}

function streamDeps(rt: Pick<Runtime, "env" | "deps">, context?: LambdaInvocationContext, now: () => number = Date.now): ConsumerDeps {
  const search = invocationSearchDeps(rt, context, now);
  return search === rt.deps.search ? rt.deps : { ...rt.deps, search };
}

/**
 * The search deps of one invocation (an SQS batch with its search-jobs follow-on, or a scheduled searchJobs run):
 * unchanged unless SEARCH_INDEX_STREAMING_CH=1 armed the streamed reconcile. Armed, as on the backport lineage
 * (59b74b18 / 6264d119): the invocation streams at most one scope (`streamSlot`, also with no Lambda context, so no
 * entry point can stream more than one scope per invocation), and with a finite remaining time the streamed pass
 * stops at the remaining time less the margin (`streamDeadline`), and none starts with less than
 * STREAM_MIN_START_MS left before that deadline.
 */
export function invocationSearchDeps(rt: Pick<Runtime, "env" | "deps">, context?: LambdaInvocationContext, now: () => number = Date.now): SearchIndexDeps | undefined {
  const search = rt.deps.search;
  const margin = rt.env.searchStreamCh?.deadlineMarginMs;
  if (!search?.stream || margin === undefined) return search;
  const remaining = typeof context?.getRemainingTimeInMillis === "function" ? context.getRemainingTimeInMillis() : NaN;
  return { ...search, ...(Number.isFinite(remaining) ? { streamDeadline: { at: now() + remaining - margin } } : {}), streamSlot: { used: false } };
}

/** The search-job loop's SQL: the runtime pool, and its transactions (lambda.ts transaction). */
export function searchJobsSql(db: HoopDb): SearchSql {
  return { query: (text, params) => db.query(text, params), transaction: (work) => transaction(db, work) };
}

/** Stop claiming new passes this long before the invocation ends (the stream margin, or 60 s). */
export const SEARCH_JOBS_DEADLINE_MARGIN_MS = 60_000;
function searchJobsDeadline(env: LambdaEnv, context?: LambdaInvocationContext): (() => boolean) | undefined {
  if (typeof context?.getRemainingTimeInMillis !== "function") return undefined;
  const margin = env.searchStreamCh?.deadlineMarginMs ?? SEARCH_JOBS_DEADLINE_MARGIN_MS;
  return () => !(context.getRemainingTimeInMillis() > margin);
}

export interface SearchJobsSummary {
  claimed: number; acked: number; retried: number; exhausted: number; busy: number; lost: number; failed: number;
  /** Probes admitted (the probe lane); counted in claimed and settled like any job, never an ordinary pass. */
  probes: number;
  /** The invocation stopped because the remaining time reached the margin. */
  deadlineExit: boolean;
  /** SEARCH_INDEX_STREAMING_CH=1: the invocation stopped claiming because its stream slot or start time was spent. */
  streamExit?: boolean;
}

/**
 * The Lambda consumer's search-job loop (design §5.1, §3.3). Ordinary capacity: up to `claim` ordinary passes, each
 * claimed (claim_search_jobs_v1, one job) just before it runs, then run (runSearchJob) and settled
 * (settle_search_job_v1). The probe lane (claim_search_probe_v1: one due held job, fleet-bucket bounded) is EXTRA and
 * never takes an ordinary pass: the SQS follow-on probes once after its ordinary passes if time remains; the
 * scheduled invocation (`probeFirst`) probes FIRST, so held scopes recover even when ordinary passes always run to
 * the deadline. Hosted once-a-minute recovery is conditional on the schedule rule being provisioned and enabled (a
 * stack change with its own go); this loop only defines what an invocation does.
 */
export async function drainSearchJobs(deps: { sql: SearchSql; search: SearchIndexDeps; claim: number; deadline?: () => boolean; probeFirst?: boolean }): Promise<SearchJobsSummary> {
  const summary: SearchJobsSummary = { claimed: 0, acked: 0, retried: 0, exhausted: 0, busy: 0, lost: 0, failed: 0, probes: 0, deadlineExit: false };
  const pass = async (job: ClaimedSearchJob) => {
    summary.claimed += 1;
    const started = Date.now();
    try {
      let result: Awaited<ReturnType<typeof runSearchJob>> | { error: unknown };
      try { result = await runSearchJob(job.claimedMessage, { search: deps.search }); }
      catch (error) { result = { error }; }
      const outcome = searchSettlementFor(result, job.attempts);
      const settled = await settleSearchJob(deps.sql, job, outcome);
      // The server decides retry vs exhaustion (settle_search_job_v1): count what it did, not what was asked.
      const exhausted = settled.applied && (settled.action === "parked" || settled.action === "parked_reopened");
      if (!settled.applied) summary.lost += 1;
      else if (outcome === "done") summary.acked += 1;
      else if (exhausted) summary.exhausted += 1;
      else if (outcome === "busy") summary.busy += 1;
      else summary.retried += 1;
      const fields = { ...searchJobLogFields(job, result), ok: outcome === "done" && settled.applied, state: settled.applied ? settled.action : "lease_lost", duration_ms: Date.now() - started };
      const busy = settled.applied && settled.action === "busy" ? settled : undefined;
      if ("error" in result) log.error("search job failed", fields);
      else if (exhausted) log.error("search job exhausted", fields);
      // Rate-limited by the server: a hold alerts once; an escalation at most hourly per contended job.
      else if (busy?.held_now) log.error("search job contention held", { ...fields, reason: "scope_contention_held", count: busy.contention_count });
      else if (busy?.escalated) log.warn("search job contention escalated", { ...fields, reason: "scope_contention_escalated", count: busy.contention_count });
      else log.info("search job settled", fields);
    } catch (error) {
      summary.failed += 1;
      log.error("search job settlement failed", { stage: "search-index", epoch: job.claimedEpoch, attempt: job.attempts, ...errorFields(error), duration_ms: Date.now() - started });
    }
  };
  const probe = async () => {
    if (deps.deadline?.()) { summary.deadlineExit = true; return; }
    if (searchJobsStreamExhausted(deps.search)) { summary.streamExit = true; return; }
    const job = await claimSearchProbe(deps.sql);
    if (!job) return;
    summary.probes += 1;
    await pass(job);
  };
  if (deps.probeFirst) await probe();
  for (let n = 0; n < deps.claim && !summary.deadlineExit && !summary.streamExit; n++) {
    if (deps.deadline?.()) { summary.deadlineExit = true; break; }
    if (searchJobsStreamExhausted(deps.search)) { summary.streamExit = true; break; }
    const [job] = await claimSearchJobs(deps.sql, 1);
    if (!job) break;
    await pass(job);
  }
  if (!deps.probeFirst && !summary.deadlineExit && !summary.streamExit) await probe();
  return summary;
}

async function dispatchLambdaEvent(event: PipelineLambdaEvent, ready: () => Promise<Runtime>, context?: LambdaInvocationContext): Promise<BatchResponse | { ok: boolean }> {
  if(event?.semanticCopy===true){
    // Default off before secret lookup, connection pools or source access.
    if(process.env.SESSION_SEMANTIC_COPY_ENABLED!=="1")return {ok:true};
    const started=Date.now();try{const rt=await ready();const stats=await semanticCopyDeps(rt)();
      log.info("semantic copy tick",{stage:"semantic-copy",count:stats.published,claimed:stats.pages,failed:stats.failed,ok:stats.failed===0,state:semanticTickState(stats),reason:`event:${stats.reasons.event};brief:${stats.reasons.brief}`,duration_ms:Date.now()-started});
      return {ok:stats.failed===0};
    }catch(error){log.error("semantic copy tick failed",{stage:"semantic-copy",...errorFields(error),reason:semanticFailureReason(error),duration_ms:Date.now()-started});return {ok:false};}
  }
  if (Array.isArray(event?.Records)) {
    let rt: Runtime;
    try {
      rt = await ready();
    } catch (error) {
      log.error("session pipeline init failed", { stage: "init", ...errorFields(error) });
      // Nothing was processed: every message goes back to the queue.
      return { batchItemFailures: event.Records.map((r) => ({ itemIdentifier: r.messageId })) };
    }
    const deps = invocationDeps(rt, context);
    const wiring = revisionWiring(rt.env);
    if (!wiring) {
      const records: QueueRecord[] = queueRecords(event.Records, rt.deps.retryVisibility !== undefined);
      return processBatch(records, deps);
    }
    return dispatchSqsBatch(event.Records as SqsRecord[], deps, wiring);
  }
  if (event?.searchJobs === true) {
    // Default off before secret lookup, connection pools or any search-index SQL.
    if (process.env.SEARCH_JOBS_ENABLED !== "1") return { ok: true };
    const started = Date.now();
    try {
      const rt = await ready();
      if (!rt.env.searchJobs || !rt.deps.search) throw new Error("search jobs unavailable");
      // The scheduled invocation probes FIRST (independently budgeted probe opportunity), then its ordinary passes.
      // The same stream guards as an SQS batch (slot, deadline, start minimum); unchanged unless streaming is armed.
      const s = await drainSearchJobs({ sql: searchJobsSql(rt.deps.pointer.db), search: invocationSearchDeps(rt, context)!, claim: rt.env.searchJobs.claim,
        deadline: searchJobsDeadline(rt.env, context), probeFirst: true });
      log.info("search jobs run", { stage: "search-index", claimed: s.claimed, acked: s.acked, retried: s.retried, exhausted: s.exhausted, skipped: s.lost, failed: s.failed,
        count: s.probes, state: s.deadlineExit ? "deadline" : s.streamExit ? "stream_exhausted" : "complete", ok: s.failed === 0, duration_ms: Date.now() - started });
      return { ok: s.failed === 0 };
    } catch (error) {
      log.error("search jobs run failed", { stage: "search-index", ...errorFields(error), duration_ms: Date.now() - started });
      return { ok: false };
    }
  }
  if (event?.reconcile === true) {
    const started = Date.now();
    try {
      const result = await runReconcile(await ready(), event as ReconcileEvent);
      log.info("reconcile finished", {
        stage: "object-landed",
        listed: result.listed,
        count: result.recent,
        enqueued: result.enqueued,
        skipped: result.pointersChecked,
        failed: result.pointersGone,
        attempt: result.link,
        ok: result.complete,
        duration_ms: Date.now() - started,
      });
      return { ok: true };
    } catch (error) {
      log.error("reconcile failed", { stage: "object-landed", ...errorFields(error), duration_ms: Date.now() - started });
      return { ok: false };
    }
  }
  if (event?.bufferedSearchFeed === true) {
    // Default off before secret lookup, connection pools or object access.
    if (process.env.INGEST_BUFFERED_SEARCH_FEED !== "on") return { ok: true };
    // The ordering guard, also before any secret or connection: no declared read gate, no run.
    // The version guard too: no run without the S encoding armed and its ceiling pinned.
    const refusal = bufferedFeedGateRefusal(process.env) ?? bufferedFeedVersionRefusal(process.env);
    if (refusal) {
      log.error("buffered search feed refused", { stage: "buffered-search-feed", reason: refusal });
      return { ok: false };
    }
    const started = Date.now();
    // Per SQL call kind (page / stage / advance): calls, total and longest ms, on the run line and on its failure line.
    const timings = emptyBufferedFeedTimings();
    try {
      const rt = await ready();
      if (!rt.deps.bufferedFeed || !rt.env.bufferedSearchFeed) throw new Error("buffered search feed unavailable");
      const s = await runBufferedFeed(rt.scheduledFeed ?? rt.deps.bufferedFeed, rt.env.bufferedSearchFeed, timings);
      // A same-second refusal is never coverage: the run is not ok while any is recorded or outstanding.
      const refusals = (s.refused ?? 0) + (s.refusalsOutstanding ?? 0);
      if (refusals) log.warn("buffered search feed refusals", { stage: "buffered-search-feed", count: s.refused,
        reason: `same_second_tie:${s.refused ?? 0},outstanding:${s.refusalsOutstanding ?? 0}` });
      log.info("buffered search feed run", { stage: "buffered-search-feed", listed: s.stages, inserted: s.indexed, skipped: s.skipped,
        count: s.rows, deleted: s.deleted, ok: !s.blocked && !refusals,
        state: s.caughtUp ? (refusals ? "caught_up_with_refusals" : "caught_up") : s.blocked ? "blocked" : "continuation",
        reason: s.blocked ?? (Object.entries(s.reasons).map(([k, n]) => `${k}:${n}`).join(",") || undefined), ...bufferedFeedTimingFields(s.timings),
        duration_ms: Date.now() - started });
      return { ok: true };
    } catch (error) {
      log.error("buffered search feed failed", { stage: "buffered-search-feed", ...errorFields(error), ...bufferedFeedQueryField(error),
        ...bufferedFeedTimingFields(timings), duration_ms: Date.now() - started });
      return { ok: false };
    }
  }
  if (event?.bufferedErasureDelete === true) {
    // Default off before secret lookup, connection pools or ClickHouse access.
    if (process.env.INGEST_BUFFERED_ERASURE_DELETE !== "on") return { ok: true };
    // The feeder's ordering guard, also before any secret or connection.
    const refusal = bufferedFeedGateRefusal(process.env);
    if (refusal) {
      log.error("buffered erasure delete refused", { stage: "buffered-erasure-delete", reason: refusal });
      return { ok: false };
    }
    const started = Date.now();
    try {
      const rt = await ready();
      if (!rt.bufferedErasure || !rt.env.bufferedErasureDelete?.enabled) throw new Error("buffered erasure delete unavailable");
      const s = await runBufferedErasureDelete(rt.bufferedErasure, rt.env.bufferedErasureDelete);
      log.info("buffered erasure delete run", { stage: "buffered-erasure-delete", listed: s.pairs, count: s.checked, deleted: s.deleted,
        skipped: s.skipped, failed: s.failed, ok: s.failed === 0, state: s.caughtUp ? "caught_up" : "continuation",
        reason: Object.entries(s.reasons).map(([k, n]) => `${k}:${n}`).join(",") || undefined, duration_ms: Date.now() - started });
      return { ok: true };
    } catch (error) {
      log.error("buffered erasure delete failed", { stage: "buffered-erasure-delete", ...errorFields(error), duration_ms: Date.now() - started });
      return { ok: false };
    }
  }
  if (event?.briefDocuments === true) {
    // SESSION_BRIEF_DOCUMENTS_PUBLISH=1 only (the literal "1"; default off), checked before any
    // secret lookup, pool or ClickHouse access. Publishes the migration 20261105024000 outbox
    // (directory title + scrubbed short_summary documents and their tombstones) into ClickHouse
    // session_brief_documents (brief-documents.ts). Needs: the owner-applied
    // briefDocumentSchemaStatements() DDL, SEARCH_INDEX_ENABLED=1 on the ClickHouse binding, and
    // the owner's sessions.set_session_brief_documents_live(true); until then the backfill RPC
    // refuses and the run reports ok=false, publishing nothing.
    if (process.env.SESSION_BRIEF_DOCUMENTS_PUBLISH !== "1") return { ok: true };
    const started = Date.now();
    try {
      const rt = await ready();
      const ch = rt.deps.search?.ch;
      if (!ch) throw new Error("brief documents: no ClickHouse binding");
      const s = await publishBriefDocumentsTick({ db: rt.deps.pointer.db, ch });
      log.info("brief documents run", { stage: "brief-documents", claimed: s.claimed, acked: s.published, enqueued: s.backfilled, attempt: s.rounds,
        ok: true, state: s.caughtUp ? "caught_up" : "continuation", duration_ms: Date.now() - started });
      return { ok: true };
    } catch (error) {
      log.error("brief documents run failed", { stage: "brief-documents", ...errorFields(error), reason: error instanceof BriefDocumentError ? error.reason : undefined, duration_ms: Date.now() - started });
      return { ok: false };
    }
  }
  if(event?.analysisCacheReconcile===true){
    if(process.env.SESSION_ANALYSIS_CACHE_ENABLED!=="1")return {ok:true};
    const started=Date.now();try{const rt=await ready();const analysis=analysisDeps(rt);
      const page=await reconcileAnalysisPage({source:analysis.source,enqueue:identity=>enqueueAnalysisScope(analysis,identity)},{cursor:checkedAnalysisCursor(event.analysisCursor)});
      if(page.nextCursor)await invokeAsync({region:rt.env.region,functionName:process.env.AWS_LAMBDA_FUNCTION_NAME??"",payload:JSON.stringify({analysisCacheReconcile:true,analysisCursor:page.nextCursor}),credentials:lambdaCredentials()});
      log.info("analysis cache reconcile page",{stage:"analysis-cache",count:page.scanned,enqueued:page.accepted,skipped:page.unavailable,failed:page.invalidScope+page.refused,ok:page.unavailable===0&&page.invalidScope===0&&page.refused===0,reason:page.complete?"scan_complete":"continuation",duration_ms:Date.now()-started});return {ok:true};
    }catch(error){log.error("analysis cache reconcile failed",{stage:"analysis-cache",...errorFields(error),duration_ms:Date.now()-started});throw new Error("analysis cache reconcile failed");}
  }
  if(event?.analysisCache===true){
    // Default off before secret lookup, connection pools or object access.
    if(process.env.SESSION_ANALYSIS_CACHE_ENABLED!=="1")return {ok:true};
    const started=Date.now();try{const rt=await ready();const analysis=analysisDeps(rt);
      const first=await analysisRefreshTick(analysis,{maxJobs:10,maxMs:24000});
      // One-minute schedule, two bounded passes. Cadence remains a target until
      // actual source/network/load execution is measured; leases make overlap safe.
      if(Date.now()-started<30000)await new Promise(resolve=>setTimeout(resolve,30000-(Date.now()-started)));
      const second=Date.now()-started<50000?await analysisRefreshTick(analysis,{maxJobs:10,maxMs:24000}):{claimed:0,published:0,failed:0,lost:0};
      log.info("analysis cache refresh finished",{stage:"analysis-cache",count:first.published+second.published,failed:first.failed+second.failed+first.lost+second.lost,duration_ms:Date.now()-started});
      return {ok:first.failed+second.failed+first.lost+second.lost===0};
    }catch(error){log.error("analysis cache refresh failed",{stage:"analysis-cache",...errorFields(error),duration_ms:Date.now()-started});return {ok:false};}
  }
  if (event?.brief === true) {
    // Off: return before init, so a schedule left enabled by mistake reads no secret and opens no pool.
    if (!briefConfig().enabled) return { ok: true };
    const started = Date.now();
    try {
      const rt = await ready();
      await rt.brief(rt.deps.pointer.db, new Date());
      return { ok: true };
    } catch (error) {
      log.error("session brief tick failed", { stage: "session-brief", ...errorFields(error), duration_ms: Date.now() - started });
      return { ok: false };
    }
  }
  if (event?.sessionAnalysis === true) {
    // Off: return before init (no secret read, no pool), as the brief tick does.
    if (!analysisConfig().enabled) return { ok: true };
    const started = Date.now();
    try {
      const rt = await ready();
      const counts = await rt.sessionAnalysis();
      // A job that fails is a recorded job outcome (its code is on the row), not a tick error.
      log.info("session analysis tick", { stage: "session-analysis", count: counts.completed ?? 0, failed: counts.failed ?? 0, skipped: counts["lease-lost"] ?? 0, duration_ms: Date.now() - started });
      return { ok: true };
    } catch (error) {
      log.error("session analysis tick failed", { stage: "session-analysis", ...errorFields(error), duration_ms: Date.now() - started });
      // Surface it: the invocation fails, so the Lambda Errors metric (and its alarm) and the
      // schedule's async retry see it; a swallowed {ok:false} would be invisible.
      throw new Error("session analysis tick failed");
    }
  }
  log.warn("unknown invocation", { stage: "init", reason: "unknown_event" });
  return { ok: false };
}


/** Each composition owns its cold-start cache. Default export retains the
 * legacy service path; an explicit reviewed entrypoint supplies registries. */
export function createPipelineLambdaHandler(options: { search?: SearchComposition; runtime?: PipelineRuntimeRegistry; loadRuntime?: () => Promise<Runtime> } = {}) {
  let pending: Promise<Runtime> | undefined;
  const ready = options.loadRuntime ?? (() => {
    pending ??= init(options.search).catch(error => { pending = undefined; throw error; });
    return pending;
  });
  return async (event: PipelineLambdaEvent, context?: LambdaInvocationContext): Promise<BatchResponse | { ok: boolean }> => {
    const invoke = (input: PipelineLambdaEvent) => dispatchLambdaEvent(input, ready, context);
    if (!options.runtime) return invoke(event);
    try {
      if (process.env.PIPELINE_RUNTIME !== "lambda") throw new Error("registered Lambda runtime must be selected explicitly");
      const adapter = options.runtime.create({ PIPELINE_RUNTIME: "lambda" }, { env: { PIPELINE_RUNTIME: "lambda" } }, ["lambda"]);
      return await dispatchRegisteredLambda(adapter, event, invoke);
    } catch (error) {
      if (Array.isArray(event.Records)) {
        log.error("Lambda runtime dispatch failed", { stage: "init", ...errorFields(error) });
        return { batchItemFailures: event.Records.map(record => ({ itemIdentifier: record.messageId })) };
      }
      // A selected platform runtime throws failed schedules for platform retry.
      throw new Error("Lambda runtime schedule failed");
    }
  };
}

export const handler = createPipelineLambdaHandler();

/**
 * SEARCH_INDEX_SKIP_CURRENT_ENABLED for the hosted Lambda: unset, "" and "false" are off; "true" is on;
 * anything else ("1", "TRUE", padded values) fails init naming the variable, never the value.
 */
export function searchIndexSkipCurrentFromEnv(env: Record<string, string | undefined>): boolean {
  const value = env.SEARCH_INDEX_SKIP_CURRENT_ENABLED;
  if (value === undefined || value === "" || value === "false") return false;
  if (value === "true") return true;
  throw new Error("session pipeline: SEARCH_INDEX_SKIP_CURRENT_ENABLED must be true or false");
}

/**
 * SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED for the hosted Lambda: unset, "" and "false" are off; "true" is
 * on; anything else fails init naming the variable, never the value (the backport lineage's grammar).
 */
export function searchIndexSkipAcceptanceMissingFromEnv(env: Record<string, string | undefined>): boolean {
  const value = env.SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED;
  if (value === undefined || value === "" || value === "false") return false;
  if (value === "true") return true;
  throw new Error("session pipeline: SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED must be true or false");
}

/**
 * SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED for the hosted Lambda: unset, "" and "false" are off; "true" is on;
 * anything else fails init naming the variable, never the value (the backport lineage's grammar).
 */
export function searchIndexSkipOverBoundFromEnv(env: Record<string, string | undefined>): boolean {
  const value = env.SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED;
  if (value === undefined || value === "" || value === "false") return false;
  if (value === "true") return true;
  throw new Error("session pipeline: SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED must be true or false");
}

/**
 * SEARCH_INDEX_DEADLINE_ISOLATION_ENABLED for the hosted Lambda: unset, "" and "false" are off; "true" is on;
 * anything else fails init naming the variable, never the value.
 */
export function searchIndexDeadlineIsolationFromEnv(env: Record<string, string | undefined>): boolean {
  const value = env.SEARCH_INDEX_DEADLINE_ISOLATION_ENABLED;
  if (value === undefined || value === "" || value === "false") return false;
  if (value === "true") return true;
  throw new Error("session pipeline: SEARCH_INDEX_DEADLINE_ISOLATION_ENABLED must be true or false");
}

/**
 * SEARCH_INDEX_PREREAD_ENABLED for the hosted Lambda: unset, "" and "false" are off; exactly
 * "true" is on; anything else fails init naming the variable, never the value.
 */
export function searchIndexPreReadFromEnv(env: Record<string, string | undefined>): boolean {
  const value = env.SEARCH_INDEX_PREREAD_ENABLED;
  if (value === undefined || value === "" || value === "false") return false;
  if (value === "true") return true;
  throw new Error("session pipeline: SEARCH_INDEX_PREREAD_ENABLED must be true or false");
}

/**
 * SESSION_POINTER_PREREAD_ENABLED for the hosted Lambda: unset, "" and "false" are off; "true" is on; anything
 * else fails init naming the variable, never the value.
 */
export function pointerPreReadFromEnv(env: Record<string, string | undefined>): boolean {
  const value = env.SESSION_POINTER_PREREAD_ENABLED;
  if (value === undefined || value === "" || value === "false") return false;
  if (value === "true") return true;
  throw new Error("session pipeline: SESSION_POINTER_PREREAD_ENABLED must be true or false");
}

/**
 * SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED for the hosted Lambda: unset, "" and "false" are off; "true" is on;
 * anything else fails init naming the variable, never the value.
 */
export function pointerSkipOriginBucketFromEnv(env: Record<string, string | undefined>): boolean {
  const value = env.SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED;
  if (value === undefined || value === "" || value === "false") return false;
  if (value === "true") return true;
  throw new Error("session pipeline: SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED must be true or false");
}
