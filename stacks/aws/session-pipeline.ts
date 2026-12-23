/**
 * The sessions-prod session pipeline: a manifest landing in the transcript
 * bucket upserts its Supabase pointer row and indexes its events into
 * ClickHouse (`transcript_events`). Declared inside the `aws-sessions-prod`
 * transcript-store stage, opt-in with `transcriptStore.sessionPipeline`.
 *
 *   transcripts bucket --(S3 event notification, manifest.json only)--> SQS session-events
 *       session-events --(event source mapping, batch 10, partial failures)--> Lambda session-pipeline
 *       session-events --(after maxReceiveCount)--> SQS session-events-dlq (14 days, alarmed)
 *       (optional, lowPriorityQueue) consumer --(superseded event: its search pass)--> SQS session-events-low
 *       session-events-low --(event source mapping, own small cap)--> Lambda session-pipeline
 *       session-events-low (7 days, age alarmed) --(after maxReceiveCount)--> SQS session-events-low-dlq (14 days, alarmed)
 *       EventBridge rule (every reconcileMinutes) --> Lambda {"reconcile":true} --> session-events
 *       (a reconcile at its deadline invokes itself asynchronously with the listing cursor)
 *       EventBridge rule (every minute, ENABLED only with briefs.enabled) --> Lambda {"brief":true}
 *       (one session-brief tick: src/session-brief/worker.ts briefTick)
 *       EventBridge rule (every minute, ENABLED only with bufferedSearchFeed.enabled) --> Lambda {"bufferedSearchFeed":true}
 *       (one bounded buffered-stage feed run: src/session-pipeline/buffered-search-feed.ts)
 *       EventBridge rule (every minute, ENABLED only with bufferedErasureDelete.enabled) --> Lambda {"bufferedErasureDelete":true}
 *       (one bounded later-erasure delete pass over buffered rows: src/session-pipeline/buffered-erasure-delete.ts)
 *       EventBridge rule (every minute, ENABLED only with searchJobs.enabled) --> Lambda {"searchJobs":true}
 *       (one bounded evidence catch-up RPC, then the existing normal search-job drain)
 *
 * The Lambda (src/session-pipeline/lambda.ts) runs the pipeline's own
 * object-landed + session-indexed handlers (Supabase `upsert_session_index`,
 * revision-fenced), then the ClickHouse scope reconcile.
 *
 * Permissions are resource-based, because Alchemy owns the function's
 * execution role and attaches no custom policy to it: the transcripts key
 * policy lets the role decrypt via S3, the bucket policy lets it list and read
 * `96bulls/*\/v1/*`, the queue policy lets it consume and re-enqueue, and the
 * secret's resource policy lets it read the one pipeline secret, and the
 * function's own resource policy lets it invoke itself (the reconcile chain). The role gets
 * nothing else (no put, no delete, no old versions, no other secret).
 *
 * The bucket notification itself is not an Alchemy resource in this provider
 * version (only function bindings can declare one), so it is applied with the
 * checked-in `scripts/sessions-prod-bucket-notification.sh`, from
 * `bucketNotificationConfiguration` here; Alchemy's bucket reconcile keeps
 * notification targets it does not manage.
 *
 * Pure functions are unit-tested in stacks/aws/__tests__/session-pipeline.test.ts.
 */
import * as AWS from "@alchemy.run/aws";
import * as Effect from "effect/Effect";
import { LAYOUT_VERSION } from "../../packages/object-store/src/layout.ts";
import { TENANT_KEY_BASE } from "./tenants.ts";
import { uploadInboxQueueConfiguration } from "./upload-inbox.ts";
import{derivedSchemaBuildPlugin}from "./derived-schema-build.ts";
import { REGEN_BOUNDS } from "../../src/summary-regen/settings.ts";

export interface SessionPipelineInputs {
  /** Turn the ClickHouse stage on (SEARCH_INDEX_ENABLED=1). Off: pointers only. */
  searchIndex?: boolean;
  /** Default off; source identity must match the immutable CH copier binding. */
  semanticCopy?: {enabled:boolean;sourceId:string};
  /**
   * Session analysis jobs (src/session-analysis, lane F1). Absent or `enabled: false`: the
   * schedule is DISABLED and SESSION_ANALYSIS_ENABLED is "false". The model key comes only
   * from the pipeline secret's `openai_api_key` (operator-loaded from 1Password). `cutoverProof: true`
   * (needs `enabled: true`) renders SESSION_ANALYSIS_CUTOVER_PROOF=on, condition (d) of
   * docs/session-analysis-completeness.md; absent or false renders no variable at all.
   */
  analysisJobs?: {enabled:boolean;cutoverProof?:boolean};
  /**
   * Default off: the schedule stays DISABLED and neither feed variable is set. `enabled: true` must
   * name the read gate's exact contract in `gateDeclared`, an operator's assertion that the read
   * Worker already runs that gate, and needs `searchIndex: true`. The feeder's login is not wired
   * here: it is read from the pipeline secret at run time, and without a valid one the feed stays off.
   */
  bufferedSearchFeed?: {
    enabled: boolean;
    gateDeclared?: string;
    /** Stages per feed page (INGEST_BUFFERED_SEARCH_FEED_PAGE, 1-200). Absent: not set, so the feeder's default (50) applies. */
    pageSize?: number;
    /** Stages per second (INGEST_BUFFERED_SEARCH_FEED_RATE, 1-50). Absent: not set, so the feeder's default (5) applies. */
    stagesPerSecond?: number;
    /** Per-run time budget in ms (INGEST_BUFFERED_SEARCH_FEED_BUDGET_MS, 5000-240000). Absent: not set, so the feeder's default (50000) applies. */
    budgetMs?: number;
    /**
     * `true` sets INGEST_BUFFERED_SEARCH_FEED_SECOND_VERSION=on, the S version encoding the feeder requires
     * before `enabled` can run (otherwise it refuses `version_encoding_not_armed`). Absent or `false`: not set,
     * so the feeder's default (off) applies. Allowed independently of `enabled`: the feeder is its only reader,
     * and with the feed off it only validates the literal (the erasure lane never reads it).
     */
    secondVersion?: boolean;
    /** Settle window in seconds (INGEST_BUFFERED_SEARCH_FEED_SETTLE_S, 180-3600). Absent: not set, so the feeder's default (300) applies. */
    settleSeconds?: number;
  };
  /**
   * The buffered-row later-erasure delete lane (src/session-pipeline/buffered-erasure-delete.ts). Default off:
   * its schedule stays DISABLED and INGEST_BUFFERED_ERASURE_DELETE is not set. `enabled: true` needs
   * `bufferedSearchFeed.gateDeclared` (the runtime applies the feeder's ordering guard) and `searchIndex: true`
   * (it deletes ClickHouse rows); it then also sets BUFFERED_SEARCH_FEED_GATE_DECLARED, even with the feed off.
   * It uses the feeder's login from the pipeline secret; without a valid one it stays off.
   */
  bufferedErasureDelete?: {
    enabled: boolean;
    /** (claim, stage) pairs per ClickHouse page (INGEST_BUFFERED_ERASURE_PAGE, 1-200). Absent: the lane's default (25) applies. */
    pageSize?: number;
    /** Stage checks per second (INGEST_BUFFERED_ERASURE_RATE, 1-20). Absent: the lane's default (2) applies. */
    stagesPerSecond?: number;
    /** Per-run time budget in ms (INGEST_BUFFERED_ERASURE_BUDGET_MS, 5000-240000). Absent: the lane's default (40000) applies. */
    budgetMs?: number;
  };
  /**
   * The streamed ClickHouse reconcile (issue 610 L3 D1; src/session-pipeline/search-index.ts streamedReconcile).
   * Absent or `enabled: false`: no variable is rendered and the Lambda never streams. `enabled: true` needs
   * `searchIndex: true` and renders SEARCH_INDEX_STREAMING_CH=1; the Lambda also refuses to start unless the
   * pipeline secret selects the clickhouse search backend. Each knob renders only when armed and set; absent, the
   * Lambda's default applies. Streamed output facts (D2) and the large worker (D3) are not in this cut.
   * Memory: the keyset scan holds up to maxReadEvents index identities, about 0.8 KB each with their keys
   * (measured on Node 24), so the 1000000 cap is ~0.75 GiB of the ~1.65 GiB default V8 heap at memorySize 3008;
   * the cap is SEARCH_INDEX_STREAM_CH_CEILING and must move with memorySize. One streamed scope per invocation;
   * the margin must cover the batch's other scopes (whole reads) and replay.
   */
  streamReconcile?: {
    enabled: boolean;
    /** Raw bytes the streamed passes may read per scope (SEARCH_INDEX_STREAM_CH_MAX_READ_BYTES, 256 MiB-2 GiB). Default 1 GiB. */
    maxReadBytes?: number;
    /** Events the streamed passes may read per scope (SEARCH_INDEX_STREAM_CH_MAX_READ_EVENTS, 400000-1000000, memory-bound). Default 1000000. */
    maxReadEvents?: number;
    /** Time kept back from the invocation's remaining time (SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MS, 10000-240000). Default 60000. */
    deadlineMarginMs?: number;
  };
  /** Default off. `true` is refused until the reviewed normalized-prefix PutObject/KMS grant and publication migration exist. */
  replayPages?: boolean;
  /** Dormant full v1 analysis-cache worker; separate readonly source secret required. */
  analysisCache?: boolean;
  /** Explicit provenance for analysis_source_readonly_url. Omit for the legacy source. */
  legacyReadSource?: "frozen-supabase";
  /**
   * Default off. `true` is refused until the forget/reproject fix (migration 20261105031000)
   * lands and is reviewed (docs/session-desktop-catalog.md); SESSION_DESKTOP_CATALOG_ENABLED stays "0".
   */
  desktopCatalog?: boolean;
  /**
   * Default off. `true` renders SEARCH_INDEX_SKIP_CURRENT_ENABLED=true: a search pass returns before any
   * object read or ClickHouse query when the session directory proves a complete pass already covered the
   * scope's live pointer set at its current revisions (search-index.ts alreadyCurrent). Needs `searchIndex: true`.
   * Not detected while on (docs/local-stack.md): rows re-fingerprinted without a pointer change, index rows lost
   * on the ClickHouse side while Postgres says ready (duplicate events, DLQ redrives and the scheduled reconcile
   * no longer repair them), a search backend switch, a wider index window. The way back is `false`; any
   * re-projection or backfill of old sessions needs it off.
   */
  skipCurrent?: boolean;
  /**
   * Default off. `true` renders SEARCH_INDEX_PREREAD_ENABLED=true: the legacy ClickHouse whole-read
   * path reads its source and index before the search lock. A buffered row landing after that scan is
   * healed by the next delivered or scheduled reconcile pass. Requires searchIndex.
   */
  searchPreRead?: boolean;
  /**
   * Default off (absent). An integer from 1 to 900 renders SEARCH_INDEX_DEBOUNCE_SECONDS=<n>: a session whose last
   * complete search pass started less than n seconds ago is not passed again on each manifest rewrite; its event is
   * requeued (SQS DelaySeconds) for the rest of the window, then one pass covers every rewrite of the window, or a
   * pass already has (consumer.ts searchDebounceSeconds, search-index.ts searchDebounce). The pointer stage is not
   * debounced; search lags a rewritten session by up to n seconds. Needs `searchIndex: true`. The way back is to
   * omit it.
   */
  searchDebounceSeconds?: number;
  /**
   * Default off (absent). An integer from 1 to 1024 renders SEARCH_INDEX_CHUNK_CACHE_BYTES=<n>MiB: the Lambda keeps
   * verified stored chunk bodies by content address for the life of its execution environment, so a warm invocation's
   * search pass fetches only the chunks it has not kept (lambda.ts searchChunkBodies; every per-chunk check still
   * runs). At most 1024: a third of the function's 3008 MiB, which must still hold a whole read's records and rows
   * (the 64 MiB / 256 MiB source bounds, several times over) beside the kept bodies. Needs `searchIndex: true`. The
   * way back is to omit it.
   */
  searchChunkCacheMiB?: number;
  /**
   * Default off. `true` renders SESSION_POINTER_PREREAD_ENABLED=true: the pointer stage makes its object-store
   * reads (manifest, move probe) before taking the session's lock and re-validates under it, so the lock
   * transaction holds SQL only (pointer.ts indexPreRead).
   */
  pointerPreRead?: boolean;
  /**
   * Default off. `true` renders SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED=true: the pointer stage ignores put and
   * delete events for the sessionless per-origin bucket (h=_none/s=_origin) before any lookup. Existing rows are
   * not touched. Keep it off while the seed proof or the history lineage still read such rows.
   */
  pointerSkipOriginBucket?: boolean;
  /**
   * Lambda concurrency cap from the queue (2-20). Default 4. The upper bound exists because each
   * concurrent invocation can hold up to HOOPDB_POOL_MAX (4, set below) database connections, so
   * 20 means up to 80 connections from this function alone. It is also capped in practice by the
   * account's Lambda concurrent-executions quota: this function has no reserved concurrency and
   * also serves every schedule, so a value at or above the quota lets the queue starve them.
   */
  maxConcurrency?: number;
  /**
   * The low-priority lane. Absent: nothing is declared and the env is byte-identical. `enabled: false` declares
   * the queue, its DLQ, the DLQ and backlog-age alarms and a DISABLED event source mapping, and renders no variable, so the consumer
   * behaves exactly as before. `enabled: true` enables the mapping and renders SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL:
   * the live lane then hands a superseded event's search and replay passes (its manifest was rewritten again before
   * the event was processed, so a newer event of its own follows on the live queue) to this queue
   * (src/session-pipeline/consumer.ts ConsumerDeps.lowPriority). Pointers, deletes, the scheduled reconcile and the
   * latest event of a burst stay on the live queue. `maxConcurrency` (2-10, default 5) is this lane's own
   * cap; the live lane's `maxConcurrency` is unchanged, and each low-lane invocation adds up to HOOPDB_POOL_MAX (4)
   * database connections on top of the live lane's.
   */
  lowPriorityQueue?: { enabled: boolean; maxConcurrency?: number };
  /** Reconcile cadence in minutes (15-120). Default 30; lookback is twice this. */
  reconcileMinutes?: number;
  /** Session briefs (src/session-brief). Absent or `enabled: false`: off. */
  briefs?: SessionBriefInputs;
  /**
   * Summaries regeneration flags for the brief on this function (src/summary-regen, push A). Absent:
   * nothing is rendered and every flag stays off in code. Each group renders its env only when set.
   */
  summaryRegen?: SummaryRegenInputs;
  /**
   * SESSIONS_NEON_EXIT: the Neon-exit release profile (src/shared/neon-exit.ts, docs/neon-exit-edge-map.md).
   * `true` renders SESSIONS_NEON_EXIT="true". Analysis-cache and semantic-copy readers additionally
   * require `legacyReadSource: "frozen-supabase"`; runtime validates the Supabase relayhistory_legacy URL.
   * Omit for off (no var rendered, env byte-identical to before). Only `true` is accepted.
   */
  neonExit?: true;
  /**
   * Relayfacts extractor (src/session-analysis/decision-records.ts, docs/relayfacts.md). `true` renders
   * SUMMARY_DECISION_RECORDS_ENABLED="true"; it records decisions only when analysis jobs run and needs
   * migrations 062080 and 062090. Absent or `false`: no var rendered, env byte-identical to before.
   */
  relayfacts?: boolean;
  /**
   * Event-driven coordination-advisor wakes (src/shared/advisor-dirty-marker.ts,
   * docs/coordination-live-advisories.md "Workspace wakes"). `true` renders
   * COORDINATION_ADVISOR_TRIGGERS_ENABLED="true": the analysis jobs this function runs mark a workspace
   * dirty after they publish decisions or claims. The fact projector marks only when output facts are on
   * (SEARCH_INDEX_OUTPUT_FACTS=1), which this stack does not render and which cannot be combined with
   * streamReconcile, so on a streaming stage only analysis publications mark. Needs migration
   * 20261206194818 and the same flag on the advisor worker. Absent or `false`: no var rendered, env
   * byte-identical to before.
   */
  advisorTriggers?: boolean;
  /**
   * Existing search-index job consumer and its hosted evidence catch-up. Default off: no runtime flag is armed and
   * a declared schedule remains DISABLED. `evidenceCatchUp: true` renders the exact-"true" RPC mode; it never gives
   * the Lambda direct queue DML. `claim` is the normal jobs drained per invocation (1-20, default 5), and
   * `evidenceCatchUpLimit` is the definer RPC's per-tick cap (1-500, default 100).
   */
  searchJobs?: { enabled: boolean; claim?: number; evidenceCatchUp?: boolean; evidenceCatchUpLimit?: number };
  /**
   * Overlap alerts (src/session-intel/pr-overlap/config.ts): rendered as OVERLAP_ALERTS_* on the function, so the
   * analysis tick warns about colliding pull requests for these workspaces only. The credentials are the secret's
   * `overlap_alerts` field, never here. Needs analysis jobs on with a model key. Absent: no var rendered, env
   * byte-identical to before. The workspace ids and repositories belong in the private stage inputs.
   */
  overlapAlerts?: OverlapAlertsSetting;
  /**
   * Which optional schedule groups this stage declares at all (EventBridge rule plus its invoke permission).
   * Each key is its own reviewed deploy phase (transcript-store.ts), so a stage adds them one at a time:
   * a group that is not listed renders no resources, and its lane cannot be enabled. Absent: none declared.
   * Every value is `true` (omit a key to leave its group out). A stage whose Alchemy state already holds a
   * group must list it, or its next plan deletes that rule and permission.
   */
  schedules?: Partial<Record<SessionPipelineScheduleGroup, true>>;
}

/** The low-priority lane's resources (sessionPipeline.lowPriorityQueue): declared together, in their own reviewed phase. */
export const SESSION_LOW_PRIORITY_RESOURCES = ["session-events-low-dlq", "session-events-low", "session-events-low-mapping", "session-events-low-dlq-alarm", "session-events-low-age-alarm"] as const;
/** The low lane's backlog-age alarm threshold: it may lag in a flood (that is its job), but not for an hour. */
export const LOW_PRIORITY_AGE_ALARM_SECONDS = 3600;
/** The low-priority lane's concurrency cap when lowPriorityQueue.maxConcurrency is unset. */
export const LOW_PRIORITY_DEFAULT_CONCURRENCY = 5;
/** Whether this stage declares the low-priority lane at all (absent: no resources, no variable). */
export const declaresLowPriorityQueue = (p: SessionPipelineInputs): boolean => p.lowPriorityQueue !== undefined;

/** The optional schedule groups (sessionPipeline.schedules keys) and the resources each declares. */
export const SESSION_PIPELINE_SCHEDULE_GROUPS = ["analysisCache", "semanticCopy", "analysisJob", "bufferedSearchFeed", "bufferedErasureDelete", "searchJobs", "overlapAlerts"] as const;
export type SessionPipelineScheduleGroup = (typeof SESSION_PIPELINE_SCHEDULE_GROUPS)[number];
/** Whether this stage declares a schedule group (`sessionPipeline.schedules`); absent means not declared. */
export const declaresSchedule = (p: SessionPipelineInputs, group: SessionPipelineScheduleGroup): boolean => p.schedules?.[group] === true;
/** The resources each optional schedule group declares (the same lists the deploy plan checks phase by phase). */
const SCHEDULE_GROUP_RESOURCES: Record<SessionPipelineScheduleGroup, readonly string[]> = {
  get analysisCache() { return SESSION_ANALYSIS_CACHE_RESOURCES; },
  get semanticCopy() { return SESSION_SEMANTIC_COPY_RESOURCES; },
  get analysisJob() { return SESSION_ANALYSIS_JOB_RESOURCES; },
  get bufferedSearchFeed() { return SESSION_BUFFERED_SEARCH_FEED_RESOURCES; },
  get bufferedErasureDelete() { return SESSION_BUFFERED_ERASURE_DELETE_RESOURCES; },
  get searchJobs() { return SESSION_SEARCH_JOBS_RESOURCES; },
  get overlapAlerts() { return SESSION_OVERLAP_ALERTS_RESOURCES; },
};
/** The optional schedule resources this stage renders: only its declared groups, so an undeclared group plans nothing. */
export function declaredScheduleResources(p: SessionPipelineInputs): string[] {
  return SESSION_PIPELINE_SCHEDULE_GROUPS.filter((g) => declaresSchedule(p, g)).flatMap((g) => [...SCHEDULE_GROUP_RESOURCES[g]]);
}

/**
 * `enabled: true` sets SESSION_BRIEF_ENABLED=true on the pipeline function (indexing
 * arms brief wakeups) and enables the brief schedule (each tick briefs due sessions).
 * Model calls also need `openai_api_key` in the pipeline secret; without it the tick
 * claims nothing. The caps default to src/session-brief/config.ts.
 */
export interface SessionBriefInputs {
  enabled: boolean;
  /** Distinct sessions briefed per org per UTC day (SESSION_BRIEF_BACKGROUND_DAILY_BUDGET). */
  backgroundDailyBudget?: number;
  /** Model attempts across all orgs per UTC day (SESSION_BRIEF_GLOBAL_DAILY_CAP). */
  globalDailyCap?: number;
  /**
   * How often the brief tick queues indexed sessions that have no brief at all
   * (SESSION_BRIEF_SWEEP_SECONDS; store.ts sweepUnbriefed, 100 per sweep). Absent: not set,
   * so the worker's default (0, off) applies. History that never receives new evidence is
   * briefed only by this sweep; new evidence arms its own wakeup through indexing.
   */
  sweepSeconds?: number;
}

/**
 * sessionPipeline.summaryRegen. Each `enabled` renders its flag as "true" or "false"; a tuning value
 * renders only when set (the code defaults apply otherwise). Bounds are src/summary-regen/settings.ts
 * REGEN_BOUNDS, so a value accepted here is never replaced by a default at run time. Needs the
 * 20261105062040 migration for any effect: before it, the worker logs once and keeps the flags off.
 */
export interface SummaryRegenInputs {
  /** (1) SUMMARY_REGEN_TURNS_ENABLED, SUMMARY_REGEN_TURN_THRESHOLD, SUMMARY_REGEN_IDLE_SECONDS. */
  turns?: { enabled: boolean; threshold?: number; idleSeconds?: number };
  /** (2) SUMMARY_RETRY_BACKOFF_ENABLED, SUMMARY_RETRY_BACKOFF_SECONDS; (2b) SUMMARY_RETRY_CONFIG_RESET_ENABLED. */
  retry?: { enabled: boolean; backoffSeconds?: number[]; configReset?: boolean };
  /** (4) SUMMARY_REGEN_AUDIT_ENABLED, SUMMARY_REGEN_AUDIT_RETENTION_DAYS. */
  audit?: { enabled: boolean; retentionDays?: number };
}

export const SESSION_PIPELINE_RESOURCES = [
  "session-pipeline",
  "session-events-dlq",
  "session-events",
  "session-pipeline-secret",
  "session-events-mapping",
  "session-reconcile-schedule",
  "session-reconcile-permission",
  "session-reconcile-continue",
  "session-events-dlq-alarm",
  "session-events-age-alarm",
  "session-pipeline-errors-alarm",
] as const;

/**
 * The brief schedule's resources. Listed apart from SESSION_PIPELINE_RESOURCES so plans
 * captured before briefs existed still parse; once any appears, all must
 * (transcript-store.ts expectedResources).
 */
export const SESSION_BRIEF_RESOURCES = ["session-brief-schedule", "session-brief-permission"] as const;
export const SESSION_SEMANTIC_COPY_RESOURCES=["session-semantic-copy-schedule","session-semantic-copy-permission"] as const;
/** The analysis-job schedule (lane F1); its own reviewed phase, like the semantic copier. */
export const SESSION_ANALYSIS_JOB_RESOURCES=["session-analysis-job-schedule","session-analysis-job-permission"] as const;
/** Overlap alerts' own minute schedule (the GitHub poll), independent of analysis jobs. */
export const SESSION_OVERLAP_ALERTS_RESOURCES = ["session-overlap-alerts-schedule", "session-overlap-alerts-permission"] as const;
export const SESSION_BUFFERED_SEARCH_FEED_RESOURCES = ["session-buffered-search-feed-schedule", "session-buffered-search-feed-permission"] as const;
export const SESSION_BUFFERED_ERASURE_DELETE_RESOURCES = ["session-buffered-erasure-delete-schedule", "session-buffered-erasure-delete-permission"] as const;
export const SESSION_SEARCH_JOBS_RESOURCES = ["session-search-jobs-schedule", "session-search-jobs-permission"] as const;
/** The read gate's contract id; a test pins it to BUFFERED_SEARCH_GATE_CONTRACT in the gate source. */
export const BUFFERED_SEARCH_FEED_GATE_CONTRACT = "buffered-search-gate/v1";
/** The brief tick runs this often. */
export const BRIEF_SCHEDULE_MINUTES = 1;
export const SESSION_ANALYSIS_CACHE_RESOURCES=["session-analysis-cache-schedule","session-analysis-cache-permission","session-analysis-reconcile-schedule","session-analysis-reconcile-permission"] as const;

/** Function timeout; the queue's visibility timeout is six times this (AWS guidance for SQS sources). */
export const FUNCTION_TIMEOUT_SECONDS = 300;
export const VISIBILITY_TIMEOUT_SECONDS = 6 * FUNCTION_TIMEOUT_SECONDS;
/** Receives before a message moves to the DLQ. */
export const MAX_RECEIVE_COUNT = 8;
/** S3 events wait this long before the first delivery, so a burst of manifest writes coalesces. */
export const DELIVERY_DELAY_SECONDS = 30;

export interface SessionPipelineNames {
  function: string;
  queue: string;
  dlq: string;
  queueArn: string;
  dlqArn: string;
  queueUrl: string;
  /** The low-priority lane (lowPriorityQueue): fed only by the pipeline itself, never by S3. */
  lowQueue: string;
  lowDlq: string;
  lowQueueArn: string;
  lowDlqArn: string;
  lowQueueUrl: string;
  secret: string;
  rule: string;
  briefRule: string;
  semanticRule:string;
  analysisJobRule:string;
  bufferedSearchFeedRule: string;
  bufferedErasureDeleteRule: string;
  searchJobsRule: string;
  overlapAlertsRule: string;
}

export function sessionPipelineNames(stage: string, accountId: string, region: string): SessionPipelineNames {
  const n = (base: string) => `96bulls-${stage}-${base}`;
  return {
    function: n("session-pipeline"),
    queue: n("session-events"),
    dlq: n("session-events-dlq"),
    queueArn: `arn:aws:sqs:${region}:${accountId}:${n("session-events")}`,
    dlqArn: `arn:aws:sqs:${region}:${accountId}:${n("session-events-dlq")}`,
    queueUrl: `https://sqs.${region}.amazonaws.com/${accountId}/${n("session-events")}`,
    lowQueue: n("session-events-low"),
    lowDlq: n("session-events-low-dlq"),
    lowQueueArn: `arn:aws:sqs:${region}:${accountId}:${n("session-events-low")}`,
    lowDlqArn: `arn:aws:sqs:${region}:${accountId}:${n("session-events-low-dlq")}`,
    lowQueueUrl: `https://sqs.${region}.amazonaws.com/${accountId}/${n("session-events-low")}`,
    secret: `96bulls/${stage}/session-pipeline`,
    rule: n("session-reconcile"),
    briefRule: n("session-brief"),
    semanticRule:n("session-semantic-copy"),
    analysisJobRule:n("session-analysis-jobs"),
    bufferedSearchFeedRule: n("session-buffered-search-feed"),
    bufferedErasureDeleteRule: n("session-buffered-erasure-delete"),
    searchJobsRule: n("session-search-jobs"),
    overlapAlertsRule: n("session-overlap-alerts"),
  };
}

export function assertSessionPipelineInputs(p: unknown, refuse: (why: string) => never): asserts p is SessionPipelineInputs {
  if (p === null || typeof p !== "object" || Array.isArray(p) || Object.getPrototypeOf(p) !== Object.prototype)
    refuse("transcriptStore.sessionPipeline must be a plain object");
  const v = p as Record<string, unknown>;
  for (const k of Object.keys(v))
    if (k !== "searchIndex" && k !== "replayPages" && k!=="analysisCache" && k !== "legacyReadSource" && k !== "desktopCatalog" && k !== "maxConcurrency" && k !== "lowPriorityQueue" && k !== "reconcileMinutes" && k !== "briefs" && k !== "semanticCopy" && k !== "analysisJobs" && k !== "bufferedSearchFeed" && k !== "bufferedErasureDelete" && k !== "neonExit" && k !== "relayfacts" && k !== "advisorTriggers" && k !== "searchJobs" && k !== "overlapAlerts" && k !== "schedules" && k !== "streamReconcile" && k !== "summaryRegen" && k !== "skipCurrent" && k !== "searchPreRead" && k !== "searchDebounceSeconds" && k !== "searchChunkCacheMiB" && k !== "pointerPreRead" && k !== "pointerSkipOriginBucket") refuse(`transcriptStore.sessionPipeline.${k} is not a known setting`);
  if (v.searchIndex !== undefined && typeof v.searchIndex !== "boolean") refuse("transcriptStore.sessionPipeline.searchIndex must be a boolean");
  if (v.replayPages !== undefined && typeof v.replayPages !== "boolean") refuse("transcriptStore.sessionPipeline.replayPages must be a boolean");
  if(v.analysisCache!==undefined&&typeof v.analysisCache!=="boolean")refuse("transcriptStore.sessionPipeline.analysisCache must be a boolean");
  if(v.legacyReadSource!==undefined&&v.legacyReadSource!=="frozen-supabase")refuse('transcriptStore.sessionPipeline.legacyReadSource must be "frozen-supabase" (omit for legacy)');
  // Mirrors lambda.ts lambdaEnv: Neon exit admits readers only with explicit frozen-copy provenance.
  // Before the analysisCache grant refusal below, so a missing source is refused by name.
  if (v.relayfacts !== undefined && typeof v.relayfacts !== "boolean") refuse("transcriptStore.sessionPipeline.relayfacts must be a boolean");
  if (v.advisorTriggers !== undefined && typeof v.advisorTriggers !== "boolean") refuse("transcriptStore.sessionPipeline.advisorTriggers must be a boolean");
  if (v.searchJobs !== undefined) {
    const s = v.searchJobs as Record<string, unknown> | null;
    if (s === null || typeof s !== "object" || Array.isArray(s) || Object.getPrototypeOf(s) !== Object.prototype)
      refuse("transcriptStore.sessionPipeline.searchJobs must be a plain object");
    for (const k of Object.keys(s))
      if (k !== "enabled" && k !== "claim" && k !== "evidenceCatchUp" && k !== "evidenceCatchUpLimit")
        refuse(`transcriptStore.sessionPipeline.searchJobs.${k} is not a known setting`);
    if (typeof s.enabled !== "boolean") refuse("transcriptStore.sessionPipeline.searchJobs.enabled must be a boolean");
    if (s.claim !== undefined && !(Number.isInteger(s.claim) && (s.claim as number) >= 1 && (s.claim as number) <= 20))
      refuse("transcriptStore.sessionPipeline.searchJobs.claim must be an integer from 1 to 20");
    if (s.evidenceCatchUp !== undefined && typeof s.evidenceCatchUp !== "boolean")
      refuse("transcriptStore.sessionPipeline.searchJobs.evidenceCatchUp must be a boolean");
    if (s.evidenceCatchUpLimit !== undefined && !(Number.isInteger(s.evidenceCatchUpLimit) && (s.evidenceCatchUpLimit as number) >= 1 && (s.evidenceCatchUpLimit as number) <= 500))
      refuse("transcriptStore.sessionPipeline.searchJobs.evidenceCatchUpLimit must be an integer from 1 to 500");
    if (s.enabled === true && v.searchIndex !== true) refuse("transcriptStore.sessionPipeline.searchJobs.enabled requires searchIndex: true");
    if (s.evidenceCatchUp === true && s.enabled !== true) refuse("transcriptStore.sessionPipeline.searchJobs.evidenceCatchUp requires searchJobs.enabled");
  }
  if (v.overlapAlerts !== undefined) {
    overlapAlertsSetting(v.overlapAlerts, refuse);
    if ((v.schedules as Record<string, unknown> | undefined)?.overlapAlerts !== true) refuse("transcriptStore.sessionPipeline.overlapAlerts needs schedules.overlapAlerts: true (its minute schedule)");
  }
  if (v.neonExit !== undefined) {
    if (v.neonExit !== true) refuse("transcriptStore.sessionPipeline.neonExit must be true (omit for off)");
    if (v.analysisCache === true && v.legacyReadSource !== "frozen-supabase") refuse('transcriptStore.sessionPipeline.neonExit with analysisCache: true requires legacyReadSource: "frozen-supabase"');
    if ((v.semanticCopy as { enabled?: unknown } | null | undefined)?.enabled === true && v.legacyReadSource !== "frozen-supabase") refuse('transcriptStore.sessionPipeline.neonExit with semanticCopy.enabled: true requires legacyReadSource: "frozen-supabase"');
  }
  // The pipeline role has only s3:ListBucket/GetObject: enabling the stage now would fail every replay put.
  if (v.replayPages === true) refuse("transcriptStore.sessionPipeline.replayPages requires the reviewed normalized-prefix PutObject/KMS grant; not wired yet");
  // Same gap for the analysis cache: publications are normalized-prefix S3 writes the role cannot make yet.
  if (v.analysisCache === true) refuse("transcriptStore.sessionPipeline.analysisCache requires the reviewed normalized-prefix PutObject/KMS grant; not wired yet");
  if (v.desktopCatalog !== undefined && typeof v.desktopCatalog !== "boolean") refuse("transcriptStore.sessionPipeline.desktopCatalog must be a boolean");
  if (v.skipCurrent !== undefined && typeof v.skipCurrent !== "boolean") refuse("transcriptStore.sessionPipeline.skipCurrent must be a boolean");
  if (v.skipCurrent === true && v.searchIndex !== true) refuse("transcriptStore.sessionPipeline.skipCurrent requires searchIndex: true");
  if (v.searchPreRead !== undefined && typeof v.searchPreRead !== "boolean") refuse("transcriptStore.sessionPipeline.searchPreRead must be a boolean");
  if (v.searchPreRead === true && v.searchIndex !== true) refuse("transcriptStore.sessionPipeline.searchPreRead requires searchIndex: true");
  if (v.searchDebounceSeconds !== undefined && !(Number.isInteger(v.searchDebounceSeconds) && (v.searchDebounceSeconds as number) >= 1 && (v.searchDebounceSeconds as number) <= 900))
    refuse("transcriptStore.sessionPipeline.searchDebounceSeconds must be an integer from 1 to 900 (omit for off)");
  if (v.searchDebounceSeconds !== undefined && v.searchIndex !== true) refuse("transcriptStore.sessionPipeline.searchDebounceSeconds requires searchIndex: true");
  if (v.searchChunkCacheMiB !== undefined && !(Number.isInteger(v.searchChunkCacheMiB) && (v.searchChunkCacheMiB as number) >= 1 && (v.searchChunkCacheMiB as number) <= 1024))
    refuse("transcriptStore.sessionPipeline.searchChunkCacheMiB must be an integer from 1 to 1024 (omit for off)");
  if (v.searchChunkCacheMiB !== undefined && v.searchIndex !== true) refuse("transcriptStore.sessionPipeline.searchChunkCacheMiB requires searchIndex: true");
  if (v.pointerPreRead !== undefined && typeof v.pointerPreRead !== "boolean") refuse("transcriptStore.sessionPipeline.pointerPreRead must be a boolean");
  if (v.pointerSkipOriginBucket !== undefined && typeof v.pointerSkipOriginBucket !== "boolean") refuse("transcriptStore.sessionPipeline.pointerSkipOriginBucket must be a boolean");
  // SEARCH_INDEX_ENABLED=1 must never activate the desktop catalog writer; its own flag waits on 031000.
  if (v.desktopCatalog === true) refuse("transcriptStore.sessionPipeline.desktopCatalog requires the forget/reproject fix (migration 20261105031000) and its review; not wired yet");
  if (v.maxConcurrency !== undefined && !(Number.isInteger(v.maxConcurrency) && (v.maxConcurrency as number) >= 2 && (v.maxConcurrency as number) <= 20))
    refuse("transcriptStore.sessionPipeline.maxConcurrency must be an integer from 2 to 20");
  if (v.lowPriorityQueue !== undefined) {
    const l = v.lowPriorityQueue as Record<string, unknown> | null;
    if (l === null || typeof l !== "object" || Array.isArray(l) || Object.getPrototypeOf(l) !== Object.prototype)
      refuse("transcriptStore.sessionPipeline.lowPriorityQueue must be a plain object");
    for (const k of Object.keys(l)) if (k !== "enabled" && k !== "maxConcurrency") refuse(`transcriptStore.sessionPipeline.lowPriorityQueue.${k} is not a known setting`);
    if (typeof l.enabled !== "boolean") refuse("transcriptStore.sessionPipeline.lowPriorityQueue.enabled must be a boolean");
    // A small cap of its own (2 is the SQS mapping minimum): the lane exists to stay out of the live lane's way.
    if (l.maxConcurrency !== undefined && !(Number.isInteger(l.maxConcurrency) && (l.maxConcurrency as number) >= 2 && (l.maxConcurrency as number) <= 10))
      refuse("transcriptStore.sessionPipeline.lowPriorityQueue.maxConcurrency must be an integer from 2 to 10");
  }
  if (v.reconcileMinutes !== undefined && !(Number.isInteger(v.reconcileMinutes) && (v.reconcileMinutes as number) >= 15 && (v.reconcileMinutes as number) <= 120))
    refuse("transcriptStore.sessionPipeline.reconcileMinutes must be an integer from 15 to 120");
  if(v.analysisJobs!==undefined){const c=v.analysisJobs as Record<string,unknown>|null;
    if(!c||typeof c!=="object"||Array.isArray(c)||Object.getPrototypeOf(c)!==Object.prototype||Object.keys(c).some(k=>k!=="enabled"&&k!=="cutoverProof")||typeof c.enabled!=="boolean"||(c.cutoverProof!==undefined&&typeof c.cutoverProof!=="boolean"))refuse("transcriptStore.sessionPipeline.analysisJobs requires exactly { enabled: boolean, cutoverProof?: boolean }");
    if(c.cutoverProof===true&&c.enabled!==true)refuse("transcriptStore.sessionPipeline.analysisJobs.cutoverProof requires analysisJobs.enabled (the switch is read only by the analysis jobs)");}
  if(v.semanticCopy!==undefined){const c=v.semanticCopy as Record<string,unknown>|null;
    if(!c||typeof c!=="object"||Array.isArray(c)||Object.getPrototypeOf(c)!==Object.prototype||Object.keys(c).some(k=>k!=="enabled"&&k!=="sourceId")||typeof c.enabled!=="boolean"||typeof c.sourceId!=="string"||!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/u.test(c.sourceId))refuse("transcriptStore.sessionPipeline.semanticCopy requires enabled and an explicit sourceId");
  }
  if (v.bufferedSearchFeed !== undefined) {
    const f = v.bufferedSearchFeed as Record<string, unknown> | null;
    if (f === null || typeof f !== "object" || Array.isArray(f) || Object.getPrototypeOf(f) !== Object.prototype)
      refuse("transcriptStore.sessionPipeline.bufferedSearchFeed must be a plain object");
    for (const k of Object.keys(f))
      if (k !== "enabled" && k !== "gateDeclared" && k !== "pageSize" && k !== "stagesPerSecond" && k !== "budgetMs" && k !== "secondVersion" && k !== "settleSeconds") refuse(`transcriptStore.sessionPipeline.bufferedSearchFeed.${k} is not a known setting`);
    if (typeof f.enabled !== "boolean") refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.enabled must be a boolean");
    if (f.gateDeclared !== undefined && f.gateDeclared !== BUFFERED_SEARCH_FEED_GATE_CONTRACT)
      refuse(`transcriptStore.sessionPipeline.bufferedSearchFeed.gateDeclared must be exactly ${BUFFERED_SEARCH_FEED_GATE_CONTRACT}`);
    if (f.enabled === true && f.gateDeclared !== BUFFERED_SEARCH_FEED_GATE_CONTRACT)
      refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.enabled requires gateDeclared: deploy and verify the read gate first");
    if (f.enabled === true && v.searchIndex !== true)
      refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.enabled requires searchIndex: true");
    // The same bounds as src/session-pipeline/buffered-search-feed.ts, so a value here is never refused at run time.
    if (f.pageSize !== undefined && !(Number.isInteger(f.pageSize) && (f.pageSize as number) >= 1 && (f.pageSize as number) <= 200))
      refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.pageSize must be an integer from 1 to 200");
    if (f.stagesPerSecond !== undefined && !(Number.isInteger(f.stagesPerSecond) && (f.stagesPerSecond as number) >= 1 && (f.stagesPerSecond as number) <= 50))
      refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.stagesPerSecond must be an integer from 1 to 50");
    if (f.budgetMs !== undefined && !(Number.isInteger(f.budgetMs) && (f.budgetMs as number) >= 5_000 && (f.budgetMs as number) <= 240_000))
      refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.budgetMs must be an integer from 5000 to 240000");
    if (f.secondVersion !== undefined && typeof f.secondVersion !== "boolean") refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.secondVersion must be a boolean");
    if (f.settleSeconds !== undefined && !(Number.isInteger(f.settleSeconds) && (f.settleSeconds as number) >= 180 && (f.settleSeconds as number) <= 3_600))
      refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.settleSeconds must be an integer from 180 to 3600");
  }
  if (v.bufferedErasureDelete !== undefined) {
    const e = v.bufferedErasureDelete as Record<string, unknown> | null;
    if (e === null || typeof e !== "object" || Array.isArray(e) || Object.getPrototypeOf(e) !== Object.prototype)
      refuse("transcriptStore.sessionPipeline.bufferedErasureDelete must be a plain object");
    for (const k of Object.keys(e))
      if (k !== "enabled" && k !== "pageSize" && k !== "stagesPerSecond" && k !== "budgetMs") refuse(`transcriptStore.sessionPipeline.bufferedErasureDelete.${k} is not a known setting`);
    if (typeof e.enabled !== "boolean") refuse("transcriptStore.sessionPipeline.bufferedErasureDelete.enabled must be a boolean");
    // The runtime applies the feeder's ordering guard (bufferedFeedGateRefusal) to this lane too.
    if (e.enabled === true && (v.bufferedSearchFeed as { gateDeclared?: unknown } | undefined)?.gateDeclared !== BUFFERED_SEARCH_FEED_GATE_CONTRACT)
      refuse("transcriptStore.sessionPipeline.bufferedErasureDelete.enabled requires bufferedSearchFeed.gateDeclared: deploy and verify the read gate first");
    if (e.enabled === true && v.searchIndex !== true)
      refuse("transcriptStore.sessionPipeline.bufferedErasureDelete.enabled requires searchIndex: true");
    // The same bounds as src/session-pipeline/buffered-erasure-delete.ts, so a value here is never refused at run time.
    if (e.pageSize !== undefined && !(Number.isInteger(e.pageSize) && (e.pageSize as number) >= 1 && (e.pageSize as number) <= 200))
      refuse("transcriptStore.sessionPipeline.bufferedErasureDelete.pageSize must be an integer from 1 to 200");
    if (e.stagesPerSecond !== undefined && !(Number.isInteger(e.stagesPerSecond) && (e.stagesPerSecond as number) >= 1 && (e.stagesPerSecond as number) <= 20))
      refuse("transcriptStore.sessionPipeline.bufferedErasureDelete.stagesPerSecond must be an integer from 1 to 20");
    if (e.budgetMs !== undefined && !(Number.isInteger(e.budgetMs) && (e.budgetMs as number) >= 5_000 && (e.budgetMs as number) <= 240_000))
      refuse("transcriptStore.sessionPipeline.bufferedErasureDelete.budgetMs must be an integer from 5000 to 240000");
  }
  if (v.streamReconcile !== undefined) {
    const r = v.streamReconcile as Record<string, unknown> | null;
    if (r === null || typeof r !== "object" || Array.isArray(r) || Object.getPrototypeOf(r) !== Object.prototype)
      refuse("transcriptStore.sessionPipeline.streamReconcile must be a plain object");
    for (const k of Object.keys(r))
      if (k !== "enabled" && k !== "maxReadBytes" && k !== "maxReadEvents" && k !== "deadlineMarginMs") refuse(`transcriptStore.sessionPipeline.streamReconcile.${k} is not a known setting`);
    if (typeof r.enabled !== "boolean") refuse("transcriptStore.sessionPipeline.streamReconcile.enabled must be a boolean");
    if (r.enabled === true && v.searchIndex !== true) refuse("transcriptStore.sessionPipeline.streamReconcile.enabled requires searchIndex: true");
    // The same bounds as searchIndexStreamChFromEnv under the hosted limits (replayPages: true is refused above,
    // so the floor is four passes of the default scope bound), so a value here is never refused at Lambda start.
    if (r.maxReadBytes !== undefined && !(Number.isInteger(r.maxReadBytes) && (r.maxReadBytes as number) >= 268_435_456 && (r.maxReadBytes as number) <= 2_147_483_648))
      refuse("transcriptStore.sessionPipeline.streamReconcile.maxReadBytes must be an integer from 268435456 (256 MiB) to 2147483648 (2 GiB)");
    if (r.maxReadEvents !== undefined && !(Number.isInteger(r.maxReadEvents) && (r.maxReadEvents as number) >= 400_000 && (r.maxReadEvents as number) <= 1_000_000))
      refuse("transcriptStore.sessionPipeline.streamReconcile.maxReadEvents must be an integer from 400000 to 1000000");
    if (r.deadlineMarginMs !== undefined && !(Number.isInteger(r.deadlineMarginMs) && (r.deadlineMarginMs as number) >= 10_000 && (r.deadlineMarginMs as number) <= 240_000))
      refuse("transcriptStore.sessionPipeline.streamReconcile.deadlineMarginMs must be an integer from 10000 to 240000");
  }
  if (v.briefs !== undefined) {
    const b = v.briefs as Record<string, unknown> | null;
    if (b === null || typeof b !== "object" || Array.isArray(b) || Object.getPrototypeOf(b) !== Object.prototype)
      refuse("transcriptStore.sessionPipeline.briefs must be a plain object");
    for (const k of Object.keys(b))
      if (k !== "enabled" && k !== "backgroundDailyBudget" && k !== "globalDailyCap" && k !== "sweepSeconds") refuse(`transcriptStore.sessionPipeline.briefs.${k} is not a known setting`);
    if (typeof b.enabled !== "boolean") refuse("transcriptStore.sessionPipeline.briefs.enabled must be a boolean");
    // The same bounds as src/session-brief/config.ts, so a value here is never silently clamped.
    if (b.backgroundDailyBudget !== undefined && !(Number.isInteger(b.backgroundDailyBudget) && (b.backgroundDailyBudget as number) >= 0 && (b.backgroundDailyBudget as number) <= 1_000_000))
      refuse("transcriptStore.sessionPipeline.briefs.backgroundDailyBudget must be an integer from 0 to 1000000");
    if (b.globalDailyCap !== undefined && !(Number.isInteger(b.globalDailyCap) && (b.globalDailyCap as number) >= 0 && (b.globalDailyCap as number) <= 10_000_000))
      refuse("transcriptStore.sessionPipeline.briefs.globalDailyCap must be an integer from 0 to 10000000");
    // src/session-brief/config.ts bounds SESSION_BRIEF_SWEEP_SECONDS to 0-86400 (0 = off).
    if (b.sweepSeconds !== undefined && !(Number.isInteger(b.sweepSeconds) && (b.sweepSeconds as number) >= 0 && (b.sweepSeconds as number) <= 86_400))
      refuse("transcriptStore.sessionPipeline.briefs.sweepSeconds must be an integer from 0 to 86400");
  }
  if (v.summaryRegen !== undefined) assertSummaryRegenInputs(v.summaryRegen, refuse);
  if (v.schedules !== undefined) {
    const sc = v.schedules as Record<string, unknown> | null;
    if (sc === null || typeof sc !== "object" || Array.isArray(sc) || Object.getPrototypeOf(sc) !== Object.prototype)
      refuse("transcriptStore.sessionPipeline.schedules must be a plain object");
    for (const k of Object.keys(sc)) {
      if (!(SESSION_PIPELINE_SCHEDULE_GROUPS as readonly string[]).includes(k)) refuse(`transcriptStore.sessionPipeline.schedules.${k} is not a known schedule group`);
      if (sc[k] !== true) refuse(`transcriptStore.sessionPipeline.schedules.${k} must be true (omit it to leave the group out)`);
    }
  }
  // A lane runs only from its schedule: enabling one whose group is not declared would arm nothing.
  const declared = (g: SessionPipelineScheduleGroup) => (v.schedules as Record<string, unknown> | undefined)?.[g] === true;
  const enabled = (o: unknown) => (o as { enabled?: unknown } | null | undefined)?.enabled === true;
  // analysisCache: true is refused above (not wired), so its group is only ever declared DISABLED.
  if (enabled(v.semanticCopy) && !declared("semanticCopy")) refuse("transcriptStore.sessionPipeline.semanticCopy.enabled requires schedules.semanticCopy");
  if (enabled(v.analysisJobs) && !declared("analysisJob")) refuse("transcriptStore.sessionPipeline.analysisJobs.enabled requires schedules.analysisJob");
  if (enabled(v.bufferedSearchFeed) && !declared("bufferedSearchFeed")) refuse("transcriptStore.sessionPipeline.bufferedSearchFeed.enabled requires schedules.bufferedSearchFeed");
  if (enabled(v.bufferedErasureDelete) && !declared("bufferedErasureDelete")) refuse("transcriptStore.sessionPipeline.bufferedErasureDelete.enabled requires schedules.bufferedErasureDelete");
  if (enabled(v.searchJobs) && !declared("searchJobs")) refuse("transcriptStore.sessionPipeline.searchJobs.enabled requires schedules.searchJobs");
}

function assertSummaryRegenInputs(value: unknown, refuse: (why: string) => never): void {
  const at = "transcriptStore.sessionPipeline.summaryRegen";
  const plain = (o: unknown): o is Record<string, unknown> =>
    o !== null && typeof o === "object" && !Array.isArray(o) && Object.getPrototypeOf(o) === Object.prototype;
  const int = (o: unknown, b: { min: number; max: number }) => Number.isInteger(o) && (o as number) >= b.min && (o as number) <= b.max;
  const group = (name: string, keys: readonly string[]): Record<string, unknown> | undefined => {
    const g = (value as Record<string, unknown>)[name];
    if (g === undefined) return undefined;
    if (!plain(g)) refuse(`${at}.${name} must be a plain object`);
    for (const k of Object.keys(g)) if (!keys.includes(k)) refuse(`${at}.${name}.${k} is not a known setting`);
    if (typeof g.enabled !== "boolean") refuse(`${at}.${name}.enabled must be a boolean`);
    return g;
  };
  if (!plain(value)) refuse(`${at} must be a plain object`);
  for (const k of Object.keys(value)) if (k !== "turns" && k !== "retry" && k !== "audit") refuse(`${at}.${k} is not a known setting`);
  const B = REGEN_BOUNDS;
  const turns = group("turns", ["enabled", "threshold", "idleSeconds"]);
  if (turns?.threshold !== undefined && !int(turns.threshold, B.threshold))
    refuse(`${at}.turns.threshold must be an integer from ${B.threshold.min} to ${B.threshold.max}`);
  if (turns?.idleSeconds !== undefined && !int(turns.idleSeconds, B.idleSeconds))
    refuse(`${at}.turns.idleSeconds must be an integer from ${B.idleSeconds.min} to ${B.idleSeconds.max}`);
  const retry = group("retry", ["enabled", "backoffSeconds", "configReset"]);
  if (retry?.backoffSeconds !== undefined) {
    const list = retry.backoffSeconds;
    if (!Array.isArray(list) || list.length < 1 || list.length > B.backoffSeconds.maxEntries || !list.every((n) => int(n, B.backoffSeconds)))
      refuse(`${at}.retry.backoffSeconds must be 1 to ${B.backoffSeconds.maxEntries} integers, each from ${B.backoffSeconds.min} to ${B.backoffSeconds.max}`);
  }
  if (retry?.configReset !== undefined && typeof retry.configReset !== "boolean") refuse(`${at}.retry.configReset must be a boolean`);
  const audit = group("audit", ["enabled", "retentionDays"]);
  if (audit?.retentionDays !== undefined && !int(audit.retentionDays, B.retentionDays))
    refuse(`${at}.audit.retentionDays must be an integer from ${B.retentionDays.min} to ${B.retentionDays.max}`);
}

/** The env for sessionPipeline.summaryRegen: only what is set (absent renders nothing). */
export function summaryRegenEnv(r: SummaryRegenInputs | undefined): Record<string, string> {
  if (!r) return {};
  const flag = (b: boolean) => (b ? "true" : "false");
  return {
    ...(r.turns ? { SUMMARY_REGEN_TURNS_ENABLED: flag(r.turns.enabled) } : {}),
    ...(r.turns?.threshold !== undefined ? { SUMMARY_REGEN_TURN_THRESHOLD: String(r.turns.threshold) } : {}),
    ...(r.turns?.idleSeconds !== undefined ? { SUMMARY_REGEN_IDLE_SECONDS: String(r.turns.idleSeconds) } : {}),
    ...(r.retry ? { SUMMARY_RETRY_BACKOFF_ENABLED: flag(r.retry.enabled) } : {}),
    ...(r.retry?.backoffSeconds !== undefined ? { SUMMARY_RETRY_BACKOFF_SECONDS: r.retry.backoffSeconds.join(",") } : {}),
    ...(r.retry?.configReset !== undefined ? { SUMMARY_RETRY_CONFIG_RESET_ENABLED: flag(r.retry.configReset) } : {}),
    ...(r.audit ? { SUMMARY_REGEN_AUDIT_ENABLED: flag(r.audit.enabled) } : {}),
    ...(r.audit?.retentionDays !== undefined ? { SUMMARY_REGEN_AUDIT_RETENTION_DAYS: String(r.audit.retentionDays) } : {}),
  };
}

/** The pipeline role reads session objects through S3 only, for objects under `96bulls/` (as the reader user). */
export function pipelineKeyStatement(i: { accountId: string; region: string; bucketName: string; roleArn: string }) {
  return {
    Sid: "SessionPipelineDecryptsViaS3",
    Effect: "Allow" as const,
    Principal: { AWS: i.roleArn },
    Action: ["kms:Decrypt"],
    Resource: "*",
    Condition: {
      StringEquals: { "kms:ViaService": `s3.${i.region}.amazonaws.com`, "kms:CallerAccount": i.accountId },
      StringLike: { "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${i.bucketName}/${TENANT_KEY_BASE}/*` },
    },
  };
}

/** The only object root the analysis worker writes (src/session-analysis/results.ts). */
export const ANALYSIS_RESULT_OBJECT_GLOB = `${TENANT_KEY_BASE}/*/${LAYOUT_VERSION}/*/normalized/session-analysis-v2/*`;

/**
 * Lane F1, only with analysisJobs enabled: the pipeline role creates, verifies and erases
 * analysis result objects (and their exact versions, the bucket is versioned), and only
 * under normalized/session-analysis-v2/.
 */
export function pipelineAnalysisBucketStatements(i: { bucketArn: string; roleArn: string }) {
  return [
    {
      Sid: "SessionPipelineWritesAnalysisResults",
      Effect: "Allow" as const,
      Principal: { AWS: i.roleArn },
      Action: ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"],
      Resource: [`${i.bucketArn}/${ANALYSIS_RESULT_OBJECT_GLOB}`],
    },
    {
      // The sweeper's every-version erase lists the versions of exactly its result keys.
      Sid: "SessionPipelineListsAnalysisResultVersions",
      Effect: "Allow" as const,
      Principal: { AWS: i.roleArn },
      Action: ["s3:ListBucketVersions"],
      Resource: [i.bucketArn],
      Condition: { StringLike: { "s3:prefix": [ANALYSIS_RESULT_OBJECT_GLOB] } },
    },
  ];
}

/** Lane F1: SSE-KMS data keys for those objects only (encryption context = the object ARN). */
export function pipelineAnalysisKeyStatement(i: { accountId: string; region: string; bucketName: string; roleArn: string }) {
  return {
    Sid: "SessionPipelineEncryptsAnalysisResultsViaS3",
    Effect: "Allow" as const,
    Principal: { AWS: i.roleArn },
    Action: ["kms:GenerateDataKey", "kms:Encrypt"],
    Resource: "*",
    Condition: {
      StringEquals: { "kms:ViaService": `s3.${i.region}.amazonaws.com`, "kms:CallerAccount": i.accountId },
      StringLike: { "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${i.bucketName}/${ANALYSIS_RESULT_OBJECT_GLOB}` },
    },
  };
}

/**
 * Overlap alerts' own object root (src/session-intel/pr-overlap/claim.ts): the once-only warning claims and closed
 * pull requests' file lists. Outside the tenant layout, so no session reader, eraser glob or tenant prefix ever
 * matches it; it holds repository and pull request numbers, never session content or a workspace id.
 */
export const OVERLAP_ALERTS_OBJECT_GLOB = "overlap-alerts/v1/*";

/** Only with overlapAlerts set: the pipeline role reads and creates objects under that root, and nothing else. */
export function pipelineOverlapAlertsBucketStatement(i: { bucketArn: string; roleArn: string }) {
  return {
    Sid: "SessionPipelineOverlapAlertsObjects",
    Effect: "Allow" as const,
    Principal: { AWS: i.roleArn },
    Action: ["s3:GetObject", "s3:PutObject"],
    Resource: [`${i.bucketArn}/${OVERLAP_ALERTS_OBJECT_GLOB}`],
  };
}

/** Its SSE-KMS data keys, for that root only (encryption context = the object ARN). */
export function pipelineOverlapAlertsKeyStatement(i: { accountId: string; region: string; bucketName: string; roleArn: string }) {
  return {
    Sid: "SessionPipelineOverlapAlertsKeysViaS3",
    Effect: "Allow" as const,
    Principal: { AWS: i.roleArn },
    Action: ["kms:GenerateDataKey", "kms:Decrypt"],
    Resource: "*",
    Condition: {
      StringEquals: { "kms:ViaService": `s3.${i.region}.amazonaws.com`, "kms:CallerAccount": i.accountId },
      StringLike: { "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${i.bucketName}/${OVERLAP_ALERTS_OBJECT_GLOB}` },
    },
  };
}

/** Bucket-policy grants for the pipeline role: list keys, read session objects (and, with analysis jobs, write their results). */
export function pipelineBucketStatements(i: { bucketArn: string; roleArn: string; analysisResults?: boolean; overlapAlerts?: boolean }) {
  return [
    ...(i.analysisResults ? pipelineAnalysisBucketStatements(i) : []),
    ...(i.overlapAlerts ? [pipelineOverlapAlertsBucketStatement(i)] : []),
    {
      Sid: "SessionPipelineLists",
      Effect: "Allow" as const,
      Principal: { AWS: i.roleArn },
      Action: ["s3:ListBucket"],
      // Unconditional, as for the reader user: S3 answers 404 (not 403) for a
      // missing manifest only with ListBucket, and a delete is detected that way.
      Resource: [i.bucketArn],
    },
    {
      Sid: "SessionPipelineReads",
      Effect: "Allow" as const,
      Principal: { AWS: i.roleArn },
      Action: ["s3:GetObject"],
      Resource: [`${i.bucketArn}/${TENANT_KEY_BASE}/*/${LAYOUT_VERSION}/*`],
    },
  ];
}

/**
 * The low-priority queue: only the pipeline role sends to it (superseded events, its own requeues) and
 * consumes it. S3 never targets it. TLS only.
 */
export function sessionLowQueuePolicy(i: { queueArn: string; roleArn: string }) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      {
        Sid: "DenyInsecureTransport",
        Effect: "Deny" as const,
        Principal: "*",
        Action: "sqs:*",
        Resource: i.queueArn,
        Condition: { Bool: { "aws:SecureTransport": "false" } },
      },
      {
        Sid: "SessionPipelineConsumes",
        Effect: "Allow" as const,
        Principal: { AWS: i.roleArn },
        Action: ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility", "sqs:GetQueueAttributes", "sqs:SendMessage"],
        Resource: i.queueArn,
      },
    ],
  };
}

/** S3 may send this bucket's events; the pipeline role may consume and re-enqueue (reconcile). TLS only. */
export function sessionQueuePolicy(i: { queueArn: string; bucketArn: string; accountId: string; roleArn: string }) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      {
        Sid: "DenyInsecureTransport",
        Effect: "Deny" as const,
        Principal: "*",
        Action: "sqs:*",
        Resource: i.queueArn,
        Condition: { Bool: { "aws:SecureTransport": "false" } },
      },
      {
        Sid: "TranscriptBucketEvents",
        Effect: "Allow" as const,
        Principal: { Service: "s3.amazonaws.com" },
        Action: "sqs:SendMessage",
        Resource: i.queueArn,
        Condition: { ArnEquals: { "aws:SourceArn": i.bucketArn }, StringEquals: { "aws:SourceAccount": i.accountId } },
      },
      {
        Sid: "SessionPipelineConsumes",
        Effect: "Allow" as const,
        Principal: { AWS: i.roleArn },
        Action: ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility", "sqs:GetQueueAttributes", "sqs:SendMessage"],
        Resource: i.queueArn,
      },
    ],
  };
}

export function sessionDlqPolicy(i: { dlqArn: string }) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      {
        Sid: "DenyInsecureTransport",
        Effect: "Deny" as const,
        Principal: "*",
        Action: "sqs:*",
        Resource: i.dlqArn,
        Condition: { Bool: { "aws:SecureTransport": "false" } },
      },
    ],
  };
}

/** Only the pipeline role reads the pipeline secret. */
export function sessionSecretPolicy(i: { roleArn: string }) {
  return {
    Version: "2012-10-17" as const,
    Statement: [
      { Sid: "SessionPipelineReads", Effect: "Allow" as const, Principal: { AWS: i.roleArn }, Action: "secretsmanager:GetSecretValue", Resource: "*" },
    ],
  };
}

/**
 * The bucket's notification configuration: every manifest put or delete under
 * `96bulls/` to the queue. Chunks are never notified (the suffix filter), so
 * the queue carries one message per manifest write. With `uploadQueueArn`
 * (historyUploadDirectInfra on), the second rule `96bulls-upload-inbox` sends
 * finished desktop uploads to the upload-admission queue; one Put owns both Ids.
 */
export function bucketNotificationConfiguration(queueArn: string, uploadQueueArn?: string) {
  return {
    QueueConfigurations: [
      {
        Id: "96bulls-session-pipeline-manifests",
        QueueArn: queueArn,
        Events: ["s3:ObjectCreated:*", "s3:ObjectRemoved:*"],
        Filter: { Key: { FilterRules: [{ Name: "prefix", Value: `${TENANT_KEY_BASE}/` }, { Name: "suffix", Value: "/manifest.json" }] } },
      },
      ...(uploadQueueArn ? [uploadInboxQueueConfiguration(uploadQueueArn)] : []),
    ],
  };
}

export function sessionPipelineEnv(i: { stage: string; bucket: string; names: SessionPipelineNames; p: SessionPipelineInputs }) {
  return {
    DEPLOYMENT: i.stage,
    DEPLOYMENT_ID: i.stage,
    OTEL_SERVICE_NAME: "96bulls-session-pipeline",
    PIPELINE_RAW_S3_BUCKET: i.bucket,
    PIPELINE_KEY_PREFIX: TENANT_KEY_BASE,
    PIPELINE_ORG_FROM_PREFIX: "true",
    SESSION_PIPELINE_SECRET_ARN: i.names.secret,
    SESSION_PIPELINE_QUEUE_URL: i.names.queueUrl,
    SEARCH_INDEX_ENABLED: i.p.searchIndex ? "1" : "0",
    SESSION_REPLAY_PAGES_ENABLED: i.p.replayPages ? "1" : "0",
    SESSION_ANALYSIS_CACHE_ENABLED:i.p.analysisCache?"1":"0",
    // Always "0" while desktopCatalog: true is refused; lifting that refusal is a reviewed PR.
    SESSION_DESKTOP_CATALOG_ENABLED: "0",
    SESSION_SEMANTIC_COPY_ENABLED:i.p.semanticCopy?.enabled?"1":"0",
    SESSION_SEARCH_FEATURE_SOURCE_ID:i.p.semanticCopy?.sourceId??"",
    ...(i.p.legacyReadSource === "frozen-supabase" ? { SESSION_LEGACY_READ_SOURCE: "frozen-supabase" } : {}),
    SESSION_ANALYSIS_ENABLED:i.p.analysisJobs?.enabled?"true":"false",
    // Only when armed (and only with the jobs on): absent or false renders nothing, so condition (d) stays off.
    ...(i.p.analysisJobs?.enabled===true&&i.p.analysisJobs.cutoverProof===true?{SESSION_ANALYSIS_CUTOVER_PROOF:"on"}:{}),
    // Only when armed, so a default deploy leaves the feed and the erasure lane at their source default of off.
    ...(i.p.bufferedSearchFeed?.enabled === true ? { INGEST_BUFFERED_SEARCH_FEED: "on" } : {}),
    // Both lanes apply the same ordering guard: declared once when either is armed.
    ...(i.p.bufferedSearchFeed?.enabled === true || i.p.bufferedErasureDelete?.enabled === true ? { BUFFERED_SEARCH_FEED_GATE_DECLARED: i.p.bufferedSearchFeed?.gateDeclared ?? "" } : {}),
    ...(i.p.bufferedSearchFeed?.pageSize !== undefined ? { INGEST_BUFFERED_SEARCH_FEED_PAGE: String(i.p.bufferedSearchFeed.pageSize) } : {}),
    ...(i.p.bufferedSearchFeed?.stagesPerSecond !== undefined ? { INGEST_BUFFERED_SEARCH_FEED_RATE: String(i.p.bufferedSearchFeed.stagesPerSecond) } : {}),
    ...(i.p.bufferedSearchFeed?.budgetMs !== undefined ? { INGEST_BUFFERED_SEARCH_FEED_BUDGET_MS: String(i.p.bufferedSearchFeed.budgetMs) } : {}),
    ...(i.p.bufferedSearchFeed?.secondVersion === true ? { INGEST_BUFFERED_SEARCH_FEED_SECOND_VERSION: "on" } : {}),
    ...(i.p.bufferedSearchFeed?.settleSeconds !== undefined ? { INGEST_BUFFERED_SEARCH_FEED_SETTLE_S: String(i.p.bufferedSearchFeed.settleSeconds) } : {}),
    ...(i.p.bufferedErasureDelete?.enabled === true ? { INGEST_BUFFERED_ERASURE_DELETE: "on" } : {}),
    ...(i.p.bufferedErasureDelete?.pageSize !== undefined ? { INGEST_BUFFERED_ERASURE_PAGE: String(i.p.bufferedErasureDelete.pageSize) } : {}),
    ...(i.p.bufferedErasureDelete?.stagesPerSecond !== undefined ? { INGEST_BUFFERED_ERASURE_RATE: String(i.p.bufferedErasureDelete.stagesPerSecond) } : {}),
    ...(i.p.bufferedErasureDelete?.budgetMs !== undefined ? { INGEST_BUFFERED_ERASURE_BUDGET_MS: String(i.p.bufferedErasureDelete.budgetMs) } : {}),
    // Only when armed: a stage without skipCurrent: true renders nothing and never skips.
    ...(i.p.skipCurrent === true ? { SEARCH_INDEX_SKIP_CURRENT_ENABLED: "true" } : {}),
    // Only when armed: a stage without searchPreRead: true keeps the whole search pass under its lock.
    ...(i.p.searchPreRead === true ? { SEARCH_INDEX_PREREAD_ENABLED: "true" } : {}),
    // Only when set: a stage without searchDebounceSeconds renders nothing and passes on every event as before.
    ...(i.p.searchDebounceSeconds !== undefined ? { SEARCH_INDEX_DEBOUNCE_SECONDS: String(i.p.searchDebounceSeconds) } : {}),
    // Only when set: a stage without searchChunkCacheMiB renders nothing and fetches every chunk as before.
    ...(i.p.searchChunkCacheMiB !== undefined ? { SEARCH_INDEX_CHUNK_CACHE_BYTES: `${i.p.searchChunkCacheMiB}MiB` } : {}),
    // Only when armed: a stage without pointerPreRead: true renders nothing and reads under the lock as before.
    ...(i.p.pointerPreRead === true ? { SESSION_POINTER_PREREAD_ENABLED: "true" } : {}),
    // Only when armed: a stage without pointerSkipOriginBucket: true renders nothing and indexes h=_none/s=_origin as before.
    ...(i.p.pointerSkipOriginBucket === true ? { SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: "true" } : {}),
    // Only when armed: a stage without streamReconcile.enabled renders none of these and never streams.
    ...(i.p.streamReconcile?.enabled === true ? { SEARCH_INDEX_STREAMING_CH: "1" } : {}),
    ...(i.p.streamReconcile?.enabled === true && i.p.streamReconcile.maxReadBytes !== undefined ? { SEARCH_INDEX_STREAM_CH_MAX_READ_BYTES: String(i.p.streamReconcile.maxReadBytes) } : {}),
    ...(i.p.streamReconcile?.enabled === true && i.p.streamReconcile.maxReadEvents !== undefined ? { SEARCH_INDEX_STREAM_CH_MAX_READ_EVENTS: String(i.p.streamReconcile.maxReadEvents) } : {}),
    ...(i.p.streamReconcile?.enabled === true && i.p.streamReconcile.deadlineMarginMs !== undefined ? { SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MS: String(i.p.streamReconcile.deadlineMarginMs) } : {}),
    PIPELINE_FANOUT: "off",
    PIPELINE_RECONCILE_LOOKBACK_MINUTES: String(2 * (i.p.reconcileMinutes ?? 30)),
    HOOPDB_POOL_MAX: "4",
    NODE_OPTIONS: "--enable-source-maps",
    SESSION_BRIEF_ENABLED: i.p.briefs?.enabled ? "true" : "false",
    ...(i.p.briefs?.backgroundDailyBudget !== undefined ? { SESSION_BRIEF_BACKGROUND_DAILY_BUDGET: String(i.p.briefs.backgroundDailyBudget) } : {}),
    ...(i.p.briefs?.globalDailyCap !== undefined ? { SESSION_BRIEF_GLOBAL_DAILY_CAP: String(i.p.briefs.globalDailyCap) } : {}),
    ...(i.p.briefs?.sweepSeconds !== undefined ? { SESSION_BRIEF_SWEEP_SECONDS: String(i.p.briefs.sweepSeconds) } : {}),
    ...(i.p.neonExit === true ? { SESSIONS_NEON_EXIT: "true" } : {}),
    // Only when armed, so a default deploy leaves the relayfacts extractor at its source default of off.
    ...(i.p.relayfacts === true ? { SUMMARY_DECISION_RECORDS_ENABLED: "true" } : {}),
    // Only when armed, so a default deploy leaves the producers on the advisor's legacy full scan (no marks).
    ...(i.p.advisorTriggers === true ? { COORDINATION_ADVISOR_TRIGGERS_ENABLED: "true" } : {}),
    // An undeclared search-jobs component renders nothing, preserving the pre-component
    // Lambda environment exactly. Once declared, render the complete strict flag pair so
    // an explicit disabled deployment can also turn off a previously enabled component.
    ...(i.p.searchJobs !== undefined ? {
      SEARCH_JOBS_ENABLED: i.p.searchJobs.enabled === true ? "1" : "0",
      ...(i.p.searchJobs.claim !== undefined ? { SEARCH_JOBS_CLAIM: String(i.p.searchJobs.claim) } : {}),
      SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: i.p.searchJobs.evidenceCatchUp === true ? "true" : "false",
      ...(i.p.searchJobs.evidenceCatchUpLimit !== undefined ? { SEARCH_JOBS_EVIDENCE_CATCH_UP_LIMIT: String(i.p.searchJobs.evidenceCatchUpLimit) } : {}),
    } : {}),
    ...overlapAlertsEnv(i.p.overlapAlerts),
    ...summaryRegenEnv(i.p.summaryRegen),
    // Only when enabled: a stage without lowPriorityQueue.enabled renders nothing and never leaves the live queue.
    ...(i.p.lowPriorityQueue?.enabled === true ? { SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL: i.names.lowQueueUrl } : {}),
  };
}

export interface SessionPipelineStageInputs {
  stage: string;
  accountId: string;
  region: string;
  p: SessionPipelineInputs;
  tags: (component: string) => Record<string, string>;
}

/**
 * The pipeline function's props. `functionUrl: false` is load-bearing: Alchemy's
 * `Lambda.Function` defaults to a public Function URL (`authType: "NONE"`, plus a
 * resource-policy grant of the URL invoke action and `lambda:InvokeFunction`
 * to `*`). The pipeline is invoked only by SQS, EventBridge and its own role
 * (the reconcile chain calls the Lambda Invoke API with SigV4, never a URL), so
 * it has no URL at all.
 */
export function sessionPipelineFunctionProps(i: SessionPipelineStageInputs & { bucket: string }) {
  const names = sessionPipelineNames(i.stage, i.accountId, i.region);
  return {
    functionName: names.function,
    // Relative to the repository root (bin/96bulls runs Alchemy there), so the planned
    // props are the same in every checkout and a capture never diffs on a path.
    main: "src/session-pipeline/lambda.ts",
    handler: "handler",
    runtime: "nodejs24.x",
    architecture: "arm64",
    memorySize: 3008,
    timeout: `${FUNCTION_TIMEOUT_SECONDS} seconds`,
    env: sessionPipelineEnv({ stage: i.stage, bucket: i.bucket, names, p: i.p }),
    logging: { retention: "30 days" },
    functionUrl: false as const,
    build: { tsconfig: "tsconfig.json",plugins:[derivedSchemaBuildPlugin()] },
  };
}

/**
 * Every resource-policy grant on the pipeline function: EventBridge (the reconcile
 * and brief rules, this account) and the function's own role (the reconcile chain),
 * all `lambda:InvokeFunction` only. Nothing public, no Function URL action.
 */
export function sessionPipelinePermissions(i: { accountId: string; functionName: string; ruleArn: string; briefRuleArn: string; analysisRuleArn?:string; analysisReconcileRuleArn?:string; semanticRuleArn?:string; analysisJobRuleArn?:string; bufferedSearchFeedRuleArn?: string; bufferedErasureDeleteRuleArn?: string; searchJobsRuleArn?: string; overlapAlertsRuleArn?: string; roleArn: string }) {
  return [
    {
      id: "session-reconcile-permission",
      props: {
        action: "lambda:InvokeFunction",
        functionName: i.functionName,
        principal: "events.amazonaws.com",
        sourceArn: i.ruleArn,
        sourceAccount: i.accountId,
      },
    },
    // A reconcile that reaches its deadline hands its cursor to the next link by invoking
    // this function asynchronously (Lambda Invoke API, SigV4); only the function's own role may do that.
    {
      id: "session-reconcile-continue",
      props: {
        action: "lambda:InvokeFunction",
        functionName: i.functionName,
        principal: i.roleArn,
      },
    },
    {
      id: "session-brief-permission",
      props: {
        action: "lambda:InvokeFunction",
        functionName: i.functionName,
        principal: "events.amazonaws.com",
        sourceArn: i.briefRuleArn,
        sourceAccount: i.accountId,
      },
    },
    ...(i.analysisReconcileRuleArn?[{id:"session-analysis-reconcile-permission",props:{action:"lambda:InvokeFunction",functionName:i.functionName,principal:"events.amazonaws.com",sourceArn:i.analysisReconcileRuleArn,sourceAccount:i.accountId}}]:[]),
    ...(i.analysisRuleArn?[{id:"session-analysis-cache-permission",props:{action:"lambda:InvokeFunction",functionName:i.functionName,principal:"events.amazonaws.com",sourceArn:i.analysisRuleArn,sourceAccount:i.accountId}}]:[]),
    ...(i.semanticRuleArn?[{id:"session-semantic-copy-permission",props:{action:"lambda:InvokeFunction",functionName:i.functionName,principal:"events.amazonaws.com",sourceArn:i.semanticRuleArn,sourceAccount:i.accountId}}]:[]),
    ...(i.analysisJobRuleArn?[{id:"session-analysis-job-permission",props:{action:"lambda:InvokeFunction",functionName:i.functionName,principal:"events.amazonaws.com",sourceArn:i.analysisJobRuleArn,sourceAccount:i.accountId}}]:[]),
    ...(i.bufferedSearchFeedRuleArn ? [{ id: "session-buffered-search-feed-permission", props: { action: "lambda:InvokeFunction", functionName: i.functionName, principal: "events.amazonaws.com", sourceArn: i.bufferedSearchFeedRuleArn, sourceAccount: i.accountId } }] : []),
    ...(i.bufferedErasureDeleteRuleArn ? [{ id: "session-buffered-erasure-delete-permission", props: { action: "lambda:InvokeFunction", functionName: i.functionName, principal: "events.amazonaws.com", sourceArn: i.bufferedErasureDeleteRuleArn, sourceAccount: i.accountId } }] : []),
    ...(i.searchJobsRuleArn ? [{ id: "session-search-jobs-permission", props: { action: "lambda:InvokeFunction", functionName: i.functionName, principal: "events.amazonaws.com", sourceArn: i.searchJobsRuleArn, sourceAccount: i.accountId } }] : []),
    ...(i.overlapAlertsRuleArn ? [{ id: "session-overlap-alerts-permission", props: { action: "lambda:InvokeFunction", functionName: i.functionName, principal: "events.amazonaws.com", sourceArn: i.overlapAlertsRuleArn, sourceAccount: i.accountId } }] : []),
  ] as const;
}

/**
 * The brief schedule: DISABLED unless `briefs.enabled`, so nothing is invoked while briefs
 * are off. The function also returns before any work unless SESSION_BRIEF_ENABLED is "true".
 */
export function briefScheduleProps(i: { names: SessionPipelineNames; functionArn: string; p: SessionPipelineInputs; tags: Record<string, string> }) {
  return {
    name: i.names.briefRule,
    description: "96bulls session pipeline: one session-brief tick (due wakeups)",
    scheduleExpression: `rate(${BRIEF_SCHEDULE_MINUTES} minute)`,
    state: i.p.briefs?.enabled ? ("ENABLED" as const) : ("DISABLED" as const),
    targets: [{ Id: "session-pipeline", Arn: i.functionArn, Input: JSON.stringify({ brief: true }) }],
    tags: i.tags,
  };
}

/** Disabled by default; source definition alone does not enable a running rule. */
export function analysisCacheScheduleProps(i:{names:SessionPipelineNames;functionArn:string;p:SessionPipelineInputs;tags:Record<string,string>}){
 return {name:i.names.rule+"-analysis-cache",description:"96bulls bounded demand analysis-cache refresh",scheduleExpression:"rate(1 minute)",state:i.p.analysisCache?"ENABLED" as const:"DISABLED" as const,targets:[{Id:"session-pipeline",Arn:i.functionArn,Input:JSON.stringify({analysisCache:true})}],tags:i.tags};
}

export function analysisReconcileScheduleProps(i:{names:SessionPipelineNames;functionArn:string;p:SessionPipelineInputs;tags:Record<string,string>}){
 return {name:i.names.rule+"-analysis-backfill",description:"96bulls bounded analysis-cache source discovery",scheduleExpression:"rate(30 minutes)",state:i.p.analysisCache?"ENABLED" as const:"DISABLED" as const,targets:[{Id:"session-pipeline",Arn:i.functionArn,Input:JSON.stringify({analysisCacheReconcile:true})}],tags:i.tags};
}

/** One bounded background feature tick; defaults disabled and carries no credentials. */
export function semanticCopyScheduleProps(i:{names:SessionPipelineNames;functionArn:string;p:SessionPipelineInputs;tags:Record<string,string>}){
 return {name:i.names.semanticRule,description:"96bulls verified global feature copy",scheduleExpression:"rate(1 minute)",state:i.p.semanticCopy?.enabled?("ENABLED" as const):("DISABLED" as const),targets:[{Id:"session-pipeline",Arn:i.functionArn,Input:JSON.stringify({semanticCopy:true})}],tags:i.tags};
}

/** One analysis-job tick a minute (lane F1); DISABLED unless `analysisJobs.enabled`. */
/** Enabled only with the overlapAlerts setting; the function itself also does nothing without OVERLAP_ALERTS_WORKSPACES. */
export function overlapAlertsScheduleProps(i: { names: SessionPipelineNames; functionArn: string; p: SessionPipelineInputs; tags: Record<string, string> }) {
  return { name: i.names.overlapAlertsRule, description: "96bulls pull-request overlap alerts (GitHub poll)", scheduleExpression: "rate(1 minute)", state: i.p.overlapAlerts ? ("ENABLED" as const) : ("DISABLED" as const), targets: [{ Id: "session-pipeline", Arn: i.functionArn, Input: JSON.stringify({ overlapAlerts: true }) }], tags: i.tags };
}

export function analysisJobScheduleProps(i:{names:SessionPipelineNames;functionArn:string;p:SessionPipelineInputs;tags:Record<string,string>}){
 return {name:i.names.analysisJobRule,description:"96bulls session analysis jobs (relayhistory engine port)",scheduleExpression:"rate(1 minute)",state:i.p.analysisJobs?.enabled?("ENABLED" as const):("DISABLED" as const),targets:[{Id:"session-pipeline",Arn:i.functionArn,Input:JSON.stringify({sessionAnalysis:true})}],tags:i.tags};
}
/** One bounded buffered-stage feed run per minute; DISABLED by default and carries no credentials. */
export function bufferedSearchFeedScheduleProps(i: { names: SessionPipelineNames; functionArn: string; p: SessionPipelineInputs; tags: Record<string, string> }) {
  return {
    name: i.names.bufferedSearchFeedRule,
    description: "96bulls bounded buffered-stage search feed",
    scheduleExpression: "rate(1 minute)",
    state: i.p.bufferedSearchFeed?.enabled === true ? ("ENABLED" as const) : ("DISABLED" as const),
    targets: [{ Id: "session-pipeline", Arn: i.functionArn, Input: JSON.stringify({ bufferedSearchFeed: true }) }],
    tags: i.tags,
  };
}

/** One bounded buffered-row later-erasure delete pass per minute; DISABLED by default and carries no credentials. */
export function bufferedErasureDeleteScheduleProps(i: { names: SessionPipelineNames; functionArn: string; p: SessionPipelineInputs; tags: Record<string, string> }) {
  return {
    name: i.names.bufferedErasureDeleteRule,
    description: "96bulls bounded buffered-row later-erasure delete",
    scheduleExpression: "rate(1 minute)",
    state: i.p.bufferedErasureDelete?.enabled === true ? ("ENABLED" as const) : ("DISABLED" as const),
    targets: [{ Id: "session-pipeline", Arn: i.functionArn, Input: JSON.stringify({ bufferedErasureDelete: true }) }],
    tags: i.tags,
  };
}

/** One bounded hosted-evidence enqueue plus the normal search-job drain; DISABLED by default. */
export function searchJobsScheduleProps(i: { names: SessionPipelineNames; functionArn: string; p: SessionPipelineInputs; tags: Record<string, string> }) {
  return {
    name: i.names.searchJobsRule,
    description: "96bulls bounded search-job evidence catch-up and drain",
    scheduleExpression: "rate(1 minute)",
    state: i.p.searchJobs?.enabled === true ? ("ENABLED" as const) : ("DISABLED" as const),
    targets: [{ Id: "session-pipeline", Arn: i.functionArn, Input: JSON.stringify({ searchJobs: true }) }],
    tags: i.tags,
  };
}

/** Step 1, before the transcripts key and bucket: the function (and so its role) must exist first. */
export const sessionPipelineFunction = (i: SessionPipelineStageInputs & { bucket: string }) =>
  Effect.gen(function* () {
    return yield* AWS.Lambda.Function("session-pipeline", sessionPipelineFunctionProps(i) as never);
  });

/** Step 2, after the bucket: queues, secret, mapping, schedule, alarms. */
export const sessionPipelineWiring = (
  i: SessionPipelineStageInputs & { bucketArn: string; fn: { functionName: unknown; functionArn: unknown; roleArn: unknown }; uploadQueueArn?: string },
) =>
  Effect.gen(function* () {
    const names = sessionPipelineNames(i.stage, i.accountId, i.region);
    const roleArn = i.fn.roleArn as unknown as string;
    const dlq = yield* AWS.SQS.Queue("session-events-dlq", {
      queueName: names.dlq,
      messageRetentionPeriod: "14 days",
      sqsManagedSseEnabled: true,
      policy: sessionDlqPolicy({ dlqArn: names.dlqArn }),
      tags: i.tags("session-pipeline"),
    } as never);
    const queue = yield* AWS.SQS.Queue("session-events", {
      queueName: names.queue,
      delay: `${DELIVERY_DELAY_SECONDS} seconds`,
      visibilityTimeout: `${VISIBILITY_TIMEOUT_SECONDS} seconds`,
      messageRetentionPeriod: "4 days",
      receiveMessageWaitTime: "20 seconds",
      sqsManagedSseEnabled: true,
      redrivePolicy: { deadLetterTargetArn: dlq.queueArn as unknown as string, maxReceiveCount: MAX_RECEIVE_COUNT },
      policy: sessionQueuePolicy({ queueArn: names.queueArn, bucketArn: i.bucketArn, accountId: i.accountId, roleArn }),
      tags: i.tags("session-pipeline"),
    } as never);
    // A container only: the lead sets the value from 1Password (runbook). Alchemy state never holds it.
    const secret = yield* AWS.SecretsManager.Secret("session-pipeline-secret", {
      name: names.secret,
      description: "96bulls session pipeline: Supabase HoopDb URL and ClickHouse ingest credentials (JSON)",
      resourcePolicy: sessionSecretPolicy({ roleArn }),
      recoveryWindowInDays: 7,
      tags: i.tags("session-pipeline"),
    } as never);
    const mapping = yield* AWS.Lambda.EventSourceMapping("session-events-mapping", {
      functionName: i.fn.functionName as unknown as string,
      eventSourceArn: queue.queueArn as unknown as string,
      batchSize: 10,
      maximumBatchingWindow: "20 seconds",
      functionResponseTypes: ["ReportBatchItemFailures"],
      scalingConfig: { MaximumConcurrency: i.p.maxConcurrency ?? 4 },
      enabled: true,
      tags: i.tags("session-pipeline"),
    } as never);
    // The low-priority lane exists only when declared (sessionPipeline.lowPriorityQueue); its mapping runs only when enabled.
    const lowPriority = declaresLowPriorityQueue(i.p) ? yield* sessionLowPriorityQueue({ ...i, names, roleArn }) : undefined;
    const rule = yield* AWS.EventBridge.Rule("session-reconcile-schedule", {
      name: names.rule,
      description: "96bulls session pipeline: reconcile recent manifests (lost notifications)",
      scheduleExpression: `rate(${i.p.reconcileMinutes ?? 30} minutes)`,
      targets: [{ Id: "session-pipeline", Arn: i.fn.functionArn as unknown as string, Input: JSON.stringify({ reconcile: true }) }],
      tags: i.tags("session-pipeline"),
    } as never);
    const briefRule = yield* AWS.EventBridge.Rule("session-brief-schedule", briefScheduleProps({ names, functionArn: i.fn.functionArn as unknown as string, p: i.p, tags: i.tags("session-pipeline") }) as never);
    const scheduleArgs = { names, functionArn: i.fn.functionArn as unknown as string, p: i.p, tags: i.tags("session-pipeline") };
    const ruleArn = (r: unknown) => (r as { ruleArn: string }).ruleArn;
    // Each optional group exists only when this stage declares it (sessionPipeline.schedules), one reviewed phase at a time.
    const analysisRule = declaresSchedule(i.p, "analysisCache") ? yield* AWS.EventBridge.Rule("session-analysis-cache-schedule", analysisCacheScheduleProps(scheduleArgs) as never) : undefined;
    const analysisReconcileRule = declaresSchedule(i.p, "analysisCache") ? yield* AWS.EventBridge.Rule("session-analysis-reconcile-schedule", analysisReconcileScheduleProps(scheduleArgs) as never) : undefined;
    const semanticRule = declaresSchedule(i.p, "semanticCopy") ? yield* AWS.EventBridge.Rule("session-semantic-copy-schedule", semanticCopyScheduleProps(scheduleArgs) as never) : undefined;
    const analysisJobRule = declaresSchedule(i.p, "analysisJob") ? yield* AWS.EventBridge.Rule("session-analysis-job-schedule", analysisJobScheduleProps(scheduleArgs) as never) : undefined;
    const bufferedSearchFeedRule = declaresSchedule(i.p, "bufferedSearchFeed") ? yield* AWS.EventBridge.Rule("session-buffered-search-feed-schedule", bufferedSearchFeedScheduleProps(scheduleArgs) as never) : undefined;
    const overlapAlertsRule = declaresSchedule(i.p, "overlapAlerts") ? yield* AWS.EventBridge.Rule("session-overlap-alerts-schedule", overlapAlertsScheduleProps(scheduleArgs) as never) : undefined;
    const bufferedErasureDeleteRule = declaresSchedule(i.p, "bufferedErasureDelete") ? yield* AWS.EventBridge.Rule("session-buffered-erasure-delete-schedule", bufferedErasureDeleteScheduleProps(scheduleArgs) as never) : undefined;
    const searchJobsRule = declaresSchedule(i.p, "searchJobs") ? yield* AWS.EventBridge.Rule("session-search-jobs-schedule", searchJobsScheduleProps(scheduleArgs) as never) : undefined;
    for (const { id, props } of sessionPipelinePermissions({
      accountId: i.accountId,
      functionName: i.fn.functionName as unknown as string,
      ruleArn: (rule as unknown as { ruleArn: string }).ruleArn,
      briefRuleArn: (briefRule as unknown as { ruleArn: string }).ruleArn,
      ...(analysisRule !== undefined ? { analysisRuleArn: ruleArn(analysisRule) } : {}),
      ...(analysisReconcileRule !== undefined ? { analysisReconcileRuleArn: ruleArn(analysisReconcileRule) } : {}),
      ...(semanticRule !== undefined ? { semanticRuleArn: ruleArn(semanticRule) } : {}),
      ...(analysisJobRule !== undefined ? { analysisJobRuleArn: ruleArn(analysisJobRule) } : {}),
      ...(bufferedSearchFeedRule !== undefined ? { bufferedSearchFeedRuleArn: ruleArn(bufferedSearchFeedRule) } : {}),
      ...(bufferedErasureDeleteRule !== undefined ? { bufferedErasureDeleteRuleArn: ruleArn(bufferedErasureDeleteRule) } : {}),
      ...(searchJobsRule !== undefined ? { searchJobsRuleArn: ruleArn(searchJobsRule) } : {}),
      ...(overlapAlertsRule !== undefined ? { overlapAlertsRuleArn: ruleArn(overlapAlertsRule) } : {}),
      roleArn,
    }))
      yield* AWS.Lambda.Permission(id, props as never);
    const alarm = (id: string, props: Record<string, unknown>) =>
      AWS.CloudWatch.Alarm(id, { ActionsEnabled: false, TreatMissingData: "notBreaching", ...props, tags: i.tags("session-pipeline") } as never);
    yield* alarm("session-events-dlq-alarm", {
      name: `${names.dlq}-not-empty`,
      AlarmDescription: "Session pipeline messages exhausted their retries (runbooks/sessions-prod-session-pipeline.md, DLQ).",
      Namespace: "AWS/SQS",
      MetricName: "ApproximateNumberOfMessagesVisible",
      Dimensions: [{ Name: "QueueName", Value: names.dlq }],
      Statistic: "Maximum",
      Period: 300,
      EvaluationPeriods: 1,
      Threshold: 0,
      ComparisonOperator: "GreaterThanThreshold",
    });
    yield* alarm("session-events-age-alarm", {
      name: `${names.queue}-backlog-age`,
      AlarmDescription: "Oldest session event is older than 15 minutes: the pipeline is behind or failing.",
      Namespace: "AWS/SQS",
      MetricName: "ApproximateAgeOfOldestMessage",
      Dimensions: [{ Name: "QueueName", Value: names.queue }],
      Statistic: "Maximum",
      Period: 300,
      EvaluationPeriods: 3,
      Threshold: 900,
      ComparisonOperator: "GreaterThanThreshold",
    });
    yield* alarm("session-pipeline-errors-alarm", {
      name: `${names.function}-errors`,
      AlarmDescription: "Session pipeline invocations are failing (init, timeouts, crashes).",
      Namespace: "AWS/Lambda",
      MetricName: "Errors",
      Dimensions: [{ Name: "FunctionName", Value: names.function }],
      Statistic: "Sum",
      Period: 300,
      EvaluationPeriods: 3,
      Threshold: 0,
      ComparisonOperator: "GreaterThanThreshold",
    });
    return {
      queueUrl: names.queueUrl,
      queueArn: queue.queueArn,
      dlqArn: dlq.queueArn,
      secretName: names.secret,
      secretArn: (secret as unknown as { secretArn: string }).secretArn,
      mappingUuid: (mapping as unknown as { uuid: string }).uuid,
      notification: bucketNotificationConfiguration(names.queueArn, i.uploadQueueArn),
      ...(lowPriority ? { lowPriority } : {}),
    };
  });

/** The low-priority queue's props: the live queue's timings, a longer retention, and a policy without S3. */
export function lowPriorityQueueProps(i: { names: SessionPipelineNames; dlqArn: string; roleArn: string; tags: Record<string, string> }) {
  return {
    queueName: i.names.lowQueue,
    delay: `${DELIVERY_DELAY_SECONDS} seconds`,
    visibilityTimeout: `${VISIBILITY_TIMEOUT_SECONDS} seconds`,
    // Longer than the live queue's 4 days, so a backed-up low lane drains late rather than dropping work, and
    // shorter than its DLQ's 14: SQS keeps a message's original enqueue time into the DLQ, so a message exhausted
    // late in its life still has at least 7 days there.
    messageRetentionPeriod: "7 days",
    receiveMessageWaitTime: "20 seconds",
    sqsManagedSseEnabled: true,
    redrivePolicy: { deadLetterTargetArn: i.dlqArn, maxReceiveCount: MAX_RECEIVE_COUNT },
    policy: sessionLowQueuePolicy({ queueArn: i.names.lowQueueArn, roleArn: i.roleArn }),
    tags: i.tags,
  };
}

/** The low-priority lane's event source mapping: its own small cap, enabled only with lowPriorityQueue.enabled. */
export function lowPriorityMappingProps(i: { functionName: string; queueArn: string; p: SessionPipelineInputs; tags: Record<string, string> }) {
  return {
    functionName: i.functionName,
    eventSourceArn: i.queueArn,
    batchSize: 10,
    maximumBatchingWindow: "20 seconds",
    functionResponseTypes: ["ReportBatchItemFailures"],
    scalingConfig: { MaximumConcurrency: i.p.lowPriorityQueue?.maxConcurrency ?? LOW_PRIORITY_DEFAULT_CONCURRENCY },
    enabled: i.p.lowPriorityQueue?.enabled === true,
    tags: i.tags,
  };
}

/** The low-priority lane (SESSION_LOW_PRIORITY_RESOURCES): DLQ, queue, mapping, the DLQ alarm and the backlog-age alarm. */
const sessionLowPriorityQueue = (i: SessionPipelineStageInputs & { fn: { functionName: unknown }; names: SessionPipelineNames; roleArn: string }) =>
  Effect.gen(function* () {
    const tags = i.tags("session-pipeline");
    const dlq = yield* AWS.SQS.Queue("session-events-low-dlq", {
      queueName: i.names.lowDlq,
      messageRetentionPeriod: "14 days",
      sqsManagedSseEnabled: true,
      policy: sessionDlqPolicy({ dlqArn: i.names.lowDlqArn }),
      tags,
    } as never);
    const queue = yield* AWS.SQS.Queue("session-events-low", lowPriorityQueueProps({ names: i.names, dlqArn: dlq.queueArn as unknown as string, roleArn: i.roleArn, tags }) as never);
    const mapping = yield* AWS.Lambda.EventSourceMapping("session-events-low-mapping", lowPriorityMappingProps({
      functionName: i.fn.functionName as unknown as string, queueArn: queue.queueArn as unknown as string, p: i.p, tags,
    }) as never);
    yield* AWS.CloudWatch.Alarm("session-events-low-dlq-alarm", {
      ActionsEnabled: false,
      TreatMissingData: "notBreaching",
      name: `${i.names.lowDlq}-not-empty`,
      AlarmDescription: "Low-priority session pipeline messages exhausted their retries (runbooks/sessions-prod-session-pipeline.md, DLQ).",
      Namespace: "AWS/SQS",
      MetricName: "ApproximateNumberOfMessagesVisible",
      Dimensions: [{ Name: "QueueName", Value: i.names.lowDlq }],
      Statistic: "Maximum",
      Period: 300,
      EvaluationPeriods: 1,
      Threshold: 0,
      ComparisonOperator: "GreaterThanThreshold",
      tags,
    } as never);
    yield* AWS.CloudWatch.Alarm("session-events-low-age-alarm", {
      ActionsEnabled: false,
      TreatMissingData: "notBreaching",
      name: `${i.names.lowQueue}-backlog-age`,
      AlarmDescription: "Oldest low-priority session event is older than an hour: the low lane is behind or failing.",
      Namespace: "AWS/SQS",
      MetricName: "ApproximateAgeOfOldestMessage",
      Dimensions: [{ Name: "QueueName", Value: i.names.lowQueue }],
      Statistic: "Maximum",
      Period: 300,
      EvaluationPeriods: 3,
      Threshold: LOW_PRIORITY_AGE_ALARM_SECONDS,
      ComparisonOperator: "GreaterThanThreshold",
      tags,
    } as never);
    return { queueUrl: i.names.lowQueueUrl, queueArn: queue.queueArn, dlqArn: dlq.queueArn, mappingUuid: (mapping as unknown as { uuid: string }).uuid };
  });

export interface OverlapAlertsSetting {
  workspaces: string[];
  pollWorkspace: string;
  repos: string[];
  recipient: string;
  relaycastApi: string;
  /** GitHub through cloud's Nango connection (preferred: the existing app), or a directly held app. Exactly one. */
  nangoConnectionId?: string;
  nangoProviderConfigKey?: string;
  githubAppId?: string;
  githubInstallationId?: string;
  model?: string;
}

const OVERLAP_KEYS = ["workspaces", "pollWorkspace", "repos", "recipient", "relaycastApi", "nangoConnectionId", "nangoProviderConfigKey", "githubAppId", "githubInstallationId", "model"];
export function overlapAlertsSetting(v: unknown, refuse: (m: string) => never): OverlapAlertsSetting {
  const at = "transcriptStore.sessionPipeline.overlapAlerts";
  if (!v || typeof v !== "object" || Array.isArray(v)) refuse(`${at} must be an object`);
  const o = v as Record<string, unknown>;
  for (const k of Object.keys(o)) if (!OVERLAP_KEYS.includes(k)) refuse(`${at}.${k} is not a known setting`);
  const ids = (x: unknown) => Array.isArray(x) && x.length > 0 && x.every((s) => typeof s === "string" && /^[\w-]{1,128}$/u.test(s));
  if (!ids(o.workspaces)) refuse(`${at}.workspaces must be a non-empty list of workspace ids`);
  if (typeof o.pollWorkspace !== "string" || !(o.workspaces as string[]).includes(o.pollWorkspace)) refuse(`${at}.pollWorkspace must be one of workspaces`);
  if (!Array.isArray(o.repos) || !o.repos.length || !o.repos.every((r) => typeof r === "string" && /^[\w.-]+\/[\w.-]+$/u.test(r))) refuse(`${at}.repos must be a non-empty list of owner/name`);
  if ((o.repos as string[]).length > 12) refuse(`${at}.repos takes at most 12 repositories (each gets an equal slice of the minute poll's budget)`);
  if (typeof o.recipient !== "string" || !/^[\w.-]{1,128}$/u.test(o.recipient)) refuse(`${at}.recipient must be an Agent Relay name`);
  if (typeof o.relaycastApi !== "string" || !/^https:\/\/[^\s/]+(\/\S*)?$/u.test(o.relaycastApi)) refuse(`${at}.relaycastApi must be an https URL`);
  if (o.nangoConnectionId !== undefined) {
    if (o.githubAppId !== undefined || o.githubInstallationId !== undefined) refuse(`${at} takes nangoConnectionId or githubAppId/githubInstallationId, not both`);
    if (typeof o.nangoConnectionId !== "string" || !/^[\w.:@-]{1,200}$/u.test(o.nangoConnectionId)) refuse(`${at}.nangoConnectionId must be a Nango connection id`);
    if (o.nangoProviderConfigKey !== undefined && (typeof o.nangoProviderConfigKey !== "string" || !/^[\w.-]{1,100}$/u.test(o.nangoProviderConfigKey))) refuse(`${at}.nangoProviderConfigKey must be an integration key`);
  } else {
    if (o.nangoProviderConfigKey !== undefined) refuse(`${at}.nangoProviderConfigKey needs nangoConnectionId`);
    for (const k of ["githubAppId", "githubInstallationId"] as const) if (typeof o[k] !== "string" || !/^\d{1,20}$/u.test(o[k] as string)) refuse(`${at}.${k} must be a numeric string`);
  }
  if (o.model !== undefined && (typeof o.model !== "string" || !/^[\w.-]{1,64}$/u.test(o.model))) refuse(`${at}.model must be a model id`);
  return o as unknown as OverlapAlertsSetting;
}

export function overlapAlertsEnv(o: OverlapAlertsSetting | undefined): Record<string, string> {
  if (!o) return {};
  return {
    OVERLAP_ALERTS_WORKSPACES: o.workspaces.join(","),
    OVERLAP_ALERTS_POLL_WORKSPACE: o.pollWorkspace,
    OVERLAP_ALERTS_REPOS: o.repos.join(","),
    OVERLAP_ALERTS_RECIPIENT: o.recipient,
    OVERLAP_ALERTS_RELAYCAST_API: o.relaycastApi,
    ...(o.nangoConnectionId !== undefined
      ? { OVERLAP_ALERTS_NANGO_CONNECTION_ID: o.nangoConnectionId, ...(o.nangoProviderConfigKey ? { OVERLAP_ALERTS_NANGO_PROVIDER_CONFIG_KEY: o.nangoProviderConfigKey } : {}) }
      : { OVERLAP_ALERTS_GITHUB_APP_ID: o.githubAppId!, OVERLAP_ALERTS_GITHUB_INSTALLATION_ID: o.githubInstallationId! }),
    ...(o.model ? { OVERLAP_ALERTS_MODEL: o.model } : {}),
  };
}
