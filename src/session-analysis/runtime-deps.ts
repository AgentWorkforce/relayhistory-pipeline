import { approvalPreferencesRuntimeFromEnv } from "./approval-preferences-plugin.ts";
/**
 * The one builder of analysisTick's dependencies (worker.ts), shared by every runtime that runs
 * the session-analysis job processor:
 *
 *   - the session-pipeline Lambda (`{"sessionAnalysis": true}`, src/session-pipeline/lambda.ts
 *     runtimeFromSecret), and
 *   - the EKS runner (SERVICE=session-analysis, ./runner.ts, docs/session-analysis-runner.md).
 *
 * Both hand it their own connection, store, credentials and model key; everything else (the
 * canonical evidence read, the zstd bound, the org-prefix layout, the model transport, the
 * decision-records sink, the orphan-ticket sweeper's versioned eraser) is built here, once, so
 * the two runtimes cannot drift. The processor itself (processor.ts runAnalysisJob) is not forked.
 */
import type { AzureStorageNamespace } from "../shared/storage-namespace.ts";
import { zstdDecompressSync } from "node:zlib";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { ObjectStore } from "../../packages/object-store/src/index.ts";
import type { AwsCredentials } from "../../packages/object-store/src/sigv4.ts";
import { createS3Eraser, type PagedEraser, type S3EraserConfig } from "../migration/neon-s3-erasure/eraser.ts";
import { createAnalysisTransport } from "../session-brief/engine/transport.ts";
import { sessionIntelControls } from "../shared/session-intel-controls.ts";
import type { AdvisorDirtyMarker } from "../shared/advisor-dirty-marker.ts";
import { postgresClaimsPort, sessionIntelClaimsEnabled } from "./claims.ts";
import { scheduledJobGate } from "./claims-scheduler.ts";
import { decisionRecordsEnabled, postgresDecisionRecordsSink } from "./decision-records.ts";
import { overlapAlertsFromEnv, OverlapAlertsConfigError } from "../session-intel/pr-overlap/config.ts";
import { log } from "../shared/log.ts";
import {
  type PipelinePluginPolicy,
  relayfactsPluginEnabled,
  relayfactsPluginRuntime,
} from "./pipeline-plugins.ts";
import { analysisConfig, type analysisTick } from "./worker.ts";

export type AnalysisTickDeps = Parameters<typeof analysisTick>[0];

export interface AnalysisRuntimeInputs {
  /** The worker's HoopDb connection (service_role or the configured runtime role). */
  db: SqlExecutor;
  /** Optional detached mark, published after successful decision and claim writes. */
  markAdvisorDirty?: AdvisorDirtyMarker;
  /** One transaction on that connection (the pipeline's `transaction(db, work)`). */
  transact: <T>(work: (tx: SqlExecutor) => Promise<T>) => Promise<T>;
  /** The pipeline bucket's store: canonical reads and normalized/session-analysis-v2/* puts. */
  store: ObjectStore;
  /**
   * The canonical pointers' storage_provider (canonical.ts refuses any other): "azure" only for the runner on
   * LOCKER_PROVIDER=azure. Absent: "s3" (the Lambda and the S3 runner, unchanged).
   */
  provider?: "azure";
  /** provider "azure": the configured container's physical namespace (runner.ts runnerAzureAnalysisDeps). */
  storageNamespace?: AzureStorageNamespace;
  /** The pipeline (canonical) bucket and ITS region (the signing region, not the caller's). */
  bucket: string;
  region: string;
  /**
   * The S3-compatible store's origin (path-style), when not AWS S3: the same one the store was built
   * with, so the sweeper's eraser reaches the same bucket. Unset (the Lambda, the hosted runner): AWS S3.
   */
  endpoint?: string;
  /** PIPELINE_KEY_PREFIX: the bare key root; the layout is always org-from-prefix. */
  keyPrefix: string;
  /** READER_MAX_RULESET, already parsed (reader-policy.ts readerMaxRuleset). */
  readerMaxRuleset?: number;
  /** The model key, or null for no model (then a tick claims nothing). */
  modelKey: string | null;
  /**
   * Credentials for the sweeper's eraser, read on every erase call so each step signs with
   * current credentials (Lambda: the execution role's env; EKS: the Pod Identity cache).
   */
  credentials?: () => AwsCredentials | Promise<AwsCredentials>;
  /**
   * The sweeper's strict paged eraser for a non-S3 store (the Azure Blob eraser), built per call like the S3
   * one. When set, `credentials` and `eraserFactory` are unused. Absent: createS3Eraser over bucket/region.
   */
  pagedEraser?: () => PagedEraser | Promise<PagedEraser>;
  /** SESSION_ANALYSIS_* and SUMMARY_DECISION_RECORDS_ENABLED are read from here. */
  env?: NodeJS.ProcessEnv;
  /** Test-only port; production always uses createS3Eraser. */
  eraserFactory?: (config: S3EraserConfig) => PagedEraser;
  /**
   * Operator-owned per-workspace plugin control and quota hook. The adapter fails closed when its
   * flag is on without this hook. Numeric quota/model-spend limits are intentionally external.
   */
  pluginPolicy?: PipelinePluginPolicy;
}

export function analysisTickDeps(inputs: AnalysisRuntimeInputs): AnalysisTickDeps {
  const env = inputs.env ?? process.env;
  const makeEraser = inputs.eraserFactory ?? createS3Eraser;
  const key = inputs.modelKey;
  const approvalPreferencesPlugin = approvalPreferencesRuntimeFromEnv(env);
  const transport = key ? createAnalysisTransport({ apiKey: () => key }) : null;
  // OVERLAP_ALERTS_WORKSPACES unset = null (nothing read, nothing runs); set = every value checked now (config.ts).
  // A refused setting turns overlap alerts off with its code logged (never a value), never analysis or the runtime.
  let overlap: ReturnType<typeof overlapAlertsFromEnv> = null;
  try { overlap = overlapAlertsFromEnv(env, { store: inputs.store, transport }); }
  catch (e) { log.error("overlap alerts off", { stage: "overlap-alerts", reason: e instanceof OverlapAlertsConfigError ? e.code : "overlap_alerts_setup_failed" }); }
  if (overlap) log.info("overlap alerts on", { stage: "overlap-alerts" });
  const eraser = inputs.pagedEraser ?? (async () => {
    if (!inputs.credentials) throw Object.assign(new Error("analysis_eraser_credentials_missing"), { code: "analysis_eraser_credentials_missing" });
    return makeEraser({
      bucket: inputs.bucket,
      region: inputs.region,
      ...(inputs.endpoint ? { endpoint: inputs.endpoint } : {}),
      credentials: await inputs.credentials(),
    });
  });
  return {
    config: analysisConfig(env),
    db: inputs.db,
    store: inputs.store,
    ...(inputs.storageNamespace ? { storageNamespace: inputs.storageNamespace } : {}),
    canonical: {
      store: inputs.store,
      provider: inputs.provider ?? "s3",
      bucket: inputs.bucket,
      prefix: { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: inputs.keyPrefix },
      readerMaxRuleset: inputs.readerMaxRuleset,
      decompress: (bytes, maxBytes) => new Uint8Array(zstdDecompressSync(bytes, { maxOutputLength: maxBytes })),
    },
    transport,
    ...(overlap ? { overlap } : {}),
    ...(approvalPreferencesPlugin ? { approvalPreferencesPlugin } : {}),
    // SUMMARY_DECISION_RECORDS_ENABLED is the outer gate (decisions, unchanged); SESSION_INTEL_CLAIMS_ENABLED
    // inside it adds the claims port (claims.ts) next to it.
    ...(decisionRecordsEnabled(env)
      ? (() => {
          const decisions = postgresDecisionRecordsSink(inputs.db, inputs.markAdvisorDirty);
          const claims = sessionIntelClaimsEnabled(env)
            ? postgresClaimsPort(inputs.db, sessionIntelControls(inputs.db), inputs.markAdvisorDirty)
            : undefined;
          return relayfactsPluginEnabled(env)
            ? {
                relayfactsPlugin: relayfactsPluginRuntime({
                  decisions,
                  ...(claims ? { claims } : {}),
                  ...(inputs.pluginPolicy ? { policy: inputs.pluginPolicy } : {}),
                }),
              }
            : { decisionRecords: decisions, ...(claims ? { claims } : {}) };
        })()
      : {}),
    // The claims kill switch's worker side, whenever analysis runs, whatever the claims flags say: a job the
    // claims scheduler enqueued is failed as claims_control_off while its workspace control is off. Without
    // migration 062180 (42883) every job runs; user-requested jobs always run (claims-scheduler.ts).
    scheduledJobGate,
    transact: inputs.transact,
    // The bucket is versioned: the sweeper erases, by exact version id and in resumable strict
    // pages, every version of a ticketed result key that no published job owns.
    // Built per call so each step signs with the current credentials.
    eraser: {
      eraseStep: async (prefix, opts) => (await eraser()).eraseStep(prefix, opts),
      verifyErased: async (prefix, opts) => (await eraser()).verifyErased(prefix, opts),
    },
  };
}
