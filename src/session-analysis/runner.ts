/**
 * SERVICE=session-analysis (docker/entrypoint.sh): the session-analysis job processor as a
 * long-running container, so it can run on EKS next to ingest-edge instead of the session-pipeline
 * Lambda's `{"sessionAnalysis": true}` schedule. DEFAULT OFF. It runs the Lambda's exact path:
 * worker.ts analysisTick over deps from runtime-deps.ts analysisTickDeps (the builder the Lambda
 * uses too). Contract, IAM and chart values: docs/session-analysis-runner.md.
 *
 *   SESSION_ANALYSIS_ENABLED          exactly "true" runs; unset, "" or "false" is dormant (it reads only
 *                                     WORKER_HEALTH_PORT: no other setting, scrub engine, credential,
 *                                     database or store work; probes 200 enabled:false; SIGTERM exits 0);
 *                                     anything else refuses startup (exit 2)
 *   SESSION_ANALYSIS_TICK_MS          wait between ticks, 1000..600000, default 30000
 *   SESSION_ANALYSIS_BATCH            jobs per tick, 1..20 (no leading zero), default 2; refused here
 *                                     unless worker.ts analysisConfig reads the very same value
 *   SESSION_ANALYSIS_OPENAI_API_KEY_FILE | SESSION_ANALYSIS_OPENAI_API_KEY
 *                                     the model key, exactly one source (a mounted Secret file is the
 *                                     intended one); a key ending "-disabled" means no model (the tick
 *                                     claims nothing), as session-brief/config.ts modelKey
 *   SESSION_ANALYSIS_DATABASE_URL_FILE | SESSION_ANALYSIS_DATABASE_URL
 *                                     HoopDb as the worker role (service_role or the configured runtime
 *                                     role: migration 20261105046000's caller pin), exactly one source;
 *                                     TLS from SESSION_POSTGRES_TLS_PROFILE (postgres-tls.ts)
 *   SESSION_ANALYSIS_PG_POOL_MAX      1..16, default 4 (the Lambda's HOOPDB_POOL_MAX default)
 *   SESSION_ANALYSIS_S3_BUCKET        the pipeline (canonical) bucket
 *   SESSION_ANALYSIS_S3_REGION        that bucket's region (the signing region), required: never the
 *                                     cluster's AWS_REGION by default, which may differ
 *   SESSION_ANALYSIS_S3_CREDENTIALS   "podIdentity" (default; src/shared/locker.ts podIdentityCredentials),
 *                                     "role" (AWS_ACCESS_KEY_ID/SECRET/SESSION_TOKEN from the env) or "static"
 *                                     (SESSION_ANALYSIS_S3_ACCESS_KEY_ID[_FILE] and _SECRET_ACCESS_KEY[_FILE],
 *                                     optional _SESSION_TOKEN[_FILE]: exactly one source each, read as secrets)
 *   SESSION_ANALYSIS_S3_ENDPOINT      optional bare origin of an S3-compatible store (MinIO), path-style for the
 *                                     store and the sweeper's eraser alike; https, loopback http, or an in-cluster
 *                                     Service name with ALLOW_IN_CLUSTER_HTTP=true (destination-url.ts). Unset is
 *                                     AWS S3 in SESSION_ANALYSIS_S3_REGION (the hosted default, unchanged)
 *   SESSION_ANALYSIS_S3_VERSIONING_CHECK  unset: the startup GetBucketVersioning check (bucket-versioning.ts) runs
 *                                     when an endpoint or static keys are set, and not on the hosted default;
 *                                     "true" forces it. A bucket that is not versioned refuses startup
 *   LOCKER_PROVIDER                   unset or "s3": the S3 settings above. "azure": Azure Blob (below). gcs and fs refuse
 *                                     (provider_unsupported); any other value refuses (provider_invalid)
 *   LOCKER_PROVIDER=azure only (every SESSION_ANALYSIS_S3_* setting must then be unset: azure_s3_settings_conflict):
 *     SESSION_ANALYSIS_AZURE_ACCOUNT  the storage account, 3-24 lowercase letters or digits
 *     SESSION_ANALYSIS_AZURE_CONTAINER the container (the canonical pointers' bucket), an Azure container name
 *     SESSION_ANALYSIS_AZURE_ENDPOINT optional blob endpoint (Azurite: http://127.0.0.1:10000/<account>); the shared
 *                                     destination policy as for the S3 endpoint; path empty or exactly /<account>.
 *                                     Unset: https://<account>.blob.core.windows.net
 *     SESSION_ANALYSIS_AZURE_ACCOUNT_KEY_FILE  the Shared Key, from a mounted Secret file ONLY (the plaintext variable
 *                                     refuses: azure_account_key_plaintext). No SAS, no Entra (later slices)
 *     Startup always runs the data-plane versioning probe (blob-versioning.ts): a probe put must answer a version id
 *     and then erase and verify through the strict Azure eraser, or startup refuses
 *   PIPELINE_KEY_PREFIX, PIPELINE_ORG_FROM_PREFIX=true, READER_MAX_RULESET   as the Lambda reads them
 *   WORKER_HEALTH_PORT                probe port, default 8081
 *   SESSION_ANALYSIS_ASSUME_NO_LEGACY_TURNS, SESSION_ANALYSIS_CUTOVER_PROOF,
 *   SUMMARY_DECISION_RECORDS_ENABLED  passed through unchanged to the shared code that reads them
 *                                     (the first must stay unset; "true"/"false"/unset only)
 *   SESSION_INTEL_CLAIMS_SCHEDULER_ENABLED and its tuning (claims-scheduler.ts): the live claims scheduler side
 *                                     tick, only with every gate exactly "true" and a model configured; off, the
 *                                     tick is the analysis tick itself
 *
 * Probes: GET /healthz 200 {"ok":true,"enabled":true,"reason":"starting"|"ok"} while a tick ended (or
 * the service started) within tickMs + batch x lease + 60 s and fewer than 5 ticks failed in a row,
 * else 503 loop_stalled / tick_failing. GET /readyz 200 after the first good tick, 503 starting before.
 * SIGTERM/SIGINT: no further job is claimed; the job in flight finishes (its lease is 600 s; a pod
 * killed earlier leaves it to lease expiry, as a Lambda timeout does), then the pool closes and the
 * process exits 0. A second signal is logged and ignored (the drain goes on); the third exits 143 at
 * once. The scrub engine (SCRUB_ENGINE, READER_MAX_RULESET) is selected only once enabled, after the
 * config is validated; its failure is a refusal (exit 2). Logs: codes and counts only (src/shared/log.ts allowlist); no key, URL, bucket or id.
 */
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { createS3Store, type ObjectStore } from "../../packages/object-store/src/index.ts";
import { createAzureBlobStore, type AzureAuth, type AzureBlobConfig } from "../../packages/object-store/src/azure.ts";
import { azureStorageSelfCheck, selfCheckRefusalKind, versionEraseRefusedSentence } from "../shared/azure-self-check.ts";
import { azureAccountKey, azureBlobSettings, azurePrefixedCredential, azureNoRedirectFetch, envSecret, type AzureBlobSettings } from "../shared/azure-blob-settings.ts";
import type { AzureCredentialSource } from "../shared/azure-credential.ts";
import { createAzureBlobEraser, type AzureBlobEraserConfig } from "../migration/azure-blob-erasure/eraser.ts";
import { probeBlobVersioning, runnerProbePrefix, type BlobVersioningCheck, type BlobVersioningVerdict } from "./blob-versioning.ts";
import { cachedProvider } from "../../packages/object-store/src/core.ts";
import type { AwsCredentials } from "../../packages/object-store/src/sigv4.ts";
import { readerMaxRuleset } from "../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts";
import type { PagedEraser, S3EraserConfig } from "../migration/neon-s3-erasure/eraser.ts";
import { lambdaCredentials } from "../session-pipeline/aws-json.ts";
import { supabasePool, transaction } from "../session-pipeline/lambda.ts";
import { advisorTriggersEnabled, postgresAdvisorDirtyMarker } from "../shared/advisor-dirty-marker.ts";
import { modelKey } from "../session-brief/config.ts";
import { assertDestinationUrl, destinationPolicy } from "../shared/destination-url.ts";
import { azureStorageNamespace } from "../shared/storage-namespace.ts";
import { readBucketVersioning, type BucketVersioningCheck, type BucketVersioningVerdict } from "./bucket-versioning.ts";
import { podIdentityCredentials, trustedCredentialsUri } from "../shared/locker.ts";
import { postgresConnectionString, postgresTlsOptions } from "../shared/postgres-tls.ts";
import { sessionIntelControls } from "../shared/session-intel-controls.ts";
import { claimsSchedulerEnabled, claimsSchedulerSettings, claimsSchedulerTick, withClaimsScheduler } from "./claims-scheduler.ts";
import type { HoopDb } from "../shared/db.ts";
import { errorFields, log } from "../shared/log.ts";
import { initScrubEngine } from "../../packages/pipeline/src/lib/scrub-engine/index.ts";
import { analysisConfig, analysisTick } from "./worker.ts";
import { analysisTickDeps, type AnalysisTickDeps } from "./runtime-deps.ts";
import { ANALYSIS_LEASE_SECONDS } from "./processor.ts";

export const RUNNER_ENABLE_FLAG = "SESSION_ANALYSIS_ENABLED";
const STAGE = "session-analysis";
/** Consecutive failed ticks before /healthz turns 503 (the worker runtime's default). */
export const RUNNER_MAX_TICK_FAILURES = 5;
const STALL_MARGIN_MS = 60_000;

/** A refused configuration: exit 2, do not retry unchanged. `message` is a fixed code. */
export class AnalysisRunnerRefused extends Error {
  readonly code: string;
  constructor(code: string) {
    super(code);
    this.name = "AnalysisRunnerRefused";
    this.code = code;
  }
}
const refuse = (code: string): never => { throw new AnalysisRunnerRefused(code); };

/** Exactly "true" runs; unset, "" or "false" is dormant; anything else refuses (a typo never means either). */
export function analysisRunnerEnabled(env: NodeJS.ProcessEnv): boolean {
  const raw = env[RUNNER_ENABLE_FLAG];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  return refuse("flag_invalid");
}

/** "sharedKey": LOCKER_PROVIDER=azure (the account key file); never an S3 credentials source. */
export type RunnerCredentialMode = "podIdentity" | "role" | "static" | "sharedKey";

/** LOCKER_PROVIDER=azure's store settings (no secret): the shared parser's result (src/shared/azure-blob-settings.ts). */
export type RunnerAzureConfig = AzureBlobSettings;

export interface AnalysisRunnerConfig {
  tickMs: number;
  batch: number;
  poolMax: number;
  bucket: string;
  region: string;
  keyPrefix: string;
  readerMaxRuleset?: number;
  credentials: RunnerCredentialMode;
  /** SESSION_ANALYSIS_S3_ENDPOINT's origin (an S3-compatible store, path-style). Absent: AWS S3 (hosted). */
  endpoint?: string;
  /** The startup versioning check runs. Absent on the hosted default (no endpoint, no static keys). */
  versioningCheck?: true;
  /** LOCKER_PROVIDER=azure only (then bucket is the container, region is "" and credentials "sharedKey"). */
  azure?: RunnerAzureConfig;
  /** SESSION_ANALYSIS_ASSUME_NO_LEGACY_TURNS=true was passed through (it must stay unset). */
  assumeNoLegacyTurns: boolean;
  /** SESSION_ANALYSIS_CUTOVER_PROOF is set (passed through; its value is never read here). */
  cutoverProof: boolean;
}

const int = (value: string | undefined, dflt: number, min: number, max: number, code: string): number => {
  const raw = value?.trim();
  if (raw === undefined || raw === "") return dflt;
  // No sign, no leading zero, no exponent: the decimal written is the value used.
  if (!/^[1-9]\d{0,8}$/.test(raw)) return refuse(code);
  const n = Number(raw);
  return n >= min && n <= max ? n : refuse(code);
};

export function healthPort(env: NodeJS.ProcessEnv): number {
  return int(env.WORKER_HEALTH_PORT?.trim(), 8081, 1, 65_535, "health_port_invalid");
}

const STATIC_KEY_VARS = ["SESSION_ANALYSIS_S3_ACCESS_KEY_ID", "SESSION_ANALYSIS_S3_SECRET_ACCESS_KEY", "SESSION_ANALYSIS_S3_SESSION_TOKEN"] as const;

/** Mirrors locker-selection.ts: GCS is its own adapter, never S3 with HMAC keys. */
const GCS_API_HOST = /^(?:storage\.googleapis\.com|.+\.storage\.googleapis\.com|storage\.google\.com)$/;

/**
 * The S3 store's provider and endpoint (unset LOCKER_PROVIDER or "s3"; azure is analysisRunnerConfig's own
 * branch, runnerAzureConfig). gcs and fs refuse until their versioned erasers exist. The endpoint follows the
 * shared destination policy (destination-url.ts), the same rule the publisher and the erase job use;
 * ALLOW_IN_CLUSTER_HTTP is read only when an endpoint is set, so the hosted default reads nothing new.
 */
function runnerEndpoint(env: NodeJS.ProcessEnv): string | undefined {
  const provider = env.LOCKER_PROVIDER?.trim() ?? "";
  if (provider === "gcs" || provider === "fs") refuse("provider_unsupported");
  if (provider !== "" && provider !== "s3") refuse("provider_invalid");
  const raw = env.SESSION_ANALYSIS_S3_ENDPOINT;
  if (raw === undefined || raw === "") return undefined;
  let policy: ReturnType<typeof destinationPolicy>;
  try { policy = destinationPolicy(env); } catch { return refuse("allow_in_cluster_http_invalid"); }
  let url: URL;
  try { url = assertDestinationUrl("SESSION_ANALYSIS_S3_ENDPOINT", raw, policy, { allowPath: false }); } catch { return refuse("endpoint_invalid"); }
  // Any case, and one trailing dot (an equally valid spelling of the same host).
  if (GCS_API_HOST.test(url.hostname.toLowerCase().replace(/\.$/, ""))) refuse("provider_unsupported");
  return url.origin;
}

const AZURE_CONFLICTING_S3_VARS = [
  "SESSION_ANALYSIS_S3_BUCKET", "SESSION_ANALYSIS_S3_REGION", "SESSION_ANALYSIS_S3_ENDPOINT", "SESSION_ANALYSIS_S3_CREDENTIALS",
  "SESSION_ANALYSIS_S3_VERSIONING_CHECK", ...STATIC_KEY_VARS, ...STATIC_KEY_VARS.map((name) => `${name}_FILE`),
] as const;

/**
 * LOCKER_PROVIDER=azure's settings: account, container and endpoint (the shared destination policy, as the S3
 * endpoint; a path only as Azurite's /<account>). The key itself is a secret (runnerAzureKey); only the presence
 * of its plaintext variable is checked here. No SESSION_ANALYSIS_S3_* setting may be set alongside.
 */
export function runnerAzureConfig(env: NodeJS.ProcessEnv): RunnerAzureConfig {
  if (AZURE_CONFLICTING_S3_VARS.some((name) => env[name] !== undefined && env[name] !== "")) refuse("azure_s3_settings_conflict");
  return azureBlobSettings(env, refuse);
}

/** Every setting of an enabled runner, validated before anything listens. Never reads a secret. */
export function analysisRunnerConfig(env: NodeJS.ProcessEnv): AnalysisRunnerConfig {
  if (env.LOCKER_PROVIDER?.trim() === "azure") return analysisRunnerConfigAzure(env);
  const bucket = env.SESSION_ANALYSIS_S3_BUCKET ?? "";
  if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(bucket)) refuse("bucket_invalid");
  const region = env.SESSION_ANALYSIS_S3_REGION ?? "";
  if (!/^[a-z]{2}(-[a-z]+)+-\d{1,2}$/.test(region)) refuse("region_invalid");
  const keyPrefix = runnerKeyPrefix(env);
  const credentials = env.SESSION_ANALYSIS_S3_CREDENTIALS || "podIdentity";
  if (credentials !== "podIdentity" && credentials !== "role" && credentials !== "static") refuse("credentials_mode_invalid");
  // Static keys are read only in "static" mode; set in any other mode they would be silently unused.
  if (credentials !== "static" && STATIC_KEY_VARS.some((name) => !!env[name] || !!env[`${name}_FILE`])) refuse("credentials_mode_conflict");
  const endpoint = runnerEndpoint(env);
  const check = env.SESSION_ANALYSIS_S3_VERSIONING_CHECK;
  if (check !== undefined && check !== "" && check !== "true") refuse("versioning_check_invalid");
  const versioningCheck = check === "true" || endpoint !== undefined || credentials === "static";
  const run = runnerProcessSettings(env);
  return {
    tickMs: run.tickMs,
    batch: run.batch,
    poolMax: run.poolMax,
    bucket,
    region,
    keyPrefix,
    ...(run.readerMaxRuleset === undefined ? {} : { readerMaxRuleset: run.readerMaxRuleset }),
    credentials: credentials as RunnerCredentialMode,
    ...(endpoint === undefined ? {} : { endpoint }),
    ...(versioningCheck ? { versioningCheck: true as const } : {}),
    assumeNoLegacyTurns: run.assumeNoLegacyTurns,
    cutoverProof: run.cutoverProof,
  };
}

/** The azure branch: its store settings (runnerAzureConfig), then the same provider-independent checks as S3. */
function analysisRunnerConfigAzure(env: NodeJS.ProcessEnv): AnalysisRunnerConfig {
  const azure = runnerAzureConfig(env);
  // Decision records (and the claims they feed) stay off on Azure until the self-host operator erase can erase
  // them there (it adopts the Azure eraser in its own slice): a rule only in a doc would fail open.
  if (env.SUMMARY_DECISION_RECORDS_ENABLED === "true") refuse("azure_decision_records_unsupported");
  const keyPrefix = runnerKeyPrefix(env);
  const run = runnerProcessSettings(env);
  return {
    tickMs: run.tickMs,
    batch: run.batch,
    poolMax: run.poolMax,
    bucket: azure.container,
    region: "",
    keyPrefix,
    ...(run.readerMaxRuleset === undefined ? {} : { readerMaxRuleset: run.readerMaxRuleset }),
    credentials: "sharedKey",
    // The data-plane probe always runs on azure (assertRunnerBlobVersioned).
    versioningCheck: true,
    azure,
    assumeNoLegacyTurns: run.assumeNoLegacyTurns,
    cutoverProof: run.cutoverProof,
  };
}

/** The org-from-prefix layout and the bare key root, as the Lambda requires them (any provider). */
function runnerKeyPrefix(env: NodeJS.ProcessEnv): string {
  if (env.PIPELINE_ORG_FROM_PREFIX !== "true") refuse("org_from_prefix_required");
  const keyPrefix = (env.PIPELINE_KEY_PREFIX ?? "").replace(/^\/+|\/+$/g, "");
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/.test(keyPrefix)) refuse("key_prefix_invalid");
  return keyPrefix;
}

/** The provider-independent process settings, checked in this order after the store settings (any provider). */
function runnerProcessSettings(env: NodeJS.ProcessEnv) {
  const assume = env.SESSION_ANALYSIS_ASSUME_NO_LEGACY_TURNS;
  if (assume !== undefined && assume !== "" && assume !== "false" && assume !== "true") refuse("assume_no_legacy_turns_invalid");
  // Strict here, and it must be exactly what worker.ts analysisConfig runs (1-20, default 2): the
  // stall window and the startup line are sized from it.
  const batch = int(env.SESSION_ANALYSIS_BATCH, 2, 1, 20, "batch_invalid");
  let config: ReturnType<typeof analysisConfig>;
  try { config = analysisConfig(env); } catch { return refuse("analysis_workspace_invalid"); }
  if (config.batch !== batch) refuse("batch_invalid");
  if (config.workspaceId && claimsSchedulerEnabled(env)) refuse("workspace_global_scheduler_conflict");
  let maximum: number | undefined;
  try { maximum = readerMaxRuleset(env); } catch { refuse("reader_max_ruleset_invalid"); }
  // TLS is validated now (a bad profile or CA is a startup refusal, not a failed first tick).
  try { postgresTlsOptions(env); } catch { refuse("postgres_tls_invalid"); }
  return {
    tickMs: int(env.SESSION_ANALYSIS_TICK_MS, 30_000, 1_000, 600_000, "tick_ms_invalid"),
    batch,
    poolMax: int(env.SESSION_ANALYSIS_PG_POOL_MAX, 4, 1, 16, "pool_max_invalid"),
    readerMaxRuleset: maximum,
    assumeNoLegacyTurns: assume === "true",
    cutoverProof: env.SESSION_ANALYSIS_CUTOVER_PROOF !== undefined && env.SESSION_ANALYSIS_CUTOVER_PROOF !== "",
  };
}

/**
 * One secret from exactly one of `<name>` or `<name>_FILE` (an absolute path to a regular file of
 * 1..65536 bytes; one trailing newline is dropped). Refusal codes name the variable, never its value.
 */
export function runnerSecret(env: NodeJS.ProcessEnv, name: string, code: string): string {
  return envSecret(env, name, code, refuse);
}

export interface RunnerSecrets {
  databaseUrl: string;
  /** null: the key says "-disabled" (no model; the tick claims nothing). */
  modelKey: string | null;
  /** SESSION_ANALYSIS_S3_CREDENTIALS=static only: the store's and the eraser's keys. */
  s3?: AwsCredentials;
  /**
   * LOCKER_PROVIDER=azure only: the resolved credential (SESSION_ANALYSIS_AZURE_AUTH, DefaultAzureCredential chain):
   * an Entra bearer from workload / managed identity, or the Shared Key behind a closure (never a field a log or JSON
   * could print).
   */
  azure?: { auth: () => AzureAuth; source: AzureCredentialSource; accountKey?: () => string };
}

export function runnerSecrets(env: NodeJS.ProcessEnv): RunnerSecrets {
  const databaseUrl = runnerSecret(env, "SESSION_ANALYSIS_DATABASE_URL", "database_url");
  try { postgresConnectionString(databaseUrl); } catch { refuse("database_url_invalid"); }
  const key = runnerSecret(env, "SESSION_ANALYSIS_OPENAI_API_KEY", "model_key");
  const s3 = env.SESSION_ANALYSIS_S3_CREDENTIALS === "static" ? runnerStaticKeys(env) : undefined;
  const azure = env.LOCKER_PROVIDER?.trim() === "azure" ? azurePrefixedCredential(env, refuse, "SESSION_ANALYSIS_AZURE") : undefined;
  return { databaseUrl, modelKey: modelKey({ OPENAI_API_KEY: key }), ...(s3 ? { s3 } : {}), ...(azure ? { azure } : {}) };
}

/**
 * The Azure Shared Key from SESSION_ANALYSIS_AZURE_ACCOUNT_KEY_FILE only (the plaintext variable refuses):
 * strict padded base64 of at least 32 bytes. Returned behind a closure.
 */
export function runnerAzureKey(env: NodeJS.ProcessEnv): { accountKey: () => string } {
  return azureAccountKey(env, refuse);
}

/** Static S3 keys (MinIO, or any S3-compatible store), each from exactly one of `<name>` or `<name>_FILE`. */
export function runnerStaticKeys(env: NodeJS.ProcessEnv): AwsCredentials {
  const accessKeyId = runnerSecret(env, "SESSION_ANALYSIS_S3_ACCESS_KEY_ID", "s3_access_key_id");
  if (!/^[A-Za-z0-9._~+=-]{3,128}$/.test(accessKeyId)) refuse("s3_access_key_id_invalid");
  const secretAccessKey = runnerSecret(env, "SESSION_ANALYSIS_S3_SECRET_ACCESS_KEY", "s3_secret_access_key");
  if (secretAccessKey.length < 8 || secretAccessKey.length > 256) refuse("s3_secret_access_key_invalid");
  const tokenSet = !!env.SESSION_ANALYSIS_S3_SESSION_TOKEN || !!env.SESSION_ANALYSIS_S3_SESSION_TOKEN_FILE;
  const sessionToken = tokenSet ? runnerSecret(env, "SESSION_ANALYSIS_S3_SESSION_TOKEN", "s3_session_token") : undefined;
  return { accessKeyId, secretAccessKey, ...(sessionToken ? { sessionToken } : {}) };
}

/**
 * The store's and eraser's credentials: Pod Identity (cached, refreshed 5 min before expiry), the env
 * role, or the static keys runnerSecrets read (a rotation needs a rollout, as for the model key).
 */
export function runnerCredentials(env: NodeJS.ProcessEnv, mode: RunnerCredentialMode, fetcher: typeof fetch = fetch, staticKeys?: AwsCredentials): () => Promise<AwsCredentials> {
  if (mode === "sharedKey") refuse("credentials_mode_invalid");
  if (mode === "static") {
    if (!staticKeys) refuse("credentials_missing");
    return async () => staticKeys!;
  }
  if (mode === "podIdentity") {
    const uri = env.AWS_CONTAINER_CREDENTIALS_FULL_URI;
    if (!uri) refuse("credentials_missing");
    if (!trustedCredentialsUri(uri!)) refuse("credentials_endpoint_untrusted");
    return cachedProvider(() => podIdentityCredentials(env, fetcher));
  }
  try { lambdaCredentials(env); } catch { refuse("credentials_missing"); }
  return async () => lambdaCredentials(env);
}

export interface RunnerPorts {
  /** Test-only ports; the process entry never takes them from input. */
  store?: (config: Parameters<typeof createS3Store>[0]) => ObjectStore;
  eraserFactory?: (config: S3EraserConfig) => PagedEraser;
  pool?: (url: string, max: number) => HoopDb;
  fetcher?: typeof fetch;
  /** The startup versioning check's reader (bucket-versioning.ts readBucketVersioning). */
  versioning?: (check: BucketVersioningCheck) => Promise<BucketVersioningVerdict>;
  /** LOCKER_PROVIDER=azure: the store, the sweeper's eraser and the startup probe (blob-versioning.ts). */
  azureStore?: (config: AzureBlobConfig) => ObjectStore;
  azureEraserFactory?: (config: AzureBlobEraserConfig) => PagedEraser;
  blobVersioning?: (check: BlobVersioningCheck) => Promise<BlobVersioningVerdict>;
}

/**
 * The one place the bucket, region, endpoint and credentials are resolved. The store, the sweeper's eraser
 * (through analysisTickDeps) and the startup versioning check are all built from this same frozen object,
 * so they cannot reach different stores or sign with different credentials. `endpoint` is present only
 * when set, so the hosted default's store and eraser configs keep exactly their previous keys.
 */
export interface RunnerS3Target {
  readonly bucket: string;
  readonly region: string;
  readonly endpoint?: string;
  readonly credentials: () => Promise<AwsCredentials>;
}

export function runnerS3Target(env: NodeJS.ProcessEnv, cfg: AnalysisRunnerConfig, secrets: Pick<RunnerSecrets, "s3">, fetcher?: typeof fetch): RunnerS3Target {
  return Object.freeze({
    bucket: cfg.bucket,
    region: cfg.region,
    ...(cfg.endpoint ? { endpoint: cfg.endpoint } : {}),
    credentials: runnerCredentials(env, cfg.credentials, fetcher, secrets.s3),
  });
}

/**
 * Refuses a bucket the sweeper cannot erase by version id: `bucket_not_versioned` (Status not Enabled),
 * `bucket_versioning_unverified` (4xx/501, an oversized body or a document outside the known shape) or
 * `bucket_versioning_redirect` (a 3xx). Transient failures throw a plain coded error (exit 1):
 * `bucket_versioning_credentials_unavailable`, `bucket_versioning_unavailable`. Runs only when cfg.versioningCheck (never on the hosted default), and
 * before the pool, the store or the eraser exists: its GET is the only store request before a refusal.
 */
export async function assertRunnerBucketVersioned(cfg: Pick<AnalysisRunnerConfig, "versioningCheck">, target: RunnerS3Target, ports: RunnerPorts = {}): Promise<void> {
  if (!cfg.versioningCheck) return;
  let credentials: AwsCredentials;
  // A credentials failure here (the Pod Identity agent not ready yet) is transient: exit 1, by code.
  try { credentials = await target.credentials(); } catch { throw Object.assign(new Error("bucket_versioning_credentials_unavailable"), { code: "bucket_versioning_credentials_unavailable" }); }
  const verdict = await (ports.versioning ?? readBucketVersioning)({
    bucket: target.bucket, region: target.region, ...(target.endpoint ? { endpoint: target.endpoint } : {}), credentials,
  });
  if (verdict === "not_versioned") refuse("bucket_not_versioned");
  if (verdict === "redirect") refuse("bucket_versioning_redirect");
  if (verdict !== "Enabled") refuse("bucket_versioning_unverified");
}

/**
 * LOCKER_PROVIDER=azure's one resolved target: the store, the sweeper's eraser and the startup probe are all
 * built from it. The key stays behind the closure (a JSON or log of the target carries no key).
 */
export interface RunnerAzureTarget {
  readonly provider: "azure";
  readonly account: string;
  readonly container: string;
  readonly endpoint?: string;
  /** The credential (Entra bearer or Shared Key), behind a closure so a JSON or log of the target never carries a key. */
  readonly auth: () => AzureAuth;
  readonly source: AzureCredentialSource;
  readonly accountKey?: () => string;
}

export function runnerAzureTarget(cfg: AnalysisRunnerConfig, secrets: Pick<RunnerSecrets, "azure">): RunnerAzureTarget {
  if (!cfg.azure || !secrets.azure) return refuse("azure_credential_missing");
  const { account, container, endpoint } = cfg.azure;
  return Object.freeze({ provider: "azure" as const, account, container, ...(endpoint ? { endpoint } : {}),
    auth: secrets.azure.auth, source: secrets.azure.source, ...(secrets.azure.accountKey ? { accountKey: secrets.azure.accountKey } : {}) });
}

/**
 * The eraser's / probe's credential: Shared Key keeps the key-reading closure (the key is never a config field);
 * an Entra identity passes its bearer auth (a token provider, no secret value).
 */
function runnerEraserCredential(target: RunnerAzureTarget): { accountKey: () => string } | { auth: AzureAuth } {
  return target.source === "shared-key" && target.accountKey ? { accountKey: target.accountKey } : { auth: target.auth() };
}

const transient = (code: string) => Object.assign(new Error(code), { code });

/**
 * LOCKER_PROVIDER=azure, before the pool, the store or anything listens: the data-plane versioning probe
 * (blob-versioning.ts) under <PIPELINE_KEY_PREFIX>/.runner-probe/session-analysis/. Refusals (exit 2):
 * blob_not_versioned, blob_versioning_unverified, blob_versioning_redirect, blob_soft_delete_retained,
 * blob_permanent_delete_forbidden, blob_auth_refused, blob_container_missing. Only a transient failure
 * (5xx, network, timeout) throws blob_versioning_unavailable (exit 1).
 */
export async function assertRunnerBlobVersioned(cfg: Pick<AnalysisRunnerConfig, "keyPrefix">, target: RunnerAzureTarget, ports: RunnerPorts = {}): Promise<void> {
  let verdict: BlobVersioningVerdict;
  try {
    verdict = await (ports.blobVersioning ?? probeBlobVersioning)({
      account: target.account, container: target.container, ...(target.endpoint ? { endpoint: target.endpoint } : {}),
      ...runnerEraserCredential(target), prefix: runnerProbePrefix(cfg.keyPrefix),
      ...(ports.fetcher ? { fetch: ports.fetcher } : {}),
      ...(ports.azureEraserFactory ? { eraserFactory: ports.azureEraserFactory } : {}),
    });
  } catch (error) {
    // Only the probe's own transient code retries (exit 1); any other failure cannot be fixed by a restart.
    if ((error as { code?: string })?.code === "blob_versioning_unavailable") throw transient("blob_versioning_unavailable");
    return refuse("blob_versioning_unverified");
  }
  if (verdict === "Enabled") return;
  if (verdict === "not_versioned") refuse("blob_not_versioned");
  if (verdict === "redirect") refuse("blob_versioning_redirect");
  if (verdict === "soft_delete_retained") refuse("blob_soft_delete_retained");
  if (verdict === "permanent_delete_forbidden") refuse("blob_permanent_delete_forbidden");
  if (verdict === "auth_refused") {
    // The self-check (list + read) passed, so the identity authenticates: version erase is what was refused.
    console.error(versionEraseRefusedSentence(target.account, target.container));
    refuse("blob_auth_refused");
  }
  if (verdict === "container_missing") refuse("blob_container_missing");
  refuse("blob_versioning_unverified");
}

/** The startup self-check on the runner's container, under <keyPrefix>/.self-check/session-analysis/. */
export async function runnerAzureSelfCheck(env: NodeJS.ProcessEnv, cfg: AnalysisRunnerConfig, target: RunnerAzureTarget, ports: RunnerPorts = {}): Promise<void> {
  const { account, container } = target;
  const endpoint = target.endpoint ? { endpoint: target.endpoint } : {};
  const store = (ports.azureStore ?? ((c: AzureBlobConfig) => createAzureBlobStore(c) as unknown as ObjectStore))({
    account, container, ...endpoint, auth: target.auth(), fetch: azureNoRedirectFetch(ports.fetcher),
  });
  try {
    await azureStorageSelfCheck({ store, account, container, ...endpoint, source: target.source, keyRoot: cfg.keyPrefix,
      service: "session-analysis", access: "read-write", operations: "list-read", probePrefix: runnerProbePrefix(cfg.keyPrefix), deletesVersions: true, env });
  } catch (error) {
    // The sentence is already on stderr; the exit contract stays the probe's (2: refused, do not retry; 1: retry).
    const kind = selfCheckRefusalKind(error);
    if (kind) refuse(kind === "container_missing" ? "blob_container_missing" : "blob_auth_refused");
    throw error;
  }
}

/** LOCKER_PROVIDER=azure's analysisTick deps: the same builder over the Azure store and the strict Azure eraser. */
export function runnerAzureAnalysisDeps(env: NodeJS.ProcessEnv, cfg: AnalysisRunnerConfig, secrets: RunnerSecrets, ports: RunnerPorts = {},
  target: RunnerAzureTarget = runnerAzureTarget(cfg, secrets)): { deps: AnalysisTickDeps; db: HoopDb; target: RunnerAzureTarget } {
  const db = (ports.pool ?? ((url, max) => supabasePool(url, max, postgresTlsOptions(env))))(secrets.databaseUrl, cfg.poolMax);
  const { account, container } = target;
  const endpoint = target.endpoint ? { endpoint: target.endpoint } : {};
  const store = (ports.azureStore ?? ((c: AzureBlobConfig) => createAzureBlobStore(c) as unknown as ObjectStore))({
    account, container, ...endpoint, auth: target.auth(),
    // Shared Key signed requests never follow a redirect (the eraser and the probe enforce the same).
    fetch: azureNoRedirectFetch(ports.fetcher),
    // The exact version a result put created (x-ms-version-id): the sweeper keeps exactly that one. Only this
    // store turns it on; every other Azure store keeps its ETag-only versions.
    versionIds: true,
  });
  const makeEraser = ports.azureEraserFactory ?? createAzureBlobEraser;
  const deps = analysisTickDeps({
    db,
    ...(advisorTriggersEnabled(env) ? { markAdvisorDirty: postgresAdvisorDirtyMarker(secrets.databaseUrl, postgresTlsOptions(env)) } : {}),
    transact: (work) => transaction(db, work),
    store,
    provider: "azure",
    // The pointers' physical namespace: this container under this account and endpoint, at the writer key root.
    storageNamespace: azureStorageNamespace({ account, container, ...endpoint }, cfg.keyPrefix, destinationPolicy(env)),
    bucket: container,
    region: "",
    keyPrefix: cfg.keyPrefix,
    readerMaxRuleset: cfg.readerMaxRuleset,
    modelKey: secrets.modelKey,
    pagedEraser: () => makeEraser({ account, container, ...endpoint, ...runnerEraserCredential(target), ...(ports.fetcher ? { fetch: ports.fetcher } : {}) }),
    env,
  });
  return { deps, db, target };
}

/** The runner's analysisTick deps: the Lambda's builder over this pod's pool and its one resolved S3 target. */
export function runnerAnalysisDeps(env: NodeJS.ProcessEnv, cfg: AnalysisRunnerConfig, secrets: RunnerSecrets, ports: RunnerPorts = {},
  target: RunnerS3Target = runnerS3Target(env, cfg, secrets, ports.fetcher)): { deps: AnalysisTickDeps; db: HoopDb; target: RunnerS3Target } {
  const db = (ports.pool ?? ((url, max) => supabasePool(url, max, postgresTlsOptions(env))))(secrets.databaseUrl, cfg.poolMax);
  const { bucket, region, credentials } = target;
  const endpoint = target.endpoint ? { endpoint: target.endpoint } : {};
  const store = (ports.store ?? createS3Store)({ bucket, region, ...endpoint, credentials }) as unknown as ObjectStore;
  const deps = analysisTickDeps({
    db,
    ...(advisorTriggersEnabled(env) ? { markAdvisorDirty: postgresAdvisorDirtyMarker(secrets.databaseUrl, postgresTlsOptions(env)) } : {}),
    transact: (work) => transaction(db, work),
    store,
    bucket,
    region,
    ...endpoint,
    keyPrefix: cfg.keyPrefix,
    readerMaxRuleset: cfg.readerMaxRuleset,
    modelKey: secrets.modelKey,
    credentials,
    env,
    ...(ports.eraserFactory ? { eraserFactory: ports.eraserFactory } : {}),
  });
  return { deps, db, target };
}

export interface RunnerHealthState {
  enabled: boolean;
  /** Epoch ms of service start or the end of the last tick (good or failed). */
  lastProgressAt: number;
  ticks: number;
  consecutiveFailures: number;
}

export function runnerLiveness(s: RunnerHealthState, now: number, maxAgeMs: number) {
  if (!s.enabled) return { ok: true, enabled: false };
  if (s.consecutiveFailures >= RUNNER_MAX_TICK_FAILURES) return { ok: false, enabled: true, reason: "tick_failing" };
  if (now - s.lastProgressAt > maxAgeMs) return { ok: false, enabled: true, reason: "loop_stalled" };
  return { ok: true, enabled: true, reason: s.ticks > 0 ? "ok" : "starting" };
}

export function runnerReadiness(s: RunnerHealthState) {
  if (!s.enabled) return { ok: true, enabled: false };
  return s.ticks > 0 ? { ok: true, enabled: true } : { ok: false, enabled: true, reason: "starting" };
}

/** A tick may legitimately run `batch` jobs of up to one lease each before it reports progress. */
export function runnerMaxTickAgeMs(cfg: Pick<AnalysisRunnerConfig, "tickMs" | "batch">): number {
  return cfg.tickMs + cfg.batch * ANALYSIS_LEASE_SECONDS * 1000 + STALL_MARGIN_MS;
}

export function runnerHealthServer(s: RunnerHealthState, maxAgeMs: number, now: () => number = Date.now): Server {
  return createServer((req, res) => {
    const path = (req.url ?? "").split("?")[0];
    if (path !== "/healthz" && path !== "/readyz") return void res.writeHead(404).end();
    if (req.method !== "GET" && req.method !== "HEAD") return void res.writeHead(405, { allow: "GET" }).end();
    const v = path === "/healthz" ? runnerLiveness(s, now(), maxAgeMs) : runnerReadiness(s);
    res.writeHead(v.ok ? 200 : 503, { "content-type": "application/json" });
    res.end(req.method === "HEAD" ? undefined : JSON.stringify(v));
  });
}

export type AnalysisTickFn = () => Promise<Record<string, number>>;

/**
 * The loop: one tick, then wait `tickMs` (cut short by the signal), until the signal aborts. A tick
 * that throws is logged by code and counted; the loop goes on (liveness reports a failing streak).
 * A tick in flight when the signal aborts runs to its end (its in-flight job finishes; the tick
 * claims no further job because analysisTick checks `stopping` before each claim).
 */
export async function runAnalysisLoop(io: {
  tick: AnalysisTickFn;
  tickMs: number;
  signal: AbortSignal;
  state: RunnerHealthState;
  now?: () => number;
  sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
}): Promise<void> {
  const now = io.now ?? Date.now;
  const sleep = io.sleep ?? (async (ms: number, signal: AbortSignal) => {
    try { await delay(ms, undefined, { signal }); } catch (error) { if (!signal.aborted) throw error; }
  });
  while (!io.signal.aborted) {
    const started = now();
    try {
      const counts = await io.tick();
      io.state.ticks += 1;
      io.state.consecutiveFailures = 0;
      log.info("session analysis tick", {
        stage: STAGE,
        count: counts.completed ?? 0,
        failed: counts.failed ?? 0,
        skipped: counts["lease-lost"] ?? 0,
        deleted: counts.swept ?? 0,
        retried: counts.sweep_failed ?? 0,
        duration_ms: now() - started,
      });
    } catch (error) {
      io.state.consecutiveFailures += 1;
      log.error("session analysis tick failed", { stage: STAGE, ...errorFields(error), count: io.state.consecutiveFailures, duration_ms: now() - started });
    }
    io.state.lastProgressAt = now();
    if (io.signal.aborted) break;
    await sleep(io.tickMs, io.signal);
  }
}

export interface AnalysisRunnerOptions {
  host?: string;
  port?: number;
  /** Aborting it stops the service as SIGTERM does (tests). */
  signal?: AbortSignal;
  now?: () => number;
  onListening?: (port: number) => void;
  ports?: RunnerPorts;
  /** Replaces the scrub engine selection (tests). Runs only when enabled, after config validation. */
  scrubInit?: () => Promise<unknown>;
  /** Replaces the hard exit on the third stop signal (tests). */
  hardExit?: (code: number) => void;
  /** Replaces the real tick built from the deps (tests). Receives the drain check. */
  tick?: (stopping: () => boolean) => AnalysisTickFn;
}

/** Resolves when the service stops cleanly; rejects (AnalysisRunnerRefused: exit 2) on a refused config. */
export async function analysisRunnerService(env: NodeJS.ProcessEnv = process.env, options: AnalysisRunnerOptions = {}):
  Promise<{ enabled: boolean; ticks: number }> {
  const now = options.now ?? Date.now;
  const port = healthPort(env);
  const enabled = analysisRunnerEnabled(env);
  // Enabled: every setting and both secrets are validated before anything listens.
  const cfg = enabled ? analysisRunnerConfig(env) : undefined;
  const secrets = enabled && !options.tick ? runnerSecrets(env) : undefined;
  // SCRUB_ENGINE selection, only for an enabled runner and after READER_MAX_RULESET was refused by code above.
  if (cfg) {
    try { await (options.scrubInit ?? initScrubEngine)(); } catch { refuse("scrub_engine_invalid"); }
  }
  const state: RunnerHealthState = { enabled, lastProgressAt: now(), ticks: 0, consecutiveFailures: 0 };
  const stop = new AbortController();
  // Every stop signal is handled, so a second one never kills the job in flight; the third exits now.
  let signals = 0;
  const onSignal = () => {
    signals += 1;
    if (signals === 2) log.warn("session analysis runner draining", { stage: STAGE, reason: "signal_repeated", count: signals });
    if (signals >= 3) {
      log.error("session analysis runner hard stop", { stage: STAGE, reason: "signal_repeated", count: signals });
      (options.hardExit ?? ((c: number) => process.exit(c)))(143);
    }
    stop.abort();
  };
  const onAbort = () => stop.abort();
  process.on("SIGTERM", onSignal);
  process.on("SIGINT", onSignal);
  if (options.signal) {
    if (options.signal.aborted) stop.abort();
    else options.signal.addEventListener("abort", onAbort, { once: true });
  }
  let db: HoopDb | undefined;
  const server = runnerHealthServer(state, cfg ? runnerMaxTickAgeMs(cfg) : 0, now);
  try {
    let tick: AnalysisTickFn | undefined;
    const stopping = () => stop.signal.aborted;
    if (cfg && options.tick) tick = options.tick(stopping);
    else if (cfg && secrets) {
      // Before the pool, the store or anything listening: a bucket the sweeper cannot erase by version id
      // is a refusal, and the versioning GET is the only store request made before it.
      let built: { deps: AnalysisTickDeps; db: HoopDb };
      if (cfg.azure) {
        const target = runnerAzureTarget(cfg, secrets);
        // First a read-only self-check (list + read) with this credential: a Shared-Key-disabled account, a missing
        // Storage Blob Data Contributor role or an unreachable private endpoint is one plain-English refusal here,
        // not a probe verdict code. The versioning probe then proves write and version-delete.
        // (An injected probe port is a verdict-mapping test: no self-check against its fake.)
        if (!options.ports?.blobVersioning) await runnerAzureSelfCheck(env, cfg, target, options.ports);
        await assertRunnerBlobVersioned(cfg, target, options.ports);
        built = runnerAzureAnalysisDeps(env, cfg, secrets, options.ports, target);
      } else {
        const target = runnerS3Target(env, cfg, secrets, options.ports?.fetcher);
        await assertRunnerBucketVersioned(cfg, target, options.ports);
        built = runnerAnalysisDeps(env, cfg, secrets, options.ports, target);
      }
      db = built.db;
      tick = runnerTick(env, analysisTick({ ...built.deps, stopping }), built.db, secrets.modelKey !== null, now);
    }
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(options.port ?? port, options.host ?? "0.0.0.0", () => { server.off("error", reject); resolve(); });
    });
    const bound = (server.address() as AddressInfo).port;
    log.info("session analysis runner", {
      stage: STAGE,
      ok: enabled,
      port: bound,
      state: enabled ? "enabled" : "dormant",
      ...(cfg ? { status: secrets && !secrets.modelKey ? "model_not_configured" : "model_configured", count: cfg.batch } : {}),
      ...(cfg?.assumeNoLegacyTurns ? { reason: "assume_no_legacy_turns" } : {}),
    });
    options.onListening?.(bound);
    if (!tick || !cfg) {
      await new Promise<void>((resolve) => (stop.signal.aborted ? resolve() : stop.signal.addEventListener("abort", () => resolve(), { once: true })));
      return { enabled: false, ticks: 0 };
    }
    await runAnalysisLoop({ tick, tickMs: cfg.tickMs, signal: stop.signal, state, now });
    log.info("session analysis runner stopped", { stage: STAGE, ok: true, count: state.ticks });
    return { enabled: true, ticks: state.ticks };
  } finally {
    stop.abort();
    process.removeListener("SIGTERM", onSignal);
    process.removeListener("SIGINT", onSignal);
    options.signal?.removeEventListener("abort", onAbort);
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections?.(); });
    await db?.end?.().catch(() => {});
  }
}

/**
 * The runner's tick: the analysis tick, with the claims scheduler side tick (claims-scheduler.ts) around it
 * only when every gate is exactly "true" and a model is configured. Otherwise the analysis tick itself.
 */
export function runnerTick(env: NodeJS.ProcessEnv, tick: AnalysisTickFn, db: HoopDb, model: boolean, now: () => number = Date.now): AnalysisTickFn {
  if (!model || !claimsSchedulerEnabled(env)) return tick;
  if (analysisConfig(env).workspaceId) refuse("workspace_global_scheduler_conflict");
  const settings = claimsSchedulerSettings(env);
  const controls = sessionIntelControls(db);
  return withClaimsScheduler(tick, {
    run: () => claimsSchedulerTick({ db, controls, settings }),
    intervalMs: settings.intervalSeconds * 1000,
    now,
  });
}

/** The startup failure line's fields: the stage and the error's code only (log.ts allowlist), never its text. */
export function runnerFailureFields(error: unknown): Record<string, unknown> {
  return { stage: STAGE, ...errorFields(error), ok: false };
}

/** 2: refused configuration (do not retry unchanged); 1: any other startup failure. */
export function runnerExitCode(error: unknown): 1 | 2 {
  return error instanceof AnalysisRunnerRefused ? 2 : 1;
}

if (import.meta.main)
  analysisRunnerService()
    .then(() => process.exit(0))
    .catch((error) => {
      log.error("session analysis runner refused", runnerFailureFields(error));
      process.exit(runnerExitCode(error));
    });
