/**
 * Cloudflare Worker entry for the session ingest (no Lambda on the request
 * path). stacks/cloudflare/session-ingest.ts, docs/session-ingest-design.md.
 *
 *   relayhistory Worker (history.agentrelay.com, per-org DELIVERY_FORWARD)
 *     --service binding DELIVERY_INGEST--> fetch(): POST /v1/delivery/batches
 *         -> Supabase (Hyperdrive, role bulls96_session_ingest): claim / slot / commit
 *         -> S3 (srv-writer key, SigV4, SSE-KMS): chunks, manifests, pointers or a staged batch
 *         -> NEON_REPLICA queue (optional, transition only)
 *   INGEST_FANOUT queue --> queue(): staged batches written session by session
 *
 * Bindings and settings (the stack declares them; secrets are set out of band):
 *   HYPERDRIVE                 Supabase transaction pooler as bulls96_session_ingest
 *   INGEST_FANOUT              producer + consumer (this Worker)
 *   NEON_REPLICA               optional producer: relayhistory's replica queue
 *   S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY   Secrets Store bindings (`await .get()`): the transcript
 *                              srv-writer user, set out of band from 1Password
 *   INGEST_SIGNING_KEY         Secrets Store: the HMAC key relayhistory signs each request's
 *                              identity with (shared with relayhistory's DELIVERY_INGEST_SIGNING_KEY)
 *   INGEST_S3_BUCKET, INGEST_S3_REGION, INGEST_KEY_ROOT, INGEST_KMS_KEY_ARN
 *   INGEST_MAX_PER_USER / INGEST_MAX_PER_ORG   (defaults 4 / 32)
 *   INGEST_INLINE_MAX_SESSIONS (default 40)
 *   INGEST_REPLICA_MODE        off | queue (= required) | best_effort; required needs NEON_REPLICA
 *   INGEST_BABYSITTER_RETENTION_ROUTING  unset/off (default) | on (any case): Babysitter upserts go to
 *                              retention buckets (babysitter-retention.ts); only with the replica
 *                              off, and only with INGEST_SUBREQUEST_CAP set (below)
 *   INGEST_SUBREQUEST_CAP      required for routing: this Worker's PROVEN effective subrequest cap
 *   INGEST_SUBREQUEST_REDIRECTS  worst-case redirects per S3 fetch (0..20, default 20)
 *   INGEST_STAGE_LATENCY_LOG   unset/off (default) | on (any case): one `ingest.stage_latency` line
 *                              per deliver stage { stage, outcome, duration_ms, sqlstate } (deliver.ts)
 *   INGEST_ACCEPT_GENERATIONS  buffered only, optional: "<INGEST_EXPECT_GENERATION>[,<one other>]", 1 or 2
 *                              distinct explicit hex64 generations (never a wildcard) the Worker may offer the
 *                              generation fence; the second is tried only on a 55000 refusal of the first
 *                              (docs/design/zero-503-schema-windows.md). Unset: INGEST_EXPECT_GENERATION only.
 *   INGEST_CLAIM_LOCK_BUSY     unset/off (default) | on (any case): a claim that loses its lock wait
 *                              (55P03/40P01) is a 429 delivery_busy with Retry-After 5-10 s instead of a
 *                              503 (deliver.ts ClaimLockBusy); 57014 and every other cause stay 503
 *                              (HTTP only: the admission consumer keeps its normal backoff)
 *   INGEST_CLAIM_TIMEOUT_BUSY  unset/off (default) | on (any case): a claim whose statement timed out or was
 *                              cancelled (ledger_timeout, SQLSTATE 57014 by code only; name-only client
 *                              timeouts stay 503) is the same 429 delivery_busy with Retry-After 5-10 s
 *                              instead of a 503; independent of INGEST_CLAIM_LOCK_BUSY; every other
 *                              stage and cause stays 503 (HTTP only, as above). The Cloudflare stack
 *                              renders it only from sessionIngest.claimTimeoutBusy: "on"
 *   INGEST_BUFFER_LOCK_BUSY    unset/off (default) | on (any case; buffered acceptance only): a buffer_intent /
 *                              buffer_receipt ledger call that loses its lock wait (ledger_lock_timeout,
 *                              55P03/40P01) is the same 429 delivery_busy with Retry-After 5-10 s instead of
 *                              a 503 (deliver.ts BufferLockBusy; the route line keeps the real stage); every
 *                              other stage and cause is unchanged. Rendered only from sessionIngest.bufferLockBusy: "on"
 *   INGEST_BUFFER_LOCK_RETRY   unset/off (default) | on (any case; buffered acceptance only): that same failure
 *                              re-issues the same ledger call once after a 50-250 ms jittered pause; a second
 *                              failure propagates as before (429 with INGEST_BUFFER_LOCK_BUSY, else 503).
 *                              Rendered only from sessionIngest.bufferLockRetry: "on"
 *   INGEST_LOCK_RETRY_BUDGET_MS unset/empty/0 = off (default) | an integer from LOCK_RETRY_BUDGET_MS_MIN to
 *                              LOCK_RETRY_BUDGET_MS_MAX (5050..10000; buffered acceptance only, HTTP path only):
 *                              the per-delivery budget for re-issuing a buffered claim / buffer_intent /
 *                              buffer_receipt call that failed 55P03 / 40P01 / server 57014, with jittered
 *                              exponential pauses (deliver.ts withLockRetry); supersedes INGEST_BUFFER_LOCK_RETRY.
 *                              Anything else refuses (deliver.ts lockRetryBudgetRefusal: a budget the client's
 *                              timeout or the Worker's deadline cannot hold). Rendered only from sessionIngest.lockRetryBudgetMs
 *   INGEST_INFLIGHT_LEASE      unset/empty/anything else = off (default) | observe | on (any case, trimmed): a
 *                              per-isolate in-flight lease per signed (org, workspace, user), taken on the HTTP
 *                              sync path before its first ledger call (inflight-lease.ts). observe: nothing is
 *                              refused, a delivery `on` would refuse logs one ingest.inflight_lease line. on: an
 *                              overlapping delivery batch is a 429 delivery_busy (lock tenant_inflight, Retry-After
 *                              2-10 s) before any ledger call; never a lock alert; a turns batch is tracked as in
 *                              observe, never refused. Per isolate, so partial. Not the queued ACK,
 *                              the admission consumer or self-host. Rendered only from sessionIngest.inflightLease
 *   INGEST_ADVERTISED_MAX_RECORDS unset (default: 500) | 1..500 strict integer: the maxRecords published on
 *                              GET /v1/delivery/limits and in receipts (advertised-limits.ts). Advertising only:
 *                              acceptance stays MAX_DELIVERY_RECORDS (500). Anything else is ignored (500 published)
 *                              and warned once per isolate, never a refusal. Rendered only from
 *                              sessionIngest.advertisedMaxRecords
 *   INGEST_CLAIM_LOCK_WAIT_MS  unset (default) | 25..2000: each claim runs in its own short transaction with
 *                              SET LOCAL lock_timeout of this many ms (ledger-sql.ts inClaimLockWait), so a
 *                              claim behind the same user's in-flight claim gives up quickly (55P03, and
 *                              with INGEST_CLAIM_LOCK_BUSY the 429) instead of waiting the role's 2 s.
 *                              Same function, input and lock order; a free lock is unchanged. The
 *                              Cloudflare stack renders it only from sessionIngest.claimLockWaitMs
 *   INGEST_ORIGIN_CLAIM_FENCE  unset/off (default) | on (any case; buffered acceptance only): the buffered claim,
 *                              stage prepare and commit call the 20261105062010 origin-scoped entry points
 *                              (ledger-sql.ts originClaimFence, docs/design/per-origin-claim-fence.md), so one
 *                              user's machines no longer serialize on the user's fence row. Same input, result and
 *                              per-user exclusions. On a database without 062010 every call falls back to the
 *                              per-user function (42883). The Cloudflare stack renders it only from
 *                              sessionIngest.originClaimFence: "on"
 *   INGEST_ASYNC_ADMISSION     unset/off (default) | on | drain: S3-first async admission
 *                              (async-admission.ts, docs/design/s3-first-async-ingest.md); on/drain need
 *                              buffered acceptance and the INGEST_ADMISSION queue (producer + consumer).
 *                              The Cloudflare stack renders this var (a buffered stage defaults to "on"
 *                              there); the runtime default stays off on purpose, so a Worker version or
 *                              self-host deployment without the var never starts admitting asynchronously
 *                              (no flip on a gradual version split, no queue it was not given).
 *   HISTORY_UPLOAD_DIRECT      unset/off (default) | allowlist | on (upload-admission.ts): serves only
 *                              GET /v1/delivery/admission?uploadKey=; allowlist reads
 *                              HISTORY_UPLOAD_DIRECT_ALLOWLIST (org:<id> / ws:<id>). An invalid value is off (logged)
 *   INGEST_SYNC_ADMISSION_FROZEN_RECEIPT  unset/off (default) | on: under frozen-supabase custody, a queued-v1
 *                              caller on the synchronous path reads the frozen legacy receipt before any claim
 *                              (app.ts acceptBatch, as the admission consumer does)
 *   INGEST_HTTP_ADMISSION_STOPPED_ORGS  unset/blank (default): none | comma-separated org ids
 *                              (http-admission-stop.ts, decision 0005): a listed org's HTTP admission (batches,
 *                              turns, recovery) is 503 delivery_unavailable with Retry-After before any ledger call;
 *                              controls, reads and the INGEST_ADMISSION consumer are unchanged. A malformed list
 *                              refuses startup (every request 503 not_configured), never off
 *   SESSIONS_NEON_EXIT         unset/false (default) | true: refuse every Neon edge at startup
 *                              (replica, NEON_REPLICA binding, a custody source other than
 *                              frozen-supabase in buffered mode); docs/neon-exit-edge-map.md
 *   ANALYTICS_SINK             unset/""/noop (default: none) | posthog (src/shared/analytics-config.ts, hosted
 *                              profile; collector and anything else = 503 not_configured, logged
 *                              missing_<variable>): one session_ingest.batch_completed per batch to
 *                              ANALYTICS_POSTHOG_HOST (default https://i.agentrelay.com) with ANALYTICS_DEPLOYMENT_ID
 *                              and the ANALYTICS_POSTHOG_KEY Secrets Store key, flushed in waitUntil. It reserves
 *                              WORKER_LIMITS.maxRequestsPerDrain (2) of INGEST_SUBREQUEST_CAP for that flush
 *
 * Until the S3 key, the KMS key ARN and Hyperdrive are present, every request
 * is 503 `not_configured` and nothing is written.
 */
import { uploadConsentEnforcement, type UploadConsentEnforcement } from "./upload-consent.ts";
import { sqlUploadConsentStore } from "./upload-consent-sql.ts";
import pg from "pg";
import type { IngestAcceptanceMode } from "./buffered-protocol.ts";
import { zstdDecompressSync } from "node:zlib";
import { createS3Store, objectKey, type ObjectStore } from "../shared/vendor.ts";
import { log } from "../shared/log.ts";
import { ScrubEngineUnavailable, initScrubEngine, type LoadScrubWasmArtifact } from "@rhc/lib/scrub-engine/index.ts";
import type { ReadBindgenArtifact } from "@rhc/lib/scrub-engine/bindgen-engine.ts";
import { dbClientErrorFields } from "./db-error-class.ts";
import { assertNoNeonEdge, neonExitProfile, NeonExitRefusal } from "../shared/neon-exit.ts";
import { createIngestApp } from "./app.ts";
import { HTTP_ADMISSION_STOPPED_BY_MARKER_VAR, httpAdmissionStoppedByMarker, httpAdmissionStoppedOrgs } from "./http-admission-stop.ts";
import { CLAIM_LOCK_WAIT_MS_MAX, CLAIM_LOCK_WAIT_MS_MIN, sqlLedger } from "./ledger-sql.ts";
import type { ReplicaMode, ReplicaSink, NeonReplicaMessage } from "./replica.ts";
import { fanout, type FanoutMessage } from "./staging.ts";
import { babysitterRoutingActive, IngestUnavailable, LOCK_RETRY_BUDGET_MS_MAX, LOCK_RETRY_BUDGET_MS_MIN, lockRetryBudgetRefusal, type StageLatencyFields } from "./deliver.ts";
import type { WriteTarget } from "./writer.ts";
import { routingFlag } from "./babysitter-retention.ts";
import { createInflightLease, inflightLeaseMode, type InflightLease, type InflightLeaseMode } from "./inflight-lease.ts";
import { parseAdvertisedMaxRecords } from "./advertised-limits.ts";
import { UPLOAD_DIRECT_ALLOWLIST_VAR, UPLOAD_DIRECT_FLAG, UPLOAD_DIRECT_OFF, uploadDirectConfig, type UploadDirectConfig } from "./upload-admission.ts";
import { asyncAdmissionMode, syncAdmissionFrozenReceiptMode, type AdmissionMessage, type AsyncAdmissionMode } from "./async-admission.ts";
import { admitMessage, type AdmissionAction } from "./admission-consumer.ts";
import { lockAlertFields } from "./app.ts";
import { sessionEraseConfig, sessionEraseEnabled, SESSION_ERASE_CONFIG_INVALID, SESSION_ERASE_FLAG_VAR, SESSION_ERASE_SECRET_PREVIOUS_VAR, SESSION_ERASE_SECRET_VAR, type SessionEraseConfig } from "./session-erase.ts";
import type { DeliverDeps } from "./deliver.ts";
import type { AnalyticsPort } from "../shared/analytics.ts";
import { WORKER_LIMITS } from "../shared/analytics-export.ts";
import { ingestLedgerMode, s3ControlMirror } from "./ledger-s3.ts";
import { AnalyticsConfigError, analyticsConfig, analyticsCounterFields, createAnalyticsSink, type AnalyticsConfig } from "../shared/analytics-config.ts";
import { SemanticPostgresExecutor } from "../search-features/semantic-copy-postgres.ts";
import { drainDirectTurnFences } from "./direct-turns-fanout.ts";
import { directTurnsRuntime } from "./direct-turns-runtime.ts";
import { DIRECT_TURNS_FLAG, receiveDirectTurns } from "./direct-turns.ts";
import { s3PublicationOrigin } from "./publication-origin.ts";

interface QueueLike<T> {
  send(body: T): Promise<void>;
  sendBatch(messages: { body: T }[]): Promise<void>;
}

export interface IngestWorkerEnv {
  /** Private service entrypoint only. Exactly "true" enables direct turns. */
  [DIRECT_TURNS_FLAG]?: string;
  /** Allow only the hosted cleanup event to drain the SQL erasure handoff. */
  INGEST_DIRECT_TURNS_FENCE_DRAIN?: string;
  /** Unset / "ts" (default): the TypeScript scrubber. "wasm": the pinned relayscrubber module only (docs/scrub-engine.md). */
  SCRUB_ENGINE?: string;
  HYPERDRIVE?: { connectionString: string };
  INGEST_FANOUT?: QueueLike<FanoutMessage>;
  /** S3-first async admission queue (producer + consumer: this Worker). Required with INGEST_ASYNC_ADMISSION on/drain. */
  INGEST_ADMISSION?: QueueLike<AdmissionMessage>;
  /** off (default) | on | drain (async-admission.ts). */
  INGEST_ASYNC_ADMISSION?: string;
  /** off (default) | on (async-admission.ts syncAdmissionFrozenReceiptMode). */
  INGEST_SYNC_ADMISSION_FROZEN_RECEIPT?: string;
  /** INGEST_UPLOAD_CONSENT: off (default) | report | hold-only | enforce (upload-consent.ts). */
  INGEST_UPLOAD_CONSENT?: string;
  /** INGEST_LEDGER: sql (default) only. s3 (decision 0005) is served by the upload-admission Lambda, never here. */
  INGEST_LEDGER?: string;
  /** INGEST_S3_FENCE_MIRROR: off (default) | on. on: selection / reset also write the S3 upload fence (app.ts s3FenceMirror). */
  INGEST_S3_FENCE_MIRROR?: string;
  /**
   * INGEST_CONTROL_MIRROR_ROLE: off (default) | on (controlMirrorRoleFlag). on: selection and reset controls run over
   * HYPERDRIVE_CONTROL_MIRROR (app.ts controlLedger). Needs INGEST_S3_FENCE_MIRROR=on and the binding.
   */
  INGEST_CONTROL_MIRROR_ROLE?: string;
  /**
   * Supabase transaction pooler as a login that is a member of the NOLOGIN role bulls96_session_ingest_mirror (and
   * has bulls96_session_ingest's grants): the only connection a sealed org's controls are admitted on
   * (docs/design/org-admission-hold.md section 6.3). Provisioning the role, the login and the membership is a gated
   * operator step. Used only with INGEST_CONTROL_MIRROR_ROLE=on.
   */
  HYPERDRIVE_CONTROL_MIRROR?: { connectionString: string };
  /** Comma-separated org ids whose HTTP upload admission is stopped (http-admission-stop.ts). Unset: none. */
  INGEST_HTTP_ADMISSION_STOPPED_ORGS?: string;
  /** Exact "true": a valid own marker also stops HTTP admission (http-admission-stop.ts). */
  [HTTP_ADMISSION_STOPPED_BY_MARKER_VAR]?: string;
  /** off (default) | allowlist | on (upload-admission.ts): the ?uploadKey= admission status only. */
  HISTORY_UPLOAD_DIRECT?: string;
  /** HISTORY_UPLOAD_DIRECT=allowlist: comma-separated org:<id> / ws:<id>. */
  HISTORY_UPLOAD_DIRECT_ALLOWLIST?: string;
  NEON_REPLICA?: QueueLike<NeonReplicaMessage>;
  /** Secrets Store bindings (a plain string in tests). */
  S3_ACCESS_KEY_ID?: SecretBinding | string;
  S3_SECRET_ACCESS_KEY?: SecretBinding | string;
  /** Secrets Store: the HMAC key relayhistory signs the identity with (app.ts signRequest). */
  INGEST_SIGNING_KEY?: SecretBinding | string;
  INGEST_S3_BUCKET?: string;
  INGEST_S3_REGION?: string;
  INGEST_KEY_ROOT?: string;
  INGEST_KMS_KEY_ARN?: string;
  INGEST_MAX_PER_USER?: string;
  INGEST_MAX_PER_ORG?: string;
  INGEST_INLINE_MAX_SESSIONS?: string;
  INGEST_REPLICA_MODE?: string;
  INGEST_ACCEPTANCE_MODE?: string;
  INGEST_EXPECT_GENERATION?:string;
  /** Bounded generation overlap: INGEST_EXPECT_GENERATION plus at most one other explicit hex64 generation. */
  INGEST_ACCEPT_GENERATIONS?: string;
  /** P1: relayhistory (default) | shadow | frozen-supabase (sessions.ingest_frozen_source_witness). */
  INGEST_CUSTODY_SOURCE?: string;
  /** C3: "supabase" makes the Supabase frozen custody heads the privacy authority (requires INGEST_CUSTODY_SOURCE=frozen-supabase). */
  INGEST_PRIVACY_AUTHORITY?: string;
  /** Neon-exit release profile: unset/"false" (default) | "true" (src/shared/neon-exit.ts). */
  SESSIONS_NEON_EXIT?: string;
  /** Babysitter retention buckets (babysitter-retention.ts): only "on" (any case) enables; default off. */
  INGEST_BABYSITTER_RETENTION_ROUTING?: string;
  /** The Worker's proven effective subrequest cap; routing stays inactive without it (never assumed). */
  INGEST_SUBREQUEST_CAP?: string;
  /** Worst-case redirects one S3 fetch may follow (0..20; default 20, the fetch maximum). */
  INGEST_SUBREQUEST_REDIRECTS?: string;
  /** "on" (any case): per-stage latency lines (deliver.ts StageLatencyFields). Default off. */
  INGEST_STAGE_LATENCY_LOG?: string;
  INGEST_CLAIM_LOCK_BUSY?: string;
  INGEST_CLAIM_TIMEOUT_BUSY?: string;
  INGEST_BUFFER_LOCK_BUSY?: string;
  INGEST_BUFFER_LOCK_RETRY?: string;
  /** Unset/""/0 (default off) or 5050..10000 ms: the bounded buffered lock retry budget (deliver.ts withLockRetry). */
  INGEST_LOCK_RETRY_BUDGET_MS?: string;
  /** observe | on (any case): the per-isolate in-flight lease (inflight-lease.ts). Anything else: off. */
  INGEST_INFLIGHT_LEASE?: string;
  /** 1..500 (strict integer): the maxRecords this Worker ADVERTISES (advertised-limits.ts). Unset or invalid: 500. */
  INGEST_ADVERTISED_MAX_RECORDS?: string;
  /** 25..2000 ms: a claim's own lock wait (ledger-sql.ts inClaimLockWait). Unset (default): the role's lock_timeout. */
  INGEST_CLAIM_LOCK_WAIT_MS?: string;
  /** "on" (any case): buffered claim/stage/commit through the 062010 origin-scoped entry points. Default off. */
  INGEST_ORIGIN_CLAIM_FENCE?: string;
  /** "on" (any case): register turn writers and serve the turn-fence capability receipt. Buffered only; default off. */
  INGEST_TURN_FENCE_REGISTER?: string;
  /** Operator per-session erase route (session-erase.ts): exactly "1" enables; unset, "" or "0" is off (default). */
  SESSION_ERASE_API_ENABLED?: string;
  /** Secrets Store: the bearer Control sends on /internal/v1/session-erase/* (min 32 chars). Read only when enabled. */
  SESSION_ERASE_API_SECRET?: SecretBinding | string;
  /** Secrets Store: the previous bearer, accepted during a rotation only. */
  SESSION_ERASE_API_SECRET_PREVIOUS?: SecretBinding | string;
  /** Product analytics (src/shared/analytics-config.ts, hosted profile): unset/""/noop (default) | posthog. */
  ANALYTICS_SINK?: string;
  ANALYTICS_DEPLOYMENT_ID?: string;
  /** Default https://i.agentrelay.com. */
  ANALYTICS_POSTHOG_HOST?: string;
  /** Secrets Store: the PostHog project key. Read only with ANALYTICS_SINK=posthog; never logged. */
  ANALYTICS_POSTHOG_KEY?: SecretBinding | string;
}

interface SecretBinding {
  get(): Promise<string>;
}

async function secret(value: SecretBinding | string | undefined): Promise<string | undefined> {
  if (value === undefined || typeof value === "string") return value || undefined;
  try {
    return (await value.get()) || undefined;
  } catch {
    // An unset Secrets Store secret: not configured yet.
    return undefined;
  }
}

interface Ctx {
  waitUntil(work: Promise<unknown>): void;
}

/** INGEST_CLAIM_LOCK_WAIT_MS: decimal digits only (no sign, exponent, hex or fraction), then bounded. */
function claimLockWaitMs(raw: string): number {
  if (!/^\d+$/.test(raw.trim())) throw new Error(`session ingest: INGEST_CLAIM_LOCK_WAIT_MS must be an integer from ${CLAIM_LOCK_WAIT_MS_MIN} to ${CLAIM_LOCK_WAIT_MS_MAX}`);
  return bounded(raw, CLAIM_LOCK_WAIT_MS_MIN, CLAIM_LOCK_WAIT_MS_MAX, "INGEST_CLAIM_LOCK_WAIT_MS");
}

/**
 * INGEST_LOCK_RETRY_BUDGET_MS: unset, empty or "0" is off (undefined). Otherwise decimal digits only, buffered acceptance
 * only, and a budget lockRetryBudgetRefusal admits; anything else refuses startup. Never echoes the value.
 */
export function lockRetryBudgetMs(raw: string | undefined, acceptanceMode: string): number | undefined {
  const text = raw?.trim() ?? "";
  if (text === "" || text === "0") return undefined;
  const range = `an integer from ${LOCK_RETRY_BUDGET_MS_MIN} to ${LOCK_RETRY_BUDGET_MS_MAX}, or 0 for off`;
  if (!/^\d+$/.test(text)) throw new Error(`session ingest: INGEST_LOCK_RETRY_BUDGET_MS must be ${range}`);
  if (acceptanceMode !== "buffered") throw new Error("session ingest: INGEST_LOCK_RETRY_BUDGET_MS needs buffered acceptance");
  const refusal = lockRetryBudgetRefusal(Number(text));
  if (refusal !== undefined) throw new Error(`session ingest: INGEST_LOCK_RETRY_BUDGET_MS must be ${range} (${refusal})`);
  return Number(text);
}

/** A required integer setting within [lo, hi]; never echoes the value. */
function bounded(raw: string, lo: number, hi: number, name: string): number {
  const n = Number(raw.trim());
  if (!Number.isSafeInteger(n) || n < lo || n > hi) throw new Error(`session ingest: ${name} must be an integer from ${lo} to ${hi}`);
  return n;
}

function limit(raw: string | undefined, fallback: number, name: string): number {
  if (raw === undefined || raw === "") return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1 || n > 1000) throw new Error(`session ingest: ${name} must be an integer from 1 to 1000`);
  return n;
}

export interface IngestSettings {
  bucket: string;
  region: string;
  keyRoot: string;
  kmsKeyArn: string;
  accessKeyId: string;
  secretAccessKey: string;
  signingKey: string;
  maxPerUser: number;
  maxPerOrg: number;
  inlineMaxSessions: number;
  replicaMode: ReplicaMode;
  acceptanceMode: IngestAcceptanceMode;
  expectedGeneration?:string;
  /** INGEST_ACCEPT_GENERATIONS, validated (1 or 2 explicit hex64 values including expectedGeneration). */
  acceptGenerations?: readonly string[];
  /** Babysitter retention: present (true) only when INGEST_BABYSITTER_RETENTION_ROUTING=on. */
  babysitterRetention?: true;
  /** Babysitter retention budget (babysitter-retention.ts worstCaseSubrequests). */
  subrequestCap?: number;
  subrequestRedirects?: number;
  /** INGEST_EXPECT_GENERATION, when set: every Babysitter evidence write is fenced on it. */
  retentionGeneration?: string;
  /** INGEST_STAGE_LATENCY_LOG=on: per-stage latency lines. Absent (the default): none. */
  stageLatencyLog?: true;
  /** INGEST_CLAIM_LOCK_BUSY=on: a claim lock-wait failure is a 429 with Retry-After. Absent (the default): 503. */
  claimLockBusy?: true;
  /** INGEST_CLAIM_TIMEOUT_BUSY=on: a claim statement timeout (SQLSTATE 57014 by code only) is a 429 with Retry-After. Absent (the default): 503. */
  claimTimeoutBusy?: true;
  /** INGEST_BUFFER_LOCK_BUSY=on: a buffer_intent / buffer_receipt lock-wait failure is a 429 with Retry-After. Absent (the default): 503. */
  bufferLockBusy?: true;
  /** INGEST_BUFFER_LOCK_RETRY=on: that failure re-issues the same ledger call once after 50-250 ms. Absent (the default): one call. */
  bufferLockRetry?: true;
  /** INGEST_LOCK_RETRY_BUDGET_MS (LOCK_RETRY_BUDGET_MS_MIN..MAX, buffered only): the bounded lock retry budget, HTTP path only. Absent (the default): off. */
  lockRetryBudgetMs?: number;
  /** INGEST_INFLIGHT_LEASE=observe|on: the per-isolate in-flight lease on the HTTP sync path. Absent (the default): off. */
  inflightLease?: InflightLeaseMode;
  /** INGEST_ADVERTISED_MAX_RECORDS (1..500): the advertised maxRecords; acceptance stays 500. Absent (the default): 500 published. */
  advertisedMaxRecords?: number;
  /** INGEST_ADVERTISED_MAX_RECORDS was set but not a strict integer in 1..500: ignored (500 published), warned once per isolate (warnAdvertisedLimitInvalidOnce). */
  advertisedMaxRecordsInvalid?: true;
  /** INGEST_CLAIM_LOCK_WAIT_MS (25..2000): each claim waits at most this long for a lock (ledger-sql.ts). Absent (the default): the role's lock_timeout. */
  claimLockWaitMs?: number;
  /** INGEST_ORIGIN_CLAIM_FENCE=on (buffered only): per-origin claim serialization (ledger-sql.ts). Absent (the default): per-user. */
  originClaimFence?: true;
  /** INGEST_TURN_FENCE_REGISTER=on (buffered only): turn writer registration + receipt. Absent (the default): old route behavior. */
  turnFenceRegister?: true;
  /** INGEST_ASYNC_ADMISSION: absent = off (the default). */
  asyncAdmission?: Exclude<AsyncAdmissionMode, "off">;
  /** INGEST_SYNC_ADMISSION_FROZEN_RECEIPT=on. Absent (the default): off. */
  syncAdmissionFrozenReceipt?: true;
  /** HISTORY_UPLOAD_DIRECT allowlist|on. Absent (the default, or an invalid value, logged): off. */
  uploadDirect?: UploadDirectConfig;
  /** SESSION_ERASE_API_ENABLED=1 (session-erase.ts). Absent (the default): the route answers 501. */
  sessionErase?: SessionEraseConfig;
  /** INGEST_UPLOAD_CONSENT report|hold-only|enforce. Absent (the default): off. An invalid value refuses startup. */
  uploadConsent?: Exclude<UploadConsentEnforcement, "off">;
  /** INGEST_S3_FENCE_MIRROR=on (decision 0005 "Controls"). Absent (the default): no S3 fence write. */
  s3FenceMirror?: true;
  /** Explicit HTTP admission stops (http-admission-stop.ts). */
  httpAdmissionStoppedOrgs?: ReadonlySet<string>;
  /** Exact-true marker-based HTTP admission stops. Defaults to off. */
  httpAdmissionStoppedByMarker?: true;
  /** INGEST_CONTROL_MIRROR_ROLE=on, with s3FenceMirror and HYPERDRIVE_CONTROL_MIRROR. Absent (the default): off. */
  controlMirrorRole?: true;
}

/** INGEST_S3_FENCE_MIRROR: unset, "" or "off" is off; "on" is on; anything else throws (a privacy control is never silently off). */
export function s3FenceMirrorFlag(raw: string | undefined): boolean {
  const v = (raw ?? "").trim();
  if (v === "" || v === "off") return false;
  if (v === "on") return true;
  throw new Error("session ingest: INGEST_S3_FENCE_MIRROR must be off or on");
}

/**
 * INGEST_CONTROL_MIRROR_ROLE: unset, "" or "off" is off; "on" is on; anything else throws. It is read with the mirror
 * it vouches for: on without INGEST_S3_FENCE_MIRROR=on, or without the HYPERDRIVE_CONTROL_MIRROR binding, throws too
 * (every request 503 not_configured), never a silent fallback to the main connection or a mirror-role login that
 * does not write the S3 fence. The binding alone (flag off) is never used.
 */
export function controlMirrorRoleFlag(raw: string | undefined, fenceMirror: boolean, binding: { connectionString: string } | undefined): boolean {
  const v = (raw ?? "").trim();
  if (v === "" || v === "off") return false;
  if (v !== "on") throw new Error("session ingest: INGEST_CONTROL_MIRROR_ROLE must be off or on");
  if (!fenceMirror) throw new Error("session ingest: INGEST_CONTROL_MIRROR_ROLE=on needs INGEST_S3_FENCE_MIRROR=on");
  if (!binding || typeof binding.connectionString !== "string" || binding.connectionString === "")
    throw new Error("session ingest: INGEST_CONTROL_MIRROR_ROLE=on needs the HYPERDRIVE_CONTROL_MIRROR binding");
  return true;
}

/** The settings, or null while any required one is missing (every request is then 503 not_configured). */
export async function ingestSettings(env: IngestWorkerEnv): Promise<IngestSettings | null> {
  // Before the not-configured checks, so a Neon edge under the profile is a loud refusal, never a quiet 503.
  assertNoNeonEdge(neonExitProfile(env as Record<string, unknown>), "the session ingest", {
    "INGEST_REPLICA_MODE is not off": (env.INGEST_REPLICA_MODE ?? "off") !== "off",
    "a NEON_REPLICA queue is bound": env.NEON_REPLICA !== undefined,
    "INGEST_CUSTODY_SOURCE is not frozen-supabase": custodySourceOf(env) !== "frozen-supabase",
    "INGEST_ACCEPTANCE_MODE is not buffered (frozen-supabase custody needs it)": (env.INGEST_ACCEPTANCE_MODE ?? "canonical") !== "buffered",
  });
  const { INGEST_S3_BUCKET: bucket, INGEST_KMS_KEY_ARN: kmsKeyArn } = env;
  if (!bucket || !kmsKeyArn || !env.HYPERDRIVE || !env.INGEST_FANOUT) return null;
  const [accessKeyId, secretAccessKey, signingKey] = await Promise.all([
    secret(env.S3_ACCESS_KEY_ID),
    secret(env.S3_SECRET_ACCESS_KEY),
    secret(env.INGEST_SIGNING_KEY),
  ]);
  if (!accessKeyId || !secretAccessKey || !signingKey) return null;
  const acceptanceMode = env.INGEST_ACCEPTANCE_MODE ?? "canonical";
  if (acceptanceMode !== "canonical" && acceptanceMode !== "buffered") throw new Error("session ingest: acceptance mode invalid");
  // Decision 0005: the Worker's ledger is SQL (unset or "sql": unchanged). s3 is the upload-admission Lambda's only.
  if (ingestLedgerMode(env.INGEST_LEDGER) !== "sql") throw new Error("session ingest: INGEST_LEDGER=s3 is served only by the upload-admission consumer");
  if(acceptanceMode==="buffered"&&(!/^[a-f0-9]{64}$/.test(env.INGEST_EXPECT_GENERATION??"")||env.INGEST_KEY_ROOT&&env.INGEST_KEY_ROOT!=="96bulls"))throw new Error("session ingest: buffered generation or prefix invalid");
  const acceptGenerations = acceptedGenerations(env, acceptanceMode);
  const raw = env.INGEST_REPLICA_MODE ?? "off";
  if (!["off", "queue", "required", "best_effort"].includes(raw)) throw new Error("session ingest: INGEST_REPLICA_MODE must be off, queue, required or best_effort");
  const mode: ReplicaMode = raw === "queue" ? "required" : (raw as ReplicaMode);
  if (acceptanceMode === "buffered" && (mode !== "off" || env.INGEST_INLINE_MAX_SESSIONS !== "0")) throw new Error("session ingest: buffered requires inline0 and replicaoff");
  // A replica that must be sent but has no queue would refuse every batch: not configured.
  if (mode !== "off" && !env.NEON_REPLICA) return null;
  const asyncMode = asyncAdmissionMode(env.INGEST_ASYNC_ADMISSION);
  if (asyncMode !== "off" && acceptanceMode !== "buffered") throw new Error("session ingest: INGEST_ASYNC_ADMISSION needs buffered acceptance");
  const originClaimFence = routingFlag(env.INGEST_ORIGIN_CLAIM_FENCE);
  if (originClaimFence && acceptanceMode !== "buffered") throw new Error("session ingest: INGEST_ORIGIN_CLAIM_FENCE needs buffered acceptance");
  const turnFenceRegister = routingFlag(env.INGEST_TURN_FENCE_REGISTER);
  if (turnFenceRegister && acceptanceMode !== "buffered") throw new Error("session ingest: INGEST_TURN_FENCE_REGISTER needs buffered acceptance");
  // Async admission without its queue would refuse every opted-in batch: not configured.
  if (asyncMode !== "off" && !env.INGEST_ADMISSION) return null;
  const syncFrozenReceipt = syncAdmissionFrozenReceiptMode(env.INGEST_SYNC_ADMISSION_FROZEN_RECEIPT);
  // A privacy control: an invalid value is a loud configuration error (every request 503), never off.
  const uploadConsent = uploadConsentEnforcement(env.INGEST_UPLOAD_CONSENT);
  // A privacy control too: an invalid value is a loud configuration error, never off.
  const fenceMirror = s3FenceMirrorFlag(env.INGEST_S3_FENCE_MIRROR);
  // The admission hold's mirror gate (app.ts controlLedger): fail closed, never a guess.
  const controlMirrorRole = controlMirrorRoleFlag(env.INGEST_CONTROL_MIRROR_ROLE, fenceMirror, env.HYPERDRIVE_CONTROL_MIRROR);
  // The fence-authority precondition (decision 0005): a malformed stop list is a loud configuration error, never off.
  const stoppedOrgs = httpAdmissionStoppedOrgs(env.INGEST_HTTP_ADMISSION_STOPPED_ORGS);
  // Bounded buffered lock retry (deliver.ts withLockRetry): a budget the deadlines cannot hold refuses startup.
  const lockRetryBudget = lockRetryBudgetMs(env.INGEST_LOCK_RETRY_BUDGET_MS, acceptanceMode);
  // Default off; the secrets are read and validated only when the flag is exactly "1". Isolated: the
  // secrets are runtime-mutable Secrets Store values, so an invalid flag or secret must never fail delivery
  // or the queue consumer. The erase route alone fails closed (503 unavailable); the log carries a code only.
  let sessionErase: SessionEraseConfig | undefined;
  try {
    sessionErase = sessionEraseEnabled(env.SESSION_ERASE_API_ENABLED)
      ? sessionEraseConfig({
          [SESSION_ERASE_FLAG_VAR]: env.SESSION_ERASE_API_ENABLED,
          [SESSION_ERASE_SECRET_VAR]: await secret(env.SESSION_ERASE_API_SECRET),
          [SESSION_ERASE_SECRET_PREVIOUS_VAR]: await secret(env.SESSION_ERASE_API_SECRET_PREVIOUS),
        })
      : undefined;
  } catch {
    log.error("session ingest settings invalid", { error_code: "session_erase_config_invalid" });
    sessionErase = SESSION_ERASE_CONFIG_INVALID;
  }
  // HISTORY_UPLOAD_DIRECT (default off): only the ?uploadKey= status read; promotion is the upload-admission
  // Lambda's. Isolated like the erase config: an invalid value is off (logged by code), never a delivery failure.
  let uploadDirect: UploadDirectConfig = UPLOAD_DIRECT_OFF;
  try {
    uploadDirect = uploadDirectConfig({ [UPLOAD_DIRECT_FLAG]: env.HISTORY_UPLOAD_DIRECT, [UPLOAD_DIRECT_ALLOWLIST_VAR]: env.HISTORY_UPLOAD_DIRECT_ALLOWLIST });
  } catch {
    log.error("session ingest settings invalid", { error_code: "history_upload_direct_invalid" });
  }
  return {
    bucket,
    region: env.INGEST_S3_REGION ?? "us-east-1",
    keyRoot: env.INGEST_KEY_ROOT ?? "96bulls",
    kmsKeyArn,
    accessKeyId,
    secretAccessKey,
    signingKey,
    maxPerUser: limit(env.INGEST_MAX_PER_USER, 4, "INGEST_MAX_PER_USER"),
    maxPerOrg: limit(env.INGEST_MAX_PER_ORG, 32, "INGEST_MAX_PER_ORG"),
    inlineMaxSessions: acceptanceMode === "buffered" ? 0 : limit(env.INGEST_INLINE_MAX_SESSIONS, 40, "INGEST_INLINE_MAX_SESSIONS"),
    acceptanceMode,
    ...(acceptanceMode==="buffered"?{expectedGeneration:env.INGEST_EXPECT_GENERATION!}:{}),
    ...(acceptGenerations ? { acceptGenerations } : {}),
    replicaMode: mode,
    // Babysitter retention (additive; babysitter-retention.ts).
    ...(routingFlag(env.INGEST_BABYSITTER_RETENTION_ROUTING) ? { babysitterRetention: true as const } : {}),
    ...(env.INGEST_SUBREQUEST_CAP ? { subrequestCap: bounded(env.INGEST_SUBREQUEST_CAP, 1, 10_000_000, "INGEST_SUBREQUEST_CAP") } : {}),
    ...(env.INGEST_SUBREQUEST_REDIRECTS ? { subrequestRedirects: bounded(env.INGEST_SUBREQUEST_REDIRECTS, 0, 20, "INGEST_SUBREQUEST_REDIRECTS") } : {}),
    ...(/^[0-9a-f]{64}$/.test(env.INGEST_EXPECT_GENERATION ?? "") ? { retentionGeneration: env.INGEST_EXPECT_GENERATION! } : {}),
    ...(routingFlag(env.INGEST_STAGE_LATENCY_LOG) ? { stageLatencyLog: true as const } : {}),
    ...(routingFlag(env.INGEST_CLAIM_LOCK_BUSY) ? { claimLockBusy: true as const } : {}),
    ...(routingFlag(env.INGEST_CLAIM_TIMEOUT_BUSY) ? { claimTimeoutBusy: true as const } : {}),
    ...(routingFlag(env.INGEST_BUFFER_LOCK_BUSY) ? { bufferLockBusy: true as const } : {}),
    ...(routingFlag(env.INGEST_BUFFER_LOCK_RETRY) ? { bufferLockRetry: true as const } : {}),
    ...(lockRetryBudget !== undefined ? { lockRetryBudgetMs: lockRetryBudget } : {}),
    ...(inflightLeaseMode(env.INGEST_INFLIGHT_LEASE) ? { inflightLease: inflightLeaseMode(env.INGEST_INFLIGHT_LEASE)! } : {}),
    ...advertisedSetting(env.INGEST_ADVERTISED_MAX_RECORDS),
    ...(env.INGEST_CLAIM_LOCK_WAIT_MS ? { claimLockWaitMs: claimLockWaitMs(env.INGEST_CLAIM_LOCK_WAIT_MS) } : {}),
    ...(originClaimFence ? { originClaimFence: true as const } : {}),
    ...(turnFenceRegister ? { turnFenceRegister: true as const } : {}),
    ...(asyncMode !== "off" ? { asyncAdmission: asyncMode } : {}),
    ...(syncFrozenReceipt === "on" ? { syncAdmissionFrozenReceipt: true as const } : {}),
    ...(sessionErase ? { sessionErase } : {}),
    ...(uploadDirect.mode !== "off" ? { uploadDirect } : {}),
    ...(uploadConsent !== "off" ? { uploadConsent } : {}),
    ...(fenceMirror ? { s3FenceMirror: true as const } : {}),
    ...(stoppedOrgs ? { httpAdmissionStoppedOrgs: stoppedOrgs } : {}),
    ...(env[HTTP_ADMISSION_STOPPED_BY_MARKER_VAR] === "true" ? { httpAdmissionStoppedByMarker: true as const } : {}),
    ...(controlMirrorRole ? { controlMirrorRole: true as const } : {}),
  };
}

/**
 * INGEST_ACCEPT_GENERATIONS: unset, or a comma list of 1-2 distinct explicit lowercase hex64 generations that
 * includes INGEST_EXPECT_GENERATION, in buffered mode only. Anything else (a wildcard, a third value, a value
 * without the expected generation, whitespace inside a value, an explicitly empty value) is a configuration
 * error, never a silent narrowing or widening.
 */
export function acceptedGenerations(env: Pick<IngestWorkerEnv, "INGEST_ACCEPT_GENERATIONS" | "INGEST_EXPECT_GENERATION">, acceptanceMode: string): readonly string[] | undefined {
  const raw = env.INGEST_ACCEPT_GENERATIONS;
  if (raw === undefined) return undefined;
  if (acceptanceMode !== "buffered") throw new Error("session ingest: INGEST_ACCEPT_GENERATIONS needs buffered acceptance");
  const list = raw.split(",");
  if (list.length < 1 || list.length > 2 || !list.every((g) => /^[0-9a-f]{64}$/.test(g)) || new Set(list).size !== list.length
      || !list.includes(env.INGEST_EXPECT_GENERATION ?? ""))
    throw new Error("session ingest: INGEST_ACCEPT_GENERATIONS must be 1 or 2 distinct hex64 generations including INGEST_EXPECT_GENERATION");
  return Object.freeze(list);
}

function custodySourceOf(env: IngestWorkerEnv): string {
  return env.INGEST_CUSTODY_SOURCE?.trim() || "relayhistory";
}

function store(s: IngestSettings, fetcher?: typeof fetch): ObjectStore {
  return createS3Store({
    bucket: s.bucket,
    region: s.region,
    credentials: { accessKeyId: s.accessKeyId, secretAccessKey: s.secretAccessKey },
    serverSideEncryption: "aws:kms",
    sseKmsKeyId: s.kmsKeyArn,
    ...(fetcher ? { fetch: fetcher } : {}),
  });
}

/**
 * The request app for one invocation, from validated settings: a Hyperdrive `run`
 * and the S3 target in production, a test database and a scratch store in tests.
 */
type Run = (text: string, params: unknown[]) => Promise<{ rows: Record<string, unknown>[] }>;

/** The custody / privacy-authority selection, validated (shared by the request app and the admission consumer). */
function custodyConfig(env: IngestWorkerEnv) {
  const custodySource = custodySourceOf(env);
  if (!["relayhistory", "shadow", "frozen-supabase"].includes(custodySource) || (custodySource !== "relayhistory" && (env.INGEST_ACCEPTANCE_MODE ?? "canonical") !== "buffered"))
    throw new Error("session ingest: INGEST_CUSTODY_SOURCE must be relayhistory, shadow or frozen-supabase (the latter two only in buffered mode)");
  const privacyAuthority = env.INGEST_PRIVACY_AUTHORITY?.trim() || "neon";
  if (!["neon", "supabase"].includes(privacyAuthority) || (privacyAuthority === "supabase" && custodySource !== "frozen-supabase"))
    throw new Error("session ingest: INGEST_PRIVACY_AUTHORITY must be neon, or supabase with INGEST_CUSTODY_SOURCE=frozen-supabase");
  return { custodySource: custodySource as "relayhistory" | "shadow" | "frozen-supabase", privacyAuthority: privacyAuthority as "neon" | "supabase" };
}

/** The deliver deps for one invocation (request or admission consumer): the same ledger, slots and target. */
export function deliverDepsFor(settings: IngestSettings, run: Run, target: WriteTarget, replica?: ReplicaSink): DeliverDeps {
  return {
    ledger: settingsLedger(settings, run),
    acceptanceMode:settings.acceptanceMode,
    target,
    replica,
    // Slot TTL: past the Worker's wall-clock budget, so a lost release frees itself.
    slots: { maxPerUser: settings.maxPerUser, maxPerOrg: settings.maxPerOrg, ttlSeconds: 90 },
    inlineMaxSessions: settings.inlineMaxSessions,
    // Babysitter retention (additive; babysitter-retention.ts). Inactive with a Neon replica on.
    babysitterRetention: settings.babysitterRetention === true && replica === undefined,
    ...(settings.subrequestCap !== undefined ? { subrequestCap: settings.subrequestCap } : {}),
    ...(settings.subrequestRedirects !== undefined ? { subrequestRedirects: settings.subrequestRedirects } : {}),
    ...(settings.retentionGeneration !== undefined ? { retentionGeneration: settings.retentionGeneration } : {}),
    // Default off: per-stage latency lines through the same allowlisted logger as the route line.
    ...(settings.stageLatencyLog ? { stageLatency: (fields: StageLatencyFields) => log.info("session ingest", { ...fields }) } : {}),
    ...(settings.claimLockBusy ? { claimLockBusy: true as const } : {}),
    ...(settings.claimTimeoutBusy ? { claimTimeoutBusy: true as const } : {}),
    ...(settings.bufferLockBusy ? { bufferLockBusy: true as const } : {}),
    ...(settings.bufferLockRetry ? { bufferLockRetry: true as const } : {}),
    ...(settings.advertisedMaxRecords !== undefined ? { advertisedMaxRecords: settings.advertisedMaxRecords } : {}),
  };
}

/** INGEST_ADVERTISED_MAX_RECORDS: a valid value, a flag that it was ignored, or nothing (unset). Never a refusal. */
function advertisedSetting(raw: string | undefined): Pick<IngestSettings, "advertisedMaxRecords" | "advertisedMaxRecordsInvalid"> {
  const parsed = parseAdvertisedMaxRecords(raw);
  if (parsed.value !== undefined) return { advertisedMaxRecords: parsed.value };
  return parsed.invalid ? { advertisedMaxRecordsInvalid: true } : {};
}

/**
 * The analytics selection (hosted profile: noop or posthog), with the Secrets Store key read only when
 * PostHog is selected. Throws AnalyticsConfigError for a refused value.
 */
export async function ingestAnalyticsConfig(env: IngestWorkerEnv): Promise<AnalyticsConfig> {
  const key = env.ANALYTICS_SINK === "posthog" ? await secret(env.ANALYTICS_POSTHOG_KEY) : typeof env.ANALYTICS_POSTHOG_KEY === "string" ? env.ANALYTICS_POSTHOG_KEY : undefined;
  return analyticsConfig({ ...env, ANALYTICS_POSTHOG_KEY: key }, "hosted");
}

/**
 * With analytics on, its flush (in waitUntil, same invocation) may spend up to WORKER_LIMITS.maxRequestsPerDrain
 * subrequests, so the Babysitter routing budget is computed against a cap that much smaller; the proven
 * INGEST_SUBREQUEST_CAP is never exceeded by analytics. Off (the default): the settings are unchanged.
 * A cap the reservation would exhaust while Babysitter routing is on is refused (AnalyticsConfigError,
 * every request 503 not_configured) rather than silently turning routing off.
 */
export function reserveAnalyticsSubrequests(settings: IngestSettings, selection: AnalyticsConfig): IngestSettings {
  if (selection.sink === "noop" || settings.subrequestCap === undefined) return settings;
  const reserved = settings.subrequestCap - WORKER_LIMITS.maxRequestsPerDrain;
  if (reserved < 1 && settings.babysitterRetention) throw new AnalyticsConfigError("INGEST_SUBREQUEST_CAP", `must exceed the ${WORKER_LIMITS.maxRequestsPerDrain} subrequests ANALYTICS_SINK reserves while Babysitter routing is on`);
  return { ...settings, subrequestCap: Math.max(0, reserved) };
}

// ingestApp runs per request (fetch below), so the invalid-advertised-limit warn is memoized per isolate: once per
// isolate lifetime, not once per request.
let advertisedLimitInvalidWarned = false;
export function warnAdvertisedLimitInvalidOnce(settings: Pick<IngestSettings, "advertisedMaxRecordsInvalid">): void {
  if (!settings.advertisedMaxRecordsInvalid || advertisedLimitInvalidWarned) return;
  advertisedLimitInvalidWarned = true;
  log.warn("session ingest advertised limit ignored", { error_code: "advertised_max_records_invalid" });
}
/** Tests only: forget that this isolate already warned. */
export function resetAdvertisedLimitWarningForTests(): void { advertisedLimitInvalidWarned = false; }

/** INGEST_INFLIGHT_LEASE: one lease map per isolate, created on first use (ingestApp runs per request). */
let isolateInflightLease: InflightLease | undefined;
function inflightLeaseForIsolate(): InflightLease {
  return (isolateInflightLease ??= createInflightLease());
}
/** Tests only: forget this isolate's lease map. */
export function resetInflightLeaseForTests(): void { isolateInflightLease = undefined; }

/**
 * The SQL ledger for one connection, with the settings' options. `controlRun` (INGEST_CONTROL_MIRROR_ROLE=on): the
 * mirror-role connection the selection and reset controls run on; required then, refused otherwise.
 */
function settingsLedger(settings: IngestSettings, run: Run) {
  return sqlLedger(run, {acceptanceMode:settings.acceptanceMode,expectedGeneration:settings.expectedGeneration,...(settings.acceptGenerations?{acceptGenerations:settings.acceptGenerations}:{}),...(settings.claimLockWaitMs!==undefined?{claimLockWaitMs:settings.claimLockWaitMs}:{}),...(settings.originClaimFence?{originClaimFence:true}:{})});
}

export function ingestApp(env: IngestWorkerEnv, settings: IngestSettings, run: Run, target: WriteTarget, analytics?: AnalyticsPort, controlRun?: Run) {
  // Fail closed: the mirror-role connection only with the mirror, and never the main connection in its place.
  if (settings.controlMirrorRole && (!settings.s3FenceMirror || !controlRun)) throw new Error("session ingest: the control mirror role needs the S3 fence mirror and its connection");
  if (!settings.controlMirrorRole && controlRun) throw new Error("session ingest: a control mirror connection without INGEST_CONTROL_MIRROR_ROLE=on");
  const replica: ReplicaSink | undefined = settings.replicaMode !== "off" && env.NEON_REPLICA
    ? {
        mode: settings.replicaMode,
        send: (message) => env.NEON_REPLICA!.send(message),
        putDescriptor: async (key, body) => {
          await target.store.put(objectKey(key), body, { ifNoneMatch: true, contentType: "application/json" }).catch((error: { code?: string }) => {
            // Deterministic body: an existing descriptor is this batch's own earlier attempt.
            if (error?.code !== "already_exists" && error?.code !== "precondition_failed") throw error;
          });
        },
      }
    : undefined;
  const { custodySource, privacyAuthority } = custodyConfig(env);
  // Babysitter retention (additive): on but inactive with a Neon replica; loud, never a 503.
  warnAdvertisedLimitInvalidOnce(settings);
  if (settings.babysitterRetention && replica) log.warn("babysitter retention routing inactive", { error_code: "replica_on" });
  if (settings.babysitterRetention && settings.subrequestCap === undefined) log.warn("babysitter retention routing inactive", { error_code: "subrequest_cap_unset" });
  if (settings.babysitterRetention && settings.retentionGeneration === undefined) log.warn("babysitter retention routing inactive", { error_code: "generation_unset" });
  const delivery = deliverDepsFor(settings, run, target, replica);
  // A zero cap disables retention routing. Refuse admission if the marker GET would consume its last subrequest.
  const markerBudgetExhausted = delivery.subrequestCap === 1 && babysitterRoutingActive(delivery);
  if (settings.httpAdmissionStoppedByMarker && delivery.subrequestCap !== undefined && !markerBudgetExhausted) {
    delivery.subrequestCap = Math.max(0, delivery.subrequestCap - 1);
  }
  return createIngestApp({
    custodySource,
    privacyAuthority,
    signingKey: settings.signingKey,
    deliver: {
      ...delivery,
      // HTTP path only: the admission queue consumer keeps one call per stage and its own queue retry.
      ...(settings.lockRetryBudgetMs !== undefined ? { lockRetryBudgetMs: settings.lockRetryBudgetMs } : {}),
      fanout: (messages) => env.INGEST_FANOUT!.sendBatch(messages.map((body) => ({ body }))),
    },
    onboarding: { run },
    ...(analytics ? { analytics } : {}),
    ...(settings.asyncAdmission && env.INGEST_ADMISSION
      ? { asyncAdmission: { mode: settings.asyncAdmission, enqueue: (message: AdmissionMessage) => env.INGEST_ADMISSION!.send(message) } }
      : {}),
    ...(settings.syncAdmissionFrozenReceipt ? { syncAdmissionFrozenReceipt: "on" as const } : {}),
    ...(settings.sessionErase ? { sessionErase: settings.sessionErase } : {}),
    ...(settings.uploadDirect ? { uploadDirect: settings.uploadDirect } : {}),
    ...(settings.httpAdmissionStoppedOrgs ? { httpAdmissionStoppedOrgs: settings.httpAdmissionStoppedOrgs } : {}),
    ...(settings.httpAdmissionStoppedByMarker
      ? { httpAdmissionStoppedByMarker: async (orgId: string) => {
        if (markerBudgetExhausted) throw new IngestUnavailable("http_admission", "http_admission_marker_budget_exhausted");
        return httpAdmissionStoppedByMarker(target.store, target.keyRoot, orgId);
      } }
      : {}),
    ...(settings.uploadConsent ? { uploadConsent: { enforcement: settings.uploadConsent, store: sqlUploadConsentStore(run) } } : {}),
    ...(settings.turnFenceRegister ? { turnFenceRegister: true as const } : {}),
    ...(settings.inflightLease ? { inflightLease: { mode: settings.inflightLease, lease: inflightLeaseForIsolate() } } : {}),
    // Only the fence methods are used: the S3 ledger never admits on the Worker (INGEST_LEDGER=s3 refuses here).
    // A reset is BEGUN only (one fence CAS), so it fits any subrequest budget however many sessions the user has;
    // the next S3-ledger claim for the user (or the reset's own retry elsewhere) finishes it (ledger-s3.ts finishResets).
    ...(settings.s3FenceMirror ? { s3FenceMirror: s3ControlMirror(target.store, target.keyRoot) } : {}),
    // The admission hold's mirror gate: selection and reset on the mirror-role login, only beside the mirror above.
    ...(settings.controlMirrorRole && settings.s3FenceMirror && controlRun ? { controlLedger: settingsLedger(settings, controlRun) } : {}),
  });
}

interface QueueMessage { body: unknown; attempts?: number; ack(): void; retry(o?: { delaySeconds?: number }): void }

/**
 * INGEST_ADMISSION: one message, one acknowledged inbox object (admission-consumer.ts). Its own
 * pg client per batch; every transient failure retries with backoff, then the DLQ.
 */
export async function admitQueueBatch(messages: QueueMessage[], env: IngestWorkerEnv, settings: IngestSettings | null, connect: (() => { run: Run; end: () => Promise<void> }) | null, target: WriteTarget | null): Promise<void> {
  if (!settings || !connect || !target) {
    for (const message of messages) message.retry({ delaySeconds: 300 });
    log.error("session ingest admission refused", { reason: "not_configured" });
    return;
  }
  let custody: ReturnType<typeof custodyConfig>;
  try {
    custody = custodyConfig(env);
  } catch (error) {
    logSettingsInvalid(error);
    for (const message of messages) message.retry({ delaySeconds: 300 });
    return;
  }
  const db = connect();
  try {
    const deliver = deliverDepsFor(settings, db.run, target);
    for (const message of messages) {
      const started = Date.now();
      const r = await admitMessage({ mode: settings.asyncAdmission ?? "off", deliver, custodySource: custody.custodySource, decompress: zstd,
        ...(settings.uploadConsent ? { uploadConsent: { enforcement: settings.uploadConsent, store: sqlUploadConsentStore(db.run) }, log: (fields: Record<string, unknown>) => log.warn("session ingest admission", fields) } : {}) }, message.body, message.attempts ?? 1)
        .catch((error: unknown): AdmissionAction => ({ action: "retry", delaySeconds: 300, code: "admission_failed", error }));
      if (r.action === "ack") {
        log.info("session ingest admission", { route: "ingest.admission", outcome: r.outcome, error_code: r.code, duration_ms: Date.now() - started, ...(r.lagMs !== undefined ? { offset: r.lagMs } : {}), attempt: message.attempts ?? 1 });
        message.ack();
      } else {
        const fields: Record<string, unknown> = { route: "ingest.admission", outcome: "retry", error_code: r.code, ...(r.stage ? { stage: r.stage } : {}), duration_ms: Date.now() - started, attempt: message.attempts ?? 1 };
        const db = (r.error as { db?: { db_error_class: string; db_error_code: string; db_error_basis: string } } | undefined)?.db;
        if (db) Object.assign(fields, { db_error_class: db.db_error_class, db_error_code: db.db_error_code, db_error_basis: db.db_error_basis });
        log.warn("session ingest admission", fields);
        // The same lock-wait alert stages as the request path, labelled as the background consumer's.
        const lock = lockAlertFields(r.error, settings.acceptanceMode);
        if (lock) log.warn("session ingest admission", { ...lock, route: "ingest.admission_lock_alert" });
        message.retry({ delaySeconds: r.delaySeconds });
      }
    }
  } finally {
    await db.end().catch(() => {});
  }
}

/** A malformed setting or a Neon-exit refusal: a code, never the setting's value. */
function logSettingsInvalid(error: unknown): void {
  log.error("session ingest settings invalid", { error_code: error instanceof NeonExitRefusal ? error.code : error instanceof AnalyticsConfigError ? `missing_${error.variable}` : "settings_invalid" });
}

/**
 * The Worker's wasm loader. The pinned module is not bundled yet (docs/scrub-engine.md,
 * "Worker bundling"): until it is, SCRUB_ENGINE=wasm refuses every request and message.
 */
const loadWorkerScrubWasm: LoadScrubWasmArtifact = async () => {
  throw new ScrubEngineUnavailable("artifact_missing");
};

/**
 * The Worker's wasm-bindgen artifact reader. Cloudflare Workers are excluded from the
 * relayscrubber 0.5.0-alpha.10 cutover (docs/scrub-engine.md, "Cutover: pinned
 * relayscrubber 0.5.0-alpha.10"): no package is bundled and `createCompiledBindgenEngine`
 * stays unwired, so SCRUB_ENGINE=wasm-bindgen refuses here explicitly instead of
 * depending on what the runtime's filesystem happens to hold.
 */
const readWorkerBindgenArtifact: ReadBindgenArtifact = async () => {
  throw new ScrubEngineUnavailable("artifact_missing");
};

/**
 * Select the scrub engine for this isolate (once) and, for wasm, verify it. Unset or "ts":
 * no I/O, always true, so the hosted Worker behaves exactly as before. A failure is logged
 * as a code and the caller refuses the work; nothing is scrubbed by another engine.
 */
async function scrubEngineReady(env: IngestWorkerEnv): Promise<boolean> {
  try {
    await initScrubEngine({ env, loadArtifact: loadWorkerScrubWasm, bindgen: { readArtifact: readWorkerBindgenArtifact } });
    return true;
  } catch (error) {
    log.error("session ingest scrub engine unavailable", { error_code: (error as { code?: string }).code ?? "scrub_engine_unavailable" });
    return false;
  }
}

const NOT_CONFIGURED = () =>
  Response.json({ error: { code: "not_configured", message: "the session ingest is not configured yet" }, correlationId: "" }, { status: 503, headers: { "retry-after": "60" } });

const zstd = (bytes: Uint8Array) => new Uint8Array(zstdDecompressSync(bytes));

function directTurnTransport(env: IngestWorkerEnv, settings: IngestSettings, signal: AbortSignal, deadline: number) {
  if (!settings.expectedGeneration || settings.subrequestCap === undefined || settings.subrequestCap < 50 || !env.HYPERDRIVE)
    throw new Error("direct_turns_transport_not_configured");
  // Leave room for the three Secrets Store reads, Hyperdrive and a bounded cancel.
  let remaining = settings.subrequestCap - 6;
  const fetcher = ((input, init) => {
    signal.throwIfAborted();
    if (--remaining < 0) throw new Error("direct_turns_subrequest_budget");
    return fetch(input, {
      ...init, redirect: "error", signal: init?.signal ? AbortSignal.any([init.signal, signal]) : signal,
    });
  }) as typeof fetch;
  const origin = s3PublicationOrigin({ provider: "s3", bucket: settings.bucket, region: settings.region, keyRoot: settings.keyRoot });
  const target = { ...origin, origin, generation: settings.expectedGeneration };
  const pool = new pg.Pool({ connectionString: env.HYPERDRIVE.connectionString, max: 1, connectionTimeoutMillis: 1000 });
  pool.on("error", (error: Error) => log.error("session ingest direct turns db error", dbClientErrorFields(error)));
  const sql = new SemanticPostgresExecutor(pool);
  const run: Run = (text, params) => sql.queryBounded(text, params, {
    signal, deadline: Math.min(deadline, Date.now() + 1800),
  });
  return { run, store: store(settings, fetcher), target, close: () => pool.end() };
}

/** The named service binding shares the existing hosted writer identity. */
export async function hostedDirectTurnsFetch(request: Request, env: IngestWorkerEnv, ctx: Ctx): Promise<Response> {
  const signal = AbortSignal.any([request.signal, AbortSignal.timeout(24_000)]);
  const deadline = Date.now() + 24_000;
  let transport: ReturnType<typeof directTurnTransport> | undefined;
  try {
    return await receiveDirectTurns(request, env[DIRECT_TURNS_FLAG], async () => {
      if (env.INGEST_DIRECT_TURNS_FENCE_DRAIN !== "true") return null;
      const settings = await ingestSettings(env);
      if (!settings?.expectedGeneration || !settings.s3FenceMirror
        || (!settings.httpAdmissionStoppedOrgs && !settings.httpAdmissionStoppedByMarker)
        || settings.subrequestCap === undefined || settings.subrequestCap < 50 || !(await scrubEngineReady(env))) return null;
      signal.throwIfAborted();
      transport = directTurnTransport(env, settings, signal, deadline);
      return directTurnsRuntime({
        ...transport, signingKey: settings.signingKey, signal,
        stoppedOrgs: settings.httpAdmissionStoppedOrgs, stoppedByMarker: settings.httpAdmissionStoppedByMarker,
      });
    }, signal);
  } finally {
    if (transport) ctx.waitUntil(transport.close().catch(() => {}));
  }
}

/** Maintenance uses the same writer binding and continues during a write stop. */
export async function hostedDirectTurnCleanup(env: IngestWorkerEnv): Promise<number> {
  const signal = AbortSignal.timeout(24_000);
  const deadline = Date.now() + 24_000;
  const settings = await ingestSettings(env);
  if (!settings?.s3FenceMirror) throw new Error("direct_turns_cleanup_not_configured");
  signal.throwIfAborted();
  const { run, store: targetStore, target, close } = directTurnTransport(env, settings, signal, deadline);
  try {
    // A ticket needs at least six object requests. Do not lease more jobs
    // than the configured subrequest budget can reach in a healthy pass.
    const limit = Math.min(20, Math.floor((settings.subrequestCap! - 6) / 10));
    return await drainDirectTurnFences(run, targetStore, target, signal, limit);
  } finally {
    await close().catch(() => {});
  }
}

export default {
  async fetch(request: Request, env: IngestWorkerEnv, ctx: Ctx): Promise<Response> {
    if (!(await scrubEngineReady(env))) return NOT_CONFIGURED();
    let settings: IngestSettings | null;
    let analyticsSelection: AnalyticsConfig;
    try {
      settings = await ingestSettings(env);
      analyticsSelection = await ingestAnalyticsConfig(env);
      if (settings) settings = reserveAnalyticsSubrequests(settings, analyticsSelection);
    } catch (error) {
      // A malformed setting: relayhistory's envelope, retryable, never a bare 500.
      logSettingsInvalid(error);
      return NOT_CONFIGURED();
    }
    if (!settings) return NOT_CONFIGURED();
    // One sink per invocation: captured during the request, exported once in waitUntil (WORKER_LIMITS).
    const analytics = createAnalyticsSink(analyticsSelection, "session-ingest", "worker", {
      report: (counters) => log.warn("analytics export degraded", analyticsCounterFields(analyticsSelection.sink, counters)),
    });
    // One Hyperdrive connection per request; Hyperdrive pools the real ones.
    const client = new pg.Client({ connectionString: env.HYPERDRIVE!.connectionString });
    // A dropped socket surfaces on the next query as a coded 503, never as an uncaught error.
    // db_client_phase says whether end() had already run (log only; see db-error-class.ts).
    let ending = false;
    client.on("error", (err: Error) => log.error("session ingest db error", dbClientErrorFields(err, ending ? "ending" : "active")));
    let connected: Promise<void> | undefined;
    const run = async (text: string, params: unknown[]) => {
      connected ??= client.connect();
      await connected;
      return (await client.query(text, params as unknown[])) as unknown as { rows: Record<string, unknown>[] };
    };
    // INGEST_CONTROL_MIRROR_ROLE=on: a second connection, as the mirror-role login, opened only by a control call.
    const control = settings.controlMirrorRole ? new pg.Client({ connectionString: env.HYPERDRIVE_CONTROL_MIRROR!.connectionString }) : undefined;
    control?.on("error", (err: Error) => log.error("session ingest db error", dbClientErrorFields(err, ending ? "ending" : "active")));
    let controlConnected: Promise<void> | undefined;
    const controlRun = control ? async (text: string, params: unknown[]) => {
      controlConnected ??= control.connect();
      await controlConnected;
      return (await control.query(text, params as unknown[])) as unknown as { rows: Record<string, unknown>[] };
    } : undefined;
    const app = ingestApp(env, settings, run, { store: store(settings), keyRoot: settings.keyRoot }, analyticsSelection.sink !== "noop" ? analytics : undefined, controlRun);
    try {
      return await app.fetch(request);
    } finally {
      if (connected) { ending = true; ctx.waitUntil(client.end().catch(() => {})); }
      if (control && controlConnected) { ending = true; ctx.waitUntil(control.end().catch(() => {})); }
      // Bounded and never rejecting; the response is already final.
      if (analyticsSelection.sink !== "noop") ctx.waitUntil(analytics.shutdown());
    }
  },

  /**
   * INGEST_FANOUT: one message, one slice of a staged batch. A failure retries it
   * (then the DLQ: runbooks/session-ingest-rollout.md "Fan-out DLQ redrive"). While
   * the Worker is not configured (a missing or rotated secret) a message waits five
   * minutes per attempt instead of walking to the DLQ in seconds.
   */
  async queue(batch: { queue?: string; messages: QueueMessage[] }, env: IngestWorkerEnv): Promise<void> {
    if (!(await scrubEngineReady(env))) {
      // As while not configured: wait five minutes per attempt, never scrub with another engine.
      for (const message of batch.messages) message.retry({ delaySeconds: 300 });
      return;
    }
    const settings = await ingestSettings(env).catch((error: unknown) => { logSettingsInvalid(error); return null; });
    // Admission messages (INGEST_ADMISSION) are not canonical fanout: buffered mode admits them.
    const admission = batch.messages.filter((m) => (m.body as { kind?: unknown } | null)?.kind === "ingest-admission");
    if (admission.length > 0) {
      const connect = settings && env.HYPERDRIVE ? () => {
        const client = new pg.Client({ connectionString: env.HYPERDRIVE!.connectionString });
        client.on("error", (err: Error) => log.error("session ingest db error", dbClientErrorFields(err)));
        let connected: Promise<void> | undefined;
        return {
          run: async (text: string, params: unknown[]) => {
            connected ??= client.connect();
            await connected;
            return (await client.query(text, params as unknown[])) as unknown as { rows: Record<string, unknown>[] };
          },
          end: async () => { if (connected) await client.end(); },
        };
      } : null;
      await admitQueueBatch(admission, env, settings, connect, settings ? { store: store(settings), keyRoot: settings.keyRoot } : null);
      batch = { ...batch, messages: batch.messages.filter((m) => !admission.includes(m)) };
      if (batch.messages.length === 0) return;
    }
    if (settings?.acceptanceMode === "buffered") {
      for (const message of batch.messages) message.retry({delaySeconds:300});
      log.info("session ingest fanout refused", {reason:"buffered_publication_refused"});
      return;
    }
    const client = settings && env.HYPERDRIVE ? new pg.Client({ connectionString: env.HYPERDRIVE.connectionString }) : null;
    client?.on("error", (err: Error) => log.error("session ingest db error", dbClientErrorFields(err)));
    let connected: Promise<void> | undefined;
    const ledger = client
      ? sqlLedger(async (text, params) => {
          connected ??= client.connect();
          await connected;
          return (await client.query(text, params as unknown[])) as unknown as { rows: Record<string, unknown>[] };
        })
      : null;
    try {
      for (const message of batch.messages) {
        const body = message.body as FanoutMessage;
        if (!settings || !ledger || body?.kind !== "ingest-fanout") {
          log.error("session ingest fanout refused", { reason: settings ? "unknown_message" : "not_configured" });
          message.retry({ delaySeconds: 300 });
          continue;
        }
        try {
          const written = await fanout({ store: store(settings), keyRoot: settings.keyRoot }, body, zstd, ledger);
          log.info("session ingest fanout", {
            outcome: "ok",
            manifests: written.manifests.filter((m) => m.written).length,
            skipped: written.skipped,
            inserted: written.revisions.committed,
            count: body.to - body.from,
          });
          message.ack();
        } catch (error) {
          log.error("session ingest fanout failed", { error_code: (error as { code?: string }).code ?? "fanout_failed" });
          message.retry({ delaySeconds: 30 });
        }
      }
    } finally {
      if (connected) await client!.end().catch(() => {});
    }
  },
};
