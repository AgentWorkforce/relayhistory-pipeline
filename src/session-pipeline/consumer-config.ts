/**
 * Configuration of the self-host pipeline consumer service
 * (SERVICE=session-pipeline-consumer, consumer-service.ts) and its one-shot
 * owner bootstrap (SERVICE=session-pipeline-consumer-bootstrap,
 * consumer-bootstrap.ts), from the environment only. Mirrors the
 * session-read-api service-config pattern: dormant by default, and a typo
 * never silently means either.
 *
 *   RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER  unset | "" | "false" (default: dormant) |
 *                                   exactly "true" (no trimming, case-sensitive);
 *                                   anything else is a startup error
 *   RELAYHISTORY_PIPELINE_CONSUMER_SECRET     enabled only: the consumer secret JSON
 *                                   ({ hoopdb_url, search? }, owner URL for bootstrap,
 *                                   runtime-role URL for the reconciler; never a
 *                                   reader URL). A clickhouse block is refused:
 *                                   the hosted binding has no place here
 *   SEARCH_INDEX_BACKEND                      enabled only: postgres | opensearch (managed
 *                                   AWS index, SEARCH_INDEX_OPENSEARCH_*; projection state
 *                                   stays in Postgres); anything else fails startup
 *   SEARCH_INDEX_OPENSEARCH_BULK_MAX_BYTES    opensearch only: upper bound of one _bulk
 *                                   request body in bytes, default 4194304 (4 MiB;
 *                                   Amazon OpenSearch caps a request at 10 MiB on
 *                                   small instance types). A positive integer; unset,
 *                                   zero or malformed means the default. A larger
 *                                   single document is sent alone. Read by the
 *                                   adapter (openSearchConfigFromInput), passed
 *                                   through with the other SEARCH_INDEX_OPENSEARCH_*
 *   SEARCH_INDEX_POSTGRES_BACKEND_ID          enabled only: the projection-state backend id
 *                                   the search writer records under (required;
 *                                   not a credential). Format is validated by the
 *                                   projection state itself
 *                                   ("search state configuration invalid")
 *   SESSION_POSTGRES_TLS_PROFILE              enabled: required explicitly (supabase |
 *                                   custom-ca with SESSION_POSTGRES_CA_FILE /
 *                                   SESSION_POSTGRES_CA_SHA256). There is no implicit
 *                                   default here: the shared helper would otherwise
 *                                   silently pin the Supabase CA on a self-host install
 *   PIPELINE_KEY_PREFIX                       enabled: the bare deployment object base
 *                                   (e.g. `96bulls`; the org is appended at
 *                                   runtime as `<base>/<orgId>`), required.
 *                                   A trailing org-shaped segment (e.g.
 *                                   `96bulls/org_1`) fails startup: it would
 *                                   double the org on every key
 *   PIPELINE_RECONCILE_LOOKBACK_MINUTES       reconcile window in minutes, default 30,
 *                                   minimum 1; must be greater than EVERY
 *   CONSUMER_RECONCILE_EVERY_MINUTES          poll cadence in minutes, default 5, minimum 1
 *   PIPELINE_FANOUT                           off (only supported value: the self-host
 *                                   consumer is terminal and fans out nothing;
 *                                   postgres is refused)
 *   CONSUMER_UNHEALTHY_FILE                   path written when consecutive tick
 *                                   failures force an exit (for a compose
 *                                   healthcheck or watcher); default
 *                                   /tmp/session-pipeline-consumer.unhealthy
 *   MESSAGE_ORIGIN_LABELS_ENABLED             enabled only: exactly "true" labels who wrote
 *                                   each event in the index rows (actor_name /
 *                                   subagent_id, docs/message-origin.md); default off.
 *   SEARCH_INDEX_PREREAD_ENABLED              enabled only: unset | "" | "false" is off;
 *                                   exactly "true" requests the search pre-read. The portable
 *                                   adapter/staged/output-facts paths stay on the base path.
 *                                   Anything else fails startup.
 *   SEARCH_INDEX_CHUNK_CACHE_BYTES            stored chunk bodies kept by content address for the
 *                                   life of the consumer (canonical-snapshot-cache.ts ChunkBodies),
 *                                   so a session's next pass fetches only what is not kept (only
 *                                   its new chunks when the session fits the budget; a streamed
 *                                   scope larger than it still re-fetches); every per-chunk check
 *                                   still runs. 1MiB..8GiB (MiB/GiB suffix); unset or "" is off;
 *                                   anything else fails startup. Not used with READER_MAX_RULESET.
 *   SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED enabled only: unset | "" | "false" is off;
 *                                   exactly "true" makes the pointer stage ignore put and
 *                                   delete events for the sessionless per-origin bucket
 *                                   (h=_none/s=_origin) before any lookup; existing rows are
 *                                   not touched. Anything else fails startup.
 *   RELAYHISTORY_SELFHOST_OUTPUT_FACTS        enabled only: exactly "true" (no trimming,
 *                                   case-sensitive) also writes output facts
 *                                   (sessions.session_event_facts /
 *                                   session_output_facts, migration 045040) through the
 *                                   Postgres facts store inside the same transaction as
 *                                   the directory events; unset or any other value is
 *                                   off (default off, never a startup error). Sessions
 *                                   ingested before the flag have no facts (bootstrap
 *                                   is a later PR)
 *   HOOPDB_URL                                runWorker (health/readiness gates) opens its
 *                                   own pool from this variable. It must equal the
 *                                   secret's hoopdb_url (same role, same database);
 *                                   the service sets it from the secret when unset
 *                                   and refuses to start on a mismatch, so the live
 *                                   gates can never evaluate a different identity
 *                                   than the one that writes
 *   SEARCH_INDEX_MAX_SCOPE_BYTES              enabled only: the search index pass's scope
 *   SEARCH_INDEX_MAX_SCOPE_EVENTS             limits (search-index.ts searchIndexLimitsFromEnv):
 *   SEARCH_INDEX_MAX_ROWS                     bytes (MiB / GiB suffix allowed) 64 MiB..256 MiB,
 *                                   events 100000..1000000, rows 500000..1000000. Unset
 *                                   or "" keeps SEARCH_INDEX_DEFAULT_LIMITS; anything
 *                                   else fails startup before any connection opens.
 *                                   A scope above them is indexed partial. Never read
 *                                   by the hosted Lambda
 *   SEARCH_INDEX_STREAMING_ENABLED            enabled only, default on (unset or ""):
 *                                   streams a scope above those limits (issue 610
 *                                   Phase 2) instead of indexing it partial. Unset
 *                                   with RELAYHISTORY_SELFHOST_OUTPUT_FACTS="true" is
 *                                   off (logged, no failure) and "true" with it fails
 *                                   startup, unless the staged reconcile is on (it stages
 *                                   the facts); "false" is off; anything else fails startup
 *   SEARCH_INDEX_STREAM_MAX_READ_BYTES        streaming only: bytes / records read, summed
 *   SEARCH_INDEX_STREAM_MAX_READ_EVENTS       over every pass of one scope (search-index.ts
 *                                   searchIndexStreamFromEnv). Unset: 2 GiB / 2000000
 *                                   (scopes up to 512 MiB / 500000 stream); accepted
 *                                   from 4x the limits above up to that
 *   SEARCH_INDEX_STAGED_RECONCILE_ENABLED     enabled only, default on since Phase 3 slice 4
 *                                   (unset or ""; search-index.ts searchIndexStagedState):
 *                                   the staged reconcile: the index scan walks keyset pages
 *                                   (no search_index_truncated up to the cap), the streaming
 *                                   budgets above bound each pass instead of their sum, and
 *                                   the records one pass keys are capped at 500000
 *                                   (stream_keyed_records_cap). Unset with
 *                                   SEARCH_INDEX_STREAMING_ENABLED="false" is off (one info
 *                                   line, no failure); "false" is off exactly as before the
 *                                   staged reconcile; "true" fails startup unless streaming
 *                                   resolved on. On, migration 20261105062110 is required at
 *                                   startup, and with RELAYHISTORY_SELFHOST_OUTPUT_FACTS="true"
 *                                   it stages the facts (migration 20261105062140); any other
 *                                   value fails startup. Never read by the hosted Lambda or
 *                                   the large-read worker
 *   ANALYTICS_SINK                            unset | "" | "noop" (default: no analytics) |
 *                                   "collector" (one installation-scoped
 *                                   session_pipeline.index_tick_completed per completed
 *                                   tick: counts only). "posthog" and any ANALYTICS_POSTHOG_*
 *                                   value refuse startup (src/shared/analytics-config.ts)
 *
 * Dormant (flag off): nothing else is read or required; the process idles
 * without opening the database. Errors name the variable, never its value.
 */
import { openSearchProjectionId } from "../shared/opensearch-composition.ts";
import { cacheBytes } from "../session-read-api/canonical-snapshot-cache.ts";
import { searchSecret } from "../shared/search-composition.ts";
import { parseCompleteSince } from "../session-read-api/config.ts";
import { destinationPolicy } from "../shared/destination-url.ts";
import { analyticsConfig, type AnalyticsConfig } from "../shared/analytics-config.ts";
import { MESSAGE_ORIGIN_LABELS_VAR, messageOriginLabelsEnabled } from "../../packages/pipeline/src/lib/pipeline/message-origin.ts";

export const CONSUMER_SERVICE_FLAG = "RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER";
export const CONSUMER_SECRET_VAR = "RELAYHISTORY_PIPELINE_CONSUMER_SECRET";
export const CONSUMER_BACKEND_VAR = "SEARCH_INDEX_BACKEND";
export const CONSUMER_BACKEND_ID_VAR = "SEARCH_INDEX_POSTGRES_BACKEND_ID";
export const CONSUMER_KEY_PREFIX_VAR = "PIPELINE_KEY_PREFIX";
export const CONSUMER_TLS_PROFILE_VAR = "SESSION_POSTGRES_TLS_PROFILE";
export const CONSUMER_OUTPUT_FACTS_VAR = "RELAYHISTORY_SELFHOST_OUTPUT_FACTS";
export const CONSUMER_SEARCH_PREREAD_VAR = "SEARCH_INDEX_PREREAD_ENABLED";

/** SEARCH_INDEX_CHUNK_CACHE_BYTES (see the header): `{}` when unset or empty; fails startup on a bad value. */
export function consumerChunkCacheFromEnv(env: NodeJS.ProcessEnv): { searchChunkCacheBytes?: number } {
  let bytes: number | undefined;
  try { bytes = cacheBytes(env, "SEARCH_INDEX_CHUNK_CACHE_BYTES"); }
  catch (error) { throw new Error(`pipeline consumer: ${(error as Error).message}`); }
  return bytes !== undefined ? { searchChunkCacheBytes: bytes } : {};
}
export const CONSUMER_SKIP_ORIGIN_BUCKET_VAR = "SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED";
/**
 * CONSUMER_SEARCH_LANES: exactly "true" (default off) splits the search work by size. A scope the whole read admits
 * is indexed where it is found (the scheduled tick, or the manifest-advance search lane); a scope that would stream
 * or stage is handed to one large-scope lane, so no session waits behind a large one. The tick's completion (the
 * high-water mark) then no longer waits for stale sessions, whose search pass the freshness re-send owes anyway.
 */
export const CONSUMER_SEARCH_LANES_VAR = "CONSUMER_SEARCH_LANES";
/**
 * SEARCH_INDEX_LAG_CERTIFY: exactly "true" (default off; needs CONSUMER_SEARCH_LANES) keeps each scope's newest
 * complete pass in the search state and certifies, for a scope handed to the large-scope lane, that its newer
 * pointer revisions only appended plain inserts (lag-certify.ts), so the read API may serve it as lagging. Needs the
 * consumer bootstrap's lag-safe columns (postgres-search-state.ts LAG_CERTIFY_COLUMNS); refuses to start without them.
 */
export const CONSUMER_LAG_CERTIFY_VAR = "SEARCH_INDEX_LAG_CERTIFY";

export interface ConsumerSecret {
  hoopdb_url: string;
  search?: unknown;
}

export type ConsumerSearchBackend = "postgres" | "opensearch";

export type ConsumerServiceConfig =
  | { enabled: false }
  | {
      enabled: true;
      secret: ConsumerSecret;
      searchBackend: ConsumerSearchBackend;
      backendId: string;
      /** Coverage floor shared with the reader (partials treats any other floor as stale). */
      floorMs: number;
      keyPrefix: string;
      lookbackMinutes: number;
      everyMinutes: number;
      fanout: "off";
      unhealthyFile: string;
      /** RELAYHISTORY_SELFHOST_OUTPUT_FACTS is exactly "true" (default off). */
      outputFacts: boolean;
      /** MESSAGE_ORIGIN_LABELS_ENABLED is exactly "true" (default off): index rows label who wrote each event. */
      originLabels: boolean;
      /** SEARCH_INDEX_PREREAD_ENABLED is exactly "true" (default off). */
      searchPreRead: boolean;
      /** SEARCH_INDEX_CHUNK_CACHE_BYTES (default off): the chunk body cache's byte budget. */
      searchChunkCacheBytes?: number;
      /** SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED is exactly "true" (default off). */
      pointerSkipOriginBucket: boolean;
      /** CONSUMER_SEARCH_LANES is exactly "true" (default off). */
      searchLanes: boolean;
      /** SEARCH_INDEX_LAG_CERTIFY is exactly "true" (default off; only with searchLanes). */
      lagCertify: boolean;
      /** ANALYTICS_* (src/shared/analytics-config.ts, self-host profile: noop or collector). Absent = noop. */
      analytics?: AnalyticsConfig;
    };

/** `RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER`: exactly "true" enables; unset, empty or "false" is off; anything throws. */
export function consumerServiceEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = env[CONSUMER_SERVICE_FLAG];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  throw new Error(`96bulls: ${CONSUMER_SERVICE_FLAG} must be true or false`);
}

/** Strict positive-int knob: read from the given env (never process.env), minimum 1; anything else throws naming the variable. */
export function strictMinutes(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === "") return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value < 1) throw new Error(`96bulls: ${name} must be an integer number of minutes, at least 1`);
  return value;
}

/** Strict default-off grammar shared with the hosted flag: exact true/false, no trimming. */
export function consumerSearchPreReadFromEnv(env: NodeJS.ProcessEnv): boolean {
  const raw = env[CONSUMER_SEARCH_PREREAD_VAR];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  throw new Error(`pipeline consumer: ${CONSUMER_SEARCH_PREREAD_VAR} must be true or false`);
}

/** Same strict default-off grammar as the hosted SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED. */
export function consumerSkipOriginBucketFromEnv(env: NodeJS.ProcessEnv): boolean {
  const raw = env[CONSUMER_SKIP_ORIGIN_BUCKET_VAR];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  throw new Error(`pipeline consumer: ${CONSUMER_SKIP_ORIGIN_BUCKET_VAR} must be true or false`);
}

/** CONSUMER_SEARCH_LANES, the same strict default-off grammar: exact true/false, no trimming. */
export function consumerSearchLanesFromEnv(env: NodeJS.ProcessEnv): boolean {
  const raw = env[CONSUMER_SEARCH_LANES_VAR];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  throw new Error(`pipeline consumer: ${CONSUMER_SEARCH_LANES_VAR} must be true or false`);
}

/** SEARCH_INDEX_LAG_CERTIFY, the same strict default-off grammar; on needs CONSUMER_SEARCH_LANES on. */
export function consumerLagCertifyFromEnv(env: NodeJS.ProcessEnv): boolean {
  const raw = env[CONSUMER_LAG_CERTIFY_VAR];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw !== "true") throw new Error(`pipeline consumer: ${CONSUMER_LAG_CERTIFY_VAR} must be true or false`);
  if (!consumerSearchLanesFromEnv(env)) throw new Error(`pipeline consumer: ${CONSUMER_LAG_CERTIFY_VAR}=true needs ${CONSUMER_SEARCH_LANES_VAR}=true`);
  return true;
}

/** Parse and check the secret's shape. Never echoes a value. */
export function parseConsumerSecret(text: string): ConsumerSecret {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new Error("pipeline consumer secret is not JSON");
  }
  const v = value as Partial<ConsumerSecret> & { clickhouse?: unknown } | null;
  if (!v || typeof v.hoopdb_url !== "string" || !/^postgres(ql)?:\/\//.test(v.hoopdb_url))
    throw new Error("pipeline consumer secret has no hoopdb_url");
  if (v.clickhouse !== undefined)
    throw new Error("pipeline consumer secret must not carry a clickhouse block in self-host");
  if (v.search !== undefined) searchSecret(v.search);
  return { hoopdb_url: v.hoopdb_url, ...(v.search !== undefined ? { search: v.search } : {}) };
}

export function consumerServiceConfig(env: NodeJS.ProcessEnv = process.env): ConsumerServiceConfig {
  if (!consumerServiceEnabled(env)) return { enabled: false };
  destinationPolicy(env); // ALLOW_IN_CLUSTER_HTTP: a typo fails startup even when no URL is set
  const secretText = env[CONSUMER_SECRET_VAR];
  if (!secretText) throw new Error(`96bulls: ${CONSUMER_SERVICE_FLAG}=true needs ${CONSUMER_SECRET_VAR}`);
  const profile = env[CONSUMER_TLS_PROFILE_VAR];
  if (profile !== "supabase" && profile !== "custom-ca")
    throw new Error(`96bulls: ${CONSUMER_SERVICE_FLAG}=true needs ${CONSUMER_TLS_PROFILE_VAR} to be supabase or custom-ca`);
  const backend = env[CONSUMER_BACKEND_VAR];
  if (backend !== "postgres" && backend !== "opensearch") throw new Error(`96bulls: ${CONSUMER_BACKEND_VAR} must be postgres or opensearch for the self-host consumer`);
  const configuredBackendId = env[CONSUMER_BACKEND_ID_VAR];
  if (!configuredBackendId) throw new Error(`96bulls: ${CONSUMER_SERVICE_FLAG}=true needs ${CONSUMER_BACKEND_ID_VAR}`);
  const backendId = backend === "opensearch" ? openSearchProjectionId(env, configuredBackendId) : configuredBackendId;
  const keyPrefix = env[CONSUMER_KEY_PREFIX_VAR];
  if (!keyPrefix) throw new Error(`96bulls: ${CONSUMER_SERVICE_FLAG}=true needs ${CONSUMER_KEY_PREFIX_VAR}`);
  // Org-from-prefix layout appends the org at runtime (`<base>/<orgId>`): a
  // configured base that already ends in an org-shaped segment would double
  // the org on every key, so fail startup instead of misrouting silently.
  // The error names the variable, never the value.
  if (/^org[-_][A-Za-z0-9_-]+$/.test(keyPrefix.split("/").pop() ?? ""))
    throw new Error(`96bulls: ${CONSUMER_KEY_PREFIX_VAR} must be the bare deployment base; it must not end in an org-shaped segment`);
  const fanout = env.PIPELINE_FANOUT ?? "off";
  if (fanout !== "off") throw new Error("pipeline consumer: PIPELINE_FANOUT must be off (the self-host consumer fans out nothing)");
  const lookbackMinutes = strictMinutes(env, "PIPELINE_RECONCILE_LOOKBACK_MINUTES", 30);
  const everyMinutes = strictMinutes(env, "CONSUMER_RECONCILE_EVERY_MINUTES", 5);
  if (lookbackMinutes <= everyMinutes)
    throw new Error("pipeline consumer: PIPELINE_RECONCILE_LOOKBACK_MINUTES must be greater than CONSUMER_RECONCILE_EVERY_MINUTES");
  // Same parser as the reader: unset or malformed fails closed, never a silent 0.
  // The writer must record the reader's floor or partials lists every session as stale.
  const floorMs = parseCompleteSince(env.READ_API_COMPLETE_SINCE);
  const unhealthyFile = env.CONSUMER_UNHEALTHY_FILE ?? "/tmp/session-pipeline-consumer.unhealthy";
  const analytics = analyticsConfig(env, "selfhost");
  return {
    enabled: true, secret: parseConsumerSecret(secretText), searchBackend: backend, backendId, floorMs, keyPrefix, lookbackMinutes, everyMinutes, fanout, unhealthyFile,
    outputFacts: env[CONSUMER_OUTPUT_FACTS_VAR] === "true",
    originLabels: messageOriginLabelsEnabled(env[MESSAGE_ORIGIN_LABELS_VAR]),
    searchPreRead: consumerSearchPreReadFromEnv(env),
    ...consumerChunkCacheFromEnv(env),
    pointerSkipOriginBucket: consumerSkipOriginBucketFromEnv(env),
    searchLanes: consumerSearchLanesFromEnv(env),
    lagCertify: consumerLagCertifyFromEnv(env),
    ...(analytics.sink !== "noop" ? { analytics } : {}),
  };
}
