/**
 * One JSON line per event, ids only. Section 12 of the plan: telemetry carries
 * ids, hashes, codes and counts, never session content, prompts, summaries,
 * paths, object bodies or foreign error text. The allowlist is enforced here,
 * at the only place a service writes a log line.
 */
import { scrubTextForLog as scrubText } from "@rhc/lib/scrub-engine/index.ts";

/** The analytics sink's operator counters (never analytics events themselves). */
const ANALYTICS_COUNTER_FIELDS = [
  "analytics_accepted", "analytics_dropped_queue_full", "analytics_dropped_invalid", "analytics_dropped_oversize",
  "analytics_dropped_rejected", "analytics_dropped_auth", "analytics_dropped_exhausted", "analytics_dropped_shutdown",
  "analytics_export_failures",
];

/** One async admission's wall time per phase (selfhost-admission.ts): deliverPrepared's timing_ms keys it may log. */
export const ADMISSION_PHASE_FIELDS: ReadonlyMap<string, string> = new Map([
  ["read", "admission_read_ms"], ["claim", "admission_claim_ms"], ["admission_gate", "admission_gate_ms"],
  ["objects", "admission_objects_ms"], ["commit", "admission_commit_ms"], ["finish", "admission_finish_ms"],
]);
const ADMISSION_PHASE_FIELDS_LIST = [...ADMISSION_PHASE_FIELDS.values()];

/** The ingest edge's seal pool (session-ingest/seal-pool.ts sealPoolLogFields): its size and counters only. */
export const SEAL_POOL_LOG_FIELDS = [
  "seal_pool_workers", "seal_pool_pooled", "seal_pool_fallback", "seal_pool_worker_errors", "seal_pool_respawned", "seal_pool_retired",
];

/**
 * Bob Costas's summary input (src/bob-costas/session-input.ts): how much of a capped session a
 * digest read, and the caps it logs at startup. Bounded counts only.
 */
const SUMMARY_INPUT_FIELDS = [
  "chunks_read", "chunks_total", "bytes_read", "names_dropped", "turns_dropped",
  "max_chunks", "max_input_bytes", "max_chunk_bytes",
  // ...and the bounded summary sweep's startup settings (src/bob-costas/sweep-bounded.ts).
  "window_seconds", "page_rows", "catchup_seconds",
  // ...and the summary claim settings and the age-out pass's counts (src/shared/summary-claim.ts).
  "fresh_first_hours", "max_age_days", "aged_out", "age_out_failed", "age_out_retained",
];

/** The streaming reconcile read budgets serve() logs at startup (searchIndexStreamBudgetWarning). */
const STREAM_BUDGET_FIELDS = ["max_read_bytes", "max_read_events", "largest_streamed_scope_bytes", "largest_streamed_scope_events"];

/**
 * READ_API_CANONICAL_DIAGNOSTICS (session-read-api/canonical-diagnostics.ts): one canonical read's phase timers and
 * chunk-cache counters. Bounded counts only, never an id.
 */
const CANONICAL_READ_FIELDS = ["canonical_pointer_ms", "canonical_wait_ms", "canonical_manifest_ms", "canonical_chunk_ms",
  "canonical_project_ms", "chunk_cache_hits", "chunk_cache_misses", "canonical_detail_count"];

/** The search pass's phase timers and write counters (session-pipeline/consumer.ts). */
const SEARCH_PHASE_FIELDS = ["source_read_ms", "index_scan_ms", "locked_apply_ms", "write_calls", "write_batches",
  // The committed search wake's clocks (session-pipeline/search-jobs.ts, design §0): publish and pointer series.
  "commit_to_searchable_ms", "pointer_to_searchable_ms"];

/**
 * The session pipeline consumer's queue and upload latency on its pass lines (session-pipeline/consumer.ts
 * lagFields): ms since the oldest SQS SentTimestamp and since the oldest S3 upload event time covered.
 */
const QUEUE_LATENCY_FIELDS = ["event_age_ms", "s3_event_age_ms"];

/**
 * The scheduled search-jobs run line's counters (session-pipeline/lambda.ts "search jobs run"): jobs whose run
 * failed, and the hosted work-group evidence catch-up's visited, enqueued and skipped sessions for that invocation.
 * Counts only (BOUNDED_COUNT_FIELDS), never an id. The catch-up's heartbeat row stays the readiness source.
 */
const SEARCH_JOBS_RUN_FIELDS = ["job_failed", "catch_up_visited", "catch_up_enqueued", "catch_up_skipped"];

/**
 * A read API failure's per-hop timing (session-read-api/read-timing.ts READ_TIMING_COUNT_FIELDS, pinned equal in
 * log.test.ts): whole milliseconds and counts only. `os_phase` is its enum (OS_PHASE_VALUES).
 */
export const READ_TIMING_FIELDS = [
  "step_coverage_ms", "step_partials_ms", "step_partials_scan_ms", "step_index_ms", "step_canonical_ms",
  "os_credentials_ms", "os_sign_ms", "os_gate_ms", "os_send_ms", "os_body_ms", "os_parse_ms", "os_retry_wait_ms",
  "os_presend_ms", "os_took_ms", "os_attempts", "os_retries",
  "loop_lag_max_ms", "loop_lag_total_ms",
  "pool_total", "pool_idle", "pool_waiting",
  "elapsed_ms",
];

export const ALLOWED_LOG_FIELDS = new Set([
  ...SEARCH_JOBS_RUN_FIELDS,
  // A read API failure's per-hop timing (READ_TIMING_FIELDS, bounded counts) and the search hop it was in (OS_PHASE_VALUES).
  ...READ_TIMING_FIELDS, "os_phase",
  // The session open's canonical retry line (session-read-api/app.ts): the CanonicalReadError reason, a closed set
  // (CANONICAL_REASON_VALUES; app.ts sends anything else as `other`).
  "canonical_reason",
  // The staged run summary line: the pass was answered from a cached size refusal (search-index.ts StagedRefusals).
  "cached_refusal",
  // One line per closed live stream (session-read-api/live-stream.ts): counts and store-to-send delay only.
  "frames", "events", "live_lag_p50_ms", "live_lag_max_ms",
  "service", "deployment", "deployment_id", "stage", "status", "outcome", "attempt",
  "trace_id", "span_id", "traceparent", "session_uuid", "session_uuid_source",
  "tenant_id", "org_id", "workspace_id", "machine_id", "harness", "session_id",
  "revision", "work_key", "error_code", "retryable", "duration_ms",
  "scrub_ruleset", "scrub_version", "redaction_count",
  "object_sha256", "bytes_raw", "bytes_stored", "chunk_count", "seq", "epoch", "offset",
  "model_id", "tokens_in", "tokens_out",
  "count", "inserted", "deleted", "manifests", "claimed", "acked", "retried", "exhausted", "listed", "enqueued", "skipped", "failed",
  "state", "rule", "kind", "port", "ok", "reason", "key_sha256", "manifest_key_sha256",
  "migration", "ledger_name", "ledger_sha", "accepted_as_alias_of",
  // Only the catalog-object refusal produced by the migrator's sequence guard.
  "migration_refusal_detail",
  "route", "correlation_id",
  // READ_API_LAGGING_AS_COMPLETE: how many sessions a search answered from a certified older pass (a count).
  "lagging_sessions",
  // Closed values only (src/session-ingest/db-error-class.ts): never a message or stack.
  "db_error_class", "db_error_code", "db_error_basis", "error_name",
  // The pg Client 'error' line's closed message shape, the first frame's function name and the
  // client phase (DB_ERROR_DETAIL_VALUES, FRAME_NAME_SHAPE, DB_CLIENT_PHASE_VALUES; anything else is
  // dropped; the mirrors are pinned in src/session-ingest/__tests__/db-error-class.test.ts).
  "db_error_detail", "error_frame", "db_client_phase",
  // ...and a 55000's closed refusal class (db-refusal-class.ts; DB_REFUSAL_VALUES, anything else dropped;
  // the mirror is pinned in src/session-ingest/__tests__/ingest-refusal-log.test.ts).
  "db_refusal",
  // The batch route's uploading client (src/session-ingest/client-agent.ts): closed values from the
  // User-Agent, never its text (CLIENT_KIND_VALUES, CLIENT_OS_VALUES, CLIENT_VERSION_SHAPE; mirrors pinned
  // in src/session-ingest/__tests__/ingest-refusal-log.test.ts).
  "client_kind", "client_version", "client_os",
  // Lock-wait alert line (session-ingest lockAlertFields): 55P03 / 57014, plus 40P01 for a buffer stage converted
  // to 429 (BufferLockBusy). The buffer lock retry line (deliver.ts BufferLockRetryFields): the failed retry's
  // SQLSTATE. Origin fence fallback (ledger-sql.ts): 42883. Read API buffered fence
  // logs (src/session-read-api/app.ts): the two-char SQLSTATE class only (BufferedFenced.sqlstateClass).
  "sqlstate",
  // Read API buffered search gate (src/session-read-api/app.ts gatedPage): bounded counts only,
  // see BOUNDED_COUNT_FIELDS.
  "buffered_checked", "buffered_dropped",
  // Self-host async admission consumer (src/session-ingest/selfhost-admission.ts): bounded counts only.
  "admission_backlog", "admission_oldest_age_ms", "admission_dead_letters", "admission_in_flight",
  // ...its upload-inbox promotion pass: bounded counts, and `upload_results` (`code:n,...`, built from fixed
  // result codes by uploadResultsField, never a key or id).
  "promoted", "waiting", "upload_due", "upload_origins", "upload_results",
  // ...a `ledger_store_*` retry's object-store HTTP status (LedgerUnavailableError.storeStatus): a bounded integer.
  "store_status",
  // ...and, with no HTTP status, its closed transport-failure class (STORE_CAUSE_VALUES; anything else dropped).
  "store_cause",
  // ...and one admission's wall time per phase (ADMISSION_PHASE_FIELDS): bounded counts only.
  ...ADMISSION_PHASE_FIELDS_LIST,
  // ...and which batch and which attempt it was (selfhost-admission.ts admissionLogTags): the first 8 hex of a
  // sha256 of the receipt directory and of the inbox key, so attempts of one batch group together. Never the key.
  "receipt_tag", "attempt_tag",
  // Search index failures (searchIndexErrorDetail): the adapter's bounded detail code only
  // (e.g. `http_429:bulk_items_812:bulk_bytes_4190000`), never backend text or a reason.
  "error_detail",
  // ...and, for a read deadline's timeout, which step it guarded (ERROR_STEP_VALUES; anything else dropped).
  "error_step",
  // Canonical projection reason codes (src/session-read-api/canonical.ts canonicalReasonCodeFields):
  // snake_case codes joined by `,`, never ids, keys or values.
  "reason_codes",
  // Analytics export counters (src/shared/analytics-config.ts analyticsCounterFields): bounded counts only.
  ...ANALYTICS_COUNTER_FIELDS,
  // The seal pool's size and counters (SEAL_POOL_LOG_FIELDS): bounded counts only.
  ...SEAL_POOL_LOG_FIELDS,
  // The consumer's streaming reconcile startup line (search-index.ts searchIndexStreamStartup):
  // `streaming` is on / off only (STREAMING_VALUES), the budgets bounded counts (STREAM_BUDGET_FIELDS).
  "streaming",
  ...STREAM_BUDGET_FIELDS,
  ...SEARCH_PHASE_FIELDS,
  // A canonical read's diagnostics (session-read-api/canonical-diagnostics.ts): how it was served (CANONICAL_CACHE_VALUES)
  // and its bounded phase timers and counters (CANONICAL_READ_FIELDS).
  "canonical_cache", "canonical_detail", "canonical_store_error",
  // ...the server-generated tag shared by a request's diagnostic lines and its request line (8 hex, LOG_TAG_SHAPE; never
  // the caller's x-correlation-id), the phase the read was in when the line was written (CANONICAL_PHASE_VALUES), and
  // whether that read had finished (a boolean).
  "canonical_request_tag", "canonical_phase", "canonical_read_finished",
  ...CANONICAL_READ_FIELDS,
  // The ingest origin claim fence fallback (src/session-ingest/ledger-sql.ts originScoped): epoch ms until which the
  // isolate uses the per-user functions; a bounded integer.
  "fallback_until_ms",
  ...SUMMARY_INPUT_FIELDS,
  // Summary regeneration (src/summary-regen/audit.ts): the session id is logged only as session_hash (sha256);
  // system and regeneration_reason are closed sets (ENUM_FIELDS); prior_* and failure_code are controlled codes.
  "session_hash", "system", "request_id", "prior_status", "prior_failure_code", "regeneration_reason", "failure_code",
  // The claims scheduler tick line (src/session-analysis/claims-scheduler.ts): bounded counts only.
  "selected", "skipped_budget", "skipped_control",
  // The ingest in-flight lease line (src/session-ingest/app.ts takeInflightLease): the age in ms of the oldest
  // live holder the key already had; a bounded integer. `same_origin`: whether at least one of those live holders
  // was taken with this request's origin; a boolean only (BOOLEAN_FIELDS), never the origin id.
  "age_ms", "same_origin",
  // The ingest bounded lock retry (src/session-ingest/deliver.ts LockRetryFields, INGEST_LOCK_RETRY_BUDGET_MS): retries
  // issued for one delivery (a bounded integer) and how they ended (LOCK_RETRY_OUTCOME_VALUES).
  "lock_retry_attempts", "lock_retry_outcome",
  // Bob Costas's summary latency line (src/bob-costas/handler.ts "summary first ready"): which publish made the
  // revision's summary ready first (SUMMARY_PATH_VALUES), where its upload time came from (UPLOAD_TS_SOURCE_VALUES),
  // and the upload and ready times in epoch ms (bounded integers); its age_ms is the field above.
  "summary_path", "upload_ts_source", "upload_ts_ms", "ready_ts_ms",
  // The session pipeline consumer's pass lines (session-pipeline/consumer.ts): latency as bounded counts
  // (QUEUE_LATENCY_FIELDS) and where the messages came from (QUEUE_ORIGIN_VALUES).
  ...QUEUE_LATENCY_FIELDS, "queue_origin",
  // The consumer's search debounce line (session-pipeline/consumer.ts, SEARCH_INDEX_DEBOUNCE_SECONDS): the requeue
  // delay in seconds; a bounded integer.
  "remaining_s",
  // "New sessions only" per session (src/session-ingest/capture-policy-hold.ts): the upload check mode
  // (CAPTURE_POLICY_MODE_VALUES) and, per batch, the sessions withheld and held (bounded counts).
  "capture_policy_mode", "capture_policy_withheld", "capture_policy_held",
]);

/**
 * Count fields that are emitted only as non-negative integers clamped to a ceiling. Anything else
 * (a string, a fraction, NaN, a negative or non-number value) is dropped, so these fields can
 * never carry free text or an identifier.
 */
export const BOUNDED_COUNT_FIELDS: ReadonlyMap<string, number> = new Map([
  ["buffered_checked", 100_000],
  ["buffered_dropped", 100_000],
  ["admission_backlog", 10_000_000],
  ["admission_oldest_age_ms", 10 * 365 * 24 * 3600 * 1000],
  ["admission_dead_letters", 10_000_000],
  ["admission_in_flight", 1_000],
  ["promoted", 100_000],
  ["waiting", 10_000_000],
  ["upload_due", 10_000_000],
  ["upload_origins", 1_000_000],
  ["store_status", 599],
  ["fallback_until_ms", Number.MAX_SAFE_INTEGER],
  ["capture_policy_withheld", 100_000],
  ["capture_policy_held", 100_000],
  ["selected", 100_000],
  ["skipped_budget", 100_000],
  ["skipped_control", 100_000],
  ["age_ms", 3_600_000],
  ["lock_retry_attempts", 100],
  ["upload_ts_ms", Number.MAX_SAFE_INTEGER],
  ["ready_ts_ms", Number.MAX_SAFE_INTEGER],
  ["remaining_s", 900],
  ...ADMISSION_PHASE_FIELDS_LIST.map((f): [string, number] => [f, 3_600_000]),
  ...ANALYTICS_COUNTER_FIELDS.map((f): [string, number] => [f, Number.MAX_SAFE_INTEGER]),
  ...SEAL_POOL_LOG_FIELDS.map((f): [string, number] => [f, Number.MAX_SAFE_INTEGER]),
  ...STREAM_BUDGET_FIELDS.map((f): [string, number] => [f, Number.MAX_SAFE_INTEGER]),
  ...SEARCH_PHASE_FIELDS.map((f): [string, number] => [f, Number.MAX_SAFE_INTEGER]),
  // As READ_TIMING_FIELDS: times up to an hour; the cache counters up to 10,000,000; at most 64 detail codes counted.
  ...CANONICAL_READ_FIELDS.map((f): [string, number] => [f, f.endsWith("_ms") ? 3_600_000 : f === "canonical_detail_count" ? 64 : 10_000_000]),
  ...SUMMARY_INPUT_FIELDS.map((f): [string, number] => [f, Number.MAX_SAFE_INTEGER]),
  ...QUEUE_LATENCY_FIELDS.map((f): [string, number] => [f, Number.MAX_SAFE_INTEGER]),
  ...SEARCH_JOBS_RUN_FIELDS.map((f): [string, number] => [f, 1_000_000]),
  // Times up to an hour; the counts (pool_*, os_attempts, os_retries) up to 10,000.
  ...READ_TIMING_FIELDS.map((f): [string, number] => [f, f.endsWith("_ms") ? 3_600_000 : 10_000]),
]);

function boundedCount(v: unknown, max: number): number | undefined {
  if (typeof v !== "number" || !Number.isInteger(v) || v < 0) return undefined;
  return Math.min(v, max);
}

/**
 * Enumerated fields: emitted only when the value is one of a closed set (else dropped), so they can never
 * carry free text. `store_cause` mirrors object-store STORE_TRANSPORT_CAUSES (log.test.ts pins the two equal).
 */
export const STORE_CAUSE_VALUES: ReadonlySet<string> = new Set([
  "econnreset", "etimedout", "econnrefused", "epipe", "abort", "timeout", "dns", "tls", "socket", "other",
]);
/** `streaming` on the consumer's streaming reconcile startup line. */
export const STREAMING_VALUES: ReadonlySet<string> = new Set(["on", "off"]);
/** `db_refusal` mirrors session-ingest DB_REFUSALS (ingest-refusal-log.test.ts pins the two equal). */
export const DB_REFUSAL_VALUES: ReadonlySet<string> = new Set([
  "generation_not_ready", "policy_expired", "policy_unavailable", "org_admission_closed", "org_prior_authority_unbound",
  "user_privacy_authority", "ack_seal", "native_custody_identity_changed", "source_row_privacy_fenced",
  "custody_privacy_inconsistent", "user_seal_missing", "receipt_proof_missing", "publication_transition", "other",
]);
/** `db_error_detail` / `db_client_phase` mirror session-ingest db-error-class.ts DB_ERROR_DETAILS / DB_CLIENT_PHASES. */
export const DB_ERROR_DETAIL_VALUES: ReadonlySet<string> = new Set(["socket_closed", "stream_state", "read_property", "not_function", "other", "none"]);
export const DB_CLIENT_PHASE_VALUES: ReadonlySet<string> = new Set(["active", "ending"]);
/** `client_kind` / `client_os` mirror session-ingest client-agent.ts CLIENT_KINDS / CLIENT_OSES (pinned in ingest-refusal-log.test.ts). */
export const CLIENT_KIND_VALUES: ReadonlySet<string> = new Set(["desktop", "other"]);
export const CLIENT_OS_VALUES: ReadonlySet<string> = new Set(["macos", "linux", "windows", "other"]);
/** Summary regeneration reasons and systems (src/summary-regen/settings.ts REGEN_REASONS pins the same set). */
export const REGEN_REASON_VALUES: ReadonlySet<string> = new Set([
  "turns_gained", "idle_uncovered", "ended_uncovered", "retry_backoff", "config_changed", "operator_requeue", "version_backfill",
]);
/** `lock_retry_outcome` mirrors session-ingest deliver.ts LOCK_RETRY_OUTCOMES (pinned equal in lock-retry-budget.test.ts). */
export const LOCK_RETRY_OUTCOME_VALUES: ReadonlySet<string> = new Set(["succeeded_after_retry", "exhausted", "not_retryable"]);
export const REGEN_SYSTEM_VALUES: ReadonlySet<string> = new Set(["bob_costas", "brief"]);
/** `summary_path` / `upload_ts_source` on Bob Costas's "summary first ready" line (handler.ts SummaryPath, UploadTsSource). */
export const SUMMARY_PATH_VALUES: ReadonlySet<string> = new Set(["dedicated", "shared_sibling"]);
export const UPLOAD_TS_SOURCE_VALUES: ReadonlySet<string> = new Set(["manifest_updated_at", "none"]);
/** `queue_origin` mirrors session-pipeline s3-events.ts QueueOrigin (pinned equal in log.test.ts). */
export const QUEUE_ORIGIN_VALUES: ReadonlySet<string> = new Set(["s3", "requeue", "sweep"]);
/** capture-policy-hold.ts CapturePolicyMode (RELAYHISTORY_SELFHOST_CAPTURE_POLICY_UPLOADS). */
export const CAPTURE_POLICY_MODE_VALUES: ReadonlySet<string> = new Set(["report", "enforce"]);
/** `error_step` mirrors session-read-api page.ts DeadlineStep (pinned equal in log.test.ts). */
export const ERROR_STEP_VALUES: ReadonlySet<string> = new Set(["coverage", "partials", "partials_scan", "index"]);
/**
 * `canonical_reason`: every literal CanonicalReadError reason in the read API, plus `other` (read-timing.test.ts scans
 * the source and pins each literal here). A reason built at runtime is logged as `other` (app.ts canonicalReason).
 */
export const CANONICAL_REASON_VALUES: ReadonlySet<string> = new Set([
  "analysis_cache_unavailable", "analysis_wakeup", "authorization", "canonical_projection_incomplete",
  "canonical_unavailable", "chunk_bound", "chunk_digest_mismatch", "chunk_invalid", "chunk_missing", "cursor",
  "cursor_scope", "deadline", "event_invalid", "forbidden", "legacy_evidence_invalid", "manifest_invalid",
  "manifest_mismatch", "manifest_unscrubbed", "metadata_bound", "metadata_parse", "metadata_unavailable",
  "not_configured", "object_missing", "parameter", "pointer_bound", "pointer_invalid", "pointer_namespace_mismatch",
  "pointer_namespace_unqualified", "prefix_mismatch", "route", "row_bound", "source_generation_changed",
  "storage_namespace_invalid", "tenant_mismatch", "timing_turns_unknown", "too_large", "transcript_json_invalid",
  "other",
]);
/** `os_phase` mirrors search-index contracts.ts SEARCH_HOP_PHASES (pinned equal in log.test.ts). */
export const OS_PHASE_VALUES: ReadonlySet<string> = new Set(["credentials", "sign", "gate", "send", "body", "parse", "retry_wait", "done"]);
/** `canonical_cache`: how a canonical read was served (session-read-api/canonical-diagnostics.ts CanonicalCacheOutcome). */
export const CANONICAL_CACHE_VALUES: ReadonlySet<string> = new Set(["uncached", "unserved", "absent", "hit", "joined", "built", "unshared"]);
/**
 * `canonical_detail`: the first detail code of a refused canonical read (CanonicalReadError.details, from
 * readCanonicalScope's reasons and the chunk reader's PipelineError codes), plus `other`. canonical-diagnostics.test.ts
 * scans canonical-projection.ts and pins each literal reason here; anything else is sent as `other`.
 */
export const CANONICAL_DETAIL_VALUES: ReadonlySet<string> = new Set([
  "manifest_missing", "manifest_key_mismatch", "manifest_unscrubbed", "canonical_session_mismatch", "scrub_ruleset_unsupported",
  "scope_too_large", "manifest_unreadable", "fold_failed", "manifest_fold_failed", "event_owner_conflict", "projection_failed",
  "directory_event_metadata_invalid", "directory_display_bound", "directory_display_duplicate", "directory_display_missing",
  "legacy_provenance_invalid", "source_missing", "raw_format_unsupported", "chunk_too_large", "chunk_missing",
  "chunk_unavailable", "chunk_digest_mismatch", "chunk_decompress_failed", "chunk_not_utf8", "other",
]);
/** `canonical_phase`: the last phase a canonical read entered (session-read-api/canonical-diagnostics.ts CanonicalReadPhase). */
export const CANONICAL_PHASE_VALUES: ReadonlySet<string> = new Set(["manifests", "chunks", "projection", "done"]);
/** `canonical_store_error`: an ObjectStoreError's code (packages/object-store errors.ts ObjectStoreErrorCode), plus `other`. */
export const CANONICAL_STORE_ERROR_VALUES: ReadonlySet<string> = new Set([
  "not_found", "already_exists", "precondition_failed", "content_mismatch", "invalid_key", "invalid_argument",
  "unsupported", "unauthorized", "transient", "backend", "other",
]);
const ENUM_FIELDS: ReadonlyMap<string, ReadonlySet<string>> = new Map([
  ["store_cause", STORE_CAUSE_VALUES], ["streaming", STREAMING_VALUES],
  ["db_refusal", DB_REFUSAL_VALUES], ["client_kind", CLIENT_KIND_VALUES], ["client_os", CLIENT_OS_VALUES],
  ["regeneration_reason", REGEN_REASON_VALUES], ["system", REGEN_SYSTEM_VALUES],
  ["db_error_detail", DB_ERROR_DETAIL_VALUES], ["db_client_phase", DB_CLIENT_PHASE_VALUES],
  ["lock_retry_outcome", LOCK_RETRY_OUTCOME_VALUES], ["queue_origin", QUEUE_ORIGIN_VALUES],
  ["summary_path", SUMMARY_PATH_VALUES], ["upload_ts_source", UPLOAD_TS_SOURCE_VALUES],
  ["capture_policy_mode", CAPTURE_POLICY_MODE_VALUES], ["error_step", ERROR_STEP_VALUES],
  ["os_phase", OS_PHASE_VALUES], ["canonical_reason", CANONICAL_REASON_VALUES],
  ["canonical_cache", CANONICAL_CACHE_VALUES], ["canonical_detail", CANONICAL_DETAIL_VALUES],
  ["canonical_store_error", CANONICAL_STORE_ERROR_VALUES], ["canonical_phase", CANONICAL_PHASE_VALUES],
]);
/** Shaped fields: emitted only when the string matches its pattern AND the scrubber leaves it unchanged (else
 * dropped). `client_version` is a release version (client-agent.ts CLIENT_VERSION, pinned equal in
 * ingest-refusal-log.test.ts): never a token, hostname or hex id. */
export const CLIENT_VERSION_SHAPE = /^[0-9]{1,5}(?:\.[0-9]{1,5}){1,3}(?:-[0-9A-Za-z.]{1,16})?$/;
export const LOG_TAG_SHAPE = /^[0-9a-f]{8}$/;

/** `error_frame`: a function name only (db-error-class.ts FRAME_NAME, pinned equal); never a path, line or text. */
export const FRAME_NAME_SHAPE = /^(?=.{1,64}$)[A-Za-z_$][A-Za-z0-9_$]*(?:\.[A-Za-z_$][A-Za-z0-9_$]*){0,3}$/;
/** Boolean fields: emitted only when the value is `true` or `false` (else dropped), so they can never carry text or an id. */
export const BOOLEAN_FIELDS: ReadonlySet<string> = new Set(["same_origin", "canonical_read_finished"]);
const SHAPED_FIELDS: ReadonlyMap<string, RegExp> = new Map([["client_version", CLIENT_VERSION_SHAPE], ["receipt_tag", LOG_TAG_SHAPE], ["attempt_tag", LOG_TAG_SHAPE], ["canonical_request_tag", LOG_TAG_SHAPE], ["error_frame", FRAME_NAME_SHAPE]]);

/**
 * The one field rule shared by log lines (logLine/emit) and span attributes (telemetry.ts
 * spanAttrs): the value to emit for `key`, or undefined to drop it. A key off the allowlist is
 * dropped; a BOOLEAN_FIELDS key survives only as true or false; a BOUNDED_COUNT_FIELDS key
 * survives only as a clamped non-negative integer; a string is scrubbed and truncated. Other
 * values pass through (callers narrow further by type).
 */
export function sanitizeLogField(key: string, value: unknown): unknown {
  if (!ALLOWED_LOG_FIELDS.has(key) || value === undefined) return undefined;
  if (key === "migration_refusal_detail") {
    if (typeof value !== "string" ||
        !value.startsWith("96bulls: objects of unrecorded migrations already exist:") ||
        !/^[A-Za-z0-9_ .,;:()[\]-]+$/.test(value) || scrubText(value) !== value) return undefined;
    return value.slice(0, 1200);
  }
  if (BOOLEAN_FIELDS.has(key)) return typeof value === "boolean" ? value : undefined;
  const allowed = ENUM_FIELDS.get(key);
  if (allowed !== undefined) return typeof value === "string" && allowed.has(value) ? value : undefined;
  const shape = SHAPED_FIELDS.get(key);
  if (shape !== undefined) return typeof value === "string" && shape.test(value) && scrubText(value) === value ? value : undefined;
  const max = BOUNDED_COUNT_FIELDS.get(key);
  if (max !== undefined) return boundedCount(value, max);
  // Strings are scrubbed again before emit as a backstop; ids never match a rule.
  return typeof value === "string" ? scrubText(value).slice(0, 256) : value;
}

export type Level = "debug" | "info" | "warn" | "error";
const service = process.env.OTEL_SERVICE_NAME ?? "96bulls";
const deployment = process.env.DEPLOYMENT ?? "selfhost";
const deploymentId = process.env.DEPLOYMENT_ID ?? "local";

function filter(fields: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(fields)) {
    const safe = sanitizeLogField(k, v);
    if (safe !== undefined) out[k] = safe;
  }
  return out;
}

/** The JSON line `emit` writes, for a runtime without process streams (the session read Worker logs it to the console). */
export function logLine(level: Level, message: string, fields: Record<string, unknown>): string {
  return JSON.stringify({
    ts: new Date().toISOString(),
    level,
    service,
    deployment,
    deployment_id: deploymentId,
    message: scrubText(message).slice(0, 200),
    ...filter(fields),
  });
}

function emit(level: Level, message: string, fields: Record<string, unknown>) {
  const line = logLine(level, message, fields);
  if (level === "error" || level === "warn") process.stderr.write(line + "\n");
  else process.stdout.write(line + "\n");
}

export const log = {
  debug: (m: string, f: Record<string, unknown> = {}) => emit("debug", m, f),
  info: (m: string, f: Record<string, unknown> = {}) => emit("info", m, f),
  warn: (m: string, f: Record<string, unknown> = {}) => emit("warn", m, f),
  error: (m: string, f: Record<string, unknown> = {}) => emit("error", m, f),
};

/** The code and retryable flag of an error, never its message. */
export function errorFields(err: unknown): Record<string, unknown> {
  const e = err as { code?: unknown; retryable?: unknown; name?: unknown };
  return {
    error_code: typeof e?.code === "string" ? e.code : typeof e?.name === "string" ? e.name : "unknown",
    ...(typeof e?.retryable === "boolean" ? { retryable: e.retryable } : {}),
  };
}

/** A SearchIndexError detail code: identifier tokens joined by `:`, never free text (emitted truncated to 256). */
const SEARCH_ERROR_DETAIL = /^[a-z0-9_.:]+$/;

/**
 * `{ error_detail }` for a search index adapter error (SearchIndexError, matched by
 * name so either package copy qualifies) whose detail is a bounded code; `{}` for
 * anything else. Never another error's message or `detail` (a pg error's detail
 * quotes row values).
 */
export function searchIndexErrorDetail(err: unknown): { error_detail?: string } {
  const e = err as { name?: unknown; detail?: unknown };
  if (e?.name !== "SearchIndexError" || typeof e.detail !== "string" || !SEARCH_ERROR_DETAIL.test(e.detail)) return {};
  return { error_detail: e.detail.slice(0, 256) };
}
