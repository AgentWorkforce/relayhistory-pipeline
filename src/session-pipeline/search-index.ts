/**
 * Stage 2 for an S3 event: make ClickHouse's `transcript_events` for one
 * session scope equal what the session's manifests in S3 hold. This replaces
 * the relayhistory-cloud minute tail, which reads the same rows from Neon.
 *
 * Scope. A session (org, workspace, harness, session id) can have several
 * manifests: one per machine (`session_index` keys rows by machine), and the
 * Neon exporter (`m=delivery_…`) and the relayhistory-api live writer
 * (`m=srv_…`) each write their own copy of the same delivery records. The
 * scope's truth is every live pointer row's manifest, read from S3 (canonical)
 * and folded together by the pipeline's own transform:
 * `normalizeRelayhistoryRecords` keeps the newest revision of each
 * (origin, record) across all copies, and `projectRelayhistorySession` turns
 * the survivors into the `convergence_events` rows the Neon triggers would
 * write (identity included: a delivery event's machine is derived from its
 * record's origin, never from the manifest that carried it), so the same
 * event from two manifests is one ClickHouse row.
 *
 * Reconcile. As in the Neon tail (vendor/search-index/reconcile.ts): compare
 * the scope's identities and fingerprints, insert what is new or changed,
 * then remove ClickHouse rows S3 no longer has (erasure, retraction, a moved
 * ts). An incomplete read (a manifest missing, a chunk unreadable, a
 * truncated ClickHouse read) never deletes. With no live pointer left the
 * session is erased and every row of the scope goes, inside the window or not.
 *
 * Serialization. Two events for one scope run one at a time: the pointer
 * listing and the ClickHouse write happen under a transaction-scoped advisory
 * lock in Supabase, taken after the event's own pointer upsert committed, so
 * a reconcile never acts on a pointer set older than one already applied.
 *
 * Fingerprints. Rows from S3 carry `s3`-prefixed fingerprints, which never
 * equal a Neon-tail fingerprint, so the first S3 pass over a session rewrites
 * its rows once (ReplacingMergeTree keeps the newer `version`). Do not run the
 * Neon tail and this indexer at the same time: each would keep rewriting the
 * other's rows (correct, but wasted work).
 *
 * Nothing here logs content; errors carry codes only.
 */
import { ARTIFACT_MAX_SOURCE_BYTES, ARTIFACT_MAX_SOURCE_RECORDS } from "../session-read-api/canonical-artifact.ts";
import { MAX_CHUNK_BYTES, readCanonicalScope } from "../session-read-api/canonical-projection.ts";
import { READ_CAPPED_BUFFER_COPY_FACTOR } from "../session-read-api/bounded-prefetch.ts";
import type { ContenderSeats } from "../session-read-api/contender-seats.ts";
import {
  STREAM_DEADLINE,
  STREAM_KEYED_RECORDS_CAP,
  STREAM_READ_BYTES_BUDGET,
  STREAM_SOURCE_CHANGED,
  STREAM_PASSES,
  STREAM_READ_EVENTS_BUDGET,
  StreamBudgetError,
  streamCanonicalScope,
  streamDeadlinePassed,
  streamIndexKey,
  type StreamDeadline,
  type StreamReadLimits,
} from "../session-read-api/canonical-stream-projection.ts";
import { nodeReadBudget } from "../session-read-api/node-read-profile.ts";

/** The largest streaming read budget: the large-read profile's source bound. */
export const STREAM_READ_CEILING: Readonly<StreamReadLimits> = Object.freeze({
  maxReadBytes: nodeReadBudget("large").sourceBytes,
  maxReadEvents: nodeReadBudget("large").sourceRecords,
});
export { manifestUserId, readManifestRecords, projectedToNeonRow } from "../session-read-api/canonical-projection.ts";
import { createHash, randomInt } from "node:crypto";
import * as zlib from "node:zlib";
import { layoutComponent } from "../shared/layout-component.ts";
import { errorFields, log } from "../shared/log.ts";
import { PipelineError, type ManifestReader, type ObjectStore } from "../shared/vendor.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { ClickHouseClient } from "./vendor/search-index/clickhouse.ts";
import { tsMillis } from "./vendor/search-index/rows.ts";
import { EVENTS_TABLE, INGEST_STATE_TABLE, SESSION_STATE_TABLE } from "./vendor/search-index/schema.ts";
import { DEFAULT_WINDOW_DAYS, DELETE_BYTES_BUDGET, STATE_WINDOW_START, chNow, deleteRows, readState, windowStart, type PendingDelete } from "./vendor/search-index/reconcile.ts";
import { scopeLockKey, type SessionScope } from "./pointer.ts";
import { directoryCatalogWriter, type writeDirectoryCatalog } from "../hoopdb/session-directory-catalog.ts";
import { writeDirectoryEvents, invalidateDirectoryEvents, completeErasedDirectoryEvents } from "../hoopdb/session-directory-events.ts";
import { outputFactsComplete, outputFactsFromScope, passVersion, type OutputFactsScope } from "./output-facts.ts";
import {
  clickhouseOutputFactsStore,
  finishStagedOutputFacts,
  MAX_FACTS_CHUNK_INPUTS,
  OUTPUT_FACTS_CHUNK_UNSTAGEABLE,
  isDeterministicRefusal,
  sealOutputFactsWant,
  stageOutputFactsChunk,
  type OutputFactsStore,
} from "./output-facts-store.ts";
import { adapterProjectionIo, adapterScanPage, type SearchProjectionIo, type SearchServiceBinding } from "./search-adapter.ts";
import {
  STAGED_RECONCILE_STALE_LEASE,
  admittedManifestFingerprint,
  eraseStagedReconcileRuns,
  runStagedReconcile,
  type SourceStamp,
  type StagedIdentity,
  type StagedReconcileDeps,
  type StagedReconcileHooks,
  type StagedReconcileOps,
} from "./staged-reconcile.ts";
import { MAX_SCAN_PAGE, type SearchPosition } from "@rhc/search-index/contracts.ts";
/** Kept in sync with buffered-search-feed.ts (not imported: that module pulls in the ingest stage reader). */
const BUFFERED_FINGERPRINT_PREFIX = "bf";

export type Transact = <T>(work: (tx: SqlExecutor) => Promise<T>) => Promise<T>;

/** One object the pointer stage physically read for the queue event that started this search pass. */
export interface SkipCurrentProofKey {
  key: string;
  /** ETag returned by that read, never the notification's ETag. */
  etag?: string;
  /** Deletes cannot prove a live pointer row current. */
  deleted: boolean;
}

/**
 * Queue-only physical evidence for skip-current. The proof is evaluated under the search scope and canonical
 * locks, beside the logical already-current decision. `record` is observational: with complete physical evidence
 * it receives the actual locked logical verdict. Incomplete evidence is identified separately and never given a
 * `wouldSkip` value. The consumer supplies no proof when skipCurrent is off, so flag-off does no proof SQL or logs.
 */
export interface SkipCurrentProof {
  keys: readonly SkipCurrentProofKey[];
  /**
   * Called while both search locks are held. A physical-incomplete observation deliberately has no
   * `wouldSkip`: it was not eligible for the logical proof and must not be counted as a locked false.
   */
  record(observation: SkipCurrentProofObservation): void;
}

export type SkipCurrentObservationMiss = SkipCurrentMiss | "physical_incomplete" | "observation_unsupported";

/** Queue-event skip evidence captured at the actual locked decision point. */
export interface SkipCurrentProofObservation {
  physicalEligible: boolean;
  /** Present only when the physical observation was complete and the logical proof was actually read. */
  wouldSkip?: boolean;
  /** Physical incompleteness, unsupported facts state, or the logical proof's first failed condition. */
  miss?: SkipCurrentObservationMiss;
}

export interface SearchIndexDeps {
  readerMaxRuleset?: number;
  /** One Supabase transaction on one connection (for the advisory lock). */
  transact: Transact;
  reader: ManifestReader;
  store: ObjectStore;
  ch?: ClickHouseClient;
  /** Explicit registered service composition; mutually exclusive with legacy CH. */
  adapter?: SearchServiceBinding;
  /** The deployment prefix of an org's keys, e.g. `96bulls/<org>`. */
  prefixFor(orgId: string): string;
  /** Per-pass observability sink. The consumer creates a fresh one for each scope. */
  metrics?: SearchIndexPhaseMetrics;
  decompress?: (stored: Uint8Array, maxOutputLength: number) => Uint8Array;
  now?: () => Date;
  limits?: Partial<SearchIndexLimits>;
  /**
   * SESSION_DESKTOP_CATALOG_ENABLED=1 only: write the complete desktop catalog (migration
   * 20261105022000 columns). Absent or false: the pre-#182 catalog writer, exactly as before;
   * SEARCH_INDEX_ENABLED alone never selects the desktop writer
   * (docs/session-desktop-catalog.md, Activation blockers).
   */
  desktopCatalog?: boolean;
  /**
   * MESSAGE_ORIGIN_LABELS_ENABLED=true only: index rows carry who wrote each event in
   * actor_name / subagent_id (message-origin.ts). Absent or false: rows exactly as before.
   * Turning it on changes the fingerprint of every labelled row, so each scope's next
   * pass rewrites its rows once.
   */
  originLabels?: boolean;
  /**
   * The managed search-jobs pass only (search-jobs.ts runSearchJob sets it; design §4.2): before erasing a scope
   * with no live keys, require committed state (a session_index row of the scope, live or tombstoned, or an erasure
   * fence), checked under the final locks; otherwise acknowledge NOT_COMMITTED and write nothing. Absent or false
   * (the S3-event path): the pre-M2 behaviour, byte-identical (erase on empty keys, no extra SQL).
   */
  committedGuard?: boolean;
  /** Test seam (replaces the writer `desktopCatalog` selects); production writes the catalog in the same Supabase transaction. */
  writeCatalog?: typeof writeDirectoryCatalog;
  writeEvents?: typeof writeDirectoryEvents;
  /**
   * SEARCH_INDEX_OUTPUT_FACTS=1 only: also reconcile `transcript_event_facts` and
   * `session_output_facts` (output-facts.ts) in this pass, under the same lock.
   * Needs the owner-applied output-facts DDL. Every pass records the scope's facts
   * state (complete or not) in `output_facts_session_state`, separate from the search
   * state, so the Output route answers 501 for an inexact scope rather than a stale
   * count, and a facts problem never marks the session `needs_full` for search.
   * Absent or false: no fact table is touched.
   */
  outputFacts?: boolean;
  /**
   * RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true only (the self-host consumer, no ClickHouse): the
   * Postgres store of migration 20261105045040 on this pass's transaction
   * (output-facts-store.ts postgresOutputFactsStore). A complete pass reconciles the facts and
   * records the state after the directory events, in the same transaction; a partial read
   * records the state incomplete; erasure deletes the scope's facts and state. The source
   * version is the directory event_projection_epoch the pass read: an older pass is a no-op.
   * Absent: no output facts function is called.
   */
  outputFactsStore?: (tx: SqlExecutor) => OutputFactsStore;
  /**
   * SEARCH_INDEX_STREAMING_ENABLED on (the default) only, in the self-host consumer (adapter
   * binding, no output facts), or SEARCH_INDEX_STREAMING_CH=1 (the hosted consumer Lambda,
   * ClickHouse binding), never with output facts: a scope past the whole-read bound
   * (`scope_too_large` alone) is reconciled
   * by the streaming reader (canonical-stream-projection.ts) within these read budgets,
   * summed over its passes, instead of being marked partial. On the ClickHouse binding the
   * index rows are read by keyset pages, at most `maxReadEvents` of them. Absent: such a
   * scope is marked partial exactly as before, and every other scope never reaches the
   * streaming reader.
   */
  stream?: StreamReadLimits;
  /** Ordered chunk-body prefetch for streamed passes; absent is the previous sequential reader. */
  streamFetchConcurrency?: number;
  /**
   * Only with `stream` (the hosted Lambda sets it per invocation from its remaining time less
   * SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MS): checked between chunks, between index scan pages,
   * before the regenerate (pass 4), before any delete, and before each post-COMMIT completion-fence RPC.
   * Once crossed, the scope stops
   * there, deletes nothing, keeps what pass 4 already wrote, and is recorded partial
   * (`scope_too_large`, `stream_deadline`, needs_full=1); the pass does not throw. Absent:
   * no deadline.
   */
  streamDeadline?: StreamDeadline;
  /**
   * Only with `stream` (the hosted Lambda sets one per invocation, with the deadline): the
   * invocation's single streamed scope. The first scope that streams takes it; a later scope
   * of the same invocation that would stream returns `deferred` instead, before any write,
   * and the consumer requeues it (as `busy`), so one streamed scope's run up to the deadline
   * never leaves several more to finish inside the margin. Absent: no such limit.
   */
  streamSlot?: { used: boolean };
  /** Tests only: how often the streaming reader keeps its transaction busy (default 20 s). */
  streamKeepaliveMs?: number;
  /**
   * The staged reconcile (the self-host consumer only, with `stream`; searchIndexStagedStartup, on by
   * default since Phase 3 slice 4; with output facts their hooks stage them), Phase 3 slice 1: the index scan of every pass
   * walks the adapter's keyset pages (scanFingerprintsPage) instead of one read bounded by
   * SEARCH_INDEX_MAX_ROWS, so there is no `search_index_truncated`; the streaming budgets bound
   * each pass, not their sum, so there is no four-times refusal; and the records one pass keys
   * in memory, and the index rows one scan holds (at least SEARCH_INDEX_MAX_ROWS), are capped at
   * `keyedRecordsCap` (`stream_keyed_records_cap`, partial). Absent: every pass exactly as before.
   */
  staged?: StagedReconcile;
  /**
   * SEARCH_INDEX_SKIP_CURRENT_ENABLED=true only (the hosted Lambda, lambda.ts): a pass returns at once,
   * before any object read or index query, when the session directory proves that a COMPLETE pass already
   * covered exactly the scope's live pointer set at its current revisions (alreadyCurrent), and neither the
   * physical nor canonical hosted state key still owes completion (`needs_full=1`): result
   * `skipped`, reason `already_current`, nothing written. Absent: every pass exactly as before.
   */
  skipCurrent?: boolean;
  /**
   * Physical queue-event evidence for `skipCurrent` while that feature is enabled. When present,
   * a skip is allowed only if every live canonical pointer row still has exactly the key and ETag just read by
   * the pointer stage. The check runs inside the same locked transaction as the skip decision. Absent keeps
   * the existing non-queue behavior (for example direct maintenance calls).
   */
  skipCurrentProof?: SkipCurrentProof;
  /**
   * SEARCH_INDEX_PREREAD_ENABLED=true: for the legacy ClickHouse whole-read path without output
   * facts, read the canonical source and scan the index before the search transaction, then apply
   * only after the source stamp is unchanged under the existing locks. Staged, streamed, adapter
   * and output-facts paths deliberately keep the base behavior.
   */
  preRead?: boolean;
  /**
   * SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED=true only (lambda.ts, the hosted ClickHouse binding): a pass
   * that ends incomplete for `relayhistory_acceptance_missing` alone stamps a digest of the pointer set it read
   * (acceptanceDigest) into `search_ingest_state`; a later pass over the same digest, within
   * SKIP_STATE_MAX_AGE_MS of the stamp, returns that outcome again before any manifest read
   * (skippedBeforeRead), writing nothing. Any other outcome clears a stamp it saw. Applies only where
   * inlineSkipsApply holds (the S3-event pass on the legacy ClickHouse whole-read path; never the managed
   * search-jobs pass, staged, adapter or output-facts passes). Absent: no stamp is read or written, no extra
   * query, nothing else changes.
   */
  skipAcceptanceMissing?: true;
  /**
   * SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true only (lambda.ts, the hosted ClickHouse binding): before any manifest
   * read, a scope whose live sibling pointers' scrubbed raw_bytes already exceed the whole-read bound (and, with
   * `stream`, four times that exceeds the stream byte budget, so the streamed path refuses it too), and whose
   * latest search state row already records the refusal at the highest live revision within
   * SKIP_STATE_MAX_AGE_MS, returns the size refusal again without reading or writing anything
   * (overBoundBeforeRead). Applies only where inlineSkipsApply holds. Absent: no extra query, nothing else
   * changes.
   */
  skipOverBound?: true;
}

/** Additive phase counters for the existing search-pass log line. Durations are wall milliseconds. */
export interface SearchIndexPhaseMetrics {
  sourceReadMs: number;
  indexScanMs: number;
  lockedApplyMs: number;
  writeCalls: number;
  writeBatches: number;
}

export const searchIndexPhaseMetrics = (): SearchIndexPhaseMetrics => ({
  sourceReadMs: 0,
  indexScanMs: 0,
  lockedApplyMs: 0,
  writeCalls: 0,
  writeBatches: 0,
});

async function measurePhase<T>(metrics: SearchIndexPhaseMetrics | undefined, field: "sourceReadMs" | "indexScanMs", work: () => Promise<T>): Promise<T> {
  if (!metrics) return work();
  const started = Date.now();
  try { return await work(); }
  finally { metrics[field] += Date.now() - started; }
}

/** Observe the search binding without changing its calls, arguments, order or results. */
function observedProjectionIo(io: SearchProjectionIo, metrics: SearchIndexPhaseMetrics | undefined): SearchProjectionIo {
  if (!metrics) return io;
  const write = async <T>(batches: number, work: () => Promise<T>): Promise<T> => {
    metrics.writeCalls += 1;
    metrics.writeBatches += batches;
    return work();
  };
  return {
    ...io,
    fromMs: (at) => measurePhase(metrics, "indexScanMs", () => io.fromMs(at)),
    scan: (scope, canonicalId, fromMs, limit) => measurePhase(metrics, "indexScanMs", () => io.scan(scope, canonicalId, fromMs, limit)),
    ...(io.scanPages ? {
      scanPages: (scope, canonicalId, fromMs, pageSize, maxRows, between) =>
        measurePhase(metrics, "indexScanMs", () => io.scanPages!(scope, canonicalId, fromMs, pageSize, maxRows, between)),
    } : {}),
    upsert: (rows, scope, canonicalId) => write(rows.length ? 1 : 0, () => io.upsert(rows, scope, canonicalId)),
    remove: (scope, positions) => write(positions.length ? 1 : 0, () => io.remove(scope, positions)),
    erase: (scope, canonicalId) => write(1, () => io.erase(scope, canonicalId)),
    record: (scope, revision, rows, complete, at, canonicalId) => write(1, () => io.record(scope, revision, rows, complete, at, canonicalId)),
  };
}

/** SearchIndexDeps.staged: the staged reconcile's interim bound. */
export interface StagedReconcile {
  /** The most records one streamed pass may key in memory, and the floor of the index-scan cap. */
  keyedRecordsCap: number;
  /** Tests only: the staged run's batch sizes, lease and phase-boundary seam (staged-reconcile.ts). */
  run?: Partial<Pick<StagedReconcileDeps, "leaseMs" | "stageBatch" | "scanPage" | "writeKeys" | "deletePage" | "boundary" | "factsChunk" | "hooks" | "releaseOnError" | "heartbeatMs" | "attemptsCap">>;
  /** Tests only: the facts pass's record bytes bound (STAGED_FACTS_RECORD_BYTES_CAP in production). */
  factsRecordBytesCap?: number;
  /**
   * This indexer instance's cached size refusals (StagedRefusals): searchIndexStagedStartup gives each
   * start a fresh one. Absent: one per StagedReconcile object.
   */
  refusals?: StagedRefusals;
}

/**
 * The staged reconcile's interim cap on keyed records (about 3 KB of peak memory each, measured
 * with scripts/bench/staged-stream-rss.ts: +0.6 GB at 100000 records, +3.3 GB at 1000000): the
 * largest scope the default streaming budgets stream today (2,000,000 / STREAM_PASSES), so turning
 * the flag on never asks a pod for more memory than streaming already does (about 2 GB at the
 * cap). A later slice replaces the in-memory keys and removes it.
 */
export const STAGED_KEYED_RECORDS_CAP = 500_000;

/**
 * The most weighted bytes of record items (legacy outcomes and turns, live conversation turns: their
 * JSON text, STAGED_FACTS_WIDE_TEXT_WEIGHT applied) one staged run's facts pass may stage per attempt.
 * The final step reads them all back and folds them in memory. Measured with
 * scripts/bench/staged-facts-rss.ts --whole-run (one process, Bun 1.4.2, 100000 legacy turns):
 *   300 ASCII characters (762 staged bytes each)          peak 0.66 GB
 *   3000 ASCII characters (3462 bytes each)               peak 1.22 GB   -> about 2.09 B of RSS per staged byte
 *   3000 characters with one above U+00FF (3464 bytes)    peak 1.89-1.94 GB -> about 4.6 B per staged byte
 * Model: peak = a(records) + slope x staged bytes, with a(500000 records) = 1.61 GB (500000 short ASCII turns
 * peak 2.41 GB). At both bounds: ASCII 1.61 + 2.09 x 0.537 = 2.73 GB; wide text, counted 2.5 x,
 * 1.61 + 4.6 x 0.215 = 2.60 GB; both under the chart's 3Gi. Over it the run abandons as
 * output_facts_chunk_unstageable, as for an unstageable chunk. Only with output facts on.
 */
export const STAGED_FACTS_RECORD_BYTES_CAP = 512 * 1024 * 1024;
/**
 * A staged record whose JSON text holds any code unit above 0xFF counts this many times its UTF-8 bytes
 * toward STAGED_FACTS_RECORD_BYTES_CAP: the runtime then keeps the whole text as a 16-bit string, about
 * 4.6 B of peak RSS per staged byte instead of 2.09 (the model above).
 */
export const STAGED_FACTS_WIDE_TEXT_WEIGHT = 2.5;

export interface SearchIndexLimits {
  /** Largest scope read into memory, summed over its manifests' raw bytes. */
  maxScopeBytes: number;
  /** Largest scope read, summed over its manifests' chunk record counts. */
  maxScopeEvents: number;
  /** Largest number of ClickHouse rows compared for one scope. */
  maxRows: number;
  /** Rows per insert. */
  insertBatch: number;
}

/** The search stage's own limits: the default path, live with SEARCH_INDEX_ENABLED=1. */
export const SEARCH_INDEX_DEFAULT_LIMITS: Readonly<SearchIndexLimits> = Object.freeze({
  // Raw text is held several times over (strings, records, projected and index
  // rows), and an out-of-memory kill fails the whole batch: stay well inside 3 GB.
  maxScopeBytes: 64 * 1024 * 1024,
  maxScopeEvents: 100_000,
  maxRows: 500_000,
  insertBatch: 5_000,
});

/**
 * Only with the replay stage (SESSION_REPLAY_PAGES_ENABLED=1): the index pass
 * must cover the same source the replay producer reads, so it shares the
 * producer's 256 MiB / 1M-record bound. This does not lift Worker limits or
 * cover production cohorts above the 256 MiB ceiling, and it is not yet proven
 * to fit the 3008 MiB Lambda (see docs/canonical-replay-pages.md).
 */
export const REPLAY_SEARCH_INDEX_LIMITS: Readonly<SearchIndexLimits> = Object.freeze({
  maxScopeBytes: ARTIFACT_MAX_SOURCE_BYTES,
  maxScopeEvents: ARTIFACT_MAX_SOURCE_RECORDS,
  maxRows: 1_000_000,
  insertBatch: 5_000,
});

export function searchIndexLimits(replayPagesEnabled: boolean): SearchIndexLimits {
  return { ...(replayPagesEnabled ? REPLAY_SEARCH_INDEX_LIMITS : SEARCH_INDEX_DEFAULT_LIMITS) };
}

/**
 * Operator overrides for the indexer SERVICE (consumer-service.ts serve() only; the hosted
 * Lambda never reads them), which has no large-read handoff: a scope above `maxScopeBytes` /
 * `maxScopeEvents` is marked partial (`scope_too_large`), and one partial session makes the
 * read API refuse every workspace search (501 `session_partial`) with no fallback on a
 * self-host install. Raising the limits lets an operator who sized the pod's memory for it
 * index such a session on its next index pass.
 *
 *   SEARCH_INDEX_MAX_SCOPE_BYTES   raw bytes of one scope: a whole number, or one with a MiB / GiB
 *                                  suffix (as READ_API_CANONICAL_SCOPE_BYTES); default 64 MiB,
 *                                  accepted 64 MiB..256 MiB
 *   SEARCH_INDEX_MAX_SCOPE_EVENTS  records of one scope, a whole number; default 100000, accepted
 *                                  100000..1000000
 *   SEARCH_INDEX_MAX_ROWS          index rows compared for one scope, a whole number; default 500000,
 *                                  accepted 500000..1000000
 *
 * The floor is SEARCH_INDEX_DEFAULT_LIMITS (a lower limit only marks more sessions partial)
 * and the ceiling REPLAY_SEARCH_INDEX_LIMITS, the largest scope the index pass is written
 * for. Unset or empty keeps the default, and an all-unset environment returns `{}` so the
 * pass is byte-identical to before. Anything else fails startup naming the variable and its
 * range, never the value, and is never clamped: a typo must not silently mean the default.
 */
export function searchIndexLimitsFromEnv(env: Record<string, string | undefined>): Partial<SearchIndexLimits> {
  const MiB = 1024 * 1024;
  const fmt = (bytes: boolean, n: number) => (bytes ? `${n / MiB}MiB` : String(n));
  const read = (name: string, bytes: boolean, min: number, max: number): number | undefined => {
    const raw = env[name];
    if (raw === undefined || raw === "") return undefined;
    const m = (bytes ? /^([1-9][0-9]{0,12})(MiB|GiB)?$/u : /^([1-9][0-9]{0,12})()$/u).exec(raw);
    const value = m ? Number(m[1]) * (m[2] === "GiB" ? 1024 * MiB : m[2] === "MiB" ? MiB : 1) : NaN;
    if (!Number.isSafeInteger(value) || value < min || value > max)
      throw new Error(`pipeline consumer: ${name} must be ${bytes ? "a whole number of bytes (optional MiB or GiB suffix)" : "a whole number"} in ${fmt(bytes, min)}..${fmt(bytes, max)}`);
    return value;
  };
  const lo = SEARCH_INDEX_DEFAULT_LIMITS, hi = REPLAY_SEARCH_INDEX_LIMITS;
  const maxScopeBytes = read("SEARCH_INDEX_MAX_SCOPE_BYTES", true, lo.maxScopeBytes, hi.maxScopeBytes);
  const maxScopeEvents = read("SEARCH_INDEX_MAX_SCOPE_EVENTS", false, lo.maxScopeEvents, hi.maxScopeEvents);
  const maxRows = read("SEARCH_INDEX_MAX_ROWS", false, lo.maxRows, hi.maxRows);
  return {
    ...(maxScopeBytes === undefined ? {} : { maxScopeBytes }),
    ...(maxScopeEvents === undefined ? {} : { maxScopeEvents }),
    ...(maxRows === undefined ? {} : { maxRows }),
  };
}

export interface SearchIndexResult {
  manifests: number;
  rows: number;
  inserted: number;
  deleted: number;
  /** False when something could not be read: nothing was deleted. */
  complete: boolean;
  /** Why the read was incomplete (codes only). */
  reasons: string[];
  /** Another pass holds this session: nothing was done, re-enqueue the event. */
  busy?: boolean;
  /** `skipCurrent` only: a complete pass already covers the live source set; nothing was read or written. */
  skipped?: boolean;
  /** Would stream, but this invocation already streamed a scope (`streamSlot`): nothing was written, re-enqueue the event. */
  deferred?: boolean;
  /** Too large to index whole: no rows written, its index state marked partial. */
  partial?: boolean;
  /** Present only with `outputFacts`: fact rows inserted and deleted, and whether they are exact. */
  outputFacts?: { inserted: number; deleted: number; complete: boolean; reasons: string[] };
  /** Present only when the streaming reader ran: what it read, summed over its passes. */
  stream?: { passes: number; chunks: number; bytes: number; events: number };
  /**
   * SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED=true or SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true only: the
   * acceptance-missing outcome or the size refusal was repeated from stored state before any manifest read;
   * nothing was read from the object store and nothing was written.
   */
  skippedBeforeRead?: true;
  /**
   * Only on a whole-read pass that read and ended with `relayhistory_acceptance_missing` (never on a skipped pass):
   * how the refused contender groups looked (session-read-api/contender-seats.ts). Telemetry only.
   */
  contenderSeats?: ContenderSeats | typeof CONTENDER_SEATS_UNKNOWN;
}

/** contender_seats of a streamed pass refused for acceptance: main's streamed reader does not classify the refusal. */
export const CONTENDER_SEATS_UNKNOWN = "unknown" as const;
/** A streamed result's contender_seats: explicitly unknown on an acceptance refusal, absent otherwise. */
const streamedSeats = (reasons: readonly string[]): { contenderSeats?: typeof CONTENDER_SEATS_UNKNOWN } => (reasons.includes(ACCEPTANCE_MISSING) ? { contenderSeats: CONTENDER_SEATS_UNKNOWN } : {});

/**
 * A scope is not started streaming with less than this left before its stream deadline (half a fresh
 * invocation's; the backport lineage's value). Only a pass with a deadline (the hosted Lambda) checks it.
 */
export const STREAM_MIN_START_MS = 120_000;
/**
 * The streamed pass's tail (its delete batches, then the directory and catalog writes, the state row and COMMIT)
 * is not started with less than this left before the stream deadline (the backport lineage's 51f876b6): with the
 * 60 s margin behind the deadline that leaves about 90 s to the function timeout.
 */
export const STREAM_TAIL_RESERVE_MS = 30_000;
/** A delete key whose literal could exceed DELETE_BYTES_BUDGET: the hosted streamed pass deletes nothing and is owed. */
export const STREAM_DELETE_KEY_TOO_LARGE = "stream_delete_key_too_large";
/** Keys per DELETE statement of the hosted streamed pass (deleteRows' own key batch, as on the backport). */
const STREAM_DELETE_BATCH = 500;

/**
 * Split `deletes` into chunks deleteRows sends as one statement each: at most STREAM_DELETE_BATCH keys, and an
 * upper bound of each key's literal (every text field escaped at worst to twice its UTF-8 length, the 64-hex digest,
 * the timestamp and the tuple's punctuation) summed within DELETE_BYTES_BUDGET.
 */
export function deleteStatementChunks(scope: SessionScope, deletes: readonly ScopeIdentity[]): ScopeIdentity[][] | null {
  const utf8 = (v: string) => Buffer.byteLength(v, "utf8");
  const bound = (d: ScopeIdentity) =>
    2 * (utf8(scope.orgId) + utf8(d.sessionId) + utf8(d.workspaceId) + utf8(d.machineId) + utf8(d.source) + utf8(d.kind)) + 64 + 24 + 32;
  const chunks: ScopeIdentity[][] = [];
  let chunk: ScopeIdentity[] = [];
  let bytes = 0;
  for (const d of deletes) {
    const size = bound(d);
    // One key whose literal could exceed the statement's byte budget cannot be deleted safely: refuse (the pass is
    // owed; nothing is deleted).
    if (size > DELETE_BYTES_BUDGET) return null;
    if (chunk.length > 0 && (chunk.length >= STREAM_DELETE_BATCH || bytes + size > DELETE_BYTES_BUDGET)) {
      chunks.push(chunk);
      chunk = [];
      bytes = 0;
    }
    chunk.push(d);
    bytes += size;
  }
  if (chunk.length > 0) chunks.push(chunk);
  return chunks;
}
/**
 * Whether this backend holds the scope's transaction advisory lock (pg_advisory_xact_lock(bigint) is recorded in
 * pg_locks as classid = the key's high 32 bits, objid = its low 32 bits, objsubid = 1).
 */
export const STREAM_LOCK_HELD_SQL = `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks
  WHERE locktype = 'advisory' AND granted AND pid = pg_catalog.pg_backend_pid() AND objsubid = 1
    AND ((classid::bigint << 32) | objid::bigint) = hashtextextended($1, 0)) AS ok`;
/** The keepalive of a hosted streamed pass found the transaction no longer holds the scope lock. */
export const STREAM_KEEPALIVE_FAILED = "stream_keepalive_failed";

/**
 * The hosted Lambda's streamed-pass guards (the backport lineage's e79df11b, 6264d119, 51f876b6) apply to a pass
 * that carries the invocation's stream slot: lambda.ts invocationSearchDeps gives one to every invocation with
 * SEARCH_INDEX_STREAMING_CH=1, on the SQS path and the scheduled search-jobs path. The self-host consumer never
 * sets a slot, so its streamed pass is unchanged.
 */
const hostedStream = (deps: SearchIndexDeps): boolean => deps.streamSlot !== undefined;

/** The reason code a pass returned before any manifest read adds to the outcome it repeats. */
export const SKIPPED_BEFORE_READ = "skipped_before_read";
/**
 * The oldest stamp a pass may skip on. A skip never rewrites it, so a scope that still gets events
 * takes a normal pass (which rewrites it) at least this often, also when a pointer event was lost.
 */
export const SKIP_STATE_MAX_AGE_MS = 6 * 60 * 60 * 1000;
/** The fold's refusal when same-record contenders from different origins lack accepted_seq. */
export const ACCEPTANCE_MISSING = "relayhistory_acceptance_missing";
/**
 * Salt of the acceptance stamp's digest. Bump it with any change to how a pass reads, folds or
 * projects a scope: a stamp written under another salt never matches, and the next pass reads in
 * full. v2: this pass reads the canonical sibling union (readCanonicalScope), not the backport's
 * per-scope set, so a v1 stamp written by the backport lineage never licenses a skip here.
 */
export const ACCEPTANCE_SKIP_VERSION = "acceptance-skip-v2";
/** `search_ingest_state` names of acceptance stamps; no other state name starts with it. */
export const ACCEPTANCE_STAMP_PREFIX = "acceptance_skip/";

interface ScopeIdentity {
  machineId: string;
  sessionId: string;
  source: string;
  kind: string;
  eventId: string;
  workspaceId: string;
  tsMs: number;
  fingerprint: string;
}

/** Kinds projectRelayhistorySession always derives from exported delivery records (its ACTIVITY_KINDS). */
export const S3_ACTIVITY_KINDS = ["history", "session_event", "tool_call", "file_edit", "trajectory"] as const;

const SEP = "\u001f";
const keyOf = (i: Pick<ScopeIdentity, "machineId" | "source" | "kind" | "eventId">) =>
  [i.machineId, i.source, i.kind, i.eventId].join(SEP);

function defaultDecompress(stored: Uint8Array, maxOutputLength: number): Uint8Array {
  if (typeof zlib.zstdDecompressSync !== "function")
    throw new PipelineError("zstd_unavailable", "this runtime cannot zstd-decompress raw chunks", false);
  return new Uint8Array(zlib.zstdDecompressSync(stored, { maxOutputLength }));
}


async function clickhouseScope(
  ch: ClickHouseClient,
  scope: SessionScope,
  fromMs: number,
  limit: number,
  canonicalSessionId = scope.sessionId,
): Promise<ScopeIdentity[]> {
  const rows = await ch.select<{
    workspace_id: string;
    session_id: string;
    machine_id: string;
    source: string;
    kind: string;
    event_id: string;
    ts_ms: number;
    fingerprint: string;
  }>(
    `SELECT workspace_id, session_id, machine_id, source, kind, event_id,
        toUnixTimestamp64Milli(ts) AS ts_ms, fingerprint
     FROM ${EVENTS_TABLE} FINAL
     WHERE org_id = {org:String} AND (session_id = {session:String} OR session_id = {canonical:String})
       AND workspace_id = {workspace:String} AND source = {source:String}
       AND toUnixTimestamp64Milli(ts) >= {from:Int64}
     LIMIT {limit:UInt32}`,
    {
      params: { org: scope.orgId, session: scope.sessionId, canonical: canonicalSessionId, workspace: scope.workspaceId, source: scope.harness, from: fromMs, limit },
      timeoutMs: 20_000,
    },
  );
  return rows.map((r) => ({
    workspaceId: r.workspace_id,
    sessionId: r.session_id,
    machineId: r.machine_id,
    source: r.source,
    kind: r.kind,
    eventId: r.event_id,
    tsMs: Number(r.ts_ms),
    fingerprint: r.fingerprint,
  }));
}

/**
 * The session's index state in `search_ingest_session_state` (vendored
 * schema.ts): `needs_full = 1` marks a session whose S3 pass was partial or
 * incomplete, so readers never take its rows as current; a complete pass
 * writes 0. `revision` is the highest manifest revision of the scope.
 */
export async function recordState(
  ch: ClickHouseClient,
  scope: SessionScope,
  revision: number,
  rows: number,
  complete: boolean,
  at: Date,
  canonicalSessionId = scope.sessionId,
  options?: { timeoutMs?: number },
) {
  const ts = chNow(at);
  await ch.insert(SESSION_STATE_TABLE, [...new Set([scope.sessionId, canonicalSessionId])].map(sessionId => ({
      org_id: scope.orgId,
      session_id: sessionId,
      revision,
      synced_at: ts,
      full_synced_at: complete ? ts : "1970-01-01 00:00:00.000",
      scanned_rows: Math.min(rows, 4_294_967_295),
      needs_full: complete ? 0 : 1,
    })), options);
}

/** Live manifests of a scope, from the pointer index. */
export async function livePointerKeys(tx: SqlExecutor, scope: SessionScope): Promise<string[]> {
  return (await livePointerSnapshot(tx, scope)).keys;
}

/** The source set and directory epoch share one MVCC snapshot. Pointer changes
 * increment the epoch; the final UPDATE compares it after locking the current row. */
async function livePointerSnapshot(tx: SqlExecutor, scope: SessionScope): Promise<{ keys: string[]; epoch: string; canonicalId:string }> {
  const { rows } = await tx.query<{ manifest_key: string; event_epoch: string; canonical_id:string }>(
    `SELECT p.manifest_key, coalesce(p.canonical_session_id,p.session_id) AS canonical_id, coalesce(d.event_projection_epoch, 0)::text AS event_epoch
       FROM sessions.session_index p LEFT JOIN LATERAL (
         SELECT d.event_projection_epoch FROM sessions.session_directory d
          WHERE d.org_id=p.org_id AND d.workspace_id=p.workspace_id AND d.harness=p.harness
            AND d.session_id IN(coalesce(p.canonical_session_id,p.session_id),p.session_id)
          ORDER BY (d.session_id=coalesce(p.canonical_session_id,p.session_id)) DESC LIMIT 1
       ) d ON true
      WHERE p.org_id=$1 AND p.workspace_id=$2 AND p.harness=$3 AND p.session_id=$4 AND p.deleted_at IS NULL
      ORDER BY p.machine_id`,
    [scope.orgId, scope.workspaceId, scope.harness, scope.sessionId],
  );
  let canonicalId=rows[0]?.canonical_id;
  if(!rows.length){const previous=await tx.query<{canonical_id:string}>(`SELECT coalesce(canonical_session_id,session_id) AS canonical_id FROM sessions.session_index WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 ORDER BY revision DESC LIMIT 1`,[scope.orgId,scope.workspaceId,scope.harness,scope.sessionId]);canonicalId=previous.rows[0]?.canonical_id;}
  return { keys: rows.map((r) => r.manifest_key), epoch: rows[0]?.event_epoch ?? "0", canonicalId:canonicalId??scope.sessionId };
}

const SEARCH_SCOPE_CHANGED = Symbol("search_scope_changed");

/** The pass found no committed state for the scope (§4.2): it acknowledges and writes nothing. */
export const NOT_COMMITTED = "not_committed";

/**
 * Was the scope ever committed? A session_index row of the physical id or its canonical id (live or tombstoned),
 * or an erasure fence for either (an operator erase may purge the pointer rows; the fence is its authority, and
 * that erase purges the search documents itself). The fences are owner-only (20261105050000 revokes them from
 * every role), so they are read only by a role that holds SELECT on them; a separate statement, so a role without
 * it never fails the pass on a permission check.
 */
export async function scopeEverCommitted(tx: SqlExecutor, scope: SessionScope, canonicalId: string): Promise<boolean> {
  const args = [scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, canonicalId];
  const { rows } = await tx.query<{ committed: boolean; fences: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM sessions.session_index
                     WHERE org_id=$1 AND workspace_id=$2 AND harness=$3
                       AND (session_id=$4 OR coalesce(canonical_session_id,session_id)=$5)) AS committed,
            coalesce(has_table_privilege(to_regclass('sessions.session_erasure_fences'), 'SELECT'), false) AS fences`,
    args,
  );
  // Only the database's definite "no row" refuses the erase; anything else keeps today's erase-on-empty path.
  if (rows[0]?.committed !== false) return true;
  if (rows[0]?.fences !== true) return false;
  const fenced = await tx.query<{ fenced: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM sessions.session_erasure_fences
                     WHERE org_id=$1 AND workspace_id=$2 AND source=$3 AND session_id IN ($4,$5)) AS fenced`,
    args,
  );
  return fenced.rows[0]?.fenced === true;
}

interface SearchPreRead {
  stamp: SourceStamp;
  siblingKeys: string[];
  at: Date;
  version: number;
  fromMs: number;
  s3: Awaited<ReturnType<typeof readCanonicalScope>>;
  scan?: Awaited<ReturnType<SearchProjectionIo["scan"]>>;
}

interface SearchPreReadCapture {
  stamp: SourceStamp;
  siblingKeys: string[];
  snapshot: { keys: string[]; epoch: string; canonicalId: string };
}

const isSearchPreRead = (value: SearchPreRead | SearchIndexResult): value is SearchPreRead => "stamp" in value;
const isSearchPreReadCapture = (value: SearchPreReadCapture | SearchIndexResult): value is SearchPreReadCapture => "stamp" in value;

const sourceStampEqual = (a: SourceStamp, b: SourceStamp): boolean =>
  a.canonicalId === b.canonicalId && a.epoch === b.epoch && a.manifestFingerprint === b.manifestFingerprint;

async function currentSourceStamp(tx: SqlExecutor, scope: SessionScope, snapshot: { canonicalId: string; epoch: string }): Promise<SourceStamp> {
  return { canonicalId: snapshot.canonicalId, epoch: snapshot.epoch, manifestFingerprint: await sourceFingerprint(tx, scope, snapshot.canonicalId) };
}

const unquoteEtag = (value: string | null | undefined) => value?.replace(/^"|"$/g, "");

/**
 * Physical half of the queue's skip-current proof. The caller holds both the physical scope lock and the
 * canonical directory lock. Strict equality is intentional: a delete, a missing ETag, a duplicate/conflicting
 * read, an unread sibling or a pointer row added since the pointer pass all make the event ineligible.
 */
export async function skipCurrentPhysicallyEligible(
  rows: readonly { manifest_key: string; manifest_etag?: string | null }[],
  keys: readonly SkipCurrentProofKey[],
): Promise<boolean> {
  if (keys.length === 0 || keys.some((key) => key.deleted || !key.etag)) return false;
  const read = new Map<string, string>();
  for (const key of keys) {
    const etag = unquoteEtag(key.etag)!;
    const prior = read.get(key.key);
    if (prior !== undefined && prior !== etag) return false;
    read.set(key.key, etag);
  }
  if (rows.length === 0 || rows.length !== read.size) return false;
  return rows.every((row) => {
    const etag = read.get(row.manifest_key);
    return etag !== undefined && unquoteEtag(row.manifest_etag) === etag;
  });
}

/** Evaluate the physical queue proof while the caller's search locks are held. */
async function lockedSkipCurrentEligibility(
  rows: readonly { manifest_key: string; manifest_etag?: string | null }[],
  proof: SkipCurrentProof | undefined,
): Promise<boolean | undefined> {
  if (!proof) return undefined;
  return skipCurrentPhysicallyEligible(rows, proof.keys);
}

function recordPhysicalIncomplete(proof: SkipCurrentProof | undefined, physicallyEligible: boolean | undefined): void {
  if (proof && physicallyEligible === false)
    proof.record({ physicalEligible: false, miss: "physical_incomplete" });
}

interface HostedCompletionStateProbe {
  ch: ClickHouseClient;
  deadline?: StreamDeadline;
}

/** Read and report the actual logical would-skip verdict, after a complete physical proof, under both locks. */
async function lockedSkipCurrentObservation(
  tx: SqlExecutor,
  scope: SessionScope,
  snapshot: { canonicalId: string },
  liveKeys: number,
  proof: SkipCurrentProof | undefined,
  physicallyEligible: boolean | undefined,
  factsCh?: ClickHouseClient,
  unsupported = false,
  completionState?: HostedCompletionStateProbe,
): Promise<SkipCurrentProofObservation | undefined> {
  if (!proof || physicallyEligible !== true) return undefined;
  if (unsupported) {
    const observation = { physicalEligible: true, miss: "observation_unsupported" } as const;
    proof.record(observation);
    return observation;
  }
  const logical = await skipCurrentProbe(tx, scope, snapshot, liveKeys, factsCh, completionState);
  const observation: SkipCurrentProofObservation = {
    physicalEligible: true,
    wouldSkip: logical.current,
    ...(logical.miss ? { miss: logical.miss } : {}),
  };
  proof.record(observation);
  return observation;
}

/** Flag-on capture: lock and snapshot with SQL only; every object/index read happens after commit. */
async function captureSearchPreRead(scope: SessionScope, deps: SearchIndexDeps, limits: SearchIndexLimits): Promise<SearchPreRead | SearchIndexResult | undefined> {
  const captured = await deps.transact<SearchPreReadCapture | SearchIndexResult | undefined>(async (tx) => {
    const { rows: got } = await tx.query<{ ok: boolean }>("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0)) AS ok", [scopeLockKey(scope, "search")]);
    if (!got[0]?.ok) return { manifests: 0, rows: 0, inserted: 0, deleted: 0, complete: false, busy: true, reasons: ["scope_busy"] };
    const snapshot = await livePointerSnapshot(tx, scope);
    const { rows: canonicalLock } = await tx.query<{ ok: boolean }>("SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) AS ok", [["96bulls:directory-events", scope.orgId, scope.workspaceId, scope.harness, snapshot.canonicalId].join("\u001f")]);
    if (!canonicalLock[0]?.ok) return { manifests: 0, rows: 0, inserted: 0, deleted: 0, complete: false, busy: true, reasons: ["canonical_scope_busy"] };
    if (!snapshot.keys.length || layoutComponent(snapshot.canonicalId) !== scope.sessionId) return undefined;
    const { rows: siblings } = deps.skipCurrentProof
      ? await tx.query<{ manifest_key: string; manifest_etag: string | null }>(`SELECT manifest_key,manifest_etag FROM sessions.session_index
          WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND coalesce(canonical_session_id,session_id)=$4 AND deleted_at IS NULL ORDER BY session_id,machine_id`,
          [scope.orgId, scope.workspaceId, scope.harness, snapshot.canonicalId])
      : await tx.query<{ manifest_key: string; manifest_etag?: null }>(`SELECT manifest_key FROM sessions.session_index
          WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND coalesce(canonical_session_id,session_id)=$4 AND deleted_at IS NULL ORDER BY session_id,machine_id`,
          [scope.orgId, scope.workspaceId, scope.harness, snapshot.canonicalId]);
    const physicallyEligible = await lockedSkipCurrentEligibility(siblings, deps.skipCurrentProof);
    recordPhysicalIncomplete(deps.skipCurrentProof, physicallyEligible);
    const skipObservation = await lockedSkipCurrentObservation(
      tx, scope, snapshot, snapshot.keys.length, deps.skipCurrentProof, physicallyEligible,
    );
    const wouldSkip = deps.skipCurrentProof
      ? skipObservation?.wouldSkip === true
      : deps.skipCurrent === true && await alreadyCurrent(tx, scope, snapshot, snapshot.keys.length);
    if (deps.skipCurrent && wouldSkip)
      return { manifests: snapshot.keys.length, rows: 0, inserted: 0, deleted: 0, complete: true, skipped: true, reasons: [ALREADY_CURRENT] };
    const siblingKeys = siblings.map((r) => r.manifest_key);
    if (!siblingKeys.length) return undefined;
    return { snapshot, siblingKeys, stamp: await currentSourceStamp(tx, scope, snapshot) };
  });
  if (!captured) return undefined;
  if (!isSearchPreReadCapture(captured)) return captured;
  const at = (deps.now ?? (() => new Date()))();
  const version = at.getTime();
  const io = observedProjectionIo(legacyProjectionIo(deps.ch!), deps.metrics);
  const fromMs = await io.fromMs(at);
  const s3 = await measurePhase(deps.metrics, "sourceReadMs", () =>
    readCanonicalScope(scope, captured.siblingKeys, { ...deps, decompress: deps.decompress ?? defaultDecompress }, limits, version, captured.snapshot.canonicalId));
  const complete = captured.siblingKeys.length && s3.complete && s3.directorySessionId === captured.snapshot.canonicalId && s3.events !== null;
  const scan = complete ? await io.scan(scope, captured.snapshot.canonicalId, fromMs, limits.maxRows) : undefined;
  return { stamp: captured.stamp, siblingKeys: captured.siblingKeys, at, version, fromMs, s3, ...(scan ? { scan } : {}) };
}

export async function indexSearchScope(scope: SessionScope, deps: SearchIndexDeps): Promise<SearchIndexResult> {
  // These paths need their existing transaction-bound service/facts/stream contracts. The flag is
  // accepted but deliberately leaves them on the byte-identical base path.
  if (!deps.preRead || !deps.ch || deps.adapter || deps.staged || deps.stream || deps.outputFacts || deps.outputFactsStore)
    return indexSearchScopeBase(scope, deps);
  // A SEARCH_INDEX_SKIP_* flag decides before any manifest read under the scope lock, which the pre-read
  // path would already have spent: with one armed where it applies, the locked base path runs.
  if ((deps.skipAcceptanceMissing || deps.skipOverBound) && inlineSkipsApply(deps)) return indexSearchScopeBase(scope, deps);
  const limits = { ...SEARCH_INDEX_DEFAULT_LIMITS, ...deps.limits };
  for (let attempt = 0; attempt < 2; attempt++) {
    const captured = await captureSearchPreRead(scope, deps, limits);
    // Empty, erased, malformed-canonical and alias-only scopes keep the unmodified locked path.
    if (!captured) return indexSearchScopeBase(scope, deps);
    // Busy and already-current are complete results from the SQL-only capture transaction.
    if (!isSearchPreRead(captured)) return captured;
    const prepared = captured;
    const applied = await indexSearchScopeBase(scope, deps, prepared);
    if (applied !== SEARCH_SCOPE_CHANGED) return applied;
  }
  // Sustained churn is an optimization miss, not a new queue failure/DLQ route.
  return indexSearchScopeBase(scope, deps);
}

function indexSearchScopeBase(scope: SessionScope, deps: SearchIndexDeps): Promise<SearchIndexResult>;
function indexSearchScopeBase(scope: SessionScope, deps: SearchIndexDeps, prepared: SearchPreRead): Promise<SearchIndexResult | typeof SEARCH_SCOPE_CHANGED>;
async function indexSearchScopeBase(scope: SessionScope, deps: SearchIndexDeps, prepared?: SearchPreRead): Promise<SearchIndexResult | typeof SEARCH_SCOPE_CHANGED> {
  if (Boolean(deps.ch) === Boolean(deps.adapter)) throw new Error("search requires exactly one service binding");
  // The Output/digest facts are ClickHouse tables: a portable adapter has no home for them.
  if (deps.outputFacts && !deps.ch) throw new Error("output facts require the ClickHouse search binding");
  if (deps.outputFacts && deps.outputFactsStore) throw new Error("output facts: choose the ClickHouse or the Postgres store, not both");
  if (deps.outputFacts && deps.staged) throw new Error("output facts: the staged reconcile stages the Postgres store's facts only");
  // The skip checks the facts state only for the ClickHouse facts (outputFactsComplete); a Postgres facts
  // store would be skipped with its facts unchecked.
  if (deps.skipCurrent && deps.outputFactsStore) throw new Error("skip current: not supported with the Postgres output facts store");
  const limits = { ...SEARCH_INDEX_DEFAULT_LIMITS, ...deps.limits };
  const now = deps.now ?? (() => new Date());
  // Staged (SEARCH_INDEX_STAGED_RECONCILE_ENABLED, adapter binding): a scope that would stream
  // leaves this transaction without a write and runs as a staged run, outside it, in its own
  // committed batches (stagedSearchScope).
  let handoff: StagedHandoff | undefined;
  const lockedStarted = Date.now();
  const sourceBefore = deps.metrics?.sourceReadMs ?? 0;
  const scanBefore = deps.metrics?.indexScanMs ?? 0;
  let first: SearchIndexResult | typeof SEARCH_SCOPE_CHANGED;
  // Hosted (SEARCH_INDEX_STREAMING_CH=1, the invocation's stream slot, the ClickHouse binding): the pass owes a full
  // pass (needs_full = 1) from before its first source read until its Postgres outcome is durable; its completing
  // state rows are written after COMMIT, under the scope and canonical locks, and only over its own verified marker
  // (HostedState).
  const hostedPass = hostedStream(deps) && !prepared && !!deps.ch && !deps.adapter;
  const hostedState = hostedPass ? new HostedState(deps, scope) : null;
  try {
    first = await deps.transact(async (tx): Promise<SearchIndexResult | typeof SEARCH_SCOPE_CHANGED> => {
    const rawIo = deps.adapter
      ? deps.staged
        ? adapterProjectionIo(deps.adapter, tx, { pagedScan: true })
        : adapterProjectionIo(deps.adapter, tx)
      : legacyProjectionIo(deps.ch!);
    const observedIo = observedProjectionIo(rawIo, deps.metrics);
    const io: SearchProjectionIo = hostedState ? hostedState.io(observedIo) : observedIo;
    const chFacts = deps.ch ? clickhouseOutputFactsStore(deps.ch, { maxRows: limits.maxRows, insertBatch: limits.insertBatch }) : undefined;
    const pgFacts = deps.outputFactsStore?.(tx);
    // Non-blocking: a pass already running for this session is busy for as long
    // as its ClickHouse work takes. The caller re-enqueues this event with a
    // delay instead of waiting (and timing out into the DLQ behind a hot session).
    const { rows: got } = await tx.query<{ ok: boolean }>("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0)) AS ok", [
      scopeLockKey(scope, "search"),
    ]);
    if (!got[0]?.ok) return { manifests: 0, rows: 0, inserted: 0, deleted: 0, complete: false, busy: true, reasons: ["scope_busy"] };
    const pointerSnapshot = await livePointerSnapshot(tx, scope);
    const keys = pointerSnapshot.keys;
    const { rows: canonicalLock } = await tx.query<{ok:boolean}>("SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) AS ok", [["96bulls:directory-events",scope.orgId,scope.workspaceId,scope.harness,pointerSnapshot.canonicalId].join("\u001f")]);
    if (!canonicalLock[0]?.ok) return {manifests:0,rows:0,inserted:0,deleted:0,complete:false,busy:true,reasons:["canonical_scope_busy"]};
    const at = prepared?.at ?? now();
    const version = prepared?.version ?? at.getTime();
    // A stale DB alias is not authority to delete another canonical session.
    if(layoutComponent(pointerSnapshot.canonicalId)!==scope.sessionId){
      await invalidateDirectoryEvents(tx,scope);
      await io.record(scope,0,0,false,at,pointerSnapshot.canonicalId);
      return {manifests:0,rows:0,inserted:0,deleted:0,complete:false,reasons:["canonical_session_mismatch"]};
    }
    // SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED / SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true (where they apply,
    // never with a pre-read): the same listing with each row's facts. Both off: the listing exactly as before.
    const skipsApply = !prepared && inlineSkipsApply(deps);
    const acceptanceArmed = deps.skipAcceptanceMissing === true && skipsApply;
    const overBoundArmed = deps.skipOverBound === true && skipsApply;
    const siblingFacts = acceptanceArmed || overBoundArmed ? await siblingPointerFacts(tx, scope, pointerSnapshot.canonicalId) : null;
    const {rows:siblings}=siblingFacts ? {rows:siblingFacts} : deps.skipCurrentProof
      ? await tx.query<{manifest_key:string;manifest_etag:string|null}>(`SELECT manifest_key,manifest_etag FROM sessions.session_index
          WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND coalesce(canonical_session_id,session_id)=$4 AND deleted_at IS NULL ORDER BY session_id,machine_id`,[scope.orgId,scope.workspaceId,scope.harness,pointerSnapshot.canonicalId])
      : await tx.query<{manifest_key:string;manifest_etag?:null}>(`SELECT manifest_key FROM sessions.session_index
          WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND coalesce(canonical_session_id,session_id)=$4 AND deleted_at IS NULL ORDER BY session_id,machine_id`,[scope.orgId,scope.workspaceId,scope.harness,pointerSnapshot.canonicalId]);
    const siblingKeys=siblings.map(r=>r.manifest_key);
    // Queue-event physical proof reuses the sibling listing the pass already needs. A complete observation reads
    // one logical verdict below, physically adjacent to the real skip decision under both locks; incomplete
    // observations are recorded separately and do not issue that logical read.
    const physicallyEligible = await lockedSkipCurrentEligibility(siblings, deps.skipCurrentProof);
    recordPhysicalIncomplete(deps.skipCurrentProof, physicallyEligible);
    const stampName = acceptanceArmed ? acceptanceStampName(scope) : "";
    if (prepared && !sourceStampEqual(await currentSourceStamp(tx, scope, pointerSnapshot), prepared.stamp)) return SEARCH_SCOPE_CHANGED;
    if(!keys.length&&siblingKeys.length){
      // Erasing one alias must never erase a live canonical sibling.
      await invalidateDirectoryEvents(tx,scope);
      await io.record(scope,0,0,false,at,pointerSnapshot.canonicalId);
      return {manifests:0,rows:0,inserted:0,deleted:0,complete:false,reasons:["canonical_scope_still_live"]};
    }
    // Committed-state guard (docs/handoffs/incremental-search-indexing.md §4.2), the managed search-jobs path only
    // (deps.committedGuard, set by search-jobs.ts runSearchJob): absence is not authority. A scope with no
    // session_index row at all (live or tombstoned) and no erasure fence was never committed; a catch-up or a
    // redelivered wake for it erases nothing. Rechecked here, under the final scope and canonical locks, right
    // before the erase. Absent (every S3-event caller): no extra SQL, the pre-M2 erase-on-empty path exactly.
    if (deps.committedGuard === true && keys.length === 0 && !(await scopeEverCommitted(tx, scope, pointerSnapshot.canonicalId)))
      return { manifests: 0, rows: 0, inserted: 0, deleted: 0, complete: true, reasons: [NOT_COMMITTED] };
    if (keys.length === 0) {
      // Erased: no live manifest is left, so every row of the scope goes, in or
      // out of the window. One predicate delete, no listing, so no size can
      // truncate it. It throws on failure and the message retries.
      // Staged: the scope's staged runs (and their stage rows) go FIRST, so no write page of a
      // run already past its scope-lock check can put erased rows back after the index erase
      // (a write page takes the same scope lock this transaction holds).
      if (deps.staged && deps.adapter) await eraseStagedReconcileRuns(tx, scope, [...new Set([scope.sessionId, pointerSnapshot.canonicalId])]);
      // Hosted: the erase owes its outcome too until COMMIT (its completing rows are fenced like any pass's).
      if (hostedState) await hostedState.premark(io, 0, at, pointerSnapshot.canonicalId);
      await io.erase(scope,pointerSnapshot.canonicalId);
      // Erasure purges the fact tables whenever they exist, flag or not: turning the producer
      // off must never leave an erased session's facts behind.
      if (chFacts) {
        const schema = await chFacts.schemaReady();
        if (schema.present) {
          const fScope = factsScope(scope, pointerSnapshot.canonicalId);
          await chFacts.erase(fScope);
          if (schema.ready) {
            const prior = await chFacts.previousState(fScope);
            await chFacts.recordState(fScope, { complete: true, at, range: null, phase: "final", sourceVersion: passVersion(at, prior.version) });
          }
        }
      }
      // Postgres (flag on): the scope's facts and state rows go in this transaction; a re-upload
      // starts from no state, so its fresh epoch is never refused as stale.
      if (pgFacts) await pgFacts.erase(factsScope(scope, pointerSnapshot.canonicalId));
      await io.record(scope,0,0,true,at,pointerSnapshot.canonicalId);
      await completeErasedDirectoryEvents(tx,scope);
      // Flag on: an erased scope keeps no acceptance stamp.
      if (acceptanceArmed) await settleAcceptanceStamp(deps.ch!, scope, stampName, await readAcceptanceStamp(deps.ch!, stampName), null, at);
      return { manifests: 0, rows: 0, inserted: 0, deleted: 0, complete: true, reasons: ["erased"] };
    }
    // SEARCH_INDEX_SKIP_CURRENT_ENABLED: under both locks, after every branch that must run (canonical
    // mismatch, alias still live, erase), before any object read or index query.
    const completionState = hostedState ? { ch: deps.ch!, deadline: deps.streamDeadline } : undefined;
    const skipObservation = await lockedSkipCurrentObservation(
      tx, scope, pointerSnapshot, keys.length, deps.skipCurrentProof, physicallyEligible,
      deps.outputFacts ? deps.ch : undefined, deps.outputFactsStore !== undefined, completionState,
    );
    const directCurrent = deps.skipCurrentProof || deps.skipCurrent !== true
      ? false
      : await alreadyCurrent(tx, scope, pointerSnapshot, keys.length, deps.outputFacts ? deps.ch : undefined);
    const wouldSkip = deps.skipCurrentProof
      ? skipObservation?.wouldSkip === true
      : directCurrent && (!completionState || (await hostedCompletionStateMiss(completionState, scope, pointerSnapshot.canonicalId)) === undefined);
    if (deps.skipCurrent && wouldSkip)
      return { manifests: keys.length, rows: 0, inserted: 0, deleted: 0, complete: true, skipped: true, reasons: [ALREADY_CURRENT] };
    // SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true: the same refusal as the read below would give, without a
    // manifest read or any write (overBoundBeforeRead).
    if (overBoundArmed && siblingFacts && (await overBoundBeforeRead(deps.ch!, scope, deps, limits, siblingFacts, at)))
      return {
        manifests: 0, rows: 0, inserted: 0, deleted: 0, complete: false, partial: true, skippedBeforeRead: true,
        reasons: ["scope_too_large", SKIPPED_BEFORE_READ],
      };
    let fromMs: number;
    let acceptance: { stamp: StampRead; digest: string; observed: Map<string, ManifestObservation> } | null = null;
    if (acceptanceArmed && siblingFacts) {
      // SEARCH_INDEX_SKIP_ACCEPTANCE_MISSING_ENABLED=true: windowStart's own read and default (same ClickHouse
      // read, same value), kept apart so the digest tells a stored window from the rolling default.
      const stored = await measurePhase(deps.metrics, "indexScanMs", () => readState(deps.ch!, STATE_WINDOW_START));
      fromMs = Date.parse(stored ?? new Date(at.getTime() - DEFAULT_WINDOW_DAYS * 24 * 60 * 60 * 1000).toISOString());
      const digest = acceptanceDigest(scope, pointerSnapshot, siblingFacts, stored === null ? `default:${DEFAULT_WINDOW_DAYS}d` : `stored:${stored}`, limits, deps.stream, deps.readerMaxRuleset);
      const stamp = await readAcceptanceStamp(deps.ch!, stampName);
      // The last pass over this exact pointer set, epoch, window and limits ended incomplete for the
      // acceptance refusal alone, recently: the same outcome, without a read or a write.
      if (acceptanceStampMatches(stamp, digest, at))
        return { manifests: 0, rows: 0, inserted: 0, deleted: 0, complete: false, skippedBeforeRead: true, reasons: [ACCEPTANCE_MISSING, SKIPPED_BEFORE_READ] };
      acceptance = { stamp, digest, observed: new Map() };
    } else fromMs = prepared?.fromMs ?? await io.fromMs(at);
    if (hostedState) {
      // Before any source read of the pass (the backport's pre-mark, ahead of manifest admission), under the locks.
      const { rows: top } = await tx.query<{ revision: string }>(`SELECT coalesce(max(revision), 0)::text AS revision FROM sessions.session_index
        WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND coalesce(canonical_session_id,session_id)=$4 AND deleted_at IS NULL`,
        [scope.orgId, scope.workspaceId, scope.harness, pointerSnapshot.canonicalId]);
      await hostedState.premark(io, Number(top[0]?.revision ?? 0), at, pointerSnapshot.canonicalId);
    }
    const observedReader = acceptance ? { reader: observingReader(deps.reader, acceptance.observed) } : {};
    const s3 = prepared?.s3 ?? await measurePhase(deps.metrics, "sourceReadMs", () =>
      readCanonicalScope(scope, siblingKeys, { ...deps, ...observedReader, decompress: deps.decompress ?? defaultDecompress }, limits, version, pointerSnapshot.canonicalId));
    // Flag on: stamp or clear once the pass has its outcome. Busy and deferred passes return before this is
    // called (the lock refusals above, the stream deferral below), so they do neither.
    const settle = async (result: SearchIndexResult): Promise<SearchIndexResult> => {
      if (acceptance && siblingFacts)
        await settleAcceptanceStamp(
          deps.ch!, scope, stampName, acceptance.stamp,
          acceptanceOnly(result) && readAsListed(siblingFacts, acceptance.observed) ? acceptance.digest : null,
          at,
        );
      return result;
    };
    // Output facts need the whole read, or the staged run's facts hooks (Postgres store only): with a
    // facts store and no staged run, a too-large scope stays incomplete (scope_too_large) as before.
    const stagedFacts = !!deps.outputFactsStore && !!deps.staged && !!deps.adapter;
    if (
      deps.stream && !deps.outputFacts && (!deps.outputFactsStore || stagedFacts) && siblingKeys.length &&
      s3.partial && s3.admitted && s3.reasons.length === 1 && s3.reasons[0] === "scope_too_large"
    ) {
      // The backport lineage's start minimum (6264d119): with a deadline, a stream is not started with less than
      // STREAM_MIN_START_MS left before it; deferred and requeued like a second streamed scope.
      if (deps.streamSlot?.used || (deps.streamDeadline && deps.streamDeadline.at - (deps.streamDeadline.now ?? Date.now)() < STREAM_MIN_START_MS))
        return { manifests: s3.manifests, rows: 0, inserted: 0, deleted: 0, complete: false, deferred: true, reasons: ["stream_deferred"] };
      if (deps.streamSlot) deps.streamSlot.used = true;
      if (deps.staged && deps.adapter) {
        handoff = {
          admitted: s3.admitted, revision: s3.revision, version, fromMs, at, manifests: s3.manifests, epoch: pointerSnapshot.epoch,
          stamp: { canonicalId: pointerSnapshot.canonicalId, epoch: pointerSnapshot.epoch, manifestFingerprint: await sourceFingerprint(tx, scope, pointerSnapshot.canonicalId) },
        };
        return { manifests: s3.manifests, rows: 0, inserted: 0, deleted: 0, complete: false, reasons: [] };
      }
      // Never with a facts store: the in-transaction streamed reconcile builds no facts.
      if (deps.outputFactsStore) throw new Error("search index: the streamed reconcile cannot carry output facts");
      return settle(await streamedReconcile(tx, io, scope, deps, deps.stream, limits, pointerSnapshot, s3.admitted, s3.revision, version, fromMs, at));
    }
    if(!siblingKeys.length||!s3.complete||s3.directorySessionId!==pointerSnapshot.canonicalId||s3.events===null){
      await invalidateDirectoryEvents(tx,scope);
      await io.record(scope,s3.revision,0,false,at,pointerSnapshot.canonicalId);
      // The facts are not rewritten from a partial read: they now owe a pass too (over the
      // span they last covered, so only windows that span overlaps are refused).
      if (deps.outputFacts && (await chFacts!.schemaReady()).ready) {
        const fScope = factsScope(scope, pointerSnapshot.canonicalId);
        const prior = await chFacts!.previousState(fScope);
        await chFacts!.recordState(fScope, { complete: false, at, range: prior.range, phase: "final", sourceVersion: passVersion(at, prior.version) });
      }
      if (pgFacts) {
        const fScope = factsScope(scope, pointerSnapshot.canonicalId);
        const prior = await pgFacts.previousState(fScope);
        await pgFacts.recordState(fScope, { complete: false, at, range: prior.range, sourceVersion: Number(pointerSnapshot.epoch) });
      }
      return settle({manifests:s3.manifests,rows:0,inserted:0,deleted:0,complete:false,...(s3.partial?{partial:true}:{}),reasons:s3.reasons.length?s3.reasons:["canonical_metadata_incomplete"],...(s3.contenderSeats!==undefined?{contenderSeats:s3.contenderSeats}:{})});
    }
    const inWindow = s3.rows.filter((r) => tsMillis(`${r.ts.replace(" ", "T")}Z`) >= fromMs);
    // Staged: keyset pages up to the keyed-records cap (never below SEARCH_INDEX_MAX_ROWS).
    const stagedScan = deps.staged && io.scanPages ? stagedScanBounds(deps.staged, limits) : undefined;
    let scan: Awaited<ReturnType<SearchProjectionIo["scan"]>>;
    if (stagedScan) {
      // Between pages, as the streamed scan: the deadline (if any) and a throttled keepalive, so a
      // long walk neither outlives the deadline nor idles the transaction past the pool's timeout.
      const everyMs = deps.streamKeepaliveMs ?? STREAM_KEEPALIVE_MS;
      let pinged = Date.now();
      try {
        scan = await io.scanPages!(scope, pointerSnapshot.canonicalId, fromMs, stagedScan.pageSize, stagedScan.maxRows, async () => {
          if (streamDeadlinePassed(deps.streamDeadline)) throw new StreamBudgetError(STREAM_DEADLINE);
          if (Date.now() - pinged < everyMs) return;
          await tx.query("SELECT 1 AS stream_keepalive");
          pinged = Date.now();
        });
      } catch (error) {
        if (!(error instanceof StreamBudgetError)) throw error;
        // Past the deadline: nothing written or deleted, the scope owes a pass.
        await invalidateDirectoryEvents(tx, scope);
        await io.record(scope, s3.revision, 0, false, at, pointerSnapshot.canonicalId);
        return { manifests: s3.manifests, rows: 0, inserted: 0, deleted: 0, complete: false, reasons: [...s3.reasons, error.budget] };
      }
    } else scan = prepared?.scan ?? await io.scan(scope, pointerSnapshot.canonicalId, fromMs, limits.maxRows);
    const chRows = scan.rows;
    const truncated = scan.truncated;
    const existing = new Map<string, ScopeIdentity[]>();
    for (const r of chRows) existing.set(keyOf(r), [...(existing.get(keyOf(r)) ?? []), r]);

    const toInsert = inWindow.filter((r) => {
      const tsMs = tsMillis(`${r.ts.replace(" ", "T")}Z`);
      const same = existing.get(keyOf({ machineId: r.machine_id, source: r.source, kind: r.kind, eventId: r.event_id })) ?? [];
      return !same.some((c) => c.sessionId === r.session_id && c.workspaceId === r.workspace_id && c.tsMs === tsMs && c.fingerprint === r.fingerprint);
    });
    let inserted = 0;
    for (let i = 0; i < toInsert.length; i += limits.insertBatch)
      inserted += await io.upsert(toInsert.slice(i, i + limits.insertBatch), scope, pointerSnapshot.canonicalId);

    const deletes: ScopeIdentity[] = [];
    let deletedCount = 0;
    // A version-guarded adapter may refuse a stale write. Never delete against
    // that older snapshot or mark its projection complete.
    const staleWrite = inserted !== toInsert.length;
    let complete = s3.complete && !truncated && !staleWrite;
    if (!complete) await invalidateDirectoryEvents(tx, scope);
    if (complete) {
      const wanted = new Map(inWindow.map((r) => [keyOf({ machineId: r.machine_id, source: r.source, kind: r.kind, eventId: r.event_id }), r]));
      // Only kinds this pass can regenerate from S3 are diffed. ClickHouse also holds rows of
      // kinds the exported delivery stream never carries (e.g. tool_result/user/assistant from
      // other ingest paths); absent from S3 is not "retracted" for those, so they are kept.
      // Erasure (no live pointer, above) still removes every kind of the scope.
      const regenerable = new Set<string>([...S3_ACTIVITY_KINDS, ...inWindow.map((r) => r.kind)]);
      for (const [key, list] of existing) {
        const current = wanted.get(key);
        for (const c of list) {
          if (!regenerable.has(c.kind)) continue;
          // A buffered-origin row (buffered-search-feed.ts) holds a record S3 manifests do not carry
          // yet: absent from S3 is not "retracted". It is replaced once canonical carries the same
          // event; erasure of the session (no live pointer, above) still removes it.
          if (!current && c.fingerprint.startsWith(BUFFERED_FINGERPRINT_PREFIX)) continue;
          if (!current || current.session_id !== c.sessionId || current.workspace_id !== c.workspaceId || tsMillis(`${current.ts.replace(" ", "T")}Z`) !== c.tsMs)
            deletes.push(c);
        }
      }
      deletedCount = await io.remove(scope, deletes);
    }
    // Metadata and CH describe the same validated canonical source union.
    if(complete){
      const directoryKey={orgId:scope.orgId,workspaceId:scope.workspaceId,harness:scope.harness,sessionId:pointerSnapshot.canonicalId};
      const written=await (deps.writeEvents??writeDirectoryEvents)(tx,directoryKey,{sourceSessionId:scope.sessionId,expectedEpoch:pointerSnapshot.epoch,sources:s3.sources,events:s3.events});
      if(written.written)await (deps.writeCatalog??directoryCatalogWriter(deps.desktopCatalog===true))(tx,directoryKey,s3.catalog,{expectedEpoch:pointerSnapshot.epoch,sourceSessionId:scope.sessionId});
      else {complete=false;s3.reasons.push("directory_event_sources_changed");await invalidateDirectoryEvents(tx,scope);}
    }
    let outputFacts: SearchIndexResult["outputFacts"];
    if (deps.outputFacts) {
      // The whole scope (not the transcript window), from the same validated read. An
      // incomplete pass inserts what it read and deletes nothing.
      // Every session id this pass saw (scope, canonical, and any owner/alias id a projected event
      // carries): the facts are all written under the canonical id, and the state rows, the delete
      // filter and the route's readiness join all use this same set.
      const fScope = factsScope(scope, pointerSnapshot.canonicalId, s3.projectionRows);
      if (!(await chFacts!.schemaReady()).ready) {
        // Flag on before the owner applied the DDL (or an older skeleton): write nothing, say why.
        // Search is unaffected; the Output route has no state rows and refuses.
        outputFacts = { inserted: 0, deleted: 0, complete: false, reasons: ["output_facts_schema_missing"] };
      } else {
        // Strictly increasing per scope, even for two passes in one ms (fact rows and state alike).
        const prev = await chFacts!.previousState(fScope);
        const base = passVersion(at, prev.version);
        const facts = outputFactsFromScope(fScope, { projectionRows: s3.projectionRows, records: s3.records, complete }, base);
        const range = facts.range ?? null;
        // Pending first: the ClickHouse inserts and deletes are not transactional, so a pass that
        // dies mid-reconcile must leave the scope incomplete, never complete over torn facts.
        const prior = prev.range;
        const span = prior && range ? { min: prior.min < range.min ? prior.min : range.min, max: prior.max > range.max ? prior.max : range.max } : (range ?? prior);
        await chFacts!.recordState(fScope, { complete: false, at, range: span, phase: "pending", sourceVersion: base });
        const r = await chFacts!.reconcile(fScope, { eventFacts: facts.events, outputFacts: facts.facts, complete: facts.complete, reasons: facts.reasons }, base);
        outputFacts = { inserted: r.inserted, deleted: r.deleted, complete: r.complete, reasons: r.reasons };
        await chFacts!.recordState(fScope, { complete: r.complete, at, range: r.complete ? range : span, phase: "final", sourceVersion: base });
      }
    } else if (pgFacts) {
      // Self-host: the same builder over the same validated read, written after the directory
      // events on this transaction. Versioned by the directory epoch this pass read.
      const fScope = factsScope(scope, pointerSnapshot.canonicalId, s3.projectionRows);
      const sourceVersion = Number(pointerSnapshot.epoch);
      const prev = await pgFacts.previousState(fScope);
      const facts = outputFactsFromScope(fScope, { projectionRows: s3.projectionRows, records: s3.records, complete }, sourceVersion);
      const range = facts.range ?? null;
      const r = await pgFacts.reconcile(fScope, { eventFacts: facts.events, outputFacts: facts.facts, complete: facts.complete, reasons: facts.reasons }, sourceVersion);
      outputFacts = { inserted: r.inserted, deleted: r.deleted, complete: r.complete, reasons: r.reasons };
      if (r.applied) {
        const prior = prev.range;
        const span = prior && range ? { min: prior.min < range.min ? prior.min : range.min, max: prior.max > range.max ? prior.max : range.max } : (range ?? prior);
        await pgFacts.recordState(fScope, { complete: r.complete, at, range: r.complete ? range : span, sourceVersion });
      }
    }
    // Only a complete pass makes the session current; any other leaves it owing one.
    await io.record(scope, s3.revision, inWindow.length, complete, at, pointerSnapshot.canonicalId);
    return settle({
      manifests: s3.manifests,
      rows: inWindow.length,
      inserted,
      deleted: deletedCount,
      complete,
      reasons: [...s3.reasons, ...(truncated ? [stagedScan ? STREAM_KEYED_RECORDS_CAP : deps.adapter ? "search_index_truncated" : "clickhouse_truncated"] : []), ...(staleWrite ? ["search_version_conflict"] : [])],
      ...(outputFacts ? { outputFacts } : {}),
    });
    });
  } finally {
    if (deps.metrics) {
      const source = deps.metrics.sourceReadMs - sourceBefore;
      const scan = deps.metrics.indexScanMs - scanBefore;
      deps.metrics.lockedApplyMs += Math.max(0, Date.now() - lockedStarted - source - scan);
    }
  }
  // Committed: now the completing state rows, fenced under the locks against everything but this pass's marker.
  if (hostedState) await hostedState.finalize();
  return handoff ? stagedSearchScope(scope, deps, limits, handoff) : first;
}

/**
 * A hosted pass's state rows (search_ingest_session_state, every key recordState writes: the scope's session id and
 * its canonical id). Ordering and ownership are per scope and monotonic, never wall time across invocations:
 *  - the marker (`premark`, under the pass's scope and canonical locks, before any source read) is written at
 *    M = max(the pass time - 1 ms, every key's latest synced_at + 2 ms), so it sorts above every earlier pass's rows
 *    on every key, even within one millisecond or with clock skew, with needs_full = 1 and a random per-pass token
 *    in scanned_rows. The 2 ms step leaves M + 1 to this pass alone: a later marker, computed from this pass's
 *    marker or any of its rows, is at least M + 2 and so always sorts above this pass's completing rows;
 *  - the pass's other incomplete rows are written at M + 1 (still owed);
 *  - its completing rows (needs_full = 0) wait for COMMIT; `finalize` then takes the scope and canonical try-locks
 *    in a transaction of its own (the same keys every pass takes first), reads every key's latest row, and writes
 *    the completing rows at M + 1 only if each is exactly this pass's marker (time, needs_full = 1, token,
 *    revision). A later pass needs those locks to write its own marker, so the check and the write are serialized
 *    against it. A lock held by another pass, or a newer pass's valid marker: that pass owns the outcome, nothing is
 *    cleared (completion_superseded). An empty, malformed or unreadable reply: nothing is cleared and the pass
 *    fails retryably (search_completion_unrecorded), so SQS or M2 retries it. A rollback or an ambiguous COMMIT
 *    error writes nothing either. In every such case the scope stays owed (the next pass is full).
 */
class HostedState {
  private marker?: { ms: number; token: number; revision: number; canonicalId: string };
  private pending?: { revision: number; rows: number; canonicalId: string };
  constructor(private readonly deps: SearchIndexDeps, private readonly scope: SessionScope) {}

  private keys(canonicalId: string): string[] {
    return [...new Set([this.scope.sessionId, canonicalId])];
  }

  /**
   * The latest state row of one key (the over-bound skip's statement), validated: exactly the four columns,
   * synced_ms a finite integer, needs_full 0 or 1, scanned_rows and revision non-null non-negative integers (numbers or
   * decimal strings, as ClickHouse's JSON renders UInt64). `none` without a row, `malformed` for anything else.
   * Throws when the read fails.
   */
  private async latest(sessionId: string, timeoutMs = 5_000): Promise<StateRead> {
    const rows = await this.deps.ch!.select<Record<string, unknown>>(
      `SELECT revision, needs_full, scanned_rows, toUnixTimestamp64Milli(synced_at) AS synced_ms
         FROM ${SESSION_STATE_TABLE}
        WHERE org_id = {org:String} AND session_id = {session:String}
        ORDER BY synced_at DESC
        LIMIT 1`,
      { params: { org: this.scope.orgId, session: sessionId }, timeoutMs },
    );
    if (!Array.isArray(rows)) return { kind: "malformed" };
    const row = rows[0];
    if (row === undefined) return { kind: "none" };
    return validStateRow(row);
  }

  /** Under the pass's locks, before any source read: the owed marker on every key. Throws when the state is unreadable. */
  async premark(io: SearchProjectionIo, revision: number, at: Date, canonicalId: string): Promise<void> {
    let ms = at.getTime() - 1;
    for (const key of this.keys(canonicalId)) {
      const found = await this.latest(key);
      if (found.kind === "malformed") throw new PipelineError("search_state_unreadable", "the session state's latest row is malformed", true);
      if (found.kind === "row") ms = Math.max(ms, found.ms + 2);
    }
    const token = 1 + randomInt(2_147_483_646);
    // Written before `marker` is set, so the wrapped io keeps the marker's own time (M, not M + 1).
    this.marker = undefined;
    await io.record(this.scope, revision, token, false, new Date(ms), canonicalId);
    this.marker = { ms, token, revision, canonicalId };
  }

  io(inner: SearchProjectionIo): SearchProjectionIo {
    return {
      ...inner,
      record: async (scope, revision, rows, complete, at, canonicalId) => {
        // Before the marker (none of the hosted paths writes one there): the pass's own time, as before.
        if (!this.marker) return complete ? void (this.pending = { revision, rows, canonicalId: canonicalId ?? scope.sessionId }) : inner.record(scope, revision, rows, complete, at, canonicalId);
        if (!complete) return inner.record(scope, revision, rows, complete, new Date(this.marker.ms + 1), canonicalId);
        this.pending = { revision, rows, canonicalId: canonicalId ?? scope.sessionId };
      },
    };
  }

  /** After COMMIT: the completing rows, serialized under the locks and only over this pass's verified marker. */
  async finalize(): Promise<void> {
    const pending = this.pending;
    const marker = this.marker;
    if (!pending) return;
    const skip = (reason: string, error?: unknown) =>
      log.warn("search index completion not recorded", { stage: "search-index", org_id: this.scope.orgId, session_id: this.scope.sessionId, reason, ...(error ? errorFields(error) : {}) });
    if (!marker || marker.canonicalId !== pending.canonicalId) return skip("completion_unmarked");
    let anomaly: string | undefined;
    let cause: unknown;
    // Each finalize RPC is short even without a Lambda clock. With a stream deadline, recompute the remaining
    // budget before every RPC; after the deadline, leave the durable owed marker and fail before starting work.
    const timeoutMs = () => {
      const deadline = this.deps.streamDeadline;
      if (!deadline) return HOSTED_FINALIZE_IO_MAX_MS;
      const remaining = deadline.at - (deadline.now ?? Date.now)();
      if (!Number.isFinite(remaining) || remaining <= 0) throw new HostedFinalizeDeadlineError();
      return Math.max(1, Math.min(HOSTED_FINALIZE_IO_MAX_MS, Math.floor(remaining)));
    };
    const withinDeadline = async <T>(operation: Promise<T>): Promise<T> => {
      const deadline = this.deps.streamDeadline;
      if (!deadline) return operation;
      const remaining = deadline.at - (deadline.now ?? Date.now)();
      if (!Number.isFinite(remaining) || remaining <= 0) throw new HostedFinalizeDeadlineError();
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        return await Promise.race([
          operation,
          new Promise<T>((_resolve, reject) => {
            timer = setTimeout(() => reject(new HostedFinalizeDeadlineError()), Math.max(1, Math.ceil(remaining)));
          }),
        ]);
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
    };
    try {
      timeoutMs();
      // The race also bounds pool checkout, BEGIN and the first SET LOCAL, which cannot inherit the narrower
      // callback timeout. A non-cooperative late transaction remains serialized by the same locks and verifies the
      // exact marker before it can clear anything; Promise.race keeps its eventual rejection observed.
      await withinDeadline(this.deps.transact(async (tx) => {
        // The production login is 60 s. Narrow both active statements and time frozen between statements to the
        // remaining finalize budget. The latter bounds a PostgreSQL transaction left idle while a ClickHouse RPC
        // or detached callback never returns; the server releases its locks even after the invocation gives up.
        await tx.query(
          "SELECT set_config('statement_timeout',$1,true),set_config('idle_in_transaction_session_timeout',$1,true)",
          [`${timeoutMs()}ms`],
        );
        // Lock contention certifies nothing (the holder may roll back without writing): retry, the scope stays owed.
        timeoutMs();
        const scopeLock = await tx.query<{ ok: boolean }>("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0)) AS ok", [scopeLockKey(this.scope, "search")]);
        if (scopeLock.rows[0]?.ok !== true) { anomaly = "completion_lock_contended"; return; }
        timeoutMs();
        const canonicalLock = await tx.query<{ ok: boolean }>("SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) AS ok",
          [["96bulls:directory-events", this.scope.orgId, this.scope.workspaceId, this.scope.harness, marker.canonicalId].join("\u001f")]);
        if (canonicalLock.rows[0]?.ok !== true) { anomaly = "completion_lock_contended"; return; }
        // Every key is read and validated before any decision.
        const found: StateRead[] = [];
        for (const key of this.keys(marker.canonicalId)) found.push(await this.latest(key, timeoutMs()));
        if (found.some((f) => f.kind === "none")) { anomaly = "completion_marker_missing"; return; }
        if (found.some((f) => f.kind === "malformed")) { anomaly = "completion_marker_malformed"; return; }
        const rows = found as Array<Extract<StateRead, { kind: "row" }>>;
        const ours = (f: Extract<StateRead, { kind: "row" }>) =>
          f.ms === marker.ms && f.needsFull === 1 && f.scanned === marker.token && f.revision === String(marker.revision);
        if (!rows.every(ours)) {
          // Superseded only when every key shows the same valid successor row, later than this pass's marker.
          const [first] = rows;
          const same = (f: Extract<StateRead, { kind: "row" }>) =>
            f.ms === first!.ms && f.needsFull === first!.needsFull && f.scanned === first!.scanned && f.revision === first!.revision;
          if (rows.every((f) => f.ms > marker.ms && same(f))) return skip("completion_superseded");
          anomaly = rows.some((f) => f.ms > marker.ms) ? "completion_successor_divergent" : "completion_marker_foreign";
          return;
        }
        await recordState(
          this.deps.ch!, this.scope, pending.revision, pending.rows, true, new Date(marker.ms + 1), marker.canonicalId,
          { timeoutMs: timeoutMs() },
        );
        if (this.deps.metrics) { this.deps.metrics.writeCalls += 1; this.deps.metrics.writeBatches += 1; }
      }));
    } catch (error) {
      anomaly = error instanceof HostedFinalizeDeadlineError ? "completion_deadline" : "completion_fence_unreadable";
      cause = error;
    }
    if (anomaly) {
      // Observable to SQS and M2: the pass fails retryably (the message is redelivered, the job retried); the scope
      // stays owed, so the retry is a full pass.
      skip(anomaly, cause);
      throw new PipelineError(SEARCH_COMPLETION_UNRECORDED, `the completing state was not recorded (${anomaly})`, true);
    }
  }
}

/** The post-commit completion fence did not start or continue past its invocation stream deadline. */
class HostedFinalizeDeadlineError extends Error {
  constructor() { super("hosted search completion deadline passed"); }
}

/** Per-RPC ceiling for the post-commit completion fence; a stream deadline may reduce it further. */
export const HOSTED_FINALIZE_IO_MAX_MS = 5_000;

/** One key's latest session state row as the fence sees it. */
type StateRead = { kind: "none" } | { kind: "malformed" } | { kind: "row"; ms: number; needsFull: 0 | 1; scanned: number; revision: string };

const STATE_ROW_COLUMNS = ["needs_full", "revision", "scanned_rows", "synced_ms"];
/** A non-negative safe integer from a number or a decimal string, else undefined (null, booleans, text, fractions). */
function wholeNumber(v: unknown): number | undefined {
  const n = typeof v === "number" ? v : typeof v === "string" && /^[0-9]{1,20}$/.test(v) ? Number(v) : NaN;
  return Number.isSafeInteger(n) && n >= 0 ? n : undefined;
}
/** Validate one raw state row: exactly the fence's columns, each in its domain. */
export function validStateRow(row: unknown): StateRead {
  if (typeof row !== "object" || row === null || Array.isArray(row)) return { kind: "malformed" };
  const r = row as Record<string, unknown>;
  if (Object.keys(r).sort().join(",") !== STATE_ROW_COLUMNS.join(",")) return { kind: "malformed" };
  const ms = wholeNumber(r.synced_ms), needs = wholeNumber(r.needs_full), scanned = wholeNumber(r.scanned_rows), revision = wholeNumber(r.revision);
  if (ms === undefined || scanned === undefined || revision === undefined || (needs !== 0 && needs !== 1)) return { kind: "malformed" };
  return { kind: "row", ms, needsFull: needs, scanned, revision: String(revision) };
}

/** A hosted pass committed but its completing state could not be verified and written: retried, the scope owed. */
export const SEARCH_COMPLETION_UNRECORDED = "search_completion_unrecorded";

/** What the index transaction hands a staged run: the admitted read and the source stamp it saw. */
interface StagedHandoff {
  admitted: NonNullable<Awaited<ReturnType<typeof readCanonicalScope>>["admitted"]>;
  revision: number;
  version: number;
  fromMs: number;
  at: Date;
  manifests: number;
  /** The directory epoch the pointer snapshot read: the directory write's expected epoch. */
  epoch: string;
  stamp: SourceStamp;
}

/**
 * The staged run's manifest fingerprint: the scope's live pointer rows (manifest key and
 * revision) under its canonical id, from the database, so the final step re-checks it without a
 * source read.
 */
async function sourceFingerprint(tx: SqlExecutor, scope: SessionScope, canonicalId: string): Promise<string> {
  const { rows } = await tx.query<{ manifest_key: string; revision: string }>(
    `SELECT manifest_key, revision::text AS revision FROM sessions.session_index
      WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND coalesce(canonical_session_id,session_id)=$4 AND deleted_at IS NULL`,
    [scope.orgId, scope.workspaceId, scope.harness, canonicalId],
  );
  return admittedManifestFingerprint(rows.map((r) => ({ manifestKey: r.manifest_key, revision: r.revision })));
}

/** Index scan cursors: page number (so cursors only grow) and the position to continue from. */
const STAGED_CURSOR_MAX = 480;
function encodeScanCursor(page: number, next: SearchPosition): string {
  const head = String(page).padStart(12, "0");
  const json = JSON.stringify(next);
  // A position too long for the run's cursor column resumes the scan from its start instead
  // (staging is idempotent per identity); the page number still grows.
  return head.length + 1 + json.length <= STAGED_CURSOR_MAX ? `${head}|${json}` : `${head}~`;
}
function decodeScanCursor(cursor: string | null): { page: number; after?: SearchPosition } {
  if (cursor === null) return { page: 0 };
  const page = Number(cursor.slice(0, 12));
  return cursor[12] === "|" ? { page, after: JSON.parse(cursor.slice(13)) as SearchPosition } : { page };
}

const STAGED_BUDGETS = new Set<string>([STREAM_READ_BYTES_BUDGET, STREAM_READ_EVENTS_BUDGET, STREAM_DEADLINE, STREAM_KEYED_RECORDS_CAP]);

/**
 * SEARCH_INDEX_STAGED_RECONCILE_ENABLED=true, adapter binding: the streamed reconcile of a scope
 * the whole read refused as too large (`scope_too_large` alone), as a staged run
 * (staged-reconcile.ts): passes 1-3 and pass 4 read the source outside any transaction, the
 * diff state lives in the 062110 stage table, every batch commits on its own, and only the final
 * step holds the scope and canonical locks. Same rows, deletes, directory events, catalog and
 * state as streamedReconcile.
 *
 * Resume is the reconcile tick's: a successful claim records the scope as owing a pass (state
 * partial), so an interrupted run is listed by the tick and resumes at its committed cursor once
 * its lease expires. Nothing here answers `busy` (the queue's requeue and dead-letter path):
 * Every outcome after a successful claim that is not done leaves the scope owing (directory events
 * invalidated, state incomplete), except staged_lease_lost (the taker or the erase owns the state);
 * staged_run_leased claimed nothing and writes nothing.
 *   staged_run_leased       another tick holds the run's live lease; nothing written
 *   scope_busy / canonical_scope_busy   a lock was held at a write page or the final step; lease released
 *   stream_source_changed   the stamp moved; the run was abandoned and restarts on the tick
 *   output_facts_stage_incomplete   a hook sent the run round again (StagedRunRestart)
 *   staged_run_failed       past the attempts cap (not a slow-retry claim): abandoned before any read
 *   staged_lease_lost       the run was taken over or erased under this tick
 *   staged_run_interrupted  a step failed after the claim (logged: class and code); lease released
 */
async function stagedSearchScopeRun(
  scope: SessionScope, deps: SearchIndexDeps, limits: SearchIndexLimits, h: StagedHandoff, seen: { attempts?: number; cachedRefusal?: boolean },
): Promise<SearchIndexResult> {
  const binding = deps.adapter!;
  const budget = deps.stream!;
  const staged = deps.staged!;
  const canonicalId = h.stamp.canonicalId;
  let read: Awaited<ReturnType<typeof streamCanonicalScope>> | undefined;
  let claimed = false;
  const stream = () => (read ? { stream: { passes: read.meter.passes, chunks: read.meter.chunks, bytes: read.meter.bytes, events: read.meter.events } } : {});
  const result = (reasons: string[], extra: Partial<SearchIndexResult> = {}): SearchIndexResult => ({
    manifests: h.manifests, rows: 0, inserted: 0, deleted: 0, complete: false, reasons, ...stream(), ...extra,
  });
  const ops: StagedReconcileOps<NonNullable<typeof read>> = {
    async readSource() {
      read = await streamCanonicalScope(
        scope, h.admitted,
        {
          readerMaxRuleset: deps.readerMaxRuleset, store: deps.store, prefixFor: deps.prefixFor.bind(deps), decompress: deps.decompress ?? defaultDecompress,
          ...(deps.originLabels ? { originLabels: true as const } : {}),
          // The same deadline as the in-transaction stream (between chunks of every pass, the facts pass included).
          ...(deps.streamDeadline ? { deadline: deps.streamDeadline } : {}),
          ...(deps.streamFetchConcurrency ? { fetchConcurrency: deps.streamFetchConcurrency } : {}),
          perPass: { keyedRecordsCap: staged.keyedRecordsCap },
        },
        budget, h.version, h.fromMs,
      );
      return read.complete && read.directorySessionId === canonicalId && read.events !== null ? read : null;
    },
    wanted: (r) => [...r.wanted].map(([key, w]) => ({ key, ...r.owners[w.owner]!, tsMs: w.tsMs, fingerprint: w.fingerprint })),
    regenerableKinds: (r) => [...S3_ACTIVITY_KINDS, ...r.kinds],
    // The facts pass (output-facts hooks only): the whole read's facts input, chunked, from one more pass.
    factsPass: (r, chunk, emit) => r.facts(chunk, emit),
    sourceComplete: (r) => r.complete,
    async scanPage(_tx, after, limit) {
      const at = decodeScanCursor(after);
      const page = await adapterScanPage(binding, scope, canonicalId, h.fromMs, limit, at.after);
      return {
        rows: page.rows.map((r) => ({ key: streamIndexKey(r), machineId: r.machineId, sessionId: r.sessionId, source: r.source, kind: r.kind, eventId: r.eventId, workspaceId: r.workspaceId, tsMs: r.tsMs, fingerprint: r.fingerprint })),
        next: page.next ? encodeScanCursor(at.page + 1, page.next) : null,
      };
    },
    async regenerate(tx, r, keys, emit) {
      const io = adapterProjectionIo(binding, tx);
      let written = 0;
      await r.regenerate(keys, limits.insertBatch, async (rows) => {
        written += await io.upsert(rows, scope, canonicalId);
        emit?.(rows);
      });
      return written;
    },
    async currentSource(tx) {
      const snapshot = await livePointerSnapshot(tx, scope);
      return { canonicalId: snapshot.canonicalId, epoch: snapshot.epoch, manifestFingerprint: await sourceFingerprint(tx, scope, snapshot.canonicalId) };
    },
    async remove(tx, identities) {
      return adapterProjectionIo(binding, tx).remove(scope, identities.map(({ key: _key, ...position }: StagedIdentity) => position));
    },
    async commit(tx, r, pass) {
      const io = adapterProjectionIo(binding, tx);
      let complete = pass.complete;
      const reasons: string[] = [];
      if (!complete) await invalidateDirectoryEvents(tx, scope);
      else {
        const directoryKey = { orgId: scope.orgId, workspaceId: scope.workspaceId, harness: scope.harness, sessionId: canonicalId };
        const written = await (deps.writeEvents ?? writeDirectoryEvents)(tx, directoryKey, { sourceSessionId: scope.sessionId, expectedEpoch: h.epoch, sources: r.sources, events: r.events! });
        if (written.written) await (deps.writeCatalog ?? directoryCatalogWriter(deps.desktopCatalog === true))(tx, directoryKey, r.catalog, { expectedEpoch: h.epoch, sourceSessionId: scope.sessionId });
        else {
          complete = false;
          reasons.push("directory_event_sources_changed");
          await invalidateDirectoryEvents(tx, scope);
        }
      }
      await io.record(scope, h.revision, r.inWindow, complete, h.at, canonicalId);
      return { complete, reasons };
    },
    // Without the scope locks, on purpose: it only ever marks the scope owing. Racing a final step
    // that recorded the scope current, it can at worst leave a current scope owing one more pass.
    async claimed(tx, run) {
      seen.attempts = run.attempts;
      await adapterProjectionIo(binding, tx).record(scope, h.revision, 0, false, h.at, canonicalId);
      // The Postgres facts owe a pass too, in the claim's own transaction (so a run killed after the claim
      // is covered), exactly as the whole read's partial branch records them: complete false over the span
      // they last covered, versioned by the directory epoch the run started from. The store's version rule
      // refuses it against a newer epoch (that state is newer than this run). Racing a final step that
      // just recorded the facts current at the same epoch, it can at worst leave them owing one more pass,
      // as `owing` can for the search state; only this run's own final step records them complete again.
      if (deps.outputFactsStore) {
        const store = deps.outputFactsStore(tx);
        const fScope = factsScope(scope, canonicalId);
        const prior = await store.previousState(fScope);
        await store.recordState(fScope, { complete: false, at: h.at, range: prior.range, sourceVersion: Number(h.epoch) });
      }
    },
  };
  // Without the scope locks, as `claimed`: it only invalidates and marks owing, so a race with a
  // final step that recorded the scope current errs toward one more pass, never toward stale data.
  const owing = async (reasons: string[], partial: boolean): Promise<SearchIndexResult> => {
    await deps.transact(async (tx) => {
      await invalidateDirectoryEvents(tx, scope);
      await adapterProjectionIo(binding, tx).record(scope, h.revision, 0, false, h.at, canonicalId);
    });
    return result(reasons, partial ? { partial: true } : {});
  };
  // Self-host output facts (the Postgres store): staged through the run's hooks.
  let facts: SearchIndexResult["outputFacts"];
  const factsHooks = deps.outputFactsStore
    ? stagedOutputFactsHooks(scope, canonicalId, h, staged.factsRecordBytesCap ?? STAGED_FACTS_RECORD_BYTES_CAP, (r) => (facts = r))
    : undefined;
  // A size refusal this instance saw for the same source stamp: skip the claim and the source read (G2
  // fast-fail; StagedRefusals). The earlier run's claim already recorded the search and facts state
  // owing, so owing() answers as that abandon did.
  const refusals = stagedRefusalsOf(staged);
  const refusalKey = stagedRefusalKey(scope, canonicalId);
  const refusalStamp = stagedRefusalStamp(h.stamp);
  const nowMs = (deps.now?.() ?? new Date()).getTime();
  const refused = refusals.hit(refusalKey, refusalStamp, nowMs);
  if (refused !== null) {
    seen.cachedRefusal = true;
    // owing() writes the scope's search state owing and invalidates its directory events, as the abandoned
    // run's pass did. Equivalent, except while a peer holds a live lease on the run: the old path then
    // answered staged_run_leased and wrote nothing; this one marks the scope owing (the peer's final step
    // records it current again).
    return owing([refused], false);
  }
  let deterministicAbandon = false;
  let outcome: Awaited<ReturnType<typeof runStagedReconcile>>;
  try {
    outcome = await runStagedReconcile(scope, h.stamp, ops, {
      transact: deps.transact,
      scanPage: Math.min(limits.insertBatch, MAX_SCAN_PAGE),
      deletePage: Math.min(limits.insertBatch, MAX_SCAN_PAGE),
      keepFingerprintPrefix: BUFFERED_FINGERPRINT_PREFIX,
      abandonOn: (error) => {
        // The G2 fast-fail caches only a refusal that recurs for the same source (not 53200 out_of_memory).
        if (isDeterministicRefusal(error)) deterministicAbandon = true;
        return error instanceof StreamBudgetError ? error.budget : error instanceof PipelineError && !error.retryable ? error.code : null;
      },
      releaseOnError: true,
      attemptsCap: { cap: STAGED_RUN_MAX_ATTEMPTS, retryEvery: STAGED_RUN_RETRY_EVERY },
      onHeartbeatError: (error) =>
        log.warn("search index staged lease renewal failed", {
          stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId,
          ...(error instanceof Error ? { error_name: error.name } : {}), ...errorFields(error),
        }),
      ...(factsHooks ? { hooks: factsHooks } : {}),
      ...staged.run,
      // Never more inputs per facts chunk than one staged call takes (output-facts-store.ts).
      factsChunk: Math.min(staged.run?.factsChunk ?? STAGED_FACTS_CHUNK, MAX_FACTS_CHUNK_INPUTS),
      // `claimed` only once the claim committed (a failed claim commit is the caller's error).
      boundary: async (point) => {
        if (point === "claimed") claimed = true;
        await staged.run?.boundary?.(point);
      },
    });
  } catch (error) {
    if (!claimed) throw error;
    // RH062 happens only after a takeover (the taker's claim already recorded the scope owing) or
    // when the run row is gone (erased, or the taker finished and recorded the scope current): this
    // pass writes nothing, or it would rewrite state with an older revision after an erase, or flip a
    // scope the taker just finished back to owing.
    if ((error as { code?: unknown })?.code === STAGED_RECONCILE_STALE_LEASE) return result(["staged_lease_lost"]);
    // Every other outcome after the claim but done leaves the scope owing a pass: the tick resumes it.
    // A run that keeps failing is capped by the attempts cap (attemptsCap below, staged_run_failed).
    log.warn("search index staged run interrupted", {
      stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId,
      ...(error instanceof Error ? { error_name: error.name } : {}), ...errorFields(error),
    });
    return owing(["staged_run_interrupted"], true);
  }
  switch (outcome.status) {
    case "busy":
      // Not claimed: the holder of the live lease is responsible for the scope.
      if (outcome.reason === "run_leased") return result(["staged_run_leased"]);
      return owing([outcome.reason], false);
    case "restart":
      return owing([outcome.reason === "source_changed" ? STREAM_SOURCE_CHANGED : outcome.reason], false);
    case "incomplete": {
      const [reason] = outcome.reasons;
      if (reason === "source_incomplete") {
        const r = read!;
        return owing(r.reasons.length ? r.reasons : ["canonical_metadata_incomplete"], r.partial);
      }
      if (reason && STAGED_BUDGETS.has(reason)) return owing(["scope_too_large", reason], true);
      // A deterministic size refusal (a chunk, or the run's record bytes): the next pass of the same
      // source skips the claim and the read until it expires (StagedRefusals).
      if (reason === OUTPUT_FACTS_CHUNK_UNSTAGEABLE && deterministicAbandon) refusals.set(refusalKey, refusalStamp, reason, nowMs);
      return owing(outcome.reasons, false);
    }
    case "failed":
      // Past the attempts cap: abandoned before any read; owing, and retried every Nth claim only.
      return owing([STAGED_RUN_FAILED], false);
    case "done":
      refusals.clear(refusalKey);
      return {
        manifests: h.manifests,
        rows: read?.inWindow ?? 0,
        inserted: outcome.inserted,
        deleted: outcome.deleted,
        complete: outcome.complete,
        reasons: [...(read?.reasons ?? []), ...outcome.reasons],
        ...stream(),
        ...(facts ? { outputFacts: facts } : {}),
      };
  }
}

/** A run claimed more than this many times since it last finished or was reset is failed (staged_run_failed). */
export const STAGED_RUN_MAX_ATTEMPTS = 24;
/** Past the cap, every this-many-th claim still runs (about 6 hours at the default 5-minute tick). */
export const STAGED_RUN_RETRY_EVERY = 72;
export const STAGED_RUN_FAILED = "staged_run_failed";

/** The summary line's outcome, from the pass result. */
function stagedOutcome(r: SearchIndexResult): "done" | "busy" | "restart" | "failed" | "incomplete" {
  if (r.complete) return "done";
  const [first] = r.reasons;
  if (first === "staged_run_leased" || first === "scope_busy" || first === "canonical_scope_busy") return "busy";
  if (first === STREAM_SOURCE_CHANGED || first === "output_facts_stage_incomplete") return "restart";
  if (first === STAGED_RUN_FAILED) return "failed";
  return "incomplete";
}

/**
 * The staged run of one scope, with ONE summary line per pass ("search index staged run", fields
 * only: the scope, the outcome, the first reason, the claim count, rows, inserted, deleted, the
 * duration). Warn for incomplete and failed outcomes, info otherwise. Never on the flag-off path.
 */
async function stagedSearchScope(scope: SessionScope, deps: SearchIndexDeps, limits: SearchIndexLimits, h: StagedHandoff): Promise<SearchIndexResult> {
  const started = Date.now();
  const seen: { attempts?: number; cachedRefusal?: boolean } = {};
  const scopeFields = { stage: "search-index", org_id: scope.orgId, workspace_id: scope.workspaceId, harness: scope.harness, session_id: scope.sessionId };
  let out: SearchIndexResult;
  try {
    out = await stagedSearchScopeRun(scope, deps, limits, h, seen);
  } catch (error) {
    // Thrown (before the claim, in the reset, in owing()): still one line, then the error goes on.
    log.warn("search index staged run", {
      ...scopeFields, outcome: "incomplete", ...(seen.attempts === undefined ? {} : { attempt: seen.attempts }),
      ...(seen.cachedRefusal ? { cached_refusal: true } : {}), duration_ms: Date.now() - started,
    });
    throw error;
  }
  const outcome = stagedOutcome(out);
  log[outcome === "incomplete" || outcome === "failed" ? "warn" : "info"]("search index staged run", {
    ...scopeFields,
    outcome, ...(out.reasons[0] ? { reason: out.reasons[0] } : {}), ...(seen.attempts === undefined ? {} : { attempt: seen.attempts }),
    ...(seen.cachedRefusal ? { cached_refusal: true } : {}),
    count: out.rows, inserted: out.inserted, deleted: out.deleted, duration_ms: Date.now() - started,
  });
  return out;
}

/** How long a cached size refusal holds before the scope is claimed and run again (StagedRefusals). */
export const STAGED_REFUSAL_TTL_MS = 24 * 60 * 60 * 1000;
/** The most scopes one instance keeps a size refusal for; past it the oldest entry goes (it then costs one more pass). */
export const STAGED_REFUSAL_MAX_ENTRIES = 10_000;

/**
 * The G2 fast-fail: per indexer instance (in memory, lost on restart, each replica its own), the scopes
 * whose staged run was abandoned as output_facts_chunk_unstageable, with the source stamp it ran on. A
 * later pass of the same scope and stamp skips the claim and the source read and answers as that abandon
 * did, until the entry is STAGED_REFUSAL_TTL_MS old (a hedge against a refusal that was not deterministic:
 * a finished session never changes its stamp) or the stamp changes. A finished run clears the scope's
 * entry. Not durable on purpose: the refusal depends on this process's bounds, so a restart or an
 * upgrade that raises them retries by itself.
 */
export class StagedRefusals {
  private readonly entries = new Map<string, { stamp: string; reason: string; at: number }>();
  readonly maxEntries: number;
  constructor(maxEntries = STAGED_REFUSAL_MAX_ENTRIES, readonly ttlMs = STAGED_REFUSAL_TTL_MS) {
    // At least one entry: set() evicts until there is room.
    this.maxEntries = Math.max(1, Math.floor(maxEntries));
  }
  /** The cached reason for this scope and stamp, or null (no entry, another stamp, or expired: then dropped). */
  hit(key: string, stamp: string, now: number): string | null {
    const e = this.entries.get(key);
    if (!e) return null;
    if (e.stamp !== stamp || now - e.at >= this.ttlMs) {
      this.entries.delete(key);
      return null;
    }
    return e.reason;
  }
  set(key: string, stamp: string, reason: string, now: number): void {
    this.entries.delete(key);
    while (this.entries.size > 0 && this.entries.size >= this.maxEntries) this.entries.delete(this.entries.keys().next().value!);
    this.entries.set(key, { stamp, reason, at: now });
  }
  clear(key: string): void {
    this.entries.delete(key);
  }
  get size(): number {
    return this.entries.size;
  }
}
const stagedRefusalsByStaged = new WeakMap<StagedReconcile, StagedRefusals>();
function stagedRefusalsOf(staged: StagedReconcile): StagedRefusals {
  if (staged.refusals) return staged.refusals;
  let r = stagedRefusalsByStaged.get(staged);
  if (!r) stagedRefusalsByStaged.set(staged, (r = new StagedRefusals()));
  return r;
}
/** The cache key of a scope (exported for tests). */
export const stagedRefusalKey = (scope: SessionScope, canonicalId: string) => JSON.stringify([scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, canonicalId]);
const stagedRefusalStamp = (stamp: SourceStamp) => JSON.stringify([stamp.canonicalId, stamp.epoch, stamp.manifestFingerprint]);

/** Inputs per facts chunk of a staged run (the module's default; clamped to MAX_FACTS_CHUNK_INPUTS). */
export const STAGED_FACTS_CHUNK = 5000;

/**
 * The staged run's output-facts hooks (slice 2c, migration 20261105062140; RELAYHISTORY_SELFHOST_OUTPUT_FACTS):
 * every facts chunk is staged in its own transaction, the want -> have advance seals the stage, and the
 * final transaction (after `commit`, before the run finishes) reconciles the facts from the stage and
 * records their state. A stage that does not hold the whole facts pass throws a StagedRunRestart (the
 * run goes round again, the facts tables untouched); a chunk that cannot be staged throws a
 * non-retryable PipelineError (abandonOn: the run abandons with output_facts_chunk_unstageable).
 * Versioned by the directory epoch the run started from, as the whole-set path is.
 */
function stagedOutputFactsHooks(
  scope: SessionScope, canonicalId: string, h: StagedHandoff, recordBytesCap: number,
  done: (r: NonNullable<SearchIndexResult["outputFacts"]>) => void,
): StagedReconcileHooks {
  const fScope = { orgId: scope.orgId, workspaceId: scope.workspaceId, harness: scope.harness, sessionId: scope.sessionId, canonicalId };
  const sourceVersion = Number(h.epoch);
  // The record bytes this attempt's facts pass staged (STAGED_FACTS_RECORD_BYTES_CAP); chunk 0 starts it over.
  const recordBytes = { used: 0, counted: 0, cap: recordBytesCap, wideWeight: STAGED_FACTS_WIDE_TEXT_WEIGHT };
  return {
    async onBatch(tx, run, batch) {
      if (batch.phase !== "facts") return;
      if (batch.chunk.seq === 0) recordBytes.used = recordBytes.counted = 0;
      await stageOutputFactsChunk(tx, run, fScope, batch.events, batch.chunk, sourceVersion, recordBytes);
    },
    async onWantDone(tx, run) {
      await sealOutputFactsWant(tx, run);
    },
    async onFinish(tx, run, pass) {
      // The whole-set path builds from the read's completeness, the pass's (truncation, stale write) and the
      // directory write's (directory_event_sources_changed): any of them false inserts what was read and deletes nothing.
      const r = await finishStagedOutputFacts(tx, run, fScope, {
        sourceComplete: pass.sourceComplete && pass.complete && pass.committedComplete, sourceVersion, at: h.at,
      });
      done({ inserted: r.inserted, deleted: r.deleted, complete: r.complete, reasons: r.reasons });
    },
  };
}

export const ALREADY_CURRENT = "already_current";

/**
 * Does a complete pass already cover this scope's live source set? Proven by the session directory row
 * of the canonical id (the row writeDirectoryEvents writes, picked as livePointerSnapshot picks it):
 *   - event_projection_ready: set only by writeDirectoryEvents of a COMPLETE pass, in the pass's own
 *     transaction, and only when the live pointer set equals the pass's sources; reset by every
 *     incomplete pass (invalidateDirectoryEvents) and by the session_index trigger on ANY pointer insert,
 *     update or delete of the scope or its canonical id (a new revision, a sibling added or removed, a
 *     canonical change, a tombstone), which also bumps the epoch;
 *   - event_projection_sources equal to the live manifest_key -> revision map of the canonical id, the
 *     same expression writeDirectoryEvents compares;
 *   - event_projection_version 1 and the row not deleted; the scope has live pointers.
 * (The directory epoch is not compared: this pass's snapshot reads it from the same row, and the trigger
 * that moves it on a pointer change resets readiness in the same statement.)
 * With the ClickHouse output facts on (`factsCh`), the facts state of the canonical id must be complete
 * too: a complete search pass can record its facts incomplete. Not detected: a change of reader ruleset,
 * origin labels or projection code that re-fingerprints rows without a pointer change.
 */
export async function alreadyCurrent(
  tx: SqlExecutor,
  scope: SessionScope,
  snapshot: { canonicalId: string },
  liveKeys: number,
  factsCh?: ClickHouseClient,
): Promise<boolean> {
  if (liveKeys === 0) return false;
  const { rows } = await tx.query<{ current: boolean }>(
    `SELECT EXISTS (
       SELECT 1 FROM (
         SELECT d.deleted_at, d.event_projection_ready, d.event_projection_version, d.event_projection_epoch, d.event_projection_sources
           FROM sessions.session_directory d
          WHERE d.org_id=$1 AND d.workspace_id=$2 AND d.harness=$3 AND d.session_id IN ($4,$5)
          ORDER BY (d.session_id=$4) DESC LIMIT 1
       ) d
       WHERE d.deleted_at IS NULL AND d.event_projection_ready AND d.event_projection_version=1
         AND d.event_projection_sources=(
           SELECT jsonb_object_agg(p.manifest_key,p.revision::text) FROM sessions.session_index p
            WHERE p.org_id=$1 AND p.workspace_id=$2 AND p.harness=$3
              AND coalesce(p.canonical_session_id,p.session_id)=$4 AND p.deleted_at IS NULL)
     ) AS current`,
    [scope.orgId, scope.workspaceId, scope.harness, snapshot.canonicalId, scope.sessionId],
  );
  if (rows[0]?.current !== true) return false;
  if (!factsCh) return true;
  return outputFactsComplete(factsCh, { orgId: scope.orgId, workspaceId: scope.workspaceId, harness: scope.harness, sessionId: snapshot.canonicalId });
}

/** Why the locked skip-current logical proof is false: its first failed condition, in proof order. */
export type SkipCurrentMiss =
  | "no_directory"
  | "directory_deleted"
  | "projection_version"
  | "sources_changed"
  | "not_ready"
  | "facts_incomplete"
  | "completion_owed"
  | "completion_state_unreadable";

export interface SkipCurrentProbe {
  current: boolean;
  miss?: SkipCurrentMiss;
}

/**
 * `alreadyCurrent` with a closed miss reason. It reads the same directory row and conditions while the caller
 * holds the scope and canonical locks. Queue telemetry uses this answer as the actual would-skip verdict; an
 * incomplete physical observation never calls it and is reported separately.
 */
export async function skipCurrentProbe(
  tx: SqlExecutor,
  scope: SessionScope,
  snapshot: { canonicalId: string },
  liveKeys: number,
  factsCh?: ClickHouseClient,
  completionState?: HostedCompletionStateProbe,
): Promise<SkipCurrentProbe> {
  if (liveKeys === 0) return { current: false, miss: "sources_changed" };
  const { rows } = await tx.query<{ deleted: boolean; ready: boolean; version: number | string; sources_equal: boolean | null }>(
    `SELECT d.deleted_at IS NOT NULL AS deleted, d.event_projection_ready AS ready, d.event_projection_version AS version,
            d.event_projection_sources=(
              SELECT jsonb_object_agg(p.manifest_key,p.revision::text) FROM sessions.session_index p
               WHERE p.org_id=$1 AND p.workspace_id=$2 AND p.harness=$3
                 AND coalesce(p.canonical_session_id,p.session_id)=$4 AND p.deleted_at IS NULL) AS sources_equal
       FROM sessions.session_directory d
      WHERE d.org_id=$1 AND d.workspace_id=$2 AND d.harness=$3 AND d.session_id IN ($4,$5)
      ORDER BY (d.session_id=$4) DESC LIMIT 1`,
    [scope.orgId, scope.workspaceId, scope.harness, snapshot.canonicalId, scope.sessionId],
  );
  const directory = rows[0];
  if (!directory) return { current: false, miss: "no_directory" };
  if (directory.deleted) return { current: false, miss: "directory_deleted" };
  if (Number(directory.version) !== 1) return { current: false, miss: "projection_version" };
  if (directory.sources_equal !== true) return { current: false, miss: "sources_changed" };
  if (directory.ready !== true) return { current: false, miss: "not_ready" };
  if (factsCh && !(await outputFactsComplete(factsCh, {
    orgId: scope.orgId,
    workspaceId: scope.workspaceId,
    harness: scope.harness,
    sessionId: snapshot.canonicalId,
  }))) return { current: false, miss: "facts_incomplete" };
  if (completionState) {
    const miss = await hostedCompletionStateMiss(completionState, scope, snapshot.canonicalId);
    if (miss) return { current: false, miss };
  }
  return { current: true };
}

/**
 * The hosted stream writes completion state for both the physical and canonical ids. A current directory is not
 * sufficient to skip when either latest row still says the committed pass is owed. Missing state preserves the
 * historical fast path. A failed or malformed read fails closed: the caller reconciles, and premark will retryably
 * refuse the pass if it cannot establish a sound marker.
 */
async function hostedCompletionStateMiss(
  state: HostedCompletionStateProbe,
  scope: SessionScope,
  canonicalId: string,
): Promise<Extract<SkipCurrentMiss, "completion_owed" | "completion_state_unreadable"> | undefined> {
  const deadlineExpired = () => new PipelineError(
    "search_completion_proof_deadline",
    "the hosted completion proof crossed its stream deadline",
    true,
  );
  const remainingMs = () => {
    if (!state.deadline) return 5_000;
    const remaining = state.deadline.at - (state.deadline.now ?? Date.now)();
    if (!Number.isFinite(remaining) || remaining <= 0) throw deadlineExpired();
    return remaining;
  };
  let owed = false;
  for (const sessionId of new Set([scope.sessionId, canonicalId])) {
    const remaining = remainingMs();
    let rows: Record<string, unknown>[];
    try {
      rows = await state.ch.select<Record<string, unknown>>(
        `SELECT revision, needs_full, scanned_rows, toUnixTimestamp64Milli(synced_at) AS synced_ms
           FROM ${SESSION_STATE_TABLE}
          WHERE org_id = {org:String} AND session_id = {session:String}
          ORDER BY synced_at DESC
          LIMIT 1`,
        { params: { org: scope.orgId, session: sessionId }, timeoutMs: Math.max(1, Math.min(5_000, Math.floor(remaining))) },
      );
    } catch {
      // A transport rejection remains an ordinary unreadable marker only while the proof's absolute budget is
      // still live. A rejection delivered after expiry must fail the original queue record, not enter a reconcile
      // path that can explicitly requeue and acknowledge it.
      remainingMs();
      return "completion_state_unreadable";
    }
    // A response is not authority to acknowledge after the absolute stream deadline. The transport timeout
    // bounds an individual request but can resolve at (or just beyond) that deadline; recheck the shared clock
    // after every await before accepting either a clean row or the absence of a historical row.
    remainingMs();
    if (!Array.isArray(rows)) return "completion_state_unreadable";
    const row = rows[0];
    if (row === undefined) continue;
    const latest = validStateRow(row);
    if (latest.kind !== "row") return "completion_state_unreadable";
    // Read and deadline-check every key before deciding. Besides keeping the physical/canonical observation
    // symmetric, this prevents an owed physical row from hiding a final canonical read that crosses the deadline.
    if (latest.needsFull === 1) owed = true;
  }
  return owed ? "completion_owed" : undefined;
}

/**
 * Where the SEARCH_INDEX_SKIP_* flags apply: the S3-event pass on the hosted legacy ClickHouse path. Never
 * the managed search-jobs pass (`committedGuard`, set only by search-jobs.ts runSearchJob, so M2's
 * held/ready/unchanged decisions and reads stay exactly as without the flags), the staged reconcile (no
 * four-times stream refusal), a portable adapter (the stamp lives in ClickHouse) or either output facts
 * store (their state is rewritten by every pass). Elsewhere a flag is accepted and does nothing.
 */
function inlineSkipsApply(deps: SearchIndexDeps): boolean {
  return !!deps.ch && !deps.adapter && !deps.staged && !deps.outputFacts && !deps.outputFactsStore && deps.committedGuard !== true;
}

/** A live sibling pointer row's read-determining facts (a SEARCH_INDEX_SKIP_* flag on only). `raw_bytes` feeds only the over-bound skip. */
export interface SiblingPointerFacts {
  manifest_key: string;
  session_id: string;
  machine_id: string;
  revision: string;
  content_sha256: string | null;
  manifest_etag: string | null;
  scrubbed: boolean;
  raw_bytes: string;
}

/**
 * The canonical sibling listing of indexSearchScopeBase with each row's facts, in one statement: the same
 * filter and the same order, so the keys and their order are exactly the flag-off listing's.
 */
async function siblingPointerFacts(tx: SqlExecutor, scope: SessionScope, canonicalId: string): Promise<SiblingPointerFacts[]> {
  const { rows } = await tx.query<SiblingPointerFacts>(
    `SELECT manifest_key, session_id, machine_id, revision::text AS revision, encode(content_sha256, 'hex') AS content_sha256,
            manifest_etag, scrubbed, raw_bytes::text AS raw_bytes
       FROM sessions.session_index
      WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND coalesce(canonical_session_id,session_id)=$4 AND deleted_at IS NULL
      ORDER BY session_id,machine_id`,
    [scope.orgId, scope.workspaceId, scope.harness, canonicalId],
  );
  return rows;
}

/**
 * SEARCH_INDEX_SKIP_OVER_BOUND_ENABLED=true only. Whether this pass may repeat the size refusal without reading a
 * manifest. All three must hold, else the normal pass runs:
 *
 * 1. Pointer facts (this transaction, the listing the read would use): the summed `raw_bytes` of the live,
 *    scrubbed sibling pointers is over `limits.maxScopeBytes`. `raw_bytes` is a lower bound of the bytes
 *    readCanonicalScope sizes for the same manifest: the pointer stage writes `raw.raw_bytes`, the manifest
 *    validator refuses a manifest whose `raw.raw_bytes` is not the sum of `chunks[].bytes`, and the read sizes
 *    each chunk as max(bytes, stored_raw_bytes ?? 0). `scrubbed` is true only for a manifest carrying
 *    `raw.scrub`, the one the read admits.
 * 2. Stream guard: with `deps.stream`, that lower bound times STREAM_PASSES is over the stream byte budget too,
 *    so the streamed path could not take the scope.
 * 3. Stored state: the scope's latest `search_ingest_session_state` row has needs_full = 1, scanned_rows = 0,
 *    the highest live sibling revision, and was written less than SKIP_STATE_MAX_AGE_MS from this pass's time.
 *    One bounded read, made only after 1 and 2 hold; a failed or empty read runs the normal pass.
 *
 * Known gap (as on the backport): a live scrubbed row the read would still refuse (a key mismatch, or a scrub
 * ruleset above READER_MAX_RULESET) counts toward 1; the normal pass for such a scope is incomplete too and,
 * like the skip, indexes nothing.
 */
async function overBoundBeforeRead(
  ch: ClickHouseClient,
  scope: SessionScope,
  deps: SearchIndexDeps,
  limits: SearchIndexLimits,
  facts: readonly SiblingPointerFacts[],
  at: Date,
): Promise<boolean> {
  if (facts.length === 0) return false;
  const lowerBound = facts.reduce((n, f) => n + (f.scrubbed ? Number(f.raw_bytes) : 0), 0);
  const maxRevision = facts.reduce((m, f) => (BigInt(f.revision) > m ? BigInt(f.revision) : m), BigInt(facts[0]!.revision));
  // 1. Over the whole-read bound from pointer facts alone.
  if (!(lowerBound > limits.maxScopeBytes)) return false;
  // 2. A scope the streamed path could take is never skipped.
  if (deps.stream && !(lowerBound * STREAM_PASSES > deps.stream.maxReadBytes)) return false;
  // 3. The refusal at this revision is already recorded, and recently.
  let state: { revision: unknown; needs_full: unknown; scanned_rows: unknown; synced_ms: unknown }[];
  try {
    state = await ch.select(
      `SELECT revision, needs_full, scanned_rows, toUnixTimestamp64Milli(synced_at) AS synced_ms
         FROM ${SESSION_STATE_TABLE}
        WHERE org_id = {org:String} AND session_id = {session:String}
        ORDER BY synced_at DESC
        LIMIT 1`,
      { params: { org: scope.orgId, session: scope.sessionId }, timeoutMs: 5_000 },
    );
  } catch {
    return false;
  }
  const latest = state[0];
  const age = latest === undefined ? NaN : Math.abs(at.getTime() - Number(latest.synced_ms));
  return (
    latest !== undefined &&
    Number.isFinite(age) &&
    age < SKIP_STATE_MAX_AGE_MS &&
    Number(latest.needs_full) === 1 &&
    Number(latest.scanned_rows) === 0 &&
    String(latest.revision) === maxRevision.toString()
  );
}

/** What one manifest read returned (the acceptance stamp's read-as-listed check). */
interface ManifestObservation {
  revision: string;
  contentSha256: string;
  etag: string | null;
}

/** `reader` that records what each read returned; the reads themselves are unchanged. */
function observingReader(reader: ManifestReader, observed: Map<string, ManifestObservation>): ManifestReader {
  return {
    provider: reader.provider,
    ...(reader.bucket !== undefined ? { bucket: reader.bucket } : {}),
    async read(key) {
      const read = await reader.read(key);
      if (read) observed.set(key, { revision: String(read.manifest.revision), contentSha256: String(read.manifest.raw?.content_sha256 ?? ""), etag: read.etag ?? null });
      return read;
    },
  };
}

/** The `search_ingest_state` name of a scope's acceptance stamp (ids hashed: fixed length, no separators). */
export function acceptanceStampName(scope: SessionScope): string {
  return ACCEPTANCE_STAMP_PREFIX + createHash("sha256").update(JSON.stringify([scope.orgId, scope.workspaceId, scope.harness, scope.sessionId])).digest("hex");
}

/**
 * The digest an acceptance stamp is written and matched under: sha256 over the salt, the scope, its
 * canonical id and directory epoch (the pointer trigger moves it on any pointer change of the scope or its
 * canonical id), the window (the stored window_start, or the rolling default's marker), the read limits
 * that decide whole versus streamed versus refused, the reader's scrub ruleset bound, and every live
 * sibling pointer row's (key, session, machine, revision, content sha256, etag, scrubbed), sorted. Only
 * pointer rows and settings enter it: nothing read from the object store or ClickHouse events.
 */
export function acceptanceDigest(
  scope: SessionScope,
  snapshot: { canonicalId: string; epoch: string },
  pointers: readonly SiblingPointerFacts[],
  windowMarker: string,
  limits: Pick<SearchIndexLimits, "maxScopeBytes" | "maxScopeEvents">,
  stream: StreamReadLimits | undefined,
  readerMaxRuleset: number | undefined,
): string {
  const rows = pointers
    .map((p) => JSON.stringify([p.manifest_key, p.session_id, p.machine_id, p.revision, p.content_sha256, p.manifest_etag, p.scrubbed]))
    .sort();
  return createHash("sha256")
    .update(
      JSON.stringify([
        ACCEPTANCE_SKIP_VERSION,
        [scope.orgId, scope.workspaceId, scope.harness, scope.sessionId],
        [snapshot.canonicalId, snapshot.epoch],
        windowMarker,
        [limits.maxScopeBytes, limits.maxScopeEvents],
        stream ? [stream.maxReadBytes, stream.maxReadEvents] : null,
        readerMaxRuleset ?? null,
        rows,
      ]),
    )
    .digest("hex");
}

/** A stamp read: `none` (no row, or a cleared one), `live` (a row with a value), `failed` (unknown). */
type StampRead = { state: "none" } | { state: "failed" } | { state: "live"; value: string; atMs: number };

/** The scope's latest stamp row. One bounded read; any failure is `failed`, never a match. */
async function readAcceptanceStamp(ch: ClickHouseClient, name: string): Promise<StampRead> {
  try {
    const rows = await ch.select<{ value: unknown; at_ms: unknown }>(
      `SELECT value, toUnixTimestamp64Milli(updated_at) AS at_ms
         FROM ${INGEST_STATE_TABLE}
        WHERE name = {name:String}
        ORDER BY updated_at DESC
        LIMIT 1`,
      { params: { name }, timeoutMs: 5_000 },
    );
    const row = rows[0];
    if (row === undefined || row.value === "") return { state: "none" };
    return { state: "live", value: typeof row.value === "string" ? row.value : "", atMs: Number(row.at_ms) };
  } catch {
    return { state: "failed" };
  }
}

/** Whether a stamp licenses a skip: our format and reason, this digest, written within the age bound. */
function acceptanceStampMatches(stamp: StampRead, digest: string, at: Date): boolean {
  if (stamp.state !== "live") return false;
  const age = at.getTime() - stamp.atMs;
  // A future stamp cannot license a skip: clock skew must fail open into a full pass, just like an old stamp.
  if (!Number.isFinite(age) || age < 0 || !(age < SKIP_STATE_MAX_AGE_MS)) return false;
  let value: unknown;
  try {
    value = JSON.parse(stamp.value);
  } catch {
    return false;
  }
  if (typeof value !== "object" || value === null) return false;
  const v = value as Record<string, unknown>;
  return v.v === 1 && v.reason === ACCEPTANCE_MISSING && typeof v.digest === "string" && v.digest === digest;
}

/** The pass ended incomplete for the acceptance refusal alone, from a full pass (not busy, deferred, partial or skipped). */
function acceptanceOnly(result: SearchIndexResult): boolean {
  return (
    result.complete === false && !result.busy && !result.deferred && !result.partial && !result.skipped && !result.skippedBeforeRead &&
    result.reasons.length === 1 && result.reasons[0] === ACCEPTANCE_MISSING
  );
}

/** Every pointer row was read as listed: the manifest at the pointer's revision, content sha256 and etag. */
function readAsListed(pointers: readonly SiblingPointerFacts[], observed: ReadonlyMap<string, ManifestObservation>): boolean {
  return pointers.every((p) => {
    const o = observed.get(p.manifest_key);
    return (
      o !== undefined && o.revision === p.revision && p.content_sha256 !== null &&
      o.contentSha256.toLowerCase() === p.content_sha256.toLowerCase() && o.etag === p.manifest_etag
    );
  });
}

/**
 * After a pass with the flag on: stamp an acceptance-only outcome read as listed, else clear a stamp that
 * was there (or could not be read). Best effort: a failure is logged by code and the pass's result stands.
 */
async function settleAcceptanceStamp(
  ch: ClickHouseClient,
  scope: SessionScope,
  name: string,
  stamp: StampRead,
  stampDigest: string | null,
  at: Date,
): Promise<void> {
  try {
    if (stampDigest !== null)
      await ch.insert(
        INGEST_STATE_TABLE,
        [{ name, value: JSON.stringify({ v: 1, reason: ACCEPTANCE_MISSING, digest: stampDigest }), updated_at: chNow(at) }],
        { timeoutMs: 5_000 },
      );
    else if (stamp.state !== "none") {
      // The read takes the newest updated_at, so the tombstone must sort above the stamp it clears even
      // when the clock that wrote the stamp ran ahead of this one (equal times never tie either).
      const clearAt = stamp.state === "live" && Number.isFinite(stamp.atMs) ? new Date(Math.max(at.getTime(), stamp.atMs + 1)) : at;
      await ch.insert(INGEST_STATE_TABLE, [{ name, value: "", updated_at: chNow(clearAt) }], { timeoutMs: 5_000 });
    }
  } catch (error) {
    log.warn("search index acceptance stamp not written", {
      stage: "search-index",
      org_id: scope.orgId,
      session_id: scope.sessionId,
      reason: stampDigest !== null ? "acceptance_stamp_write_failed" : "acceptance_stamp_clear_failed",
      ...errorFields(error),
    });
  }
}

/** The streaming reader's keepalive interval: a third of the consumer pool's 60 s idle timeout. */
const STREAM_KEEPALIVE_MS = 20_000;

/**
 * The reconcile of `indexSearchScope` for a scope the whole read refused as too large, from
 * the streaming reader: the same rows, deletes, directory metadata, catalog and state, with
 * the rows regenerated only for the identities the index lacks. Nothing is deleted or
 * marked current unless the streamed read was complete; a failed regeneration keeps the
 * rows it wrote, deletes nothing and leaves the scope owing a pass.
 */
async function streamedReconcile(
  tx: SqlExecutor,
  io: SearchProjectionIo & Partial<Pick<LegacyProjectionIo, "scanPages">>,
  scope: SessionScope,
  deps: SearchIndexDeps,
  budget: StreamReadLimits,
  limits: SearchIndexLimits,
  pointerSnapshot: { epoch: string; canonicalId: string },
  admitted: NonNullable<Awaited<ReturnType<typeof readCanonicalScope>>["admitted"]>,
  revision: number,
  version: number,
  fromMs: number,
  at: Date,
): Promise<SearchIndexResult> {
  // The consumer pool ends a transaction idle for 60 s (lambda.ts). Passes 1 to 3 read S3, and
  // the index scan and deletes run on the search backend, without querying `tx`: keep it busy
  // well inside that, at most every STREAM_KEEPALIVE_MS, or now when `force`d.
  const everyMs = deps.streamKeepaliveMs ?? STREAM_KEEPALIVE_MS;
  let pinged = Number.NEGATIVE_INFINITY;
  const hosted = hostedStream(deps);
  const keepalive = async (force = false): Promise<void> => {
    if (!force && Date.now() - pinged < everyMs) return;
    if (hosted) {
      // Hosted (the backport's keepalive): re-take the lock this transaction already holds (re-entrant, so the
      // answer must be true). Anything else means it is not the transaction the pass started in: stop, with no
      // further write and no finalization (the message fails for redelivery; the pre-mark below owes a pass).
      pinged = Date.now();
      // Continuity, not re-acquisition: the scope's advisory lock must already be granted to this backend (the
      // transaction that took it at the pass's start; an xact lock ends with its transaction). A try-lock could take
      // a lock that had become free, which proves nothing.
      const { rows } = await tx.query<{ ok: boolean }>(STREAM_LOCK_HELD_SQL, [scopeLockKey(scope, "search")]);
      if (rows[0]?.ok !== true) throw new PipelineError(STREAM_KEEPALIVE_FAILED, "the streamed reconcile's keepalive did not hold the scope lock", true);
      return;
    }
    await tx.query("SELECT 1 AS stream_keepalive");
    pinged = Date.now();
  };
  if (hosted) {
    // The owed marker was written before the pass's first read (indexSearchScopeBase).
    try {
      return await streamedReconcileBody();
    } catch (error) {
      // Anything but a budget stop (a retryable read, the keepalive, ClickHouse) fails the message for redelivery;
      // what was inserted stays and the session is left owing a full pass. Best effort: the consumer sees the
      // original error.
      await io.record(scope, revision, 0, false, at, pointerSnapshot.canonicalId).catch(() => {});
      throw error;
    }
  }
  return streamedReconcileBody();

  async function streamedReconcileBody(): Promise<SearchIndexResult> {
  const read = await streamCanonicalScope(
    scope, admitted,
    {
      readerMaxRuleset: deps.readerMaxRuleset, store: deps.store, prefixFor: deps.prefixFor.bind(deps), decompress: deps.decompress ?? defaultDecompress,
      ...(deps.streamDeadline ? { deadline: deps.streamDeadline } : {}), // between chunks of every pass
      ...(deps.streamFetchConcurrency ? { fetchConcurrency: deps.streamFetchConcurrency } : {}),
      keepalive: { everyMs: 0, ping: () => keepalive() }, // throttled here, shared with the scan and deletes
      // The same labels as the whole read (readCanonicalScope gets them through `deps`).
      ...(deps.originLabels ? { originLabels: true as const } : {}),
      // Staged: each pass on its own budget, its keyed records capped.
      ...(deps.staged ? { perPass: { keyedRecordsCap: deps.staged.keyedRecordsCap } } : {}),
    },
    budget, version, fromMs,
  );
  const stream = () => ({ passes: read.meter.passes, chunks: read.meter.chunks, bytes: read.meter.bytes, events: read.meter.events });
  const owing = async (reasons: string[], partial: boolean, inserted = 0, deleted = 0): Promise<SearchIndexResult> => {
    await invalidateDirectoryEvents(tx, scope);
    await io.record(scope, revision, 0, false, at, pointerSnapshot.canonicalId);
    return { manifests: read.manifests, rows: 0, inserted, deleted, complete: false, ...(partial ? { partial: true } : {}), reasons, stream: stream(), ...streamedSeats(reasons) };
  };
  if (!read.complete || read.directorySessionId !== pointerSnapshot.canonicalId || read.events === null)
    return owing(read.reasons.length ? read.reasons : ["canonical_metadata_incomplete"], read.partial);

  const deadline = deps.streamDeadline;
  const atDeadline = () => {
    if (streamDeadlinePassed(deadline)) throw new StreamBudgetError(STREAM_DEADLINE);
  };
  // A large scan may take a while: start it with a fresh transaction and ping when it ends.
  let scan: Awaited<ReturnType<SearchProjectionIo["scan"]>>;
  try {
    atDeadline();
    await keepalive(true);
    // ClickHouse: keyset pages of one insert batch each, never the single LIMIT maxRows+1
    // read; past the events budget the scope is partial, never a delete. The adapter binding
    // keeps its own bounded scan.
    const between = async () => {
      atDeadline();
      await keepalive();
    };
    // Staged: keyset pages on every binding, up to the keyed-records cap, never SEARCH_INDEX_MAX_ROWS.
    const stagedScan = deps.staged && io.scanPages ? stagedScanBounds(deps.staged, limits) : undefined;
    scan = stagedScan
      ? await io.scanPages!(scope, pointerSnapshot.canonicalId, fromMs, stagedScan.pageSize, stagedScan.maxRows, between)
      : io.scanPages
      ? await io.scanPages(scope, pointerSnapshot.canonicalId, fromMs, limits.insertBatch, budget.maxReadEvents, async () => {
          atDeadline();
          await keepalive();
        })
      : await io.scan(scope, pointerSnapshot.canonicalId, fromMs, limits.maxRows);
    await keepalive(true);
  } catch (error) {
    if (error instanceof StreamBudgetError) return owing(["scope_too_large", error.budget], true);
    // An untrusted keyset scan (the backport's clickhouse_page_invalid stop): nothing written, the pass is owed.
    if (error instanceof PipelineError && error.code === SCAN_PAGE_INVALID) return owing([SCAN_PAGE_INVALID], false);
    throw error;
  }
  if (deps.staged && io.scanPages && scan.truncated) return owing(["scope_too_large", STREAM_KEYED_RECORDS_CAP], true);
  if (io.scanPages && scan.truncated) return owing(["scope_too_large", STREAM_READ_EVENTS_BUDGET], true);
  const truncated = scan.truncated;
  const existing = new Map<string, ScopeIdentity[]>();
  for (const r of scan.rows) {
    const key = streamIndexKey(r);
    existing.set(key, [...(existing.get(key) ?? []), r]);
  }
  const toInsert = new Set<string>();
  for (const [key, w] of read.wanted) {
    const owner = read.owners[w.owner]!;
    const same = existing.get(key) ?? [];
    if (!same.some((c) => c.sessionId === owner.sessionId && c.workspaceId === owner.workspaceId && c.tsMs === w.tsMs && c.fingerprint === w.fingerprint))
      toInsert.add(key);
  }
  // Before pass 4: past the deadline nothing is written or deleted.
  if (streamDeadlinePassed(deadline)) return owing(["scope_too_large", STREAM_DEADLINE], true);
  let inserted = 0;
  try {
    await read.regenerate(toInsert, limits.insertBatch, async (rows) => {
      inserted += await io.upsert(rows, scope, pointerSnapshot.canonicalId);
    });
  } catch (error) {
    if (error instanceof StreamBudgetError) return owing(["scope_too_large", error.budget], true, inserted);
    if (!(error instanceof PipelineError) || error.retryable) throw error;
    return owing([error.code], false, inserted);
  }

  const staleWrite = inserted !== toInsert.size;
  let complete = !truncated && !staleWrite;
  // Before any delete: what pass 4 wrote stays, nothing is deleted, the scope still owes a pass.
  if (complete && streamDeadlinePassed(deadline)) return owing(["scope_too_large", STREAM_DEADLINE], true, inserted);
  const reasons: string[] = [];
  let deletedCount = 0;
  if (!complete) await invalidateDirectoryEvents(tx, scope);
  else {
    // As the whole read: only kinds this pass can regenerate are diffed, and a buffered-origin
    // row with no current canonical row is kept.
    const regenerable = new Set<string>([...S3_ACTIVITY_KINDS, ...read.kinds]);
    const deletes: ScopeIdentity[] = [];
    for (const [key, list] of existing) {
      const current = read.wanted.get(key);
      const owner = current ? read.owners[current.owner]! : undefined;
      for (const c of list) {
        if (!regenerable.has(c.kind)) continue;
        if (!current && c.fingerprint.startsWith(BUFFERED_FINGERPRINT_PREFIX)) continue;
        if (!current || owner!.sessionId !== c.sessionId || owner!.workspaceId !== c.workspaceId || current.tsMs !== c.tsMs)
          deletes.push(c);
      }
    }
    // Hosted: before the tail and every later delete batch, the deadline with STREAM_TAIL_RESERVE_MS, and the
    // lock before every batch (unthrottled). A stop between batches keeps what was deleted (rows the source no
    // longer has) and owes a pass for the rest; a stop before the first batch also skips the directory write.
    const tailReserved = () => hosted && !!deadline && deadline.at - (deadline.now ?? Date.now)() < STREAM_TAIL_RESERVE_MS;
    if (tailReserved()) return owing(["scope_too_large", STREAM_DEADLINE], true, inserted);
    if (hosted) {
      // Hosted: deletes go in chunks that each fit one DELETE statement of deleteRows (at most STREAM_DELETE_BATCH
      // keys and, by an upper-bound estimate, within its byte budget), and every chunk, so every statement, is
      // preceded by the tail reserve check (after the first) and an unthrottled lock check.
      const chunks = deleteStatementChunks(scope, deletes);
      if (chunks === null) return owing([STREAM_DELETE_KEY_TOO_LARGE], false, inserted);
      for (const [n, chunk] of chunks.entries()) {
        if (n > 0 && tailReserved()) return owing(["scope_too_large", STREAM_DEADLINE], true, inserted, deletedCount);
        await keepalive(true);
        // Again after the lock check (it can itself take time), immediately before the statement.
        if (tailReserved()) return owing(["scope_too_large", STREAM_DEADLINE], true, inserted, deletedCount);
        deletedCount += await io.remove(scope, chunk);
      }
      // After the last delete and before the directory and catalog writes: the reserve and the lock again, and the
      // reserve once more after that lock check (it can itself take time).
      if (chunks.length > 0) {
        if (tailReserved()) return owing(["scope_too_large", STREAM_DEADLINE], true, inserted, deletedCount);
        await keepalive(true);
        if (tailReserved()) return owing(["scope_too_large", STREAM_DEADLINE], true, inserted, deletedCount);
      }
    } else
    // In insert-sized batches, keeping the transaction busy between them.
    for (let i = 0; i < deletes.length; i += limits.insertBatch) {
      await keepalive();
      deletedCount += await io.remove(scope, deletes.slice(i, i + limits.insertBatch));
    }
    const directoryKey = { orgId: scope.orgId, workspaceId: scope.workspaceId, harness: scope.harness, sessionId: pointerSnapshot.canonicalId };
    const written = await (deps.writeEvents ?? writeDirectoryEvents)(tx, directoryKey, { sourceSessionId: scope.sessionId, expectedEpoch: pointerSnapshot.epoch, sources: read.sources, events: read.events });
    if (written.written) await (deps.writeCatalog ?? directoryCatalogWriter(deps.desktopCatalog === true))(tx, directoryKey, read.catalog, { expectedEpoch: pointerSnapshot.epoch, sourceSessionId: scope.sessionId });
    else {
      complete = false;
      reasons.push("directory_event_sources_changed");
      await invalidateDirectoryEvents(tx, scope);
    }
  }
  await io.record(scope, revision, read.inWindow, complete, at, pointerSnapshot.canonicalId);
  return {
    manifests: read.manifests,
    rows: read.inWindow,
    inserted,
    deleted: deletedCount,
    complete,
    reasons: [...read.reasons, ...reasons, ...(truncated ? ["search_index_truncated"] : []), ...(staleWrite ? ["search_version_conflict"] : [])],
    stream: stream(),
    ...streamedSeats(read.reasons),
  };
  }
}

/**
 * How SEARCH_INDEX_STREAMING_ENABLED resolved for the indexer SERVICE (searchIndexStreamStartup).
 * Unset and "" are the same: the code default, which is on unless
 * RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true (the facts are built from a whole read), where it is
 * off without failing startup. "true" is an explicit on and, with output facts, still fails
 * startup; "false" is an explicit off. Any other value fails startup (strict flag grammar:
 * "1", "0", "TRUE" and padded values are refused, never guessed). With the staged reconcile on
 * (searchIndexStagedOn), output facts do not change the answer: the staged hooks carry them.
 */
export type SearchIndexStreamFlag = "explicit_on" | "explicit_off" | "default_on" | "default_off_output_facts";

export function searchIndexStreamFlag(env: Record<string, string | undefined>, outputFacts: boolean): SearchIndexStreamFlag {
  // With the staged reconcile on, the self-host output facts are staged by its hooks (slice 2c), so they
  // no longer hold streaming off; with it off, every answer below is today's.
  if (outputFacts && searchIndexStagedOn(env)) outputFacts = false;
  const flag = env.SEARCH_INDEX_STREAMING_ENABLED;
  if (flag === undefined || flag === "") return outputFacts ? "default_off_output_facts" : "default_on";
  if (flag === "false") return "explicit_off";
  if (flag !== "true") throw new Error("pipeline consumer: SEARCH_INDEX_STREAMING_ENABLED must be true or false");
  if (outputFacts)
    throw new Error("pipeline consumer: SEARCH_INDEX_STREAMING_ENABLED=true cannot be combined with RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true");
  return "explicit_on";
}

/**
 * Streaming reconcile budgets for the indexer SERVICE (consumer-service.ts serve() only),
 * from the environment, given the effective whole-read `limits`:
 *
 *   SEARCH_INDEX_STREAMING_ENABLED      default on (unset or ""), except off when
 *                                       RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true; "true" is an
 *                                       explicit on (fails with output facts), "false" an
 *                                       explicit off (returns undefined); anything else fails
 *   SEARCH_INDEX_STREAM_MAX_READ_BYTES  bytes read, summed over every pass of one scope (a whole
 *                                       number, optional MiB / GiB suffix)
 *   SEARCH_INDEX_STREAM_MAX_READ_EVENTS records read, summed over every pass of one scope
 *
 * Unset, each budget is the large-read profile's bound, STREAM_READ_CEILING (2 GiB /
 * 2,000,000): a scope streams only when four times its size fits both budgets, so the
 * default streams scopes up to 512 MiB and 500,000 records. Set, a budget must lie between
 * its floor (searchIndexStreamFloor: four times the effective whole-read bound, capped at the
 * ceiling; at or below it no scope past that bound could stream) and the ceiling; lower it to
 * shrink the largest streamed scope and the pod memory it needs (one chunk plus about 3 KB
 * per record read, measured). Off reads neither budget. Errors name the variable and its
 * range, never the value.
 */
export function searchIndexStreamFromEnv(
  env: Record<string, string | undefined>,
  limits: Partial<SearchIndexLimits>,
  outputFacts: boolean,
): StreamReadLimits | undefined {
  const flag = searchIndexStreamFlag(env, outputFacts);
  if (flag !== "explicit_on" && flag !== "default_on") return undefined;
  const cap = STREAM_READ_CEILING;
  const floor = searchIndexStreamFloor(limits);
  const read = (name: string, bytes: boolean, min: number, max: number) =>
    readStreamBudget(env, "pipeline consumer", name, bytes, max, min, max);
  return {
    maxReadBytes: read("SEARCH_INDEX_STREAM_MAX_READ_BYTES", true, floor.maxReadBytes, cap.maxReadBytes),
    maxReadEvents: read("SEARCH_INDEX_STREAM_MAX_READ_EVENTS", false, floor.maxReadEvents, cap.maxReadEvents),
  };
}

const MiB = 1024 * 1024;

/** One streaming budget variable: unset or "" is `fallback`; set, a whole number in min..max. */
function readStreamBudget(
  env: Record<string, string | undefined>,
  prefix: string,
  name: string,
  bytes: boolean,
  fallback: number,
  min: number,
  max: number,
): number {
  const fmt = (n: number) => (bytes ? `${n / MiB}MiB` : String(n));
  const raw = env[name];
  if (raw === undefined || raw === "") return fallback;
  const m = (bytes ? /^([1-9][0-9]{0,12})(MiB|GiB)?$/u : /^([1-9][0-9]{0,12})()$/u).exec(raw);
  const value = m ? Number(m[1]) * (m[2] === "GiB" ? 1024 * MiB : m[2] === "MiB" ? MiB : 1) : NaN;
  if (!Number.isSafeInteger(value) || value < min || value > max)
    throw new Error(`${prefix}: ${name} must be ${bytes ? "a whole number of bytes (optional MiB or GiB suffix)" : "a whole number"} in ${fmt(min)}..${fmt(max)}`);
  return value;
}

/** The hosted Lambda's streaming budgets when SEARCH_INDEX_STREAMING_CH=1 sets none. */
export const SEARCH_INDEX_STREAM_CH_DEFAULTS: Readonly<StreamReadLimits> = Object.freeze({
  maxReadBytes: 1024 * MiB,
  maxReadEvents: 1_000_000,
});
/**
 * Hosted streamed passes prefetch this many bounded chunk bodies, still consuming them in manifest order.
 */
export const SEARCH_INDEX_STREAM_FETCH_CONCURRENCY = 8;
/**
 * Application reservation for prefetched bodies while readCapped copies each capped body into its contiguous
 * result. This is not a process-RSS bound: allocator/runtime, stream-controller, SDK and socket memory are extra.
 */
export const SEARCH_INDEX_STREAM_PREFETCH_MAX_BUFFER_BYTES =
  SEARCH_INDEX_STREAM_FETCH_CONCURRENCY * MAX_CHUNK_BYTES * READ_CAPPED_BUFFER_COPY_FACTOR;
/**
 * The hosted Lambda's cap: the self-host STREAM_READ_CEILING bytes (records are consumed a chunk at a
 * time; the bounded prefetch above may transiently hold the aggregate byte bound above), but 1,000,000 events. On the
 * ClickHouse binding the keyset scan holds up to
 * maxReadEvents index identities, each with its hashed key and the reader's wanted entry:
 * about 0.8 KB per identity, measured on Node 24 (V8). That is ~0.75 GiB at 1,000,000 against the
 * ~1.65 GiB default V8 heap of the 3008 MiB function (stacks/aws/session-pipeline.ts
 * memorySize), leaving room for chunk buffers and directory events; 2,000,000 (~1.5 GiB) would not.
 */
export const SEARCH_INDEX_STREAM_CH_CEILING: Readonly<StreamReadLimits> = Object.freeze({
  maxReadBytes: STREAM_READ_CEILING.maxReadBytes,
  maxReadEvents: 1_000_000,
});
export const SEARCH_INDEX_STREAM_DEADLINE_MARGIN_DEFAULT_MS = 60_000;
export const SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MIN_MS = 10_000;
export const SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MAX_MS = 240_000;

/** The hosted Lambda's streaming settings: the read budgets and the deadline margin. */
export interface SearchIndexStreamCh extends StreamReadLimits {
  deadlineMarginMs: number;
}

/**
 * Streaming reconcile for the hosted consumer LAMBDA (lambda.ts only; ClickHouse binding),
 * from the environment, given the effective whole-read `limits`:
 *
 *   SEARCH_INDEX_STREAMING_CH              exactly "1" turns it on; unset, "" or "0" leave it
 *                                          off (returns undefined, the knobs below are not
 *                                          read); anything else fails
 *   SEARCH_INDEX_STREAM_CH_MAX_READ_BYTES  default 1 GiB (optional MiB / GiB suffix)
 *   SEARCH_INDEX_STREAM_CH_MAX_READ_EVENTS default 1,000,000
 *   SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MS default 60000, in 10000..240000
 *
 * Each budget must lie between four times the effective whole-read bound (at most the cap)
 * and the cap SEARCH_INDEX_STREAM_CH_CEILING (2 GiB / 1,000,000, sized to the function's
 * memory); a default under that floor is raised to it (the replay profile's events floor is
 * the cap itself). The self-host SEARCH_INDEX_STREAMING_ENABLED and
 * SEARCH_INDEX_STREAM_MAX_READ_* are not read here. The caller checks the dependencies
 * (SEARCH_INDEX_ENABLED=1, the clickhouse backend, no SEARCH_INDEX_OUTPUT_FACTS=1).
 * Errors name the variable and its range, never the value.
 */
export function searchIndexStreamChFromEnv(
  env: Record<string, string | undefined>,
  limits: Partial<SearchIndexLimits>,
): SearchIndexStreamCh | undefined {
  const flag = env.SEARCH_INDEX_STREAMING_CH;
  if (flag === undefined || flag === "" || flag === "0") return undefined;
  if (flag !== "1") throw new Error("session pipeline: SEARCH_INDEX_STREAMING_CH must be 1 or 0");
  const prefix = "session pipeline";
  const cap = SEARCH_INDEX_STREAM_CH_CEILING;
  const defaults = searchIndexStreamFloor(limits);
  const floor = { maxReadBytes: Math.min(defaults.maxReadBytes, cap.maxReadBytes), maxReadEvents: Math.min(defaults.maxReadEvents, cap.maxReadEvents) };
  const budget = (name: string, bytes: boolean, fallback: number, min: number, max: number) =>
    readStreamBudget(env, prefix, name, bytes, Math.min(Math.max(fallback, min), max), min, max);
  const marginRaw = env.SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MS;
  let deadlineMarginMs = SEARCH_INDEX_STREAM_DEADLINE_MARGIN_DEFAULT_MS;
  if (marginRaw !== undefined && marginRaw !== "") {
    deadlineMarginMs = /^[1-9][0-9]{0,8}$/u.test(marginRaw) ? Number(marginRaw) : NaN;
    if (
      !Number.isSafeInteger(deadlineMarginMs) ||
      deadlineMarginMs < SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MIN_MS ||
      deadlineMarginMs > SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MAX_MS
    )
      throw new Error(
        `${prefix}: SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MS must be a whole number of milliseconds in ${SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MIN_MS}..${SEARCH_INDEX_STREAM_DEADLINE_MARGIN_MAX_MS}`,
      );
  }
  return {
    maxReadBytes: budget("SEARCH_INDEX_STREAM_CH_MAX_READ_BYTES", true, SEARCH_INDEX_STREAM_CH_DEFAULTS.maxReadBytes, floor.maxReadBytes, cap.maxReadBytes),
    maxReadEvents: budget("SEARCH_INDEX_STREAM_CH_MAX_READ_EVENTS", false, SEARCH_INDEX_STREAM_CH_DEFAULTS.maxReadEvents, floor.maxReadEvents, cap.maxReadEvents),
    deadlineMarginMs,
  };
}

/**
 * The smallest accepted streaming budgets for the effective whole-read `limits`: four whole
 * reads, capped at STREAM_READ_CEILING. A scope streams only when it is strictly past the
 * whole-read bound (canonical-projection.ts `bytes > maxScopeBytes || events > maxScopeEvents`),
 * so the smallest one needs four times (bound + 1): a budget from the floor up to
 * 4 * bound + 3 accepts no scope, and with both budgets there startup warns
 * (searchIndexStreamBudgetWarning). The floor stays four whole reads so values accepted
 * before stay valid. The defaults are the ceiling itself.
 */
export function searchIndexStreamFloor(limits: Partial<SearchIndexLimits>): StreamReadLimits {
  const effective = { ...SEARCH_INDEX_DEFAULT_LIMITS, ...limits };
  return {
    maxReadBytes: Math.min(STREAM_PASSES * effective.maxScopeBytes, STREAM_READ_CEILING.maxReadBytes),
    maxReadEvents: Math.min(STREAM_PASSES * effective.maxScopeEvents, STREAM_READ_CEILING.maxReadEvents),
  };
}

/**
 * The startup warning for streaming on with budgets no scope can use, or undefined. Every
 * scope the streaming reader takes is past the whole-read bound in bytes or in records, and
 * it needs four times its size within each budget. Past the bound is strictly above it
 * (canonical-projection.ts `bytes > limits.maxScopeBytes || events > limits.maxScopeEvents`;
 * canonical-stream-projection.ts refuses `size * STREAM_PASSES > budget`), so the smallest
 * scope that can stream on one axis needs STREAM_PASSES * (bound + 1) of that budget: when
 * neither budget reaches that, no scope fits and none streams (a scope whose chunks do not
 * declare their record counts is refused only after a full first pass under the scope's
 * locks). Never at the default budgets (the ceiling is above four times the largest accepted
 * bound in bytes); only when an operator lowers both below four times (bound + 1), the floor
 * included. Raise SEARCH_INDEX_STREAM_MAX_READ_BYTES and/or _EVENTS toward the ceiling, or
 * set SEARCH_INDEX_STREAMING_ENABLED=false.
 */
export function searchIndexStreamBudgetWarning(
  stream: StreamReadLimits | undefined,
  limits: Partial<SearchIndexLimits>,
): Record<string, number> | undefined {
  if (!stream) return undefined;
  const effective = { ...SEARCH_INDEX_DEFAULT_LIMITS, ...limits };
  if (
    stream.maxReadBytes >= STREAM_PASSES * (effective.maxScopeBytes + 1) ||
    stream.maxReadEvents >= STREAM_PASSES * (effective.maxScopeEvents + 1)
  )
    return undefined;
  return {
    max_read_bytes: stream.maxReadBytes,
    max_read_events: stream.maxReadEvents,
    largest_streamed_scope_bytes: Math.floor(stream.maxReadBytes / STREAM_PASSES),
    largest_streamed_scope_events: Math.floor(stream.maxReadEvents / STREAM_PASSES),
  };
}

/** One startup log line about the streaming reconcile, for serve() to emit. */
export interface SearchIndexStreamNotice {
  level: "info" | "warn";
  message: string;
  fields: Record<string, string | number>;
}

/** The streaming-off line output facts give while the staged reconcile is off (searchIndexStreamStartup). */
const STREAMING_OFF_FOR_FACTS: SearchIndexStreamNotice = {
  level: "info",
  message: "pipeline consumer streaming reconcile off: RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true builds facts from a whole read",
  fields: { streaming: "off", reason: "output_facts" },
};

/**
 * The streaming reconcile as the indexer SERVICE starts it: the budgets (undefined when off)
 * and at most one log line. Off by default because RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true
 * logs that reason (info) instead of failing; budgets no scope can use log a warning.
 * Throws exactly as searchIndexStreamFlag / searchIndexStreamFromEnv do.
 */
export function searchIndexStreamStartup(
  env: Record<string, string | undefined>,
  limits: Partial<SearchIndexLimits>,
  outputFacts: boolean,
): { stream: StreamReadLimits | undefined; notice: SearchIndexStreamNotice | undefined } {
  const flag = searchIndexStreamFlag(env, outputFacts);
  const stream = searchIndexStreamFromEnv(env, limits, outputFacts);
  if (flag === "default_off_output_facts") return { stream, notice: STREAMING_OFF_FOR_FACTS };
  const budget = searchIndexStreamBudgetWarning(stream, limits);
  return {
    stream,
    notice: budget
      ? { level: "warn", message: "pipeline consumer streaming reconcile on with read budgets no scope past the whole-read bound fits", fields: budget }
      : undefined,
  };
}

/**
 * The staged reconcile walks the index in keyset pages: serve() refuses an index without
 * scanFingerprintsPage at startup (not on the first scope).
 */
export function assertStagedSearchIndex(staged: StagedReconcile | undefined, index: { scanFingerprintsPage?: unknown }): void {
  if (staged && typeof index.scanFingerprintsPage !== "function")
    throw new Error("pipeline consumer: SEARCH_INDEX_STAGED_RECONCILE_ENABLED=true requires a search index with paged scans");
}

/**
 * The staged index scan's bounds: pages of one insert batch (at most MAX_SCAN_PAGE), up to the
 * keyed-records cap but never below SEARCH_INDEX_MAX_ROWS, so turning the flag on never
 * truncates a scan that the bounded read would have taken whole.
 */
function stagedScanBounds(staged: StagedReconcile, limits: SearchIndexLimits): { pageSize: number; maxRows: number } {
  return { pageSize: Math.min(limits.insertBatch, MAX_SCAN_PAGE), maxRows: Math.max(staged.keyedRecordsCap, limits.maxRows) };
}

/**
 * How SEARCH_INDEX_STAGED_RECONCILE_ENABLED resolved for the indexer SERVICE (consumer-service.ts
 * serve() only; the hosted Lambda and the large-read worker never read it). Phase 3 slice 4: default on.
 *
 *   "true"            explicit_on: on; fails startup unless the streaming reconcile resolved on
 *   "false"           explicit_off: off, exactly the pre-staged path (no log line, no query)
 *   unset or ""       default_on: on, as explicit_on, unless SEARCH_INDEX_STREAMING_ENABLED is
 *                     exactly "false": default_off_streaming (off, one info line, no failure)
 *   anything else     fails startup ("1", "TRUE" and padded values included)
 *
 * The one place that decides it. It reads only the staged value and whether streaming is exactly
 * "false", so it never depends on how streaming itself resolved: searchIndexStreamFlag follows it
 * (with the staged reconcile on, output facts no longer hold streaming off), and
 * searchIndexStagedStartup returns it. Errors name the variable, never a value.
 */
export type SearchIndexStagedState = "explicit_on" | "explicit_off" | "default_on" | "default_off_streaming";

export function searchIndexStagedState(env: Record<string, string | undefined>): SearchIndexStagedState {
  const flag = env.SEARCH_INDEX_STAGED_RECONCILE_ENABLED;
  if (flag === "true") return "explicit_on";
  if (flag === "false") return "explicit_off";
  if (flag === undefined || flag === "") return env.SEARCH_INDEX_STREAMING_ENABLED === "false" ? "default_off_streaming" : "default_on";
  throw new Error("pipeline consumer: SEARCH_INDEX_STAGED_RECONCILE_ENABLED must be true or false");
}

/** Whether the staged reconcile is on (searchIndexStagedState); an invalid value is not on (startup refuses it). */
export function searchIndexStagedOn(env: Record<string, string | undefined>): boolean {
  try {
    const state = searchIndexStagedState(env);
    return state === "explicit_on" || state === "default_on";
  } catch {
    return false;
  }
}

/**
 * serve()'s staged deps for the resolved state: `staged` when on, and at most one startup log line
 * (`notice`) for every state but explicit_off. On (explicit or default) needs the streaming reconcile
 * resolved on: explicitly "true" without it fails startup; by default it cannot happen (streaming
 * "false" is default_off_streaming, and output facts no longer hold streaming off). With
 * RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true the facts are staged (slice 2c, migration 20261105062140).
 */
export function searchIndexStagedStartup(
  env: Record<string, string | undefined>,
  stream: StreamReadLimits | undefined,
  _outputFacts: boolean,
): { state: SearchIndexStagedState; staged?: StagedReconcile; notice?: SearchIndexStreamNotice; streamingExplicitOn?: true } {
  const state = searchIndexStagedState(env);
  if (state === "explicit_off") return { state };
  if (state === "default_off_streaming")
    return {
      state,
      notice: {
        level: "info",
        message: "pipeline consumer staged reconcile off: SEARCH_INDEX_STREAMING_ENABLED=false (it runs only with streaming)",
        fields: { state: "off", reason: "streaming_off" },
      },
    };
  if (!stream)
    throw new Error("pipeline consumer: SEARCH_INDEX_STAGED_RECONCILE_ENABLED=true requires the streaming reconcile on (SEARCH_INDEX_STREAMING_ENABLED)");
  return {
    state,
    // Kept for searchIndexStagedForIndex: an explicit streaming "true" with output facts cannot fall back.
    ...(env.SEARCH_INDEX_STREAMING_ENABLED === "true" ? { streamingExplicitOn: true as const } : {}),
    staged: { keyedRecordsCap: STAGED_KEYED_RECORDS_CAP, refusals: new StagedRefusals() },
    notice: {
      level: "info",
      // Allowlisted log fields only (src/shared/log.ts): the cap is a constant, so it rides in the message.
      message: state === "explicit_on"
        ? `pipeline consumer staged reconcile on (keyed records cap ${STAGED_KEYED_RECORDS_CAP})`
        : `pipeline consumer staged reconcile on by default (keyed records cap ${STAGED_KEYED_RECORDS_CAP}; SEARCH_INDEX_STAGED_RECONCILE_ENABLED=false turns it off)`,
      fields: { state: "on" },
    },
  };
}

/**
 * The staged deps for the composed search index. An index without keyset pages (scanFingerprintsPage):
 * explicit_on refuses to start (assertStagedSearchIndex); by default the staged reconcile is off with a
 * warn line, never a failure (both shipped backends have them, so the service never gets here). With
 * output facts on, that fallback also turns streaming off again (`streamOff`, with today's streaming-off
 * line): streaming resolved on only because the staged run would carry the facts. The consumer then
 * reconciles as with the staged reconcile off, plus the startup lines and the schema asserts already
 * run. An explicit SEARCH_INDEX_STREAMING_ENABLED=true with output facts is never turned off silently:
 * it fails startup with the error it gives while the staged reconcile is off.
 */
export function searchIndexStagedForIndex(
  started: ReturnType<typeof searchIndexStagedStartup>,
  index: { scanFingerprintsPage?: unknown },
  outputFacts = false,
): { staged?: StagedReconcile; notice?: SearchIndexStreamNotice; streamOff?: SearchIndexStreamNotice } {
  if (!started.staged || typeof index.scanFingerprintsPage === "function") return started.staged ? { staged: started.staged } : {};
  if (started.state === "explicit_on") assertStagedSearchIndex(started.staged, index);
  if (outputFacts && started.streamingExplicitOn)
    throw new Error("pipeline consumer: SEARCH_INDEX_STREAMING_ENABLED=true cannot be combined with RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true");
  return {
    notice: {
      level: "warn",
      message: "pipeline consumer staged reconcile off: the search index has no paged scans (SEARCH_INDEX_STAGED_RECONCILE_ENABLED=true would refuse to start)",
      fields: { state: "off", reason: "no_paged_scan" },
    },
    ...(outputFacts ? { streamOff: STREAMING_OFF_FOR_FACTS } : {}),
  };
}

function factsScope(scope: SessionScope, canonicalId: string, projectionRows: Array<{ table: string; row: Record<string, unknown> }> = []): OutputFactsScope {
  const seen = projectionRows.filter((r) => r.table === "convergence_events" && typeof r.row.session_id === "string").map((r) => r.row.session_id as string);
  return {
    orgId: scope.orgId,
    workspaceId: scope.workspaceId,
    harness: scope.harness,
    sessionIds: [...new Set([scope.sessionId, canonicalId, ...seen])],
    canonicalId,
  };
}

/** The ClickHouse io, plus the streamed reconcile's keyset-paged scan. */
interface LegacyProjectionIo extends SearchProjectionIo {
  /**
   * The scope's in-window index identities in keyset pages of `pageSize` (ORDER BY the sort
   * key's scope-varying suffix), `between` awaited before each page after the first. Stops
   * at `maxRows + 1` rows: `truncated` then, and the caller must not delete.
   */
  scanPages(
    scope: SessionScope,
    canonicalId: string,
    fromMs: number,
    pageSize: number,
    maxRows: number,
    between: () => Promise<void>,
  ): Promise<{ rows: ScopeIdentity[]; truncated: boolean }>;
}

/**
 * One keyset page of a scope's index identities. Keyed on the vendored sort key
 * (org_id, workspace_id, ts, session_id, source, machine_id, kind, event_id): with org,
 * workspace and source fixed by the scope, (ts, session_id, machine_id, kind, event_id) is
 * the ReplacingMergeTree identity, unique under FINAL, so `WHERE tuple > last ORDER BY tuple`
 * visits every row once. A later page also carries `ts >= last.ts`, implied by the tuple
 * comparison but a plain range on the sort key's third column, so ClickHouse prunes the
 * granules before it instead of rescanning the scope's prefix on every page. There is no
 * row_id column; no DDL is needed for this order.
 */
export async function clickhouseScopePage(
  ch: ClickHouseClient,
  scope: SessionScope,
  canonicalSessionId: string,
  fromMs: number,
  limit: number,
  after?: Pick<ScopeIdentity, "tsMs" | "sessionId" | "machineId" | "kind" | "eventId">,
): Promise<ScopeIdentity[]> {
  const rows = await ch.select<{
    workspace_id: string;
    session_id: string;
    machine_id: string;
    source: string;
    kind: string;
    event_id: string;
    ts_ms: number;
    fingerprint: string;
  }>(
    `SELECT workspace_id, session_id, machine_id, source, kind, event_id,
        toUnixTimestamp64Milli(ts) AS ts_ms, fingerprint
     FROM ${EVENTS_TABLE} FINAL
     WHERE org_id = {org:String} AND (session_id = {session:String} OR session_id = {canonical:String})
       AND workspace_id = {workspace:String} AND source = {source:String}
       AND toUnixTimestamp64Milli(ts) >= {from:Int64}${after ? `
       AND ts >= fromUnixTimestamp64Milli({after_ts:Int64}, 'UTC')
       AND (ts, session_id, machine_id, kind, event_id) >
           (fromUnixTimestamp64Milli({after_ts:Int64}, 'UTC'), {after_session:String}, {after_machine:String}, {after_kind:String}, {after_event:String})` : ""}
     ORDER BY ts, session_id, machine_id, kind, event_id
     LIMIT {limit:UInt32}`,
    {
      params: {
        org: scope.orgId, session: scope.sessionId, canonical: canonicalSessionId, workspace: scope.workspaceId, source: scope.harness, from: fromMs, limit,
        ...(after ? { after_ts: after.tsMs, after_session: after.sessionId, after_machine: after.machineId, after_kind: after.kind, after_event: after.eventId } : {}),
      },
      timeoutMs: 20_000,
    },
  );
  return rows.map((r) => ({
    workspaceId: r.workspace_id,
    sessionId: r.session_id,
    machineId: r.machine_id,
    source: r.source,
    kind: r.kind,
    eventId: r.event_id,
    tsMs: Number(r.ts_ms),
    fingerprint: r.fingerprint,
  }));
}

/** A keyset page that is over its LIMIT, out of order, or does not advance past the previous page. */
export const SCAN_PAGE_INVALID = "clickhouse_page_invalid";

/** The keyset order of clickhouseScopePage: (ts, session_id, machine_id, kind, event_id), strings as UTF-8 bytes. */
export function compareScopePageKey(
  a: Pick<ScopeIdentity, "tsMs" | "sessionId" | "machineId" | "kind" | "eventId">,
  b: Pick<ScopeIdentity, "tsMs" | "sessionId" | "machineId" | "kind" | "eventId">,
): number {
  if (a.tsMs !== b.tsMs) return a.tsMs < b.tsMs ? -1 : 1;
  for (const [x, y] of [[a.sessionId, b.sessionId], [a.machineId, b.machineId], [a.kind, b.kind], [a.eventId, b.eventId]] as const) {
    const c = Buffer.compare(Buffer.from(x, "utf8"), Buffer.from(y, "utf8"));
    if (c !== 0) return c;
  }
  return 0;
}

/** Preserve the existing SQL, retention and state behavior for an unselected
 * legacy deployment. Portable adapters never implement a fake SQL client. */
export function legacyProjectionIo(ch: ClickHouseClient): LegacyProjectionIo {
  return {
    async scanPages(scope, canonicalId, fromMs, pageSize, maxRows, between) {
      if (!Number.isSafeInteger(pageSize) || pageSize < 1 || !Number.isSafeInteger(maxRows) || maxRows < 0)
        throw new Error("search keyset scan bounds invalid");
      const rows: ScopeIdentity[] = [];
      let after: ScopeIdentity | undefined;
      for (;;) {
        if (after) await between();
        const want = Math.min(pageSize, maxRows + 1 - rows.length);
        const page = await clickhouseScopePage(ch, scope, canonicalId, fromMs, want, after);
        // The backport lineage's page checks (6264d119 / 51f876b6), before anything is projected or written: at
        // most the rows asked for, in strictly increasing keyset order (ts, session_id, machine_id, kind,
        // event_id; strings as UTF-8 bytes, as ClickHouse compares them), and after the previous page's last key.
        // Otherwise the scan is not trusted (SCAN_PAGE_INVALID).
        if (page.length > want) throw new PipelineError(SCAN_PAGE_INVALID, "a keyset page returned more rows than asked", false);
        for (const r of page) {
          if (after && compareScopePageKey(after, r) >= 0) throw new PipelineError(SCAN_PAGE_INVALID, "a keyset page is out of order or does not advance", false);
          after = r;
          rows.push(r);
        }
        if (rows.length > maxRows) return { rows, truncated: true };
        if (page.length < want) return { rows, truncated: false };
      }
    },
    async fromMs(at) { return Date.parse(await windowStart(ch, at)); },
    async scan(scope, canonicalId, fromMs, limit) {
      const rows = await clickhouseScope(ch, scope, fromMs, limit + 1, canonicalId);
      return { rows, truncated: rows.length > limit };
    },
    async upsert(rows) { await ch.insert(EVENTS_TABLE, [...rows], { timeoutMs: 60_000 }); return rows.length; },
    async remove(scope, positions) {
      const deletes: PendingDelete[] = positions.map(identity => ({ orgId: scope.orgId, sessionId: identity.sessionId, identity }));
      await deleteRows(ch, deletes);
      return deletes.length;
    },
    async erase(scope, canonical) {
      await ch.command(`DELETE FROM ${EVENTS_TABLE}
         WHERE org_id = {org:String} AND workspace_id = {workspace:String}
           AND source = {source:String} AND (session_id = {session:String} OR session_id = {canonical:String})`, {
        params: { org: scope.orgId, workspace: scope.workspaceId, source: scope.harness, session: scope.sessionId, canonical },
        settings: { lightweight_deletes_sync: 2 }, timeoutMs: 120_000,
      });
    },
    record: (scope, revision, rows, complete, at, canonicalId) => recordState(ch, scope, revision, rows, complete, at, canonicalId),
  };
}
