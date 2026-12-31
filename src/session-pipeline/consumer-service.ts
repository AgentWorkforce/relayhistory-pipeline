/**
 * Self-host search-index writer (SERVICE=session-pipeline-consumer).
 *
 * Runs the existing session-pipeline consumer as a Node process. Each poll:
 * loads due retries from the durable pending table, looks for new, changed and
 * deleted manifests (discovery.ts: two quick passes, then a slice of a full
 * sweep with the `reconcileRecent` the Lambda schedule uses), compares
 * projection_state freshness against the pointer (reconcile bodies for stale
 * sessions), feeds every body to the same `processBatch`, persists failures
 * back to the pending table, and advances the persisted high-water mark only
 * on a fully complete tick. There is no SQS hop in self-host (MinIO sends no
 * bucket notifications, so nothing could publish to it); the reconcile
 * bodies are the queue items, and at-least-once comes from the durable
 * pending table plus the freshness comparison, never from process memory.
 *
 * Identity: this Deployment holds ONLY the dedicated `search_consumer_runtime`
 * database URL. It never holds owner, migrator or reader credentials. Schema,
 * grants and RLS policies come exclusively from the one-shot owner bootstrap
 * (SERVICE=session-pipeline-consumer-bootstrap); startup refuses to run as
 * any other session_user (owner, superuser, reader), and refuses to start
 * when the bootstrap tables are absent.
 *
 * Fail-closed contract (mirrors indexSearchScope, which does the real work):
 * an incomplete read, a stale write or a changed expected source epoch never
 * becomes complete and is retried; a session with no live manifests or
 * siblings left is erased (every row deleted) and records complete with a
 * zero row count; a successful reconciliation of a new revision completes
 * normally; lock contention returns typed busy/incomplete and retries via
 * the pending table. Nothing here seeds state: rows come only from
 * reconciling real canonical events.
 */
import { readerMaxRuleset } from "../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts";
import { createServer } from "node:http";
import { unlinkSync, writeFileSync } from "node:fs";
import { isTenantOnlyPolicy, type TenantPolicyRow } from "./postgres-search-state.ts";
import { errorFields, log } from "../shared/log.ts";
import { initScrubEngine } from "@rhc/lib/scrub-engine/index.ts";
import { captureSafely } from "../shared/analytics.ts";
import { ANALYTICS_OFF, analyticsCounterFields, createAnalyticsSink } from "../shared/analytics-config.ts";
import { integer } from "../shared/env.ts";
import { inTransaction, type HoopDb } from "../shared/db.ts";
import { expectedSchema } from "../hoopdb/migrate.ts";
import { runWorker, type WorkerOptions } from "../shared/worker.ts";
import { lockerManifestReader, lockerStore } from "../shared/locker.ts";
import {
  objectKey,
  parseSessionKey,
  prefixAllowed,
  prefixOrgResolver,
} from "../shared/vendor.ts";
import { postgresConnectionString, postgresTlsOptions } from "../shared/postgres-tls.ts";
import { HintSeal } from "../shared/hint-seal.ts";
import { AdvanceLane, listenManifestAdvanced } from "../shared/manifest-advance.ts";
import { createOpenSearchSearchComposition } from "../shared/opensearch-composition.ts";
import {
  composeSearchService,
  createPostgresSearchComposition,
  searchSecret,
  type SearchComposition,
} from "../shared/search-composition.ts";
import type { SearchProjectionState } from "./search-adapter.ts";
import type { TenantRunner } from "../session-read-api/liveness.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { writerTransactionSql } from "./transaction-sql.ts";
import {
  droppedFanout,
  scopeLockKey,
  type PointerDeps,
  type ScopeLock,
  type SessionScope,
} from "./pointer.ts";
import { processBatch, type ConsumerDeps, type QueueRecord } from "./consumer.ts";
import { RECONCILE_BODY_KEY, requeueBody } from "./s3-events.ts";
import { assertStagedOutputFactsSchema, postgresOutputFactsStore } from "./output-facts-store.ts";
import { defaultDecompress, searchIndexLimitsFromEnv, searchIndexStagedForIndex, searchIndexStagedStartup, searchIndexStreamStartup, type SearchIndexDeps } from "./search-index.ts";
import { assertStagedReconcileSchema } from "./staged-reconcile.ts";
import { certifyLagSafe, proveAppend, readSources, type AppendProof, type LagCertifyIo, type LagScope, type PointerSources } from "./lag-certify.ts";
import { assertLagCertifySchema, type postgresSearchState } from "./postgres-search-state.ts";
import { streamManifestRecords } from "../session-read-api/canonical-projection.ts";
import {
  ingestLoginIdentity,
  type IngestLoginIdentityRefusal,
} from "../session-ingest/ingest-login.ts";
import { RECONCILE_DEADLINE_MS, refuseEnvOptions, supabasePool, transaction, type ListedManifest } from "./lambda.ts";
import { checkPointers, recentSessions, sweepNamespace, sweepSessions, type FolderStore } from "./discovery.ts";
import { advisorTriggersEnabled, postgresAdvisorDirtyMarker } from "../shared/advisor-dirty-marker.ts";
import {
  CONSUMER_BACKEND_ID_VAR,
  consumerServiceConfig,
  type ConsumerSearchBackend,
} from "./consumer-config.ts";

/**
 * The postgres projection state behind our writer composition, which carries
 * the explicit operator step `ensureSchema`. The cast is safe because this
 * service only ever builds `createPostgresSearchComposition`, whose state is
 * always `postgresSearchState`.
 */
export type WriterProjectionState = SearchProjectionState & { ensureSchema(owner: SqlExecutor): Promise<void> };

/**
 * CONSUMER_SEARCH_LANES: the large-scope lane's pacing (shared/manifest-advance.ts AdvanceLane). After a run a scope
 * rests as long as the run took, at least 5 s and at most 5 min, so the other large scopes hinted meanwhile go first
 * and one that keeps being written to cannot hold the lane. A scope whose pass keeps failing (thrown, not partial)
 * backs off from 10 s, doubling, to 6 h; the tick's re-send cannot shorten that (a hint never moves a rest earlier).
 */
export const LARGE_LANE_PACE = { gapMs: 5_000, duty: 1, restMs: 300_000, failureRestMs: 6 * 3_600_000 } as const;
/** SEARCH_INDEX_LAG_CERTIFY: the certify lane's pacing; a certificate reads only appended chunks. */
export const CERTIFY_LANE_PACE = { gapMs: 1_000, duty: 2, restMs: 30_000, failureRestMs: 3_600_000 } as const;

/** Attempts past this mark the pending row dead (dead-letter state) instead of retrying it. */
export const MAX_ATTEMPTS = 24;
/** Pending rows are bounded per tick; the reconcile window re-discovers the rest. */
export const MAX_PENDING_ROWS = 10_000;
/**
 * Waiting rows (attempts 0: owed a search pass, never failed) loaded at a time, oldest first, until the tick's search
 * deadline (createServiceTick). Every loaded row costs a pointer stage (about four manifest reads) before the first
 * search pass of its chunk, and a row the deadline cuts off pays that again next time, so a chunk is small: at most
 * one chunk of pointer work per tick is repeated, whatever the size of the backlog.
 */
export const WAITING_CHUNK_ROWS = 20;
/** High-water margin: re-list this far before the last fully complete tick. */
export const HIGH_WATER_MARGIN_MS = 5 * 60_000;
/** Dead-letter backoff ceiling. */
const MAX_DELAY_MS = 60 * 60_000;

export interface ConsumerTickIo {
  /** List recent manifests and hand each reconcile body to `send`. */
  reconcile: (send: (body: string) => Promise<void>, since: Date) => Promise<{ enqueued: number; complete: boolean; nextCursor?: string }>;
  /** Check projection_state freshness against the pointer; send bodies for stale sessions. */
  checkFreshness: (send: (body: string) => Promise<void>) => Promise<{ stale: number; tombstoned: number; overflow: boolean }>;
  /**
   * Drop bodies that must not be consumed this tick (durable dead letters with
   * an unchanged revision). Runs after collection, before consume.
   */
  dedupe?: (bodies: string[]) => Promise<string[]>;
  /** Run one batch through the real consumer. `deferred`: message ids per scope the search budget left, in order. */
  consume: (records: QueueRecord[]) => Promise<{ batchItemFailures: { itemIdentifier: string }[]; deferred?: readonly (readonly string[])[]; completed?: readonly SessionScope[] }>;
  /** In-tick carry only; the service persists it to Postgres after the tick. */
  pending: string[];
  requeued: string[];
  now?: () => number;
  /**
   * CONSUMER_SEARCH_LANES only: the tick completes (the high-water mark moves) with stale sessions left. Their passes
   * do not depend on the mark: the freshness re-send reads every partial session again each tick, whatever `since`
   * is, and a large one is the large-scope lane's. Without it, one session that stays partial (too large, or a large
   * one still being written) freezes the mark for good. `stale` is still counted and logged. Absent: as before.
   */
  staleDoesNotBlock?: boolean;
}

export interface ConsumerTickSummary {
  collected: number;
  failed: number;
  requeued: number;
  pending: number;
  stale: number;
  tombstoned: number;
  overflow: boolean;
  complete: boolean;
  /** The object listing reached its tail, independently of search freshness. */
  listingComplete: boolean;
  /** Set when the whole batch threw: every body counts as failed, and the
   * service persists attempts before rethrowing for its failure counter. */
  batchError?: unknown;
  failedKeys: string[];
  requeuedKeys: string[];
  failedItems: { key: string; etag?: string; version?: string }[];
  /**
   * Keys actually sent to consume this tick (post-dedupe). Success is computed
   * over exactly these: a body dedupe skipped was never consumed and must not
   * be deleted as succeeded.
   */
  consumedKeys: string[];
  /**
   * Requeued keys with the revision actually consumed (carried from the
   * consumed body, not the etag-less requeue callback body), so busy-retry
   * accounting never nulls a known revision.
   */
  requeuedItems: { key: string; etag?: string; version?: string }[];
  /** Per scope the search budget left for a later tick, in queue order: its keys with the consumed revision. */
  deferredScopes: { key: string; etag?: string; version?: string }[][];
  /** Scopes with a complete search pass this tick. */
  completedScopes: readonly SessionScope[];
  /** Listing resume point when the reconcile link did not complete. */
  nextCursor?: string;
}

/** Manifest key carried by a reconcile body, or null when the body is not one. */
export function pendingKey(body: string): string | null {
  return reconcileMeta(body)?.key ?? null;
}

/** Manifest key plus revision markers carried by a reconcile body, or null when the body is not one. */
export function reconcileMeta(body: string): { key: string; etag?: string; version?: string } | null {
  try {
    const value = JSON.parse(body) as { reconcile?: { key?: unknown; etag?: unknown; version?: unknown } };
    if (typeof value?.reconcile?.key !== "string") return null;
    const out: { key: string; etag?: string; version?: string } = { key: value.reconcile.key };
    if (typeof value.reconcile.etag === "string") out.etag = value.reconcile.etag;
    if (typeof value.reconcile.version === "string") out.version = value.reconcile.version;
    return out;
  } catch {
    return null;
  }
}

/**
 * One poll: collect carry-over plus reconcile bodies, consume them once, and
 * park failures and busy requeues back on pending for the service to persist.
 * A whole-batch throw counts every body as failed (so the service persists an
 * attempt for each, and poison keys still dead-letter) and is reported via
 * `batchError` for the service to count and rethrow. A reconcile listing
 * error propagates so the run is visible and retried next tick, with pending
 * left intact. `complete` additionally requires the freshness check to find
 * nothing stale: per-scope incomplete/partial/delegated outcomes are logged
 * per scope by processBatch, and any session they leave behind is re-sent by
 * the next freshness check instead of being trusted here.
 */
export async function runConsumerTick(io: ConsumerTickIo, since: Date): Promise<ConsumerTickSummary> {
  const fresh: string[] = [];
  const link = await io.reconcile(
    async (body) => {
      fresh.push(body);
    },
    since,
  );
  // Pending is cleared only after a successful listing, so a listing error
  // never drops retries; the durable table is the backstop regardless.
  const bodies = [...io.pending, ...fresh];
  io.pending.length = 0;
  const freshness = await io.checkFreshness(async (body) => {
    bodies.push(body);
  });
  const consumable = io.dedupe ? await io.dedupe(bodies) : bodies;
  const stamp = io.now?.() ?? Date.now();
  const allRecords: QueueRecord[] = consumable.map((body, i) => ({ messageId: `reconcile-${stamp}-${i}`, body }));
  // One invocation per key before consume, preferring the newest
  // revision-bearing body: a due retry (stale revision) followed by the
  // listing's current revision must resolve to the newer outcome, or a
  // failed stale record defeats the successful current one and parks/scores
  // the wrong revision. Freshness and tombstone re-sends carry no revision;
  // a purely positional last-wins would let such an unversioned duplicate
  // discard the listing's newer revision (and park/score nothing on a busy
  // or failure), so among bodies for one key the last revision-bearing body
  // wins, falling back to the last body when none carries a revision.
  // Non-reconcile bodies have no key and always pass through. Message ids
  // are rebuilt so every downstream map stays consistent.
  const hasRevision = (body: string): boolean => {
    const meta = reconcileMeta(body);
    return meta !== null && (meta.etag !== undefined || meta.version !== undefined);
  };
  const lastIndex = new Map<string, number>();
  for (let i = 0; i < allRecords.length; i++) {
    const key = reconcileMeta(allRecords[i]!.body)?.key;
    if (key !== undefined) lastIndex.set(key, i);
  }
  const seenKeys = new Set<string>();
  const records: QueueRecord[] = [];
  for (let i = 0; i < allRecords.length; i++) {
    const key = reconcileMeta(allRecords[i]!.body)?.key;
    if (key === undefined) {
      records.push(allRecords[i]!);
      continue;
    }
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    let kept = lastIndex.get(key)!;
    if (!hasRevision(allRecords[kept]!.body)) {
      for (let j = kept - 1; j >= 0; j--) {
        if (reconcileMeta(allRecords[j]!.body)?.key === key && hasRevision(allRecords[j]!.body)) {
          kept = j;
          break;
        }
      }
    }
    records.push(allRecords[kept]!);
  }
  for (let i = 0; i < records.length; i++) records[i]!.messageId = `reconcile-${stamp}-${i}`;
  // Rebuilt after the id reassignment: the pre-collapse map still points the
  // reused ids at first-seen bodies, which would score and park the stale
  // revision. Records carry their own (last-wins) body; the map follows it.
  const bodyById = new Map(records.map((record) => [record.messageId, record.body]));
  // Identities actually consumed this tick (post-dedupe, post-collapse),
  // with the revision carried on each body. A requeue callback only hands
  // back the key, so the map restores the consumed revision for busy-retry
  // accounting.
  const consumedKeys: string[] = [];
  const consumedMetas = new Map<string, { etag?: string; version?: string }>();
  for (const record of records) {
    const meta = reconcileMeta(bodyById.get(record.messageId)!);
    if (meta === null) continue;
    consumedKeys.push(meta.key);
    consumedMetas.set(meta.key, { etag: meta.etag, version: meta.version });
  }
  const lastBodyForKey = (key: string): string | undefined => {
    for (let i = records.length - 1; i >= 0; i--) if (reconcileMeta(bodyById.get(records[i]!.messageId)!)?.key === key) return records[i]!.body;
    return undefined;
  };
  let batchError: unknown;
  let failed: Set<string>;
  let deferredIds: readonly (readonly string[])[] = [];
  let completedScopes: readonly SessionScope[] = [];
  try {
    const response = await io.consume(records);
    failed = new Set(response.batchItemFailures.map((f) => f.itemIdentifier));
    deferredIds = response.deferred ?? [];
    completedScopes = response.completed ?? [];
  } catch (error) {
    // The whole batch errored (e.g. store down): every body counts as failed
    // so the service persists an attempt for each instead of parking them in
    // memory with no accounting (which retried poison keys forever).
    batchError = error;
    failed = new Set(records.map((record) => record.messageId));
  }
  const failedKeys: string[] = [];
  const failedItems: { key: string; etag?: string; version?: string }[] = [];
  let failedCount = 0;
  records.forEach((record) => {
    if (!failed.has(record.messageId)) return;
    failedCount += 1;
    const meta = reconcileMeta(bodyById.get(record.messageId)!);
    if (meta !== null) {
      failedKeys.push(meta.key);
      failedItems.push(meta);
    }
    if (io.pending.length < MAX_PENDING_ROWS) io.pending.push(bodyById.get(record.messageId)!);
  });
  // Collapsed by key (first-seen order, last-wins values): a key the tick
  // consumed twice scores and parks once, on its newest revision.
  const requeued = new Map<string, { item: { key: string; etag?: string; version?: string }; body: string }>();
  for (const body of io.requeued) {
    const meta = reconcileMeta(body);
    if (meta === null) {
      if (io.pending.length < MAX_PENDING_ROWS) io.pending.push(body);
      continue;
    }
    // The requeue callback hands back an etag-less body; carry the revision
    // actually consumed so busy-retry accounting never nulls a known one.
    const carried = consumedMetas.get(meta.key);
    // Park the consumed (revision-carrying) body, not the etag-less
    // requeue callback body, so the next tick still sees the revision.
    requeued.set(meta.key, {
      item: {
        key: meta.key,
        ...(carried?.etag !== undefined ? { etag: carried.etag } : {}),
        ...(carried?.version !== undefined ? { version: carried.version } : {}),
      },
      body: lastBodyForKey(meta.key) ?? body,
    });
  }
  io.requeued.length = 0;
  const requeuedKeys: string[] = [];
  const requeuedItems: { key: string; etag?: string; version?: string }[] = [];
  for (const { item, body } of requeued.values()) {
    requeuedKeys.push(item.key);
    requeuedItems.push(item);
    if (io.pending.length < MAX_PENDING_ROWS) io.pending.push(body);
  }
  // A failure or a busy requeue of the same key is the stronger outcome and keeps its own accounting.
  const settled = new Set([...failedKeys, ...requeuedKeys]);
  const deferredScopes = deferredIds
    .map((ids) => ids.flatMap((id) => reconcileMeta(bodyById.get(id) ?? "") ?? []).filter((meta) => !settled.has(meta.key)))
    .filter((metas) => metas.length > 0);
  if (io.pending.length >= MAX_PENDING_ROWS)
    log.warn("pipeline consumer pending overflow; reconcile window re-discovers", { pending: io.pending.length });
  return {
    collected: bodies.length,
    failed: failedCount,
    requeued: requeuedKeys.length,
    pending: io.pending.length,
    stale: freshness.stale,
    tombstoned: freshness.tombstoned,
    overflow: freshness.overflow || !link.complete,
    listingComplete: link.complete,
    complete:
      batchError === undefined &&
      link.complete &&
      !freshness.overflow &&
      (io.staleDoesNotBlock === true || freshness.stale === 0) &&
      freshness.tombstoned === 0 &&
      failedCount === 0 &&
      // A deferred scope is a stale session: it blocks exactly when one does.
      (io.staleDoesNotBlock === true || deferredScopes.length === 0) &&
      io.pending.length === 0,
    ...(batchError === undefined ? {} : { batchError }),
    failedKeys,
    requeuedKeys,
    failedItems,
    consumedKeys,
    requeuedItems,
    deferredScopes,
    completedScopes,
    ...(link.nextCursor === undefined ? {} : { nextCursor: link.nextCursor }),
  };
}

/**
 * The writer composition for this backend id and coverage floor. The floor
 * MUST equal the reader's READ_API_COMPLETE_SINCE floor: partials treats any
 * other coverage_from_ms as stale, so a mismatched writer never converges.
 * Throws "search state configuration invalid" on a bad id.
 */
/**
 * RELAYHISTORY_SELFHOST_OUTPUT_FACTS (default off): output facts go to the Postgres store
 * (migration 045040) on the search pass's own transaction. Off: the key is absent and
 * indexSearchScope calls no output facts function.
 */
export function outputFactsDeps(config: { outputFacts: boolean }): Pick<SearchIndexDeps, "outputFactsStore"> {
  return config.outputFacts ? { outputFactsStore: postgresOutputFactsStore } : {};
}

export function writerComposition(backendId: string, fromMs: number, backend: ConsumerSearchBackend = "postgres", env: NodeJS.ProcessEnv = {}): SearchComposition {
  return backend === "opensearch" ? createOpenSearchSearchComposition({ env, backendId, fromMs }) : createPostgresSearchComposition({ backendId, fromMs });
}

/** The env handed to the search registry: exactly the selection, plus the OpenSearch settings when selected. */
export function writerSearchEnv(config: { searchBackend: ConsumerSearchBackend; backendId: string; lagCertify?: boolean }, env: NodeJS.ProcessEnv): Record<string, string | undefined> {
  const selection = { SEARCH_INDEX_BACKEND: config.searchBackend, [CONSUMER_BACKEND_ID_VAR]: config.backendId, ...(config.lagCertify ? { SEARCH_INDEX_LAG_CERTIFY: "true" } : {}) };
  if (config.searchBackend !== "opensearch") return selection;
  return { ...selection, ...Object.fromEntries(Object.entries(env).filter(([name]) => name.startsWith("SEARCH_INDEX_OPENSEARCH_"))) };
}

/** Tenant-scoped runner for the writer's own freshness self-check: sets the
 * RLS GUCs and runs as the same runtime role, no privilege change. */
export function writerTenantRunner(db: HoopDb): TenantRunner {
  return async (orgId, workspaceId, work) =>
    inTransaction(db, async (tx) => {
      await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
      return work(tx);
    });
}

/** Exponential backoff with a one-hour ceiling. */
export function retryDelayMs(attempts: number): number {
  return Math.min(30_000 * 2 ** Math.min(Math.max(attempts, 0), 10), MAX_DELAY_MS);
}

/** Listing lower bound: the older of the lookback window and the high-water mark minus margin. */
export function computeSince(nowMs: number, lookbackMs: number, lastCompleteAt: Date | null): Date {
  if (!lastCompleteAt) return new Date(nowMs - lookbackMs);
  return new Date(Math.min(nowMs - lookbackMs, lastCompleteAt.getTime() - HIGH_WATER_MARGIN_MS));
}

/**
 * A paginated listing is not a snapshot: a new key can land behind its cursor.
 * On completion, keep the next listing's lower bound at or before this sweep's
 * start, even when the sweep spans many polls. A known start lets a new sweep
 * catch up immediately even with an old coverage floor. After a process restart,
 * `since + lookbackMs` conservatively bounds the legacy sweep until it finishes.
 * Keep the overlap before the sweep start: object timestamps can round down
 * or lag the poll clock. After restart, reserve at most half the lookback for
 * overlap so even repeated restarts with a short lookback advance the floor.
 */
export function reconcileCoverageMark(since: Date, lookbackMs: number, at: Date, startedAt?: Date): Date {
  if (startedAt) return new Date(Math.min(at.getTime(), startedAt.getTime()));
  const estimatedStart = since.getTime() + lookbackMs;
  const overlap = Math.min(HIGH_WATER_MARGIN_MS, lookbackMs / 2);
  // computeSince subtracts the full margin. Add back just the unused part.
  return new Date(Math.min(at.getTime(), estimatedStart + (HIGH_WATER_MARGIN_MS - overlap)));
}

export interface PendingRow {
  manifestKey: string;
  manifestEtag: string | null;
  manifestVersion: string | null;
  attempts: number;
  nextAt: Date;
  lastErrorCode: string;
}

const reconcileBody = (key: string, etag?: string | null, version?: string | null) =>
  JSON.stringify({ [RECONCILE_BODY_KEY]: { key, ...(etag ? { etag } : {}), ...(version ? { version } : {}) } });

export interface AttemptScore {
  attempts: number;
  dead: boolean;
}

/**
 * Failure accounting for one pending row. A new cycle starts (attempts 1,
 * alive) only when the failure carries a revision that differs from the
 * recorded one; etag-less bodies never revive a dead row. Otherwise attempts
 * increment and the row dead-letters past MAX_ATTEMPTS.
 */
export function scoreFailedAttempt(
  prev: { attempts: number; etag: string | null; version: string | null } | undefined,
  item: { etag?: string; version?: string },
): AttemptScore {
  const carried = item.etag !== undefined || item.version !== undefined;
  const revised =
    carried &&
    prev !== undefined &&
    ((prev.etag ?? null) !== (item.etag ?? null) || (prev.version ?? null) !== (item.version ?? null));
  const attempts = revised ? 1 : (prev?.attempts ?? 0) + 1;
  return { attempts, dead: attempts > MAX_ATTEMPTS };
}

/**
 * Requeue accounting: a busy scope retries with backoff, but a perpetually
 * busy key is poison and dead-letters instead of retrying forever. Same
 * carried-revision revival rule as failures.
 */
export function scoreRequeuedAttempt(
  prev: { attempts: number; dead: boolean; etag: string | null; version: string | null } | undefined,
  meta: { etag?: string; version?: string } | undefined,
): AttemptScore {
  const carried = meta?.etag !== undefined || meta?.version !== undefined;
  const revised =
    carried &&
    prev !== undefined &&
    prev.dead &&
    ((prev.etag ?? null) !== (meta?.etag ?? null) || (prev.version ?? null) !== (meta?.version ?? null));
  const attempts = revised ? 0 : (prev?.attempts ?? 0) + 1;
  return { attempts, dead: attempts > MAX_ATTEMPTS };
}

/**
 * Due, non-dead rows for this backend, oldest first. Retries (attempts > 0) and waiting rows (attempts 0: deferred
 * by the search budget, or queued by the freshness check or the output facts bootstrap) have separate limits, so a
 * long backlog neither hides a retry nor is hidden by one. WITH TIES keeps the keys deferred with one scope together, so its one pass
 * settles all of them.
 */
export async function loadPendingDue(
  db: SqlExecutor, backendId: string, limit: number, now: Date, waitingLimit: number,
): Promise<PendingRow[]> {
  const { rows } = await db.query<PendingRow>(
    `WITH retries AS (
       SELECT * FROM sessions.search_consumer_pending
        WHERE backend_id=$1 AND dead IS NOT TRUE AND attempts>0 AND next_at<=$2::timestamptz ORDER BY next_at LIMIT $3::int),
     waiting AS (
       SELECT * FROM sessions.search_consumer_pending
        WHERE backend_id=$1 AND dead IS NOT TRUE AND attempts=0 AND next_at<=$2::timestamptz
        ORDER BY next_at FETCH FIRST ($4::int) ROWS WITH TIES)
     SELECT manifest_key AS "manifestKey", manifest_etag AS "manifestEtag", manifest_version AS "manifestVersion",
       attempts AS "attempts", next_at AS "nextAt", last_error_code AS "lastErrorCode"
     FROM (SELECT * FROM retries UNION ALL SELECT * FROM waiting) due ORDER BY next_at, manifest_key`,
    [backendId, now.toISOString(), limit, waitingLimit],
  );
  return rows;
}

/**
 * Keys already waiting for a search pass. The freshness check finds their sessions stale on every tick; re-sending
 * them would repeat the whole backlog's pointer stage each time and let them run out of turn. Past the cap the tail
 * is re-sent early, which only costs that.
 */
export async function loadPendingWaiting(db: SqlExecutor, backendId: string): Promise<Set<string>> {
  const { rows } = await db.query<{ manifest_key: string }>(
    `SELECT manifest_key FROM sessions.search_consumer_pending
     WHERE backend_id=$1 AND dead IS NOT TRUE AND attempts=0 ORDER BY next_at LIMIT $2::int`,
    [backendId, MAX_DEFERRED_KEYS],
  );
  return new Set(rows.map((r) => r.manifest_key));
}

/**
 * Persist the scopes the search budget left. Waiting is not an attempt, so this never scores one:
 * - no row yet: a waiting row (attempts 0), due at once, in queue order (one microsecond apart per scope);
 * - a row with the same revision, or a body without one: the row is not touched, so a failing key keeps its count,
 *   a dead one stays dead, and every row keeps its revision and its place in the queue;
 * - a row with another revision: a new cycle on the new revision, as in scoreFailedAttempt, in the old place.
 *
 * A key given twice is one row (one INSERT cannot upsert a row twice): its first place in the queue, and the last
 * revision a body carried, as runConsumerTick collapses bodies.
 */
export async function storeDeferred(
  db: SqlExecutor, backendId: string, scopes: ConsumerTickSummary["deferredScopes"], now: Date,
): Promise<void> {
  const byKey = new Map<string, { key: string; etag?: string; version?: string; turn: number }>();
  scopes.forEach((metas, turn) => metas.forEach((meta) => {
    const held = byKey.get(meta.key);
    if (!held) byKey.set(meta.key, { ...meta, turn });
    else if (meta.etag !== undefined || meta.version !== undefined) byKey.set(meta.key, { ...meta, turn: held.turn });
  }));
  const rows = [...byKey.values()];
  if (!rows.length) return;
  await db.query(
    `INSERT INTO sessions.search_consumer_pending AS p(backend_id,manifest_key,manifest_etag,manifest_version,attempts,next_at,last_error_code,dead,updated_at)
     SELECT $1, r.k, r.e, r.v, 0, $6::timestamptz + r.turn * interval '1 microsecond', 'search_budget', false, $6::timestamptz
       FROM unnest($2::text[],$3::text[],$4::text[],$5::int[]) AS r(k,e,v,turn)
     ON CONFLICT(backend_id,manifest_key) DO UPDATE SET
       manifest_etag=excluded.manifest_etag,manifest_version=excluded.manifest_version,attempts=0,
       next_at=LEAST(p.next_at,excluded.next_at),last_error_code=excluded.last_error_code,dead=false,updated_at=excluded.updated_at
     WHERE (excluded.manifest_etag IS NOT NULL OR excluded.manifest_version IS NOT NULL)
       AND (p.manifest_etag IS DISTINCT FROM excluded.manifest_etag OR p.manifest_version IS DISTINCT FROM excluded.manifest_version)`,
    [backendId, rows.map((r) => r.key), rows.map((r) => r.etag ?? null), rows.map((r) => r.version ?? null), rows.map((r) => r.turn), now.toISOString()],
  );
}

/**
 * When a tick stops starting search passes: when the next poll is due, so a backlog keeps the indexer busy without
 * delaying discovery, but never less than half the cadence, so a slow listing cannot starve the search stage.
 */
export function searchDeadline(tickStartedAt: number, searchStartedAt: number, everyMs: number): number {
  return Math.max(tickStartedAt + everyMs, searchStartedAt + everyMs / 2);
}

/**
 * A complete pass covers every manifest of its scope, so the scope's other waiting rows (queued in another tick, or by
 * another machine's manifest) are settled too, and must not repeat it. Rows with attempts are failures of their own.
 */
export async function settleWaiting(db: SqlExecutor, backendId: string, scopes: readonly SessionScope[]): Promise<void> {
  if (!scopes.length) return;
  await db.query(
    `DELETE FROM sessions.search_consumer_pending q
      USING sessions.session_index p,
        unnest($2::text[],$3::text[],$4::text[],$5::text[]) AS k(o,w,h,s)
      WHERE q.backend_id=$1 AND q.attempts=0 AND q.dead IS NOT TRUE AND q.manifest_key=p.manifest_key
        AND p.org_id=k.o AND p.workspace_id=k.w AND p.harness=k.h AND p.session_id=k.s`,
    [backendId, scopes.map((s) => s.orgId), scopes.map((s) => s.workspaceId), scopes.map((s) => s.harness), scopes.map((s) => s.sessionId)],
  );
}

export interface PendingOutcome {
  manifestKey: string;
  manifestEtag?: string | null;
  manifestVersion?: string | null;
  attempts: number;
  nextAt: Date;
  lastErrorCode: string;
  dead: boolean;
}

/**
 * Upsert pending outcomes. The service decides dead/alive per row; the table
 * only records it. A dead row is never resurrected by this statement: revival
 * is an explicit store with dead=false for a new etag/version.
 */
export async function storePending(
  db: SqlExecutor,
  backendId: string,
  rows: PendingOutcome[],
  now: Date,
): Promise<void> {
  for (const row of rows) {
    await db.query(
      // A failure body without a revision never nulls the recorded one: the
      // etag/version columns keep the previously carried revision so the next
      // revive comparison still sees the real last revision.
      `INSERT INTO sessions.search_consumer_pending(backend_id,manifest_key,manifest_etag,manifest_version,attempts,next_at,last_error_code,dead,updated_at)
       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
       ON CONFLICT(backend_id,manifest_key) DO UPDATE SET
         manifest_etag=COALESCE(excluded.manifest_etag,sessions.search_consumer_pending.manifest_etag),
         manifest_version=COALESCE(excluded.manifest_version,sessions.search_consumer_pending.manifest_version),
         attempts=excluded.attempts,next_at=excluded.next_at,last_error_code=excluded.last_error_code,dead=excluded.dead,updated_at=excluded.updated_at`,
      [backendId, row.manifestKey, row.manifestEtag ?? null, row.manifestVersion ?? null, row.attempts, row.nextAt.toISOString(), row.lastErrorCode, row.dead, now.toISOString()],
    );
    if (row.dead)
      log.error("pipeline consumer pending dead-lettered", { manifest: row.manifestKey, attempts: row.attempts, error_code: row.lastErrorCode });
  }
}

export interface KnownPending {
  attempts: number;
  dead: boolean;
  etag: string | null;
  version: string | null;
}

/** All known pending rows for these keys, dead or alive, for skip/revive decisions. */
export async function loadPendingMap(db: SqlExecutor, backendId: string, keys: string[]): Promise<Map<string, KnownPending>> {
  const out = new Map<string, KnownPending>();
  if (!keys.length) return out;
  const { rows } = await db.query<{ k: string; attempts: number; dead: boolean; etag: string | null; version: string | null }>(
    `SELECT manifest_key AS k, attempts, dead, manifest_etag AS etag, manifest_version AS version
     FROM sessions.search_consumer_pending WHERE backend_id=$1 AND manifest_key = ANY($2::text[])`,
    [backendId, keys],
  );
  for (const row of rows) out.set(row.k, { attempts: row.attempts, dead: row.dead, etag: row.etag, version: row.version });
  return out;
}

/**
 * Dead-letter skip rule: a dead row is skipped unless the body carries a NEW
 * revision (a genuinely new manifest revives the key). An etag-less body
 * never revives: without a revision it cannot prove it is newer, so it stays
 * skipped instead of resurrecting the dead row.
 */
export function shouldSkipDeadLetter(
  row: KnownPending | undefined,
  meta: { key: string; etag?: string; version?: string } | null,
): boolean {
  if (meta === null || !row?.dead) return false;
  const carried = meta.etag !== undefined || meta.version !== undefined;
  if (!carried) return true;
  return (row.etag ?? null) === (meta.etag ?? null) && (row.version ?? null) === (meta.version ?? null);
}

/**
 * Freshness/tombstone backoff gate: bodies whose pending row has not come
 * due yet are not re-sent this tick (their next_at backoff keeps working).
 * Returns the gated send plus a skipped count for logging. Skipped bodies
 * still count in the stale/tombstoned totals, so a backing-off session
 * blocks completion exactly like a failure does.
 */
export function gateDeferredSends(
  deferred: Set<string>,
  send: (body: string) => Promise<void>,
): { send: (body: string) => Promise<void>; skipped: () => number } {
  let skipped = 0;
  return {
    send: async (body) => {
      const meta = reconcileMeta(body);
      if (meta && deferred.has(meta.key)) {
        skipped += 1;
        return;
      }
      await send(body);
    },
    skipped: () => skipped,
  };
}

/**
 * The tick's durable dead-letter filter: drop bodies this tick must not
 * consume (dead rows with an unchanged or absent revision). Runs after
 * collection, before consume, so a skipped body is neither consumed nor
 * deleted as succeeded.
 */
export function makeDedupe(db: SqlExecutor, backendId: string): (bodies: string[]) => Promise<string[]> {
  return async (bodies: string[]): Promise<string[]> => {
    const keys = [...new Set(bodies.map((b) => reconcileMeta(b)?.key).filter((k): k is string => k !== null))];
    const known = await loadPendingMap(db, backendId, keys);
    let skipped = 0;
    const survivors = bodies.filter((body) => {
      if (shouldSkipDeadLetter(known.get(reconcileMeta(body)?.key ?? ""), reconcileMeta(body))) {
        skipped += 1;
        return false;
      }
      return true;
    });
    if (skipped) log.info("pipeline consumer tick skips dead letters", { skipped });
    return survivors;
  };
}

/**
 * Pending keys whose backoff has not elapsed yet. Freshness and tombstone
 * re-sends skip these: without the gate every tick re-sent a failing key and
 * its next_at backoff never slowed the retry loop. Bounded: past the cap the
 * tail re-sends early (no worse than today), and the cap is far above any
 * real backlog.
 */
export const MAX_DEFERRED_KEYS = 100_000;

export async function loadPendingDeferred(db: SqlExecutor, backendId: string, now: Date): Promise<Set<string>> {
  const { rows } = await db.query<{ manifest_key: string }>(
    `SELECT manifest_key FROM sessions.search_consumer_pending
     WHERE backend_id=$1 AND next_at>$2::timestamptz ORDER BY next_at LIMIT $3::int`,
    [backendId, now.toISOString(), MAX_DEFERRED_KEYS],
  );
  return new Set(rows.map((r) => r.manifest_key));
}

/**
 * A persisted reconcile-listing resume point, bound to the fixed
 * since/window AND the listing namespace (key prefix) that produced it. A
 * cursor is an opaque position in one store listing: replaying it under a
 * different prefix (or a different store behind the same backend id) can
 * silently skip keys, so any namespace mismatch restarts the listing.
 */
export interface ReconcileCursor {
  cursor: string;
  since: Date;
  lookbackMinutes: number;
  keyPrefix: string;
}

export interface ActiveReconcileSweep extends ReconcileCursor {
  startedAt: Date | undefined;
}

/** Only a continuation this process saved can inherit its known sweep start. */
export function reconcileSweepStartedAt(
  stored: ReconcileCursor | null,
  active: ActiveReconcileSweep | undefined,
  at: Date,
): Date | undefined {
  if (stored === null) return at;
  if (!active || stored.cursor !== active.cursor || stored.since.getTime() !== active.since.getTime()
    || stored.lookbackMinutes !== active.lookbackMinutes || stored.keyPrefix !== active.keyPrefix) return undefined;
  return active.startedAt;
}

/**
 * Resume only when the stored chain matches this tick's listing namespace:
 * same key prefix and same window. Anything else restarts from scratch.
 */
export function selectResumeCursor(
  stored: ReconcileCursor | null,
  lookbackMinutes: number,
  keyPrefix: string,
): ReconcileCursor | null {
  if (stored === null) return null;
  if (stored.lookbackMinutes !== lookbackMinutes || stored.keyPrefix !== keyPrefix) return null;
  return stored;
}

/**
 * Where the sweep continues. A position saved by the version that listed the whole key prefix with one token means
 * nothing to the per-org sweep, so that sweep starts over, from the same lower bound: it lists everything the old one
 * had left, and nothing in between is lost.
 */
export function resumeSweep(
  stored: ReconcileCursor | null,
  lookbackMinutes: number,
  keyPrefix: string,
): { since: Date; position: ReconcileCursor | null } | null {
  const position = selectResumeCursor(stored, lookbackMinutes, sweepNamespace(keyPrefix));
  if (position !== null) return { since: position.since, position };
  const legacy = selectResumeCursor(stored, lookbackMinutes, keyPrefix);
  return legacy === null ? null : { since: legacy.since, position: null };
}

export async function loadReconcileCursor(db: SqlExecutor, backendId: string): Promise<ReconcileCursor | null> {
  const { rows } = await db.query<{ cursor: string | null; since: string | null; window: number | null; prefix: string | null }>(
    `SELECT reconcile_cursor AS cursor, reconcile_since AS since, reconcile_window_minutes AS window,
       reconcile_key_prefix AS prefix
     FROM sessions.search_consumer_progress WHERE backend_id=$1`,
    [backendId],
  );
  const row = rows[0];
  if (!row?.cursor || !row.since || row.window === null || !row.prefix) return null;
  return { cursor: row.cursor, since: new Date(row.since), lookbackMinutes: Number(row.window), keyPrefix: row.prefix };
}

export async function storeReconcileCursor(
  db: SqlExecutor,
  backendId: string,
  state: ReconcileCursor | null,
  at: Date,
): Promise<void> {
  await db.query(
    `INSERT INTO sessions.search_consumer_progress(backend_id,last_complete_at,reconcile_cursor,reconcile_since,reconcile_window_minutes,reconcile_key_prefix,updated_at)
     VALUES($1,NULL,$2,$3,$4,$5,$6)
     ON CONFLICT(backend_id) DO UPDATE SET reconcile_cursor=excluded.reconcile_cursor,
       reconcile_since=excluded.reconcile_since,reconcile_window_minutes=excluded.reconcile_window_minutes,
       reconcile_key_prefix=excluded.reconcile_key_prefix,updated_at=excluded.updated_at`,
    [backendId, state?.cursor ?? null, state?.since.toISOString() ?? null, state?.lookbackMinutes ?? null, state?.keyPrefix ?? null, at.toISOString()],
  );
}

/** A healthy start clears a stale UNHEALTHY marker (missing file is not an error). */
export function clearUnhealthyFile(path: string): void {
  try {
    unlinkSync(path);
  } catch (error) {
    if ((error as { code?: string })?.code !== "ENOENT") throw error;
  }
}

export async function deletePending(db: SqlExecutor, backendId: string, manifestKeys: string[]): Promise<void> {
  for (const key of manifestKeys)
    await db.query(`DELETE FROM sessions.search_consumer_pending WHERE backend_id=$1 AND manifest_key=$2`, [backendId, key]);
}

export async function loadHighWaterMark(db: SqlExecutor, backendId: string): Promise<Date | null> {
  const { rows } = await db.query<{ mark: string | null }>(
    `SELECT last_complete_at AS mark FROM sessions.search_consumer_progress WHERE backend_id=$1`, [backendId]);
  const mark = rows[0]?.mark;
  return mark ? new Date(mark) : null;
}

export async function storeHighWaterMark(db: SqlExecutor, backendId: string, mark: Date, at: Date = mark): Promise<void> {
  await db.query(
    `INSERT INTO sessions.search_consumer_progress(backend_id,last_complete_at,updated_at) VALUES($1,$2,$3)
     ON CONFLICT(backend_id) DO UPDATE SET last_complete_at=excluded.last_complete_at,updated_at=excluded.updated_at`,
    [backendId, mark.toISOString(), at.toISOString()],
  );
}

/** Listing continuation must not get pinned to the tail by partial search work. */
export async function storeConsumerProgress(
  db: SqlExecutor,
  backendId: string,
  summary: Pick<ConsumerTickSummary, "complete" | "listingComplete" | "nextCursor">,
  sweep: { since: Date; lookbackMinutes: number; keyPrefix: string; at: Date; startedAt?: Date },
): Promise<void> {
  const { since, lookbackMinutes, keyPrefix, at, startedAt } = sweep;
  if (summary.complete) {
    await storeHighWaterMark(db, backendId, reconcileCoverageMark(since, lookbackMinutes * 60_000, at, startedAt), at);
  } else {
    // A first sweep may have no prior mark. Clearing its cursor must not lose
    // its lower bound: after a restart, a moving lookback could exclude a key
    // inserted behind that cursor. The same holds while it runs: a version that
    // cannot read this cursor (a rollback) starts over from the mark. Seed only an absent bound, conservatively
    // from the original since (computeSince subtracts the margin again).
    // Persist before clearing; a failed seed leaves the continuation intact.
    const floor = new Date(Math.min(at.getTime(), since.getTime() + HIGH_WATER_MARGIN_MS));
    await db.query(
      `INSERT INTO sessions.search_consumer_progress(backend_id,last_complete_at,updated_at) VALUES($1,$2,$3)
       ON CONFLICT(backend_id) DO UPDATE SET
         last_complete_at=COALESCE(sessions.search_consumer_progress.last_complete_at,excluded.last_complete_at),
         updated_at=excluded.updated_at`,
      [backendId, floor.toISOString(), at.toISOString()],
    );
  }
  if (summary.listingComplete) {
    // Pending retries and the retained high-water bound keep unfinished work.
    // Next poll must start at the head, including keys inserted behind this cursor.
    await storeReconcileCursor(db, backendId, null, at);
  } else if (summary.nextCursor !== undefined) {
    await storeReconcileCursor(db, backendId, { cursor: summary.nextCursor, since, lookbackMinutes, keyPrefix }, at);
  }
}

/**
 * Persist one tick's per-key outcomes: deferred scopes wait, succeeded rows go, failures and busy requeues are
 * scored. Runs before storeConsumerProgress, so discovery never moves past work that is not recorded. A crash
 * anywhere before or inside it loses no work: the pointers are written, so the freshness check finds each unindexed
 * session again (losing only its place in the queue), and rows not reached here are unchanged.
 */
export async function storeTickOutcome(db: SqlExecutor, backendId: string, summary: ConsumerTickSummary, now: number): Promise<void> {
  const failedKeys = new Set(summary.failedKeys);
  const requeuedKeys = new Set(summary.requeuedKeys);
  const deferredKeys = new Set(summary.deferredScopes.flat().map((meta) => meta.key));
  await storeDeferred(db, backendId, summary.deferredScopes, new Date(now));
  const known = await loadPendingMap(
    db,
    backendId,
    [...new Set([...summary.failedKeys, ...summary.requeuedKeys])],
  );
  // Success is computed over exactly the keys actually consumed this
  // tick: a body dedupe skipped was never consumed, so it stays (a
  // successful consume is the only thing that may clear a row,
  // including a dead letter).
  const succeeded = summary.consumedKeys.filter((k) => !failedKeys.has(k) && !requeuedKeys.has(k) && !deferredKeys.has(k));
  await deletePending(db, backendId, succeeded);
  await settleWaiting(db, backendId, summary.completedScopes);
  const store: PendingOutcome[] = [];
  for (const item of summary.failedItems) {
    const prev = known.get(item.key);
    const { attempts, dead } = scoreFailedAttempt(
      prev === undefined ? undefined : { attempts: prev.attempts, etag: prev.etag, version: prev.version },
      { etag: item.etag, version: item.version },
    );
    store.push({
      manifestKey: item.key,
      manifestEtag: item.etag,
      manifestVersion: item.version,
      attempts,
      nextAt: new Date(now + retryDelayMs(attempts)),
      lastErrorCode: "consume_failed",
      dead: attempts > MAX_ATTEMPTS,
    });
  }
  for (const item of summary.requeuedItems) {
    if (failedKeys.has(item.key)) continue; // failure accounting already stored it
    const prev = known.get(item.key);
    const { attempts: requeuedAttempts, dead: requeuedDead } = scoreRequeuedAttempt(
      prev === undefined
        ? undefined
        : { attempts: prev.attempts, dead: prev.dead, etag: prev.etag, version: prev.version },
      { etag: item.etag, version: item.version },
    );
    store.push({
      manifestKey: item.key,
      manifestEtag: item.etag,
      manifestVersion: item.version,
      attempts: requeuedAttempts,
      nextAt: new Date(now + 60_000),
      lastErrorCode: "scope_busy",
      dead: requeuedDead,
    });
  }
  await storePending(db, backendId, store, new Date(now));
}

const likeEscape = (value: string) => value.replace(/[\\%_]/g, (c) => `\\${c}`);

/**
 * Freshness self-check: reuse the exact staleness definition the reader uses
 * (projection_state vs pointer/directory), and re-send reconcile bodies for
 * every live manifest of a stale session. This is what rediscovers a search
 * write lost to a crash after the pointer succeeded.
 */
/**
 * Cap on stale pages per tenant per tick: progress is guaranteed (the cursor
 * advances past every returned session) but a pathological tenant reports
 * overflow instead of stalling the tick.
 */
export const MAX_STALE_PAGES = 64;

/**
 * Cap on tenants enumerated per freshness/tombstone pass: the per-tenant
 * work below is already bounded, but the tenant list itself must be too.
 * Truncation reports overflow (blocking completion, like page overflow) so a
 * tail tenant is retried, never silently stranded.
 */
export const MAX_FRESHNESS_TENANTS = 4096;

const sessionTag = (orgId: string, workspaceId: string, sessionId: string) => JSON.stringify([orgId, workspaceId, sessionId]);

/** Tenant keyspace for one backend: only manifests under our prefix are ours. */
const prefixLike = (keyPrefix: string): string => `${likeEscape(keyPrefix)}/%`;

export async function reconcileStaleProjections(
  db: SqlExecutor,
  partials: (tenant: { orgId: string; workspaceId: string }, after?: string) => Promise<{ sessions: readonly string[]; overflow: boolean }>,
  keyPrefix: string,
  send: (body: string) => Promise<void>,
  waiting: ReadonlySet<string> = new Set(),
): Promise<{ stale: number; overflow: boolean; waiting: number; sessions: Set<string>; tenants: Set<string> }> {
  const { rows: tenants } = await db.query<{ orgId: string; workspaceId: string }>(
    `SELECT DISTINCT org_id AS "orgId", workspace_id AS "workspaceId" FROM sessions.session_index
     WHERE deleted_at IS NULL AND manifest_key LIKE $1 ESCAPE '\\' ORDER BY org_id, workspace_id LIMIT $2`,
    [prefixLike(keyPrefix), MAX_FRESHNESS_TENANTS + 1]);
  let stale = 0;
  let waitingKeys = 0;
  const sessions = new Set<string>();
  let overflow = false;
  if (tenants.length > MAX_FRESHNESS_TENANTS) {
    overflow = true;
    log.warn("pipeline consumer stale tenant list truncated; restarts from scratch next tick", { tenants: tenants.length });
  }
  for (const tenant of tenants.slice(0, MAX_FRESHNESS_TENANTS)) {
    // Keyset pages over the tenant's stale sessions: without the cursor, a
    // tenant with more stale sessions than the page limit is skipped every
    // tick while later tenants starve behind it.
    let after: string | undefined;
    for (let page = 0; ; page += 1) {
      const partial = await partials(tenant, after);
      // One read of the tenant per page: `partials` has just made one, and a lookup per session is only fast while the
      // table's statistics are good. The sub-selects are hashed whatever those say.
      const live = new Map<string, { manifest_key: string; harness: string; session_id: string }[]>(partial.sessions.map((session) => [session, []]));
      if (live.size) {
        const { rows } = await db.query<{ manifest_key: string; harness: string; session_id: string; canonical_session_id: string | null }>(
          `SELECT manifest_key, harness, session_id, canonical_session_id FROM sessions.session_index
           WHERE org_id=$1 AND workspace_id=$2 AND deleted_at IS NULL AND manifest_key LIKE $4 ESCAPE '\\'
             AND (session_id IN (SELECT unnest($3::text[])) OR canonical_session_id IN (SELECT unnest($3::text[])))`,
          [tenant.orgId, tenant.workspaceId, [...live.keys()], `${likeEscape(keyPrefix)}/%`],
        );
        for (const row of rows) for (const id of new Set([row.session_id, row.canonical_session_id])) if (id !== null) live.get(id)?.push(row);
      }
      for (const [session, keys] of live) {
        after = session;
        sessions.add(sessionTag(tenant.orgId, tenant.workspaceId, session));
        stale += keys.length;
        // One waiting key is enough for its scope: the pass covers every manifest of it. A canonical session's other
        // scopes (aliases, another harness) have passes of their own.
        const scopeOf = (k: { harness: string; session_id: string }) => JSON.stringify([k.harness, k.session_id]);
        const queued = new Set(keys.filter((k) => waiting.has(k.manifest_key)).map(scopeOf));
        for (const key of keys) {
          if (queued.has(scopeOf(key))) waitingKeys += 1;
          else await send(reconcileBody(key.manifest_key));
        }
      }
      if (!partial.overflow) break;
      if (page + 1 >= MAX_STALE_PAGES) {
        overflow = true;
        // The stale cursor is tick-local by design: next tick restarts the
        // listing from scratch (bounded and idempotent) instead of resuming.
        log.warn("pipeline consumer stale backlog overflow; restarts from scratch next tick", { after });
        break;
      }
    }
  }
  return { stale, overflow, waiting: waitingKeys, sessions, tenants: new Set(tenants.map((t) => sessionTag(t.orgId, t.workspaceId, ""))) };
}

/**
 * Cap on tombstone pages per tick: the backstop always makes progress (the
 * cursor advances) but a pathological volume reports overflow instead of
 * stalling the tick. 64 pages cover far more than any real backlog.
 */
export const MAX_TOMBSTONE_PAGES = 64;

/**
 * Tombstone backstop: a pointer tombstone commits before indexSearchScope runs,
 * so a crash between them leaves erased content searchable with no live
 * pointer row for reconcileRecent or partials to find.
 *
 * Gating, per table: both search tables carry the forced tenant_only RLS
 * policy from the composed ensureSchema, and every pass runs inside the
 * tenant's GUC-bound transaction, so no writer policy can ever widen them.
 * The serve-time tenant gate refuses to tick unless both tables carry
 * exactly tenant_only. The tenant enumeration itself is cross-tenant and
 * uses the sessions-table writer policy (no GUCs involved).
 *
 * Three behaviors keep this convergent instead of a permanent resend loop:
 * 1. Erasure residue retires atomically per tenant: a tombstone whose
 *    projection state is complete with row_count 0 and whose scope holds no
 *    transcript rows is fully erased, so its residue state row is deleted in
 *    one statement (never re-sent). The row has no reader: partials only
 *    lists live pointers.
 * 2. The re-send set filters that residue out: only tombstones with an
 *    incomplete state, a state that still counts rows, or leftover transcript
 *    rows are re-sent, while the transcript EXISTS check is kept.
 *    With the index outside Postgres (opensearch) there is no transcript table
 *    to check, so a scope with no state row at all is re-sent instead (its
 *    index may still hold rows from a pass that crashed before recording),
 *    and the residue state row is kept: it is the proof the erasure finished.
 * 3. Re-sends page by manifest-key cursor per tenant with an overflow
 *    contract, so the same first LIMIT rows are not selected forever while
 *    later scopes starve and the high-water mark never advances. The cursor
 *    is per-tick (not persisted): past MAX_TOMBSTONE_PAGES in one tenant the
 *    tick reports overflow and resumes from scratch next tick, which is
 *    bounded and idempotent (documented follow-up if a tenant ever exceeds
 *    pages-per-tick backlog in production).
 */
export interface FreshnessCollection {
  stale: number;
  tombstoned: number;
  overflow: boolean;
  deferredSkipped: number;
  /** The tombstoned manifests listed, and whether their rows may still be indexed (SearchBudget.tombstones). */
  tombstones: Map<string, boolean>;
}

/**
 * Collect-then-filter freshness pass. Freshness and tombstone re-sends
 * carry no revision, so a dead key is re-sent every tick, dropped by the
 * dead-letter rule, yet still counted — blocking completion forever, freezing
 * the high-water mark, and growing the listing window over a key that can
 * never recover. Filter here with the same dead-letter rule the tick uses
 * and count only what can actually be consumed. Deferred (backoff) keys
 * still count, so a backing-off session blocks completion exactly like a
 * failure does. So do sessions already `waiting` for a pass, which are not
 * re-sent either; tombstones ignore `waiting`, so an erasure never queues.
 */
export async function collectFreshnessSend(
  db: SqlExecutor,
  backendId: string,
  keyPrefix: string,
  partials: (tenant: { orgId: string; workspaceId: string }, after?: string) => Promise<{ sessions: readonly string[]; overflow: boolean }>,
  runInTenant: TenantRunner,
  limit: number,
  deferred: Set<string>,
  send: (body: string) => Promise<void>,
  indexInPostgres = true,
  waiting: ReadonlySet<string> = new Set(),
  options: {
    /** Where the stale manifests go instead of `send`: one list per scope. */
    queue?: (scopes: { key: string }[][]) => Promise<void>;
    /** Tombstones whose rows a complete pass of this process has removed. */
    removed?: ReadonlySet<string>;
    /** Takes a failure to list the stale sessions: the tombstones are still sent, and `overflow` is set. Absent: it throws. */
    staleFailed?: (error: unknown) => void;
  } = {},
): Promise<FreshnessCollection> {
  const dedupe = makeDedupe(db, backendId);
  const staleKept: string[] = [];
  const gatedStale = gateDeferredSends(deferred, async (body) => { staleKept.push(body); });
  // Tombstones are listed before the stale sessions are, so a deletion that lands in between is not taken for settled.
  const tombKept: string[] = [];
  const gatedTomb = gateDeferredSends(deferred, async (body) => { tombKept.push(body); });
  const tombstones = await reconcileTombstonedScopes(db, runInTenant, backendId, keyPrefix, limit, gatedTomb.send, indexInPostgres);
  const freshness = await reconcileStaleProjections(db, partials, keyPrefix, gatedStale.send, waiting).catch((error) => {
    if (!options.staleFailed) throw error;
    options.staleFailed(error);
    return { stale: 0, overflow: true, waiting: 0, sessions: new Set<string>(), tenants: new Set<string>() };
  });
  const staleAlive = await dedupe(staleKept);
  // A manifest is listed once per stale session it belongs to: one stored under `s_x` whose canonical id is `s/x`
  // belongs to both, and both are stale when another machine's manifest has no canonical id.
  if (options.queue) await options.queue(byScope([...new Set(staleAlive.flatMap((body) => reconcileMeta(body)?.key ?? []))]));
  else for (const body of staleAlive) await send(body);
  const listed = await dedupe(tombKept);
  const { owed, settled } = await tombstonesOwed(db, listed.flatMap((body) => reconcileMeta(body)?.key ?? []), freshness, options.removed, indexInPostgres);
  const tombAlive = indexInPostgres ? listed.filter((body) => !settled.has(reconcileMeta(body)?.key ?? "")) : listed;
  for (const body of tombAlive) await send(body);
  return {
    stale: staleAlive.length + gatedStale.skipped() + freshness.waiting,
    tombstoned: tombAlive.length + gatedTomb.skipped(),
    overflow: freshness.overflow || tombstones.overflow,
    deferredSkipped: gatedStale.skipped() + gatedTomb.skipped(),
    tombstones: owed,
  };
}

/** Manifest keys grouped by session scope, in first-seen order. */
function byScope(keys: readonly string[]): { key: string }[][] {
  const scopes = new Map<string, { key: string }[]>();
  for (const key of keys) {
    const loc = parseSessionKey(key);
    const scope = loc ? JSON.stringify([loc.prefix, loc.workspaceId, loc.harness, loc.sessionId]) : key;
    scopes.set(scope, [...(scopes.get(scope) ?? []), { key }]);
  }
  return [...scopes.values()];
}

/** Keys one read of tombstonesOwed looks for: few enough that PostgreSQL always hashes the list (work_mem). */
const OWED_SLICE = 5_000;

/**
 * Which listed tombstones still owe a removal. One with no live sibling does until its scope is erased. One whose
 * canonical session is live elsewhere is listed on every tick, because that session's own rows match the backstop.
 *
 * - `settled`: that session is current, so a pass over it would change nothing and none is sent. Current means that a
 *   complete pass recorded the directory's present epoch and that the directory row is ready; the session_index trigger
 *   moves the epoch and clears readiness in the transaction that deletes a machine's pointer (or changes one). So a
 *   removal no complete pass has covered always leaves the session stale. With the stale list cut short nothing is.
 * - Not owed, but sent: the session is stale, yet a pass already removed the rows (`removed`). A session that keeps
 *   getting uploads is stale on most ticks, and must not run ahead of the budget each time for a removal that is done.
 *
 * A deleted machine that had another id form than every live one of its session has no trigger to go by, only `removed`.
 * With the stored form it is listed for as long as the session has rows; with the original id, only while that id has
 * rows, so on Postgres being listed again means it owes a removal again.
 *
 * Unknown keys count as owed, and so does every key when the lookup fails.
 */
async function tombstonesOwed(
  db: SqlExecutor, keys: string[], stale: { sessions: ReadonlySet<string>; tenants: ReadonlySet<string>; overflow: boolean },
  removed: ReadonlySet<string> = new Set(), indexInPostgres = true,
): Promise<{ owed: Map<string, boolean>; settled: Set<string> }> {
  const owed = new Map(keys.map((key) => [key, true]));
  const settled = new Set<string>();
  if (!keys.length || stale.overflow) return { owed, settled };
  type Row = { org_id: string; workspace_id: string; harness: string; session_id: string; id: string };
  const idOf = (r: Row, id: string) => JSON.stringify([r.org_id, r.workspace_id, r.harness, id]);
  const gone: (Row & { manifest_key: string })[] = [];
  /** Live ids by stored id, and all of them. */
  const live = new Map<string, Set<string>>(), ids = new Set<string>();
  try {
    // Two reads of the table per slice and no join (IS TRUE keeps IN from becoming one): the lists are hashed, so the
    // time does not depend on the plan. A join of deletions with live rows can turn into comparing them all: with OR
    // for the two id forms it always does, and with one lookup per form it does while the table has no statistics,
    // when all of its indexes look equally good.
    for (let i = 0; i < keys.length; i += OWED_SLICE) {
      const { rows } = await db.query<Row & { manifest_key: string }>(
        `SELECT manifest_key, org_id, workspace_id, harness, session_id, coalesce(canonical_session_id,session_id) AS id FROM sessions.session_index
          WHERE deleted_at IS NOT NULL AND (manifest_key IN (SELECT unnest($1::text[]))) IS TRUE`,
        [keys.slice(i, i + OWED_SLICE)]);
      if (!rows.length) continue;
      gone.push(...rows);
      const siblings = await db.query<Row>(
        `SELECT org_id, workspace_id, harness, session_id, coalesce(canonical_session_id,session_id) AS id FROM sessions.session_index
          WHERE deleted_at IS NULL AND (session_id IN (SELECT unnest($1::text[])) OR coalesce(canonical_session_id,session_id) IN (SELECT unnest($2::text[])))`,
        [[...new Set(rows.map((r) => r.session_id))], [...new Set(rows.map((r) => r.id))]]);
      for (const r of siblings.rows) {
        ids.add(idOf(r, r.id));
        const stored = idOf(r, r.session_id);
        live.set(stored, (live.get(stored) ?? new Set()).add(r.id));
      }
    }
  } catch (error) {
    // It only spares passes, and must not stop the erasures: without it every listed removal runs, as an unknown one does.
    log.warn("pipeline consumer removal check failed; every listed removal is owed", { ...errorFields(error), count: keys.length });
    return { owed, settled };
  }
  for (const r of gone) {
    const shared = ids.has(idOf(r, r.id)), beside = live.get(idOf(r, r.session_id));
    if (!shared && !(beside && removed.has(r.manifest_key) && (r.id === r.session_id || !indexInPostgres))) continue;
    const current = !(shared ? [r.id] : [...beside!]).some((id) => stale.sessions.has(sessionTag(r.org_id, r.workspace_id, id)));
    // A tenant with live manifests only under another key prefix was not looked at.
    if (current && stale.tenants.has(sessionTag(r.org_id, r.workspace_id, ""))) settled.add(r.manifest_key);
    owed.set(r.manifest_key, !current && !removed.has(r.manifest_key));
  }
  return { owed, settled };
}

export async function reconcileTombstonedScopes(
  db: SqlExecutor,
  runInTenant: TenantRunner,
  backendId: string,
  keyPrefix: string,
  limit: number,
  send: (body: string) => Promise<void>,
  indexInPostgres = true,
): Promise<{ tombstoned: number; overflow: boolean }> {
  const { rows: tenants } = await db.query<{ orgId: string; workspaceId: string }>(
    `SELECT DISTINCT org_id AS "orgId", workspace_id AS "workspaceId"
     FROM sessions.session_index WHERE deleted_at IS NOT NULL AND manifest_key LIKE $1 ESCAPE '\\'
     ORDER BY org_id, workspace_id LIMIT $2`,
    [prefixLike(keyPrefix), MAX_FRESHNESS_TENANTS + 1],
  );
  let tombstoned = 0;
  let overflow = false;
  if (tenants.length > MAX_FRESHNESS_TENANTS) {
    overflow = true;
    log.warn("pipeline consumer tombstone tenant list truncated; restarts from scratch next tick", { tenants: tenants.length });
  }
  for (const tenant of tenants.slice(0, MAX_FRESHNESS_TENANTS)) {
    const out = await runInTenant(tenant.orgId, tenant.workspaceId, async (tx) => {
      const retired = !indexInPostgres ? { rows: [{ n: "0" }] } : await tx.query<{ n: string }>(
        `WITH retired AS (
           DELETE FROM search_index.projection_state s
           USING sessions.session_index p
           WHERE s.backend_id = $1
             AND s.org_id = $2 AND s.workspace_id = $3
             AND s.org_id = p.org_id AND s.workspace_id = p.workspace_id
             AND s.source = p.harness AND s.session_id = coalesce(p.canonical_session_id, p.session_id)
             AND p.deleted_at IS NOT NULL AND p.manifest_key LIKE $4 ESCAPE '\\'
             AND s.complete AND s.row_count = 0
             AND NOT EXISTS (SELECT 1 FROM search_index.transcript_events t
               WHERE t.org_id = p.org_id AND t.workspace_id = p.workspace_id
                 AND t.source = p.harness AND t.session_id = coalesce(p.canonical_session_id, p.session_id))
           RETURNING 1)
         SELECT count(*) AS n FROM retired`,
        [backendId, tenant.orgId, tenant.workspaceId, `${likeEscape(keyPrefix)}/%`],
      );
      let sent = 0;
      let capped = false;
      let cursor: string | null = null;
      for (let page = 0; ; page += 1) {
        const pageRows: { rows: { manifest_key: string | null }[] } = await tx.query(
          `SELECT DISTINCT p.manifest_key FROM sessions.session_index p
           WHERE p.deleted_at IS NOT NULL AND p.org_id = $5 AND p.workspace_id = $6
             AND p.manifest_key LIKE $3 ESCAPE '\\'
             AND ($4::text IS NULL OR p.manifest_key > $4)
             AND (EXISTS (SELECT 1 FROM search_index.projection_state s
                    WHERE s.backend_id=$1 AND s.org_id=p.org_id AND s.workspace_id=p.workspace_id
                      AND s.source=p.harness AND s.session_id=coalesce(p.canonical_session_id,p.session_id)
                      AND (NOT s.complete OR s.row_count > 0))
               OR ($7::boolean AND EXISTS (SELECT 1 FROM search_index.transcript_events t
                    WHERE t.org_id=p.org_id AND t.workspace_id=p.workspace_id
                      AND t.source=p.harness AND t.session_id=coalesce(p.canonical_session_id,p.session_id)))
               OR (NOT $7::boolean AND NOT EXISTS (SELECT 1 FROM search_index.projection_state s
                    WHERE s.backend_id=$1 AND s.org_id=p.org_id AND s.workspace_id=p.workspace_id
                      AND s.source=p.harness AND s.session_id=coalesce(p.canonical_session_id,p.session_id))))
           ORDER BY p.manifest_key LIMIT $2`,
          [backendId, limit, `${likeEscape(keyPrefix)}/%`, cursor, tenant.orgId, tenant.workspaceId, indexInPostgres],
        );
        const rows = pageRows.rows;
        if (rows.length === 0) break;
        let last: string | null = null;
        for (const { manifest_key } of rows) {
          if (!manifest_key) continue;
          last = manifest_key;
          sent += 1;
          await send(reconcileBody(manifest_key));
        }
        if (rows.length < limit) break;
        // A null key can never advance the cursor; without a non-null key the
        // next page would repeat this one, so stop instead of looping.
        if (last === null) break;
        cursor = last;
        if (page + 1 >= MAX_TOMBSTONE_PAGES) {
          capped = true;
          break;
        }
      }
      return { retired: Number(retired.rows[0]?.n ?? 0), sent, capped, cursor };
    });
    if (out.retired > 0) log.info("pipeline consumer tombstone residue retired", { retired: out.retired });
    tombstoned += out.sent;
    if (out.capped) {
      overflow = true;
      // The tombstone cursor is tick-local by design: next tick restarts the
      // listing from scratch (bounded and idempotent) instead of resuming.
      log.warn("pipeline consumer tombstone backlog overflow; restarts from scratch next tick", { cursor: out.cursor, tombstoned });
    }
  }
  return { tombstoned, overflow };
}

/** Consecutive failing ticks before the process exits non-zero (visible restart, not silent stall). */
export const MAX_CONSECUTIVE_TICK_FAILURES = 5;

/** Consecutive-failure accounting: reset on success, increment on failure. */
export function nextFailureCount(previous: number, failed: boolean): number {
  return failed ? previous + 1 : 0;
}

/** Fail-closed startup gate: the owner bootstrap must have created the writer's tables. */
/**
 * The search tables must carry exactly the tenant gate before the tick
 * runs: the composed ensureSchema provisions forced tenant_only on both,
 * and a writer policy or a permissive TO PUBLIC policy would widen the
 * tenant the GUCs bind. The writer reads this catalog view with only its
 * table grants; an invisible or drifted gate refuses boot rather than
 * ticking unscoped.
 */
export async function assertSearchTenantGate(db: SqlExecutor): Promise<void> {
  for (const table of ["search_index.transcript_events", "search_index.projection_state"]) {
    const [schema, name] = table.split(".");
    // pg_policies renders what pg_policy stores raw: FOR ALL shows as ALL
    // (not *), TO PUBLIC as {public} (not {0}), and permissive as text.
    // Map all three onto the TenantPolicyRow shape before the exact check.
    const { rows } = await db.query<{ name: string; command: string; roles: string; permissive: string; qual: string | null; check: string | null }>(
      `SELECT policyname AS name, cmd AS command, roles::text AS roles, permissive::text AS permissive, qual, with_check AS "check"
       FROM pg_policies WHERE schemaname = $1 AND tablename = $2`,
      [schema, name],
    );
    const shaped: TenantPolicyRow[] = rows.map((r) => ({
      name: r.name,
      command: r.command === "ALL" ? "*" : r.command,
      roles: r.roles === "{public}" ? "{0}" : r.roles,
      permissive: r.permissive === "PERMISSIVE",
      qual: r.qual,
      check: r.check,
    }));
    if (shaped.length !== 1 || !isTenantOnlyPolicy(shaped[0]!))
      throw new Error(`pipeline consumer: search tenant gate missing on ${table}; refusing to tick unscoped`);
    // The policy shape alone does not prove the gate is active: RLS can be
    // disabled (or left non-forced so the table owner bypasses it) while the
    // policy row sits in the catalog. Refuse unless row security is enabled
    // and forced.
    const { rows: flags } = await db.query<{ rls: boolean; force: boolean }>(
      `SELECT c.relrowsecurity AS rls, c.relforcerowsecurity AS force
       FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1 AND c.relname = $2`,
      [schema, name],
    );
    if (flags.length !== 1 || !flags[0]!.rls || !flags[0]!.force)
      throw new Error(`pipeline consumer: row security not enforced on ${table}; refusing to tick unscoped`);
  }
}

/**
 * The staged reconcile on (explicitly or by default): the 062110 writers must exist, and with output facts
 * the 062140 writers too, or startup fails naming the migration, checked now rather than on the first
 * large scope. Off: no query.
 */
export async function assertStagedStartupSchema(db: SqlExecutor, staged: unknown, outputFacts: boolean): Promise<void> {
  if (!staged) return;
  await assertStagedReconcileSchema(db);
  if (outputFacts) await assertStagedOutputFactsSchema(db);
}

export async function assertServiceSchema(db: SqlExecutor): Promise<void> {
  for (const table of ["sessions.search_consumer_pending", "sessions.search_consumer_progress"]) {
    const { rows } = await db.query<{ present: boolean }>(`SELECT to_regclass($1) IS NOT NULL AS present`, [table]);
    if (!rows[0]?.present)
      throw new Error(
        `pipeline consumer: ${table} is missing; run SERVICE=session-pipeline-consumer-bootstrap first`,
      );
  }
}

/**
 * The dedicated writer login this gate admits.
 */
export const CONSUMER_RUNTIME_ROLE = "search_consumer_runtime";

/**
 * The Deployment must hold the dedicated writer URL: an owner, superuser or
 * reader session_user fails closed here, before any read or write. Exported
 * so the refusal runs against real Postgres in tests.
 */
/**
 * Self-host writer admission. Tenant isolation on the search tables is
 * forced row-level security (bulls96_read.* settings, `tenant_only`), which
 * a superuser or BYPASSRLS login skips without any error: every tenant's
 * rows would become visible. Refuse such a login at startup rather than
 * tick with isolation resting on WHERE clauses alone, and refuse any
 * attribute or membership drift off the pinned role shape. Any failure to
 * read the role (no row, a query error) also refuses. Mirrors #330's
 * assertReaderRole, plus the writer's pinned attributes.
 *
 * The authenticated-identity core is the shared ingest login assertion
 * (src/session-ingest/ingest-login.ts): session_user and current_user name
 * the writer, no SET ROLE is active, this backend's pg_stat_activity usename
 * names the writer (refusing a superuser's SET SESSION AUTHORIZATION spoof),
 * and on PG16+ system_user carries a method-prefixed writer identity
 * (refusing trust auth, which proves no authenticated identity). Refusals
 * name the failed property only, never a value.
 */
export async function assertRuntimeIdentity(db: SqlExecutor): Promise<void> {
  const refusal = await ingestLoginIdentity(
    (text) => db.query<Record<string, unknown>>(text).then((r) => ({ rows: r.rows })),
    CONSUMER_RUNTIME_ROLE,
  );
  if (refusal !== null) throw new Error(consumerLoginRefusalMessage(refusal));
  const { rows } = await db.query<{ super: unknown; bypass: unknown; createdb: unknown; createrole: unknown; replication: unknown; inherit: unknown }>(
    `SELECT r.rolsuper AS super, r.rolbypassrls AS bypass,
       r.rolcreatedb AS createdb, r.rolcreaterole AS createrole,
       r.rolreplication AS replication, r.rolinherit AS inherit
     FROM pg_roles r WHERE r.rolname = current_user`,
  );
  const me = rows[0];
  if (rows.length !== 1 || !me) throw new Error("pipeline consumer: cannot determine session_user");
  const who = JSON.stringify(CONSUMER_RUNTIME_ROLE);
  if (me.super !== false) throw new Error(`pipeline consumer: refusing to run as SUPERUSER ${who}`);
  if (me.bypass !== false) throw new Error(`pipeline consumer: refusing to run as BYPASSRLS ${who}`);
  if (me.createdb !== false || me.createrole !== false || me.replication !== false || me.inherit !== false)
    throw new Error(`pipeline consumer: refusing to run with drifted attributes ${who}`);
  // The writer holds its grants directly and must inherit none: any role it
  // is a member of would silently widen it.
  const outgoing = await db.query(
    `SELECT 1 FROM pg_auth_members WHERE member = (SELECT oid FROM pg_roles WHERE rolname = current_user) LIMIT 1`,
  );
  if (outgoing.rows.length > 0) throw new Error(`pipeline consumer: refusing to run with inherited memberships ${who}`);
  // The other direction tolerates exactly the owner's unavoidable ADMIN
  // creator edge (no INHERIT, no SET): the migration owner creates the role
  // through the bootstrap chain on every platform. Anything else granted to
  // the writer — an INHERIT/SET member, or a member without ADMIN — refuses.
  const version = await db.query<{ v: number }>(`SELECT current_setting('server_version_num')::int AS v`);
  const incoming = await db.query<{ admin: unknown; inherit: unknown; set: unknown }>(
    (version.rows[0]?.v ?? 0) >= 160000
      ? `SELECT a.admin_option AS admin, a.inherit_option AS inherit, a.set_option AS set
           FROM pg_auth_members a WHERE a.roleid = (SELECT oid FROM pg_roles WHERE rolname = current_user)`
      : `SELECT a.admin_option AS admin, false AS inherit, false AS set
           FROM pg_auth_members a WHERE a.roleid = (SELECT oid FROM pg_roles WHERE rolname = current_user)`,
  );
  for (const row of incoming.rows) {
    if (row.admin !== true || row.inherit !== false || row.set !== false)
      throw new Error(`pipeline consumer: refusing to run with a non-creator membership grant ${who}`);
  }
}

/**
 * Names the failed login property only, never a role name, URL or
 * credential. Exported so tests pin the refusal taxonomy.
 */
export function consumerLoginRefusalMessage(refusal: IngestLoginIdentityRefusal): string {
  switch (refusal) {
    case "login_unreadable":
      return "pipeline consumer: cannot determine session_user";
    case "session_user":
      return `pipeline consumer: refusing to run as a foreign session_user; use the ${CONSUMER_RUNTIME_ROLE} URL`;
    case "current_user":
      return `pipeline consumer: refusing to run with a foreign current_user; use the ${CONSUMER_RUNTIME_ROLE} URL`;
    case "set_role":
      return "pipeline consumer: refusing to run with SET ROLE active";
    case "backend_user":
      return "pipeline consumer: refusing to run with a foreign authenticated backend identity";
    case "system_user":
      return "pipeline consumer: refusing to run without a password-authenticated identity";
  }
}

/**
 * Startup options (?options=) can smuggle session GUCs such as role=... past
 * authentication, so the login the identity gate sees is not the login that
 * was authenticated. Refusing the parameter in the configured URL closes the
 * URL half of the class.
 */
export function refuseStartupOptions(url: string): void {
  if (new URL(url).searchParams.has("options"))
    throw new Error("pipeline consumer: refusing a database URL with startup options");
}

/**
 * The consumer's runWorker shape. It claims no stage and reads the Locker only through its own
 * buildLockerStore (lockerStore() below), never the vendored rawStoreFromEnv, so `ownLocker` admits
 * LOCKER_PROVIDER=fs|azure on self-host (worker.ts workerBindings). Exported for tests.
 */
export const CONSUMER_WORKER: Pick<WorkerOptions, "service" | "searchBackends" | "stages" | "ownLocker"> = {
  service: "session-pipeline-consumer",
  // consumerServiceConfig admits exactly these two for the writer.
  searchBackends: ["postgres", "opensearch"],
  stages: [],
  ownLocker: true,
};

/**
 * D2 (search-index.ts SearchIndexDeps.lagComplete): the pointers moved under a pass that completed for what it read.
 * Proves, in the pass's transaction, that they only appended plain inserts since (lag-certify.ts proveAppend), then
 * records the pass complete at the read epoch and certified for the current one (postgres-search-state.ts
 * recordLagged, guarded on the epoch and pointers it proved). Anything else: false, and the pass is incomplete as before.
 */
/** D2's proof read budget, inside the pass's transaction (the certify lane, outside any, has LAG_CERTIFY_MAX_READ_MS). */
export const LAG_COMPLETE_MAX_READ_MS = 10_000;

export function lagCompleteFor(
  recordLagged: NonNullable<ReturnType<typeof postgresSearchState>["recordLagged"]>,
  io: Pick<LagCertifyIo, "manifest" | "records" | "maxNewBytes" | "maxReadMs" | "now">,
): NonNullable<SearchIndexDeps["lagComplete"]> {
  return async (tx, pass) => {
    // In the pass's transaction: the proof itself never throws (proveAppend fails closed); the reads around it are SQL
    // on this transaction, whose failure is the pass's own.
    const now = await lagSides(tx, pass.scope, pass.canonicalId);
    if (!(BigInt(now.epoch) > BigInt(pass.readEpoch))) return false;
    // Two reads collapsing onto one pointer key is no map of what the pass read: no proof (siblings_changed).
    const read = readSources(pass.read);
    const proof: AppendProof = read ? await proveAppend(pass.scope, { canonicalId: pass.canonicalId, sources: read }, { canonicalId: pass.canonicalId, sources: now.sources }, io)
      : { ok: false, reason: "siblings_changed" };
    // Ids and codes only.
    const ids = { org_id: pass.scope.orgId, workspace_id: pass.scope.workspaceId, harness: pass.scope.harness, session_id: pass.scope.sessionId };
    if (!proof.ok) { log.info("search index lag complete refused", { stage: "search-index", ...ids, reason: proof.reason }); return false; }
    if (!read) return false;
    const written = await recordLagged(tx, pass.scope, { revision: pass.revision, rows: pass.rows, at: pass.at, canonicalSessionId: pass.canonicalId },
      { epoch: pass.readEpoch, sources: read }, { epoch: now.epoch, sources: now.sources });
    log.info(written ? "search index lag complete" : "search index lag complete refused",
      { stage: "search-index", ...ids, epoch: now.epoch, ...(written ? { chunk_count: proof.newChunks, count: proof.records } : { reason: "epoch_moved" }) });
    return written;
  };
}

/**
 * The live pointers of a canonical session and its directory epoch, in ONE statement, so a pointer change shows in
 * both or in neither. Keyed by pointer identity (manifest key, lag-certify.ts PointerSources), never by machine: one
 * machine can hold several live pointers of one canonical session. It fails closed (empty sources, which no proof
 * accepts: siblings_changed) when a pointer has no digest, when two pointers would collapse onto one key, or when
 * the directory row is missing or soft-deleted (as writeDirectoryEvents' live CTE requires d.deleted_at IS NULL).
 */
export async function lagSides(q: Pick<SqlExecutor, "query">, scope: { orgId: string; workspaceId: string; harness: string }, canonicalId: string): Promise<{ epoch: string; sources: PointerSources }> {
  const { rows } = await q.query<{ manifest_key: string; sha: string | null; epoch: string; live: boolean }>(
    `SELECT p.manifest_key, encode(p.content_sha256,'hex') AS sha,
            coalesce(d.event_projection_epoch, 0)::text AS epoch, (d.session_id IS NOT NULL AND d.deleted_at IS NULL) AS live
       FROM sessions.session_index p
       LEFT JOIN sessions.session_directory d ON d.org_id=$1 AND d.workspace_id=$2 AND d.harness=$3 AND d.session_id=$4
      WHERE p.org_id=$1 AND p.workspace_id=$2 AND p.harness=$3 AND coalesce(p.canonical_session_id,p.session_id)=$4 AND p.deleted_at IS NULL`,
    [scope.orgId, scope.workspaceId, scope.harness, canonicalId]);
  const sources: PointerSources = {};
  for (const r of rows) if (r.sha) sources[r.manifest_key] = [r.manifest_key, r.sha];
  const proved = rows.every((r) => r.sha && r.live) && Object.keys(sources).length === rows.length;
  return { epoch: rows[0]?.epoch ?? "0", sources: proved ? sources : {} };
}

/**
 * SEARCH_INDEX_LAG_CERTIFY: lag-certify.ts's reads and write against HoopDb and the object store. The snapshot reads
 * the live pointers and the directory epoch in ONE statement, so a pointer change either shows in both or in neither;
 * the certificate's UPDATE then lands only while that epoch is current.
 */
export function lagCertifyIo(
  db: SqlExecutor,
  state: Required<Pick<ReturnType<typeof postgresSearchState>, "lastComplete" | "certify">>,
  tenant: TenantRunner,
  deps: { reader: SearchIndexDeps["reader"]; store: SearchIndexDeps["store"]; prefixFor: (orgId: string) => string; maximum?: number; maxNewBytes?: number },
): LagCertifyIo {
  return {
    async snapshot(manifestKey) {
      const head = await db.query<{ org_id: string; workspace_id: string; harness: string; session_id: string; canonical: string }>(
        `SELECT org_id, workspace_id, harness, session_id, coalesce(canonical_session_id, session_id) AS canonical
           FROM sessions.session_index WHERE manifest_key=$1 AND deleted_at IS NULL LIMIT 1`, [manifestKey]);
      const h = head.rows[0];
      if (!h) return null;
      const scope: LagScope = { orgId: h.org_id, workspaceId: h.workspace_id, harness: h.harness, sessionId: h.session_id };
      const now = await lagSides(db, scope, h.canonical);
      const last = await tenant(h.org_id, h.workspace_id, (tx) => state.lastComplete(tx, scope));
      return { scope, canonicalId: h.canonical, epoch: now.epoch, sources: now.sources, last };
    },
    async manifest(key) { return (await deps.reader.read(key))?.manifest ?? null; },
    records(manifest, chunks, scope) {
      return streamManifestRecords({ ...manifest, raw: { ...manifest.raw, chunks } }, deps.store, deps.prefixFor(scope.orgId), defaultDecompress,
        Number.POSITIVE_INFINITY, deps.maximum);
    },
    certify: (scope, lastEpoch, epoch, sources) => tenant(scope.orgId, scope.workspaceId, (tx) => state.certify(tx, scope, lastEpoch, epoch, sources)),
    ...(deps.maxNewBytes !== undefined ? { maxNewBytes: deps.maxNewBytes } : {}),
  };
}

/**
 * SEARCH_INDEX_LAG_CERTIFY at startup: true when the certify lane and D2 run (the search lanes active, no output
 * facts). The writer's search state gets the flag whenever it is set (writerSearchEnv, composed before streaming is
 * settled), so its record() writes the lag-safe columns even while certification is inactive: the schema check runs
 * whenever the flag is set, active or not, so a missing bootstrap refuses startup instead of failing every pass.
 */
export async function lagCertifyStartup(db: Pick<SqlExecutor, "query">, config: { lagCertify: boolean; outputFacts: boolean }, lanes: boolean, schema: string): Promise<boolean> {
  if (!config.lagCertify) return false;
  await assertLagCertifySchema(db, schema);
  return lanes && !config.outputFacts;
}

/** What composeSearchLanes builds: the manifest-advance lanes, and the search deps and handoff the scheduled tick uses. */
export interface SearchLanes {
  pointerLane: AdvanceLane;
  searchLane: AdvanceLane;
  /** CONSUMER_SEARCH_LANES only. */
  largeLane?: AdvanceLane;
  /** SEARCH_INDEX_LAG_CERTIFY only. */
  certifyLane?: AdvanceLane;
  /** The search deps for every pass outside the large-scope lane. */
  fitted: SearchIndexDeps;
  handoff: Pick<ConsumerDeps, "largeHandoff">;
  /** CONSUMER_SEARCH_LANES only: where a busy scope goes (the large lane), for the lanes and the tick's requeue. */
  busy?: (key: string) => void;
}

/**
 * The manifest-advance lanes (shared/manifest-advance.ts) and, with `lanes` (CONSUMER_SEARCH_LANES with streaming on;
 * without streaming no scope streams, so there is nothing to split), the large-scope lane.
 *
 * - pointerLane: a hinted key's pointer stage, then the key is hinted to searchLane.
 * - searchLane: the key's search pass.
 * - largeLane: a scope that would stream or stage runs only here, one at a time, oldest hint first. Everywhere else
 *   (searchLane and the tick, through `fitted`) a pass finds the stream slot already taken, so such a scope answers
 *   `deferred` with nothing written and is handed here (consumer.ts largeHandoff). A small session then never waits
 *   behind a large one, in the tick or in a lane.
 *
 * With `lanes`, a busy scope (another pass holds it, most often the large lane's own long pass) is hinted to the large
 * lane (`busy`), which runs it after the pass holding it: never a busy row or dead letter in the tick, never a retry
 * loop in the search lane. Without, the lanes leave it to the tick as before. `run` is a test seam (default
 * processBatch).
 */
export function composeSearchLanes(
  deps: { pointer: PointerDeps; search: SearchIndexDeps; lanes: boolean; certify?: (key: string) => Promise<void> },
  run: typeof processBatch = processBatch,
): SearchLanes {
  const { pointer, search, lanes } = deps;
  // SEARCH_INDEX_LAG_CERTIFY: every scope handed to the large lane is first certified (lag-certify.ts) in its own lane,
  // seconds against the large pass's minutes, so it reads as lagging rather than vanishing while it waits.
  const certifyLane = lanes && deps.certify ? new AdvanceLane(deps.certify, CERTIFY_LANE_PACE) : undefined;
  const pass = async (key: string, consumer: Omit<ConsumerDeps, "requeue">, retry?: (key: string) => void) => {
    const requeue = retry ? async (k: string) => { retry(k); } : async () => {};
    const result = await run([{ messageId: "advance", body: reconcileBody(key) }], { ...consumer, requeue });
    if (result.batchItemFailures.length > 0) throw new Error("advance pass failed");
  };
  const largeLane: AdvanceLane | undefined = lanes
    ? new AdvanceLane((key) => pass(key, { pointer, search }, (k) => largeLane!.hint(k)), LARGE_LANE_PACE)
    : undefined;
  const fitted: SearchIndexDeps = lanes ? { ...search, streamSlot: { used: true } } : search;
  const toLarge = largeLane ? (key: string) => { certifyLane?.hint(key); largeLane.hint(key); } : undefined;
  const handoff: Pick<ConsumerDeps, "largeHandoff"> = toLarge ? { largeHandoff: toLarge } : {};
  const busy = toLarge;
  const searchLane: AdvanceLane = new AdvanceLane((key) => pass(key, { pointer, search: fitted, ...handoff }, busy),
    { gapMs: 1_000, duty: 10, restMs: 60_000 });
  const pointerLane = new AdvanceLane(async (key) => { await pass(key, { pointer }); searchLane.hint(key); }, { gapMs: 250, duty: 4, restMs: 5_000 });
  return { pointerLane, searchLane, ...(largeLane ? { largeLane } : {}), ...(certifyLane ? { certifyLane } : {}), fitted, handoff, ...(busy ? { busy } : {}) };
}

/** Long passes that end unfinished for another reason than size before a removal only takes its turn. */
const MAX_LONG_REMOVAL_TRIES = 3;

export interface ServiceTickDeps {
  db: HoopDb;
  config: { backendId: string; keyPrefix: string; lookbackMinutes: number; everyMinutes: number; searchBackend: ConsumerSearchBackend };
  store: FolderStore;
  pointer: PointerDeps;
  search: ConsumerDeps["search"];
  partials: Parameters<typeof collectFreshnessSend>[3];
  tenantRunner: TenantRunner;
  /** CONSUMER_SEARCH_LANES (composeSearchLanes): a large scope, a busy one and a moved pointer go to the large lane. */
  lanes?: { handoff: Pick<ConsumerDeps, "largeHandoff">; busy: (key: string) => void };
  /** Default Date.now. */
  now?: () => number;
}

/**
 * One poll of the service, without its schedule and failure counter (serve). In order:
 *
 * 1. Find work: due retries, the quick passes and a slice of the sweep (discovery.ts), within half the cadence.
 * 2. Queue every stale session as a waiting row; send tombstones that owe a removal straight on.
 * 3. Run what was found: all pointers, then search passes until the deadline. While older work waits, no pass of what
 *    was found starts after half of the time. What does not fit waits.
 *    A removal in a session too large to read whole gets one long pass out of turn, one such pass per tick, then waits too.
 * 4. Record the outcome, then how far the sweep came.
 * 5. Run waiting rows, oldest first, in small chunks until the deadline. A pass is never cut off, so what was found can
 *    run far past its half, and past the deadline. The waiting rows then still get as long as it took, at most half the
 *    cadence, and the tick ends later: one large session that is due on every tick slows the backlog, never stops it.
 *
 * Throws what a batch threw, after everything it knows is recorded.
 */
export function createServiceTick(deps: ServiceTickDeps): () => Promise<ConsumerTickSummary & { waitingRun: number }> {
  const { db, config, store, pointer, search, tenantRunner, lanes } = deps;
  const clock = deps.now ?? Date.now;
  const { backendId, keyPrefix, lookbackMinutes } = config;
  const everyMs = config.everyMinutes * 60_000;
  const lookbackMs = lookbackMinutes * 60_000;
  let activeSweep: ActiveReconcileSweep | undefined;
  let turn = 0;
  let round: string | undefined;
  // What the quick passes already handed over: a revision the pointer stage ignores or cannot settle would otherwise
  // be offered on every tick. Lost on a restart, which costs one more offer; the sweep does not use it.
  const offered = new Map<string, string>();
  const removed = new Set<string>();
  // Removals in sessions too large to read whole: the long passes each has had here (consumer.ts SearchBudget.large).
  // The removal stays owed all the same. Lost on a restart, which costs each one more pass at once, one per tick.
  const longRemovals = new Map<string, { scope: SessionScope; tries: number; told: boolean }>();

  /**
   * The quick passes, as queue bodies. Neither one's failure is the tick's, or the other's. The sweep finds new and
   * changed manifests too, later; a deletion only the pointer check finds, so it waits for a tick where that works.
   */
  const quickPasses = async (since: Date, startedAt: number, deferred: ReadonlySet<string>): Promise<{ bodies: string[]; found: ListedManifest[] }> => {
    const listingMs = Math.min(RECONCILE_DEADLINE_MS, everyMs / 2);
    const found = new Map<string, ListedManifest>();
    const gone: string[] = [];
    let listed = 0, checked = 0;
    try {
      const recent = await recentSessions({ store, db, keyPrefix, since, now: clock, deadline: startedAt + listingMs / 4, turn: turn++ });
      listed = recent.listings;
      for (const m of recent.manifests) found.set(m.key, m);
    } catch (error) {
      log.warn("pipeline consumer recent-day pass failed; the sweep covers it", { ...errorFields(error) });
    }
    try {
      const pointers = await checkPointers({ store, db, keyPrefix, now: clock, deadline: clock() + listingMs / 4, ...(round === undefined ? {} : { after: round }) });
      round = pointers.after;
      checked = pointers.checked;
      for (const m of pointers.changed) found.set(m.key, m);
      gone.push(...pointers.gone.filter((key) => !deferred.has(key)));
    } catch (error) {
      log.warn("pipeline consumer pointer check failed; the next tick repeats it, and deletions wait for it", { ...errorFields(error) });
    }
    log.info("pipeline consumer quick passes", { listed, skipped: checked, count: found.size, deleted: gone.length, duration_ms: clock() - startedAt });
    const known = await loadPendingMap(db, backendId, [...found.keys()]);
    const fresh = [...found.values()].filter((m) =>
      offered.get(m.key) !== (m.etag ?? "")
      // A row for this very revision has its own schedule: a retry in its backoff, a turn in the queue, or dead.
      && !(known.has(m.key) && known.get(m.key)!.etag === (m.etag ?? null)));
    for (const key of gone) offered.delete(key);
    return { bodies: [...gone.map((key) => reconcileBody(key)), ...fresh.map((m) => reconcileBody(m.key, m.etag, m.version))], found: fresh };
  };

  /** processBatch as the tick's consume step, under a search deadline. */
  const consume = (deadline: (startedAt: number) => number, tombstones: ReadonlyMap<string, boolean>, requeued: string[], waiting = false): ConsumerTickIo["consume"] =>
    async (records) => {
      const left: (readonly string[])[] = [];
      const completed: SessionScope[] = [];
      const response = await processBatch(records, {
        pointer,
        search,
        searchBudget: {
          deadline,
          tombstones,
          defer: (messageIds) => { left.push(messageIds); },
          live: (key) => { removed.delete(key); longRemovals.delete(key); },
          large: {
            first: !waiting,
            // No deleted manifest: a moved one, or one uploaded again since it was listed.
            tries: (keys) => (!keys.length ? 0 : Math.min(...keys.map((key) => (removed.has(key) ? Infinity : longRemovals.get(key)?.tries ?? 0)))),
            unfinished: (scope, keys, refused) => {
              for (const key of keys) {
                const held = longRemovals.get(key), tries = (held?.tries ?? 0) + 1;
                longRemovals.set(key, { scope, tries: refused || tries >= MAX_LONG_REMOVAL_TRIES ? Infinity : tries, told: held?.told ?? false });
              }
            },
          },
          completed: (scope, keys) => {
            completed.push(scope);
            for (const key of keys) {
              removed.add(key);
              longRemovals.delete(key);
            }
          },
          now: clock,
        },
        ...lanes?.handoff,
        // The hosted requeue body (s3-events.ts requeueBody); runConsumerTick reads only its key and
        // parks the consumed body when it has one, so the carried telemetry rarely survives here.
        // With lanes a busy scope (or a moved pointer) goes to the large lane, which runs it after the
        // pass holding it; it stays owing (partial) meanwhile, so a dropped hint is re-sent next tick.
        requeue: lanes
          ? async (key) => { lanes.busy(key); }
          : async (key, time, noUploads) => {
            requeued.push(requeueBody(key, time, noUploads));
          },
      });
      return { ...response, deferred: left, completed };
    };

  return async () => {
    const now = clock();
    const mark = await loadHighWaterMark(db, backendId);
    // An interrupted sweep resumes its own fixed since/window instead of
    // restarting: the stored position is only reused while the window AND the
    // key prefix match, so a config change restarts the listing from scratch
    // instead of skipping keys in a new namespace.
    const stored = resumeSweep(await loadReconcileCursor(db, backendId), lookbackMinutes, keyPrefix);
    const position = stored?.position ?? null;
    const since = stored?.since ?? computeSince(now, lookbackMs, mark);
    const startedAt = reconcileSweepStartedAt(position, activeSweep, new Date(now));
    const due = await loadPendingDue(db, backendId, MAX_PENDING_ROWS, new Date(now), 0);
    // Freshness and tombstone re-sends skip keys still inside their
    // backoff: without the gate every tick re-sent a failing key and
    // next_at never slowed the retry loop.
    const deferred = await loadPendingDeferred(db, backendId, new Date(now));
    // Dead letters stay dead unless a NEW etag/version arrives (a genuinely
    // new revision revives the key; the same revision never resurrects,
    // and an etag-less body never revives at all).
    const dedupe = makeDedupe(db, backendId);
    let found: ListedManifest[] = [];
    let tombstones: ReadonlyMap<string, boolean> = new Map();
    let backlog = false;
    let deadline = 0;
    let searchFrom = 0;
    let staleError: { error: unknown } | undefined;
    const requeued: string[] = [];
    const summary = await runConsumerTick(
      {
        reconcile: async (send, _since) => {
          for (const row of due) await send(reconcileBody(row.manifestKey, row.manifestEtag, row.manifestVersion));
          const quick = await quickPasses(since, clock(), deferred);
          found = quick.found;
          for (const body of quick.bodies) await send(body);
          const link = await sweepSessions({
            store, db, keyPrefix, send, since, now: clock,
            deadlineMs: Math.min(RECONCILE_DEADLINE_MS, everyMs / 2) - (clock() - now),
            ...(position === null ? {} : { cursor: position.cursor }),
          });
          return { ...link, enqueued: link.enqueued + due.length + quick.bodies.length };
        },
        checkFreshness: async (send) => {
          const waiting = await loadPendingWaiting(db, backendId);
          const collected = await collectFreshnessSend(
            db, backendId, keyPrefix, deps.partials, tenantRunner, MAX_PENDING_ROWS, deferred, send, config.searchBackend === "postgres", waiting,
            { queue: (scopes) => storeDeferred(db, backendId, scopes, new Date(clock())), removed, staleFailed: (error) => { staleError = { error }; } },
          );
          tombstones = collected.tombstones;
          for (const key of removed) if (!tombstones.has(key)) removed.delete(key);
          let unfinished = 0;
          for (const [key, held] of longRemovals) {
            if (!tombstones.has(key)) longRemovals.delete(key);
            else if (held.tries === Infinity) {
              unfinished += 1;
              if (!held.told) log.warn("pipeline consumer removal unfinished: a deleted machine's rows may still be indexed", {
                stage: "search-index", org_id: held.scope.orgId, workspace_id: held.scope.workspaceId, harness: held.scope.harness, session_id: held.scope.sessionId });
              held.told = true;
            }
          }
          if (unfinished) log.info("pipeline consumer removals unfinished, taking turns in the queue", { count: unfinished });
          backlog = collected.stale > 0;
          if (collected.deferredSkipped) log.info("pipeline consumer tick defers backoff retries", { deferredSkipped: collected.deferredSkipped });
          return { stale: collected.stale, tombstoned: collected.tombstoned, overflow: collected.overflow };
        },
        dedupe,
        consume: (records) => consume((searchStart) => {
          searchFrom = searchStart;
          deadline = searchDeadline(now, searchStart, everyMs);
          return backlog ? searchStart + (deadline - searchStart) / 2 : deadline;
        }, tombstones, requeued)(records),
        pending: [],
        requeued,
        now: () => now,
        ...(lanes ? { staleDoesNotBlock: true } : {}),
      },
      since,
    );
    await storeTickOutcome(db, backendId, summary, clock());
    if (offered.size + found.length > MAX_DEFERRED_KEYS) offered.clear();
    for (const m of found) offered.set(m.key, m.etag ?? "");
    const namespace = sweepNamespace(keyPrefix);
    await storeConsumerProgress(db, backendId, summary, { since, lookbackMinutes, keyPrefix: namespace, at: new Date(now), startedAt });
    // Set only after successful progress persistence. A restart or a foreign
    // checkpoint falls back conservatively until that sweep completes.
    activeSweep = !summary.listingComplete && summary.nextCursor !== undefined
      ? { cursor: summary.nextCursor, since, lookbackMinutes, keyPrefix: namespace, startedAt }
      : undefined;
    // Attempts are persisted above, so rethrowing still converges: the
    // failure counter in serve counts this tick, and five in a row exit.
    if (summary.batchError !== undefined) throw summary.batchError;
    // The same for a stale list that could not be read: the removals and what was found had their passes first.
    if (staleError !== undefined) throw (staleError as { error: unknown }).error;

    deadline = Math.max(deadline, clock() + Math.min(clock() - searchFrom, everyMs / 2));
    let waitingRun = 0;
    for (;;) {
      const rows = await loadPendingDue(db, backendId, 0, new Date(clock()), WAITING_CHUNK_ROWS);
      if (!rows.length) break;
      const again: string[] = [];
      const chunk = await runConsumerTick(
        {
          reconcile: async (send) => {
            for (const row of rows) await send(reconcileBody(row.manifestKey, row.manifestEtag, row.manifestVersion));
            return { enqueued: rows.length, complete: true };
          },
          checkFreshness: async () => ({ stale: 0, tombstoned: 0, overflow: false }),
          consume: consume(() => deadline, new Map(), again, true),
          pending: [],
          requeued: again,
          now: clock,
        },
        since,
      );
      await storeTickOutcome(db, backendId, chunk, clock());
      waitingRun += rows.length - chunk.deferredScopes.flat().length;
      if (chunk.batchError !== undefined) throw chunk.batchError;
      if (chunk.deferredScopes.length || clock() >= deadline) break;
    }
    return { ...summary, waitingRun };
  };
}

/**
 * The environment half of startup-option smuggling lives with pool creation
 * (refuseEnvOptions in lambda.ts): serve() calls it here so a set PGOPTIONS
 * fails loudly at startup, while the pool pin shadows the environment
 * structurally. PGlite never reads this variable.
 */

export async function serve(env: NodeJS.ProcessEnv = process.env): Promise<never> {
  const maximum = readerMaxRuleset(env);
  const config = consumerServiceConfig(env);
  if (!config.enabled) {
    // Dormant but observable, like the read API: no database, no polling, a
    // plain health endpoint only. /healthz answers 200 so the process is not
    // restart-looped by a tick clock; everything else is 503 (including
    // /readyz) so a misconfigured deployment stays out of rotation.
    // The chart does not deploy this SERVICE while dormant.
    const port = integer("WORKER_HEALTH_PORT", 8081);
    const server = createServer((req, res) => {
      if (req.url === "/healthz") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true, dormant: true, service: "session-pipeline-consumer" }));
        return;
      }
      res.writeHead(503, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: false, dormant: true }));
    });
    server.listen(port, "0.0.0.0", () => log.info("pipeline consumer dormant", { service: "session-pipeline-consumer", port }));
    await new Promise(() => {});
    throw new Error("unreachable");
  }
  // Enabled only (dormant reads nothing else), and before any connection opens:
  // a malformed or out-of-range SEARCH_INDEX_MAX_* fails startup. All unset is {}
  // and the search deps below carry no `limits`, exactly as before.
  const searchLimits = searchIndexLimitsFromEnv(env);
  // SEARCH_INDEX_STREAMING_ENABLED, default on (off by default with
  // RELAYHISTORY_SELFHOST_OUTPUT_FACTS=true, logged, and an explicit "true" with it fails
  // startup, unless the staged reconcile is on, which stages the facts): the streaming reconcile for a scope past the whole-read bound, within
  // SEARCH_INDEX_STREAM_MAX_READ_* (search-index.ts searchIndexStreamStartup). Off returns
  // undefined and the search deps carry no `stream`.
  const { stream: resolvedStream, notice: streamNotice } = searchIndexStreamStartup(env, searchLimits, config.outputFacts);
  let searchStream = resolvedStream;
  if (streamNotice) log[streamNotice.level](streamNotice.message, { service: "session-pipeline-consumer", ...streamNotice.fields });
  // SEARCH_INDEX_STAGED_RECONCILE_ENABLED, default on since Phase 3 slice 4 (search-index.ts
  // searchIndexStagedState / searchIndexStagedStartup): on unless "false", or unset with streaming
  // "false"; "true" needs streaming on; with output facts on, they are staged by the run's hooks
  // (migration 20261105062140). Off stages nothing (explicit "false" logs nothing either), and the
  // search deps carry no `staged`.
  const stagedStart = searchIndexStagedStartup(env, searchStream, config.outputFacts);
  if (stagedStart.notice) log[stagedStart.notice.level](stagedStart.notice.message, { service: "session-pipeline-consumer", ...stagedStart.notice.fields });
  let searchStaged = stagedStart.staged;
  // Dormant never opens a database, so smuggled startup options there are
  // inert; the live path below refuses both halves before any pool is created.
  refuseStartupOptions(config.secret.hoopdb_url);
  refuseEnvOptions(env);
  // runWorker opens its own pool from HOOPDB_URL for the live gates: it must
  // be the same identity that writes, never a second role or database.
  if (env.HOOPDB_URL && env.HOOPDB_URL !== config.secret.hoopdb_url)
    throw new Error("pipeline consumer: HOOPDB_URL must match the consumer secret hoopdb_url");
  env.HOOPDB_URL ??= config.secret.hoopdb_url;

  const expected = await expectedSchema();
  const tls = postgresTlsOptions();
  // The scheduled tick uses up to 4; each of the two advance lanes below runs one key at a time beside it.
  const db = supabasePool(config.secret.hoopdb_url, 12, tls);
  await assertRuntimeIdentity(db);
  await assertServiceSchema(db);
  await assertSearchTenantGate(db);
  const composition = writerComposition(config.backendId, config.floorMs, config.searchBackend, env);
  const writerSql = writerTransactionSql(db);
  const tenantRunner = writerTenantRunner(db);
  const binding = composeSearchService(
    composition,
    {
      env: writerSearchEnv(config, env),
      sql: writerSql.sql,
      secrets: searchSecret(config.secret.search),
    },
    "writer",
    tenantRunner,
  );

  // The staged reconcile walks the index in keyset pages: explicitly on refuses an index without
  // them now (not on the first scope); by default the staged reconcile is then off.
  const stagedIndexed = searchIndexStagedForIndex(stagedStart, binding.index, config.outputFacts);
  if (stagedIndexed.notice) log[stagedIndexed.notice.level](stagedIndexed.notice.message, { service: "session-pipeline-consumer", ...stagedIndexed.notice.fields });
  searchStaged = stagedIndexed.staged;
  // Without the staged run, output facts hold streaming off again, as with the flag off.
  if (stagedIndexed.streamOff) {
    searchStream = undefined;
    log[stagedIndexed.streamOff.level](stagedIndexed.streamOff.message, { service: "session-pipeline-consumer", ...stagedIndexed.streamOff.fields });
  }
  // After the binding: only the staged deps that will run need their migrations.
  await assertStagedStartupSchema(db, searchStaged, config.outputFacts);
  // A healthy start clears a stale UNHEALTHY marker from an earlier crash
  // loop; without this the marker is sticky across restarts.
  clearUnhealthyFile(config.unhealthyFile);
  const raw = lockerStore();
  const reader = lockerManifestReader();
  const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: config.keyPrefix };
  const lock: ScopeLock = (scope, work) =>
    transaction(db, async (tx) => {
      await tx.query("SET LOCAL lock_timeout = '30s'");
      await tx.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [scopeLockKey(scope)]);
      return work();
    });
  const pointer: PointerDeps = {
    db,
    lock,
    reader,
    exists: async (key) => (await raw.store.head(objectKey(key))) !== undefined,
    orgs: prefixOrgResolver,
    allowPrefix: (prefix, orgId) => prefixAllowed(bindings, prefix, orgId),
    // Terminal consumer: no hosted fanout (config refuses postgres); the
    // publication-authority retry runs the pointer upsert with a real Postgres
    // queue instead, so every managed write INSERTs its fanout stages into
    // sessions.pipeline_jobs (INSERT-only for the writer).
    fanout: droppedFanout,
    publication: {
      schemaGeneration: expected.generation,
      // The managed search wake (migration 20261105062300): explicitly off unless SEARCH_WAKE_ENQUEUE is exactly "1".
      enqueueSearchWake: process.env.SEARCH_WAKE_ENQUEUE === "1",
      transact: (work) =>
        inTransaction(db, async (tx) => {
          await tx.query("SET LOCAL statement_timeout='5s';SET LOCAL lock_timeout='1s'");
          return work(tx);
        }),
    },
    // Default off; on, a sessionless per-origin bucket key (h=_none/s=_origin) is ignored before any lookup.
    ...(config.pointerSkipOriginBucket ? { skipOriginBucket: true as const } : {}),
  };
  // CONSUMER_SEARCH_LANES needs streaming on: without it no scope streams, so there is nothing to split.
  const lanes = config.searchLanes && searchStream !== undefined;
  // SEARCH_INDEX_LAG_CERTIFY (lag-certify.ts): the certify lane beside the large one, and D2 (search-index.ts
  // lagComplete) in every pass. Never with output facts: their state is not part of the proof.
  let certify: ((key: string) => Promise<void>) | undefined;
  let lagComplete: SearchIndexDeps["lagComplete"];
  if (await lagCertifyStartup(db, config, lanes, env.SEARCH_INDEX_POSTGRES_SCHEMA || "search_index")) {
    const state = binding.state as ReturnType<typeof postgresSearchState>;
    if (typeof state.lastComplete !== "function" || typeof state.certify !== "function" || typeof state.recordLagged !== "function")
      throw new Error("pipeline consumer: SEARCH_INDEX_LAG_CERTIFY needs the Postgres search state");
    const recordLagged = state.recordLagged.bind(state);
    const io = lagCertifyIo(db, { lastComplete: state.lastComplete.bind(state), certify: state.certify.bind(state) }, tenantRunner,
      { reader, store: raw.store, prefixFor: (orgId) => `${config.keyPrefix}/${orgId}`, maximum });
    certify = async (key) => {
      const out = await certifyLagSafe(key, io);
      // Ids and codes only.
      const ids = out.scope ? { org_id: out.scope.orgId, workspace_id: out.scope.workspaceId, harness: out.scope.harness, session_id: out.scope.sessionId } : {};
      if (out.status === "certified") log.info("search index lag certified", { stage: "search-index", ...ids, epoch: out.epoch, manifests: out.manifests, chunk_count: out.newChunks, count: out.records });
      else log.info("search index lag not certified", { stage: "search-index", ...ids, reason: out.status === "refused" ? out.reason : out.status });
    };
    // Inside the pass's open transaction: a tighter read budget than the certify lane's, well under the
    // keepalive the streamed reader needs against idle-in-transaction timeouts (search-index.ts streamKeepaliveMs).
    lagComplete = lagCompleteFor(recordLagged, { ...io, maxReadMs: LAG_COMPLETE_MAX_READ_MS });
  } else if (config.lagCertify) log.info("pipeline consumer lag certification inactive: needs the search lanes active and no output facts", {});
  const search: ConsumerDeps["search"] = {
    transact: (work) => transaction(db, (tx) => writerSql.run(tx, () => work(tx))),
    reader,
    store: raw.store,
    adapter: binding,
    readerMaxRuleset: maximum,
    prefixFor: (orgId) => `${config.keyPrefix}/${orgId}`,
    ...(Object.keys(searchLimits).length ? { limits: searchLimits } : {}),
    ...(searchStream ? { stream: searchStream } : {}),
    ...(searchStaged ? { staged: config.searchLanes ? { ...searchStaged, cacheSizeRefusals: true } : searchStaged } : {}),
    ...outputFactsDeps(config),
    ...(config.outputFacts && advisorTriggersEnabled(env) ? { markAdvisorDirty: postgresAdvisorDirtyMarker(config.secret.hoopdb_url, tls) } : {}),
    ...(config.originLabels ? { originLabels: true as const } : {}),
    ...(config.searchPreRead ? { preRead: true as const } : {}),
    ...(lagComplete ? { lagComplete } : {}),
  };

  // Sessions ingest has just stored (shared/manifest-advance.ts), indexed now instead of at the next tick. The
  // pointer is cheap and makes a new session readable and live; the search pass re-reads the session, so it is
  // paced by its own cost. A failed or busy pass is left to the tick, which owns retries and dead letters; with
  // CONSUMER_SEARCH_LANES (composeSearchLanes) a busy one goes to the large-scope lane instead.
  if (config.searchLanes && !lanes) log.info("pipeline consumer search lanes inactive: streaming is off, so every scope is indexed where it is found", {});
  const { pointerLane, searchLane, largeLane, certifyLane, fitted, handoff, busy } = composeSearchLanes({ pointer, search, lanes, ...(certify ? { certify } : {}) });
  const advances = listenManifestAdvanced({ connectionString: postgresConnectionString(config.secret.hoopdb_url), ssl: tls, application_name: "96bulls-manifest-advance" },
    new HintSeal(raw.store, config.keyPrefix),
    (key) => { if (key.startsWith(`${config.keyPrefix}/`)) pointerLane.hint(key); });
  // Bounded: a pass cut off by the exit rolls back, and the next tick runs it again.
  const stopAdvances = () => Promise.race([
    Promise.all([advances.close(), pointerLane.close(), searchLane.close(), largeLane?.close(), certifyLane?.close()]), new Promise((resolve) => setTimeout(resolve, 5_000).unref())]);

  if (!raw.store.listFolder) throw new Error("pipeline consumer: the object store cannot list folders");
  const tick = createServiceTick({
    db, config, store: raw.store as FolderStore, pointer, search: fitted, tenantRunner,
    partials: (tenant, after) => binding.state.partials(tenant, { limit: 1000, ...(after === undefined ? {} : { after }) }),
    ...(busy ? { lanes: { handoff, busy } } : {}),
  });

  let lastRun = 0;
  let consecutiveFailures = 0;
  const analytics = createAnalyticsSink(config.analytics ?? ANALYTICS_OFF, "session-pipeline-consumer", "service", {
    report: (counters) => log.warn("analytics export degraded", analyticsCounterFields(analytics.destination, counters)),
  });
  log.info("pipeline consumer starting", { service: "session-pipeline-consumer", generation: expected.generation });

  let exitCode = 0;
  try {
    await runWorker({
      ...CONSUMER_WORKER,
      handlers: () => ({}),
      // runWorker exits the process itself after a SIGTERM drain, so the flush rides its cleanup.
      onShutdown: async () => { await Promise.all([stopAdvances(), analytics.shutdown()]); },
      tick: async () => {
        const now = Date.now();
        if (now - lastRun < config.everyMinutes * 60_000) return;
        lastRun = now;
        try {
          const summary = await tick();
          consecutiveFailures = nextFailureCount(consecutiveFailures, false);
          log.info("pipeline consumer tick", {
            collected: summary.collected,
            failed: summary.failed,
            requeued: summary.requeued,
            stale: summary.stale,
            tombstoned: summary.tombstoned,
            overflow: summary.overflow,
            pending: summary.pending,
            count: summary.waitingRun,
            complete: summary.complete,
          });
          // Installation-scoped and counts only: no tenant, session or manifest identity.
          captureSafely(analytics, {
            kind: "session_pipeline.index_tick_completed", collected: summary.collected, failed: summary.failed, requeued: summary.requeued,
            stale: summary.stale, tombstoned: summary.tombstoned, complete: summary.complete, durationMs: Date.now() - now,
          });
        } catch (error) {
          consecutiveFailures = nextFailureCount(consecutiveFailures, true);
          log.error("pipeline consumer tick failed; next poll retries", {
            error_code: (error as { code?: string })?.code ?? "tick_failed",
            consecutive_failures: consecutiveFailures,
          });
          // A tick that keeps failing is a stuck worker, not a healthy idle
          // one. runWorker swallows side-tick throws and health only tracks
          // DB probes, so give up loudly here: mark the UNHEALTHY file for
          // the compose healthcheck/watcher, close the pool, and exit
          // non-zero so the restart is visible instead of looping forever.
          if (consecutiveFailures >= MAX_CONSECUTIVE_TICK_FAILURES) {
            try {
              writeFileSync(config.unhealthyFile, `${new Date(now).toISOString()} consecutive_failures=${consecutiveFailures}\n`);
            } catch {}
            log.error("pipeline consumer giving up after consecutive tick failures", {
              consecutive_failures: consecutiveFailures,
              unhealthy_file: config.unhealthyFile,
            });
            await analytics.shutdown();
            try {
              await db.end();
            } catch {}
            process.exit(1);
          }
        }
      },
    });
  } catch (error) {
    log.error("pipeline consumer stopping with error", {
      error_code: (error as { code?: string })?.code ?? "fatal",
    });
    exitCode = 1;
  } finally {
    // runWorker failed to start or threw: flush here (bounded by SERVICE_LIMITS.shutdownMs, never rejecting,
    // a no-op after onShutdown already ran).
    await Promise.all([stopAdvances(), analytics.shutdown()]);
    try {
      await db.end();
    } catch {}
  }
  process.exit(exitCode);
}

// SCRUB_ENGINE (docs/scrub-engine.md): select, and for wasm verify the pinned engine, before serving.
if (import.meta.main) {
  await initScrubEngine();
  await serve();
}
