/**
 * One SQS batch of S3 object events: pointer first (Supabase), then the
 * search index (ClickHouse) once per session scope the batch touched.
 *
 * At-least-once and idempotent: every step re-reads S3 and is fenced or
 * diffed, so a redelivered or reordered message converges to the same state.
 * Within a batch, events for one key collapse to the latest (S3 sequencer)
 * and events for one session collapse to one search-index pass. A failure
 * fails exactly the messages that fed the failed key or scope (SQS partial
 * batch response); SQS redelivers them after the visibility timeout and moves
 * them to the DLQ after `maxReceiveCount`.
 *
 * Latency fields on "pointer indexed" (per key), and on "search index reconciled",
 * "search index skipped" and "search index partial" (per scope), each over the SQS
 * messages behind the line:
 * - `s3_event_age_ms`: floor(log time - the oldest upload event time covered),
 *   clamped at 0. The time is an S3 `ObjectCreated:*` record's `eventTime`, or the
 *   `oldest_event_time` a requeued reconcile body carries forward, so it stays end
 *   to end across requeues. Deletes carry no upload and are not counted, and neither
 *   is a requeue of a pass that covered no upload (`no_uploads`). Omitted when any
 *   covered non-delete event has no usable time (a sweep body, a requeue written
 *   without a time, a missing or unparseable `eventTime`, or one before
 *   MIN_USABLE_EVENT_TIME_MS such as the epoch) rather than guessed. A time after the
 *   log time (clock skew) is usable and clamps the age to 0.
 * - `event_age_ms`: floor(log time - the oldest SQS `SentTimestamp` of the
 *   messages behind the line), clamped at 0. A requeue is a new message, so this
 *   is the wait since the latest enqueue, not since the upload. Omitted when any
 *   covered message has no `SentTimestamp` that is an integer at or after
 *   MIN_USABLE_EVENT_TIME_MS.
 * - `queue_origin`: `s3` when every covered message is an S3 notification, else
 *   `requeue` when any is a pass this consumer requeued (search busy, debounced or stream
 *   deferred, pointer liveness changed, buffered stage pending), else `sweep` (a
 *   reconcile body that marks neither).
 * All three are telemetry only: no stage sees them and nothing else depends on them.
 */
import { errorFields, log, searchIndexErrorDetail } from "../shared/log.ts";
import { MIN_USABLE_EVENT_TIME_MS, parseQueueBody, sequencerAfter, usableEventTimeMs, type LandedEvent, type QueueOrigin } from "./s3-events.ts";
import { indexPointer, type PointerDeps, type SessionScope } from "./pointer.ts";
import { DEBOUNCE_COVERED, indexSearchScope, searchIndexPhaseMetrics, type SearchIndexDebounce, type SearchIndexDeps } from "./search-index.ts";
import { LEGACY_PROVENANCE_INVALID } from "../session-read-api/legacy-provenance.ts";
import { captureRefusal, classifyReplayFailure, produceCanonicalReplay, type ReplayProducerDeps } from "./replay-publication.ts";
import type { LargeJobState, LargeRoute } from "./large-read-worker.ts";
import { feedBufferedStageByKey, isBufferedStageKey, type BufferedFeedDeps } from "./buffered-search-feed.ts";

export interface QueueRecord {
  messageId: string;
  body: string;
  /** The SQS `SentTimestamp` attribute (epoch ms, a decimal string in the Lambda event): telemetry only. */
  sentTimestamp?: unknown;
}

export interface BatchResponse {
  batchItemFailures: { itemIdentifier: string }[];
}

/** How a requeued event comes back (consumer search debounce only; every other requeue passes none). */
export interface RequeueOptions {
  /** SQS DelaySeconds, 1..900. Absent: the binding's own busy delay. */
  delaySeconds?: number;
  /** The reconcile body's `debounced_at` (s3-events.ts validDebounceMark): the search debounce check instant of the hold. */
  debouncedAt?: string;
}

/**
 * A time limit on the search stage of one batch (the self-host consumer's tick only). Every pointer of the batch is
 * still written first. Past the deadline no further scope is started, and its messages go to `defer`: neither
 * failed nor requeued, only not run yet. Two exceptions: an urgent scope (one that removes
 * rows: a deleted, moved or tombstoned manifest) always runs, before the others, and at least one other scope runs per
 * batch, whatever the urgent ones cost. A running scope is never interrupted.
 * An urgent scope too large to read whole is urgent only in part, see `large`.
 */
export interface SearchBudget {
  /** The deadline (epoch ms) for a search stage that starts at `startedAt`. */
  deadline(startedAt: number): number;
  /**
   * The tombstoned manifests re-sent in this batch, and whether their rows may still be in the index. True never
   * waits, like a manifest this batch finds deleted or moved; false waits its turn (consumer-service.ts tombstonesOwed).
   */
  tombstones: ReadonlyMap<string, boolean>;
  /** One call per scope left for a later batch, with all of its messages, in queue order. */
  defer(messageIds: readonly string[]): void;
  /** A manifest of the batch that is not deleted: it owes a removal again once it is. */
  live?(manifestKey: string): void;
  /** A scope whose pass was complete, and its manifests that were deleted before it: their rows are gone. */
  completed?(scope: SessionScope, removed: readonly string[]): void;
  /**
   * How a session too large to read whole gets its removals. Its long pass often cannot finish them (a size refusal
   * deletes nothing), so running it at once on every batch would cost minutes each time for no result. First, always
   * and at once: a pass that stops before the long read, after erasing what needs no read. Then the long pass. In a
   * batch of found work (`first`) it comes after the other scopes: one of them runs whatever the time, the one tried
   * least; the others, and one whose `tries` are used up, only take a turn. In a batch of waiting work it has its place
   * in batch order, like any other scope. Absent: every urgent scope runs whole.
   */
  large?: {
    first: boolean;
    /** Long passes the removal of these deleted manifests has had; Infinity once another one at once is no use. */
    tries(removed: readonly string[]): number;
    /** A pass that ended without completing the scope. `refused`: for its size, so the same source ends the same way. */
    unfinished(scope: SessionScope, removed: readonly string[], refused: boolean): void;
  };
  /** Default Date.now. */
  now?: () => number;
}

export interface ConsumerDeps {
  pointer: PointerDeps;
  /** Absent while the search index is switched off: only pointers are written. */
  search?: SearchIndexDeps;
  /** Explicitly absent by default; independent Node artifact publication stage. */
  replay?: ReplayProducerDeps;
  /**
   * Absent by default (SESSION_LARGE_READ_HANDOFF_ENABLED). `delegated: true` means durable
   * canonical-epoch handoff; `jobState` reads the job behind a delegated route, once per routed scope.
   */
  large?: { route: (scope: SessionScope) => Promise<LargeRoute>; jobState?: (scope: SessionScope) => Promise<LargeJobState | null> };
  /**
   * Put a manifest back on the queue after a delay (SQS DelaySeconds): used when
   * another pass holds the session, so the event is neither lost nor failed.
   */
  requeue?: (manifestKey: string, oldestEventTime?: string, noUploads?: boolean, options?: RequeueOptions) => Promise<void>;
  /**
   * Absent by default (SEARCH_INDEX_DEBOUNCE_SECONDS, the hosted Lambda only): with `search` and `requeue`, a scope
   * whose last complete search pass started less than this many seconds (1..900) ago is not passed again now: its
   * event is requeued with the rest of the window as its delay and a `debounced_at` mark, and logged
   * `search index debounced` (search-index.ts searchDebounce). The pointer stage is never debounced. A scope whose
   * events all came back debounced, with their manifests unchanged, and that the skip-current proof shows current is
   * acknowledged (`search index skipped`, debounce_covered). Absent (or no requeue binding): exactly the previous
   * behavior.
   */
  searchDebounceSeconds?: number;
  /**
   * Absent by default (SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL, and only for a batch from the live queue): hand a
   * superseded scope's passes to the low-priority queue. A scope is superseded when every event of it in the batch
   * names a manifest ETag that is no longer the one the pointer stage just read: the manifest was rewritten after
   * the event, so the rewrite's own event follows on the live queue and runs the pass there if it is the latest.
   * Its pointer is still written here; only the large-read route, search and replay passes move. A scope whose
   * pointer stage deleted or moved the row (urgent) is never handed off. A failed send keeps the scope on the live
   * lane. Absent: exactly the previous behavior.
   */
  lowPriority?: (manifestKey: string) => Promise<void>;
  /**
   * Absent by default (INGEST_BUFFERED_SEARCH_FEED=on only): a buffered-stage object event
   * (`…/buffered-batches/v1/…`) feeds that stage into the search index instead of reaching the
   * pointer stage, which ignores such keys anyway. Absent: exactly the previous behavior.
   */
  bufferedFeed?: BufferedFeedDeps;
  /**
   * Absent by default (SEARCH_JOBS_ENABLED): after the batch, the follow-on claim of open `search-index` jobs
   * (docs/handoffs/incremental-search-indexing.md §5.1; lambda.ts drainSearchJobs). Its failures are logged and
   * never fail a message of the batch. Absent: exactly the previous behavior.
   */
  searchJobs?: { drain(): Promise<unknown> };
  /**
   * Absent by default (the self-host consumer with CONSUMER_SEARCH_LANES=true sets it): a scope whose pass answers
   * `deferred` (it would stream, and `search.streamSlot` is already used) is handed to the large-scope lane with this
   * key instead of being requeued. Nothing was written for it, so it stays owing (search state partial) until that
   * lane's pass, and the freshness re-send finds it again if the hint is lost. Absent: the requeue, as before.
   */
  largeHandoff?: (manifestKey: string) => void;
  /** Absent on the hosted Lambda: every scope of the batch gets its search pass, in batch order, exactly as before. */
  searchBudget?: SearchBudget;
  /** Clock for `event_age_ms` and `s3_event_age_ms` only (default Date.now). */
  now?: () => number;
}

/** The upload event times a key or scope covers: the oldest known, and whether any was unknown. */
interface Covered {
  oldestMs?: number;
  unknown: boolean;
}

function cover(into: Covered, event: LandedEvent): void {
  // A delete carries no upload; nor does a requeue of a pass that covered none (no_uploads).
  if (event.deleted || event.noUploads) return;
  const ms = usableEventTimeMs(event.oldestEventTime ?? event.eventTime);
  if (ms === undefined) into.unknown = true;
  else if (into.oldestMs === undefined || ms < into.oldestMs) into.oldestMs = ms;
}

function merge(into: Covered, from: Covered): void {
  if (from.unknown) into.unknown = true;
  if (from.oldestMs !== undefined && (into.oldestMs === undefined || from.oldestMs < into.oldestMs)) into.oldestMs = from.oldestMs;
}

/** The oldest covered upload time when every covered upload's time is known. */
function knownOldest(c: Covered): number | undefined {
  return c.unknown ? undefined : c.oldestMs;
}

/** floor(now - since), clamped at 0 (clock skew); undefined when not finite. */
function ageMs(now: number, since: number): number | undefined {
  const age = Math.floor(now - since);
  return Number.isFinite(age) ? Math.max(0, age) : undefined;
}

/** One SQS message's telemetry: its `SentTimestamp` (when usable) and its origin. */
interface Message {
  sentMs?: number;
  origin: QueueOrigin;
}

/**
 * A `SentTimestamp` attribute as epoch ms: a safe integer (number or decimal string) at or after
 * MIN_USABLE_EVENT_TIME_MS, else undefined (an epoch or other implausible time is not a queue wait).
 */
export function sentTimestampMs(value: unknown): number | undefined {
  const n = typeof value === "number" ? value : typeof value === "string" && /^[0-9]{1,16}$/.test(value) ? Number(value) : NaN;
  return Number.isSafeInteger(n) && n >= MIN_USABLE_EVENT_TIME_MS ? n : undefined;
}

interface LagFields {
  event_age_ms?: number;
  s3_event_age_ms?: number;
  queue_origin?: QueueOrigin;
}

/** The latency fields of one log line over the messages `ids` and the upload times `covered` (see the file comment). */
function lagFields(covered: Covered, ids: readonly string[], messages: ReadonlyMap<string, Message>, now: number): LagFields {
  const out: LagFields = {};
  let oldestSent: number | undefined;
  let sentUnknown = false;
  let seen = false;
  let allS3 = true;
  let anyRequeue = false;
  for (const id of ids) {
    const m = messages.get(id);
    if (!m) continue;
    seen = true;
    if (m.sentMs === undefined) sentUnknown = true;
    else if (oldestSent === undefined || m.sentMs < oldestSent) oldestSent = m.sentMs;
    if (m.origin !== "s3") allS3 = false;
    if (m.origin === "requeue") anyRequeue = true;
  }
  if (seen && !sentUnknown && oldestSent !== undefined) {
    const age = ageMs(now, oldestSent);
    if (age !== undefined) out.event_age_ms = age;
  }
  const oldest = knownOldest(covered);
  if (oldest !== undefined) {
    const age = ageMs(now, oldest);
    if (age !== undefined) out.s3_event_age_ms = age;
  }
  if (seen) out.queue_origin = allS3 ? "s3" : anyRequeue ? "requeue" : "sweep";
  return out;
}

/**
 * Put `key` back on the queue with what the pass covered (telemetry only): the oldest upload time when every
 * covered upload's time is known, else `noUploads` when it covered no upload at all (deletes only), so the
 * retry adds nothing to its scope's ages rather than an unknown upload; else neither (an unknown upload).
 * `options` (the search debounce's delay and `debounced_at` mark) pass through unchanged.
 */
function requeueCovered(requeue: NonNullable<ConsumerDeps["requeue"]>, key: string, c: Covered, options?: RequeueOptions): Promise<void> {
  const oldest = knownOldest(c);
  if (oldest !== undefined) return requeue(key, new Date(oldest).toISOString(), undefined, options);
  if (!c.unknown) return requeue(key, undefined, true, options);
  return requeue(key, undefined, undefined, options);
}

const scopeId = (s: SessionScope) => JSON.stringify([s.orgId, s.workspaceId, s.harness, s.sessionId]);
/** The later of two debounce marks (fixed-width UTC, so the string order is the time order). */
const laterMark = (a: string | undefined, b: string | undefined) => (a === undefined ? b : b === undefined || a >= b ? a : b);
const bareEtag = (etag: string) => etag.trim().replace(/^W\//, "").replace(/^"|"$/g, "");

/**
 * The event is an S3 notification (it carries S3's sequencer) naming a manifest version that is no longer current:
 * both ETags are known, for the same key, and differ. Never superseded: a delete (no ETag), and every pipeline
 * reconcile body (busy requeue, scheduled reconcile, low-lane handoff), which has no sequencer even when the
 * scheduled reconcile gives it an ETag, so the safety net always runs on the lane it was sent to.
 */
export function supersededEvent(event: LandedEvent, outcome: { manifestKey: string; etag?: string }): boolean {
  if (!event.sequencer || !event.etag || !outcome.etag || outcome.manifestKey !== event.key) return false;
  const a = bareEtag(event.etag), b = bareEtag(outcome.etag);
  return a !== "" && b !== "" && a !== b;
}

export async function processBatch(records: readonly QueueRecord[], deps: ConsumerDeps): Promise<BatchResponse> {
  const failed = new Set<string>();
  const now = deps.now ?? Date.now;
  const messages = new Map<string, Message>();
  // `event` is the sequencer winner (what the pointer stage sees); `events` is every event coalesced for the key,
  // because the low-priority decision must not depend on which one won (a key-only or current reconcile body
  // has no sequencer and loses to any sequenced S3 event, yet keeps the pass live).
  // Per key, for the search debounce: `fresh` when any event is not a debounced requeue; `debouncedAt` the latest mark.
  const byKey = new Map<string, { event: LandedEvent; events: LandedEvent[]; messageIds: string[]; covered: Covered; fresh: boolean; debouncedAt?: string }>();
  for (const record of records) {
    // Events carry the provider of the Locker the pointer stage reads from (s3 on the
    // Lambda, LOCKER_PROVIDER on self-host), which is what the row's storage_provider records.
    const parsed = parseQueueBody(record.body, deps.pointer.reader.provider);
    if (parsed.kind === "test") continue;
    if (parsed.kind === "invalid") {
      // Never succeeds on retry; the DLQ keeps it for an operator.
      log.warn("object event unreadable", { stage: "object-landed", reason: "invalid_body" });
      failed.add(record.messageId);
      continue;
    }
    const sentMs = sentTimestampMs(record.sentTimestamp);
    messages.set(record.messageId, { origin: parsed.origin, ...(sentMs === undefined ? {} : { sentMs }) });
    for (const event of parsed.events) {
      const held = byKey.get(event.key);
      if (!held) {
        const covered: Covered = { unknown: false };
        cover(covered, event);
        byKey.set(event.key, { event, events: [event], messageIds: [record.messageId], covered, fresh: event.debouncedAt === undefined, ...(event.debouncedAt ? { debouncedAt: event.debouncedAt } : {}) });
      } else {
        held.messageIds.push(record.messageId);
        held.events.push(event);
        cover(held.covered, event);
        if (sequencerAfter(event.sequencer, held.event.sequencer)) held.event = event;
        if (event.debouncedAt === undefined) held.fresh = true;
        else held.debouncedAt = laterMark(held.debouncedAt, event.debouncedAt);
      }
    }
  }

  // `current`: some event of the scope in this batch names the manifest version the pointer stage read.
  const scopes = new Map<string, { scope: SessionScope; messageIds: string[]; manifestKey: string; covered: Covered; fresh: boolean; urgent: boolean; removed: string[]; current: boolean; debouncedAt?: string }>();
  for (const { event, events, messageIds, covered, fresh, debouncedAt } of byKey.values()) {
    const started = Date.now();
    if (deps.bufferedFeed && isBufferedStageKey(event.key)) {
      // KEEP-UP. A delete event is a GC removal: index-row deletes are their own lane, so it is a no-op here.
      if (event.deleted) continue;
      try {
        const fed = await feedBufferedStageByKey(event.key, deps.bufferedFeed);
        if (fed.outcome === "requeue") {
          // The PUT lands before the receipt commits (or a GC lease is in flight): look again later.
          if (!deps.requeue) throw new Error("buffered stage pending and no requeue");
          await requeueCovered(deps.requeue, event.key, covered);
        }
        // A same-second refusal is not coverage: warn (keep-up never writes the refusal ledger; the backfill does).
        if (fed.outcome === "skipped" && fed.reason === "same_second_tie")
          log.warn("buffered stage search feed refused", { stage: "buffered-search-feed", reason: fed.reason, count: fed.siblings });
        log.info("buffered stage search feed", { stage: "buffered-search-feed", outcome: fed.outcome,
          ...(fed.outcome === "indexed" ? { count: fed.rows, deleted: fed.deleted } : { reason: fed.reason }), duration_ms: Date.now() - started });
      } catch (error) {
        log.error("buffered stage search feed failed", { stage: "buffered-search-feed", ...errorFields(error), duration_ms: Date.now() - started });
        for (const id of messageIds) failed.add(id);
      }
      continue;
    }
    // The carried fields (time, no-uploads marker, debounce mark) are for this consumer only: no stage sees them.
    const { oldestEventTime: _carried, noUploads: _none, debouncedAt: _mark, ...landed } = event;
    try {
      const outcome = await indexPointer(landed, deps.pointer);
      if (outcome.status === "ignored") {
        // A superseded key of a session with two live keys (pointer.ts movePrecedence) is a warning and
        // names its session, so the pair can be found (its stale prefix erased, or a wrong winner seen);
        // other ignored events are routine and carry no scope.
        (outcome.reason === "move_superseded" ? log.warn : log.info)("object event ignored", {
          stage: "object-landed",
          reason: outcome.reason,
          ...(outcome.scope
            ? { org_id: outcome.scope.orgId, workspace_id: outcome.scope.workspaceId, harness: outcome.scope.harness, session_id: outcome.scope.sessionId }
            : {}),
        });
        continue;
      }
      // With pre-read enabled a delete can complete without changing a pointer row (no row, or the row
      // names another key), so the stamp alone cannot prove that a previously read put stayed live. Check
      // successful inserts/rekeys after their lock is released. A missing key is reconciled through the
      // normal queue path; without a requeue binding, fail this message so its source queue retries it.
      if (deps.pointer.preRead && (outcome.status === "indexed" || outcome.status === "moved") && !(await deps.pointer.exists(outcome.manifestKey))) {
        if (!deps.requeue) throw new Error("pointer changed after pre-read and no requeue");
        await requeueCovered(deps.requeue, outcome.manifestKey, covered);
        log.info("pointer liveness changed, requeued", { stage: "session-indexed", outcome: outcome.status, org_id: outcome.scope.orgId,
          workspace_id: outcome.scope.workspaceId, harness: outcome.scope.harness, session_id: outcome.scope.sessionId });
      }
      log.info("pointer indexed", {
        stage: "session-indexed",
        outcome: outcome.status,
        org_id: outcome.scope.orgId,
        workspace_id: outcome.scope.workspaceId,
        harness: outcome.scope.harness,
        session_id: outcome.scope.sessionId,
        revision: outcome.revision,
        ...(outcome.reason ? { reason: outcome.reason } : {}),
        duration_ms: Date.now() - started,
        ...lagFields(covered, messageIds, messages, now()),
      });
      const id = scopeId(outcome.scope);
      const held = scopes.get(id);
      // A debounced requeue whose pointer stage changed anything is a fresh event: its mark proves nothing.
      const keyFresh = fresh || outcome.status !== "unchanged";
      // A removed or moved manifest is never debounced: its rows leave the index on the next pass, not a window later.
      const urgent = deps.searchBudget?.tombstones.get(event.key) ?? (outcome.status === "deleted" || outcome.status === "moved");
      const removed = outcome.status === "deleted" ? [event.key] : [];
      if (!removed.length) deps.searchBudget?.live?.(event.key);
      // Superseded only when EVERY event coalesced for the key is (a key-only or current one keeps the pass live).
      const current = !events.every((e) => supersededEvent(e, outcome));
      if (held) {
        held.messageIds.push(...messageIds);
        merge(held.covered, covered);
        if (keyFresh) held.fresh = true;
        if (urgent) held.urgent = true;
        held.removed.push(...removed);
        held.current ||= current;
        held.debouncedAt = laterMark(held.debouncedAt, debouncedAt);
      } else scopes.set(id, { scope: outcome.scope, messageIds: [...messageIds], manifestKey: outcome.manifestKey, covered: { ...covered }, fresh: keyFresh, urgent, removed, current, ...(debouncedAt ? { debouncedAt } : {}) });
    } catch (error) {
      log.error("pointer index failed", { stage: "session-indexed", ...errorFields(error), duration_ms: Date.now() - started });
      for (const id of messageIds) failed.add(id);
    }
  }

  // The low-priority lane: a superseded scope's passes move there (ConsumerDeps.lowPriority); its messages are done here.
  if (deps.lowPriority && (deps.search || deps.replay)) {
    for (const [id, { scope, messageIds, manifestKey, covered, current, urgent }] of scopes) {
      // An urgent scope (its pointer stage deleted or moved the row: a two_live_keys re-key can come from a
      // stale-ETag notification) is never handed off: the key-only handoff body would lose that outcome, and the
      // low lane, seeing an unchanged pointer, could debounce the pass. It runs here, live and undebounced.
      if (current || urgent || messageIds.every((m) => failed.has(m))) continue;
      try {
        await deps.lowPriority(manifestKey);
        scopes.delete(id);
        log.info("search index superseded, moved to low priority", { stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, reason: "superseded",
          ...lagFields(covered, messageIds, messages, now()) });
      } catch (error) {
        // Never worse than before: the pass runs here, on the live lane.
        log.warn("low priority handoff failed", { stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, ...errorFields(error) });
      }
    }
  }

  const delegated=new Set<string>();
  if(deps.large&&(deps.search||deps.replay))for(const {scope,messageIds} of scopes.values()){
    if(messageIds.every(id=>failed.has(id)))continue;
    const ids={org_id:scope.orgId,workspace_id:scope.workspaceId,harness:scope.harness,session_id:scope.sessionId};
    let routed:LargeRoute;
    try{routed=await deps.large.route(scope)}
    catch(error){
      // route_session_large_read captures first, so it raises the same refusals as the replay
      // stage (#179). A capacity/superseded refusal is not retryable here: log it and let search
      // and replay apply their own limits. A permanently ambiguous canonical source (55000 with
      // capture's exact message) is deterministic too: retrying only reaches the DLQ with search
      // skipped every time. Anything else (55000 durable handoff unavailable or source epoch
      // missing, 22023, connection errors) fails the batch and is retried.
      const refusal=classifyReplayFailure(error);
      if(refusal){log.warn("large scope handoff refused",{stage:"large-read",...ids,...errorFields(error),reason:refusal.reason,error_code:refusal.code});continue}
      if(captureRefusal(error)==="capture_ambiguous_source"){log.warn("large scope handoff refused",{stage:"large-read",...ids,...errorFields(error),reason:"large_handoff_ambiguous_source",error_code:"55000"});continue}
      log.error("large scope handoff failed",{stage:"large-read",...ids,...errorFields(error)});for(const id of messageIds)failed.add(id);continue;
    }
    if(!routed.delegated)continue;
    delegated.add(scopeId(scope));
    if(!deps.large.jobState)continue;
    // Search/replay are skipped for a delegated scope, so a job that will never run is a gap:
    // `failed` is never claimed again until the source changes. Make it visible.
    try{
      const job=await deps.large.jobState(routed.identity??scope);
      if(job&&job.state!=="failed")log.info("large scope delegated",{stage:"large-read",...ids,state:job.state,attempt:job.attempts});
      else log.warn("large scope job will not be processed",{stage:"large-read",...ids,state:job?.state??"missing",attempt:job?.attempts,reason:job?"large_job_failed":"large_job_missing"});
    }catch(error){log.warn("large scope job state unavailable",{stage:"large-read",...ids,...errorFields(error)})}
  }
  if (deps.search) {
    const search = deps.search, budget = deps.searchBudget;
    const budgetNow = budget?.now ?? Date.now;
    const deadline = budget ? budget.deadline(budgetNow()) : 0;
    let ranOne = false;
    let deferred = 0;
    type Entry = typeof scopes extends Map<string, infer E> ? E : never;
    /** One scope's pass. `short`: it stops before a long read, and answers true when one is still owed. */
    const pass = async ({ scope, messageIds, manifestKey, covered, fresh, urgent, removed, debouncedAt }: Entry, short = false): Promise<boolean> => {
      const started = Date.now();
      // SEARCH_INDEX_DEBOUNCE_SECONDS: only with a requeue binding, so a held scope always has a way back.
      const debounce: SearchIndexDebounce | undefined = deps.searchDebounceSeconds && deps.requeue && !urgent
        ? { seconds: deps.searchDebounceSeconds, ...(!fresh && debouncedAt ? { retry: true } : {}) }
        : undefined;
      // Busy or deferred: the event comes back with the mark it carried, if every event of the scope had one,
      // and with what the pass covered (requeueCovered: the oldest upload time or the no-uploads marker).
      const requeueAgain = (requeue: NonNullable<ConsumerDeps["requeue"]>) =>
        requeueCovered(requeue, manifestKey, covered, debounce?.retry && debouncedAt ? { debouncedAt } : undefined);
      const phase = searchIndexPhaseMetrics();
      const phaseFields = () => ({
        source_read_ms: phase.sourceReadMs,
        index_scan_ms: phase.indexScanMs,
        locked_apply_ms: phase.lockedApplyMs,
        write_calls: phase.writeCalls,
        write_batches: phase.writeBatches,
      });
      try {
        const result = await indexSearchScope(scope, { ...search, metrics: phase, ...(debounce ? { debounce } : {}), ...(short ? { stopBeforeLongRead: true } : {}) });
        // Debounced, busy and handed-off results are not complete: nothing was applied.
        if (result.complete) budget?.completed?.(scope, removed);
        if (short && result.deferred) return true;
        if (result.busy) {
          // The running pass may have read S3 before this event's write: run again later.
          if (!deps.requeue) throw new Error("scope busy and no requeue");
          await requeueAgain(deps.requeue);
          log.info("search index busy, requeued", { stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, reason: "scope_busy" });
          return false;
        }
        if (result.debounced) {
          // SEARCH_INDEX_DEBOUNCE_SECONDS: a complete pass started less than the window ago. Come back once it is over;
          // then a pass covering every rewrite of the window runs, or the scope is proven current (debounce_covered).
          if (!deps.requeue) throw new Error("search debounced and no requeue");
          await requeueCovered(deps.requeue, manifestKey, covered, { delaySeconds: result.debounced.retryAfterSeconds, debouncedAt: result.debounced.at });
          log.info("search index debounced", {
            stage: "search-index", org_id: scope.orgId, workspace_id: scope.workspaceId, harness: scope.harness, session_id: scope.sessionId,
            reason: result.reasons.join(","), remaining_s: result.debounced.retryAfterSeconds, ...phaseFields(), duration_ms: Date.now() - started,
            ...lagFields(covered, messageIds, messages, now()),
          });
          return false;
        }
        if (result.skipped) {
          // SEARCH_INDEX_SKIP_CURRENT_ENABLED: a complete pass already covers the live source set; done, not retried.
          // SEARCH_INDEX_DEBOUNCE_SECONDS (debounce_covered): every event was a debounced retry and the scope is proven current.
          // Such a line carries no lag fields: its ages would be the debounce wait, not the time to searchable.
          log.info("search index skipped", {
            stage: "search-index", org_id: scope.orgId, workspace_id: scope.workspaceId, harness: scope.harness, session_id: scope.sessionId,
            reason: result.reasons.join(","), ...phaseFields(), duration_ms: Date.now() - started,
            ...(result.reasons.includes(DEBOUNCE_COVERED) ? {} : lagFields(covered, messageIds, messages, now())),
          });
          return false;
        }
        if (result.deferred && deps.largeHandoff) {
          // CONSUMER_SEARCH_LANES: the scope would stream or stage; the large-scope lane runs it, so this pass does not wait.
          deps.largeHandoff(manifestKey);
          log.info("search index handed to the large-scope lane", { stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, reason: "stream_deferred" });
          return false;
        }
        if (result.deferred) {
          // This invocation already streamed a scope (streamSlot): stream this one in a later invocation.
          if (!deps.requeue) throw new Error("stream deferred and no requeue");
          await requeueAgain(deps.requeue);
          log.info("search index stream deferred, requeued", { stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, reason: "stream_deferred" });
          return false;
        }
        if (urgent && !result.complete) budget?.large?.unfinished(scope, removed, result.partial === true && result.reasons.includes("scope_too_large"));
        if (result.reasons.includes(LEGACY_PROVENANCE_INVALID))
          log.warn("canonical legacy evidence dropped", {
            stage: "search-index",
            reason: LEGACY_PROVENANCE_INVALID,
          });
        const lag = lagFields(covered, messageIds, messages, now());
        if (result.partial)
          log.warn("search index partial", {
            stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, manifests: result.manifests,
            // scope_too_large, then the streaming budget that stopped it, if one did.
            reason: result.reasons.join(",") || "scope_too_large",
            ...(result.stream ? { stream: result.stream } : {}),
            ...lag,
          });
        log.info("search index reconciled", {
          stage: "search-index",
          org_id: scope.orgId,
          workspace_id: scope.workspaceId,
          harness: scope.harness,
          session_id: scope.sessionId,
          manifests: result.manifests,
          count: result.rows,
          inserted: result.inserted,
          deleted: result.deleted,
          ok: result.complete,
          reason: result.reasons.join(",") || undefined,
          ...phaseFields(),
          duration_ms: Date.now() - started,
          ...lag,
        });
      } catch (error) {
        log.error("search index failed", {
          stage: "search-index",
          org_id: scope.orgId,
          session_id: scope.sessionId,
          ...errorFields(error),
          ...searchIndexErrorDetail(error),
          ...phaseFields(),
          duration_ms: Date.now() - started,
        });
        for (const id of messageIds) failed.add(id);
      }
      return false;
    };
    // With the large-scope lane a long pass never runs here.
    const large = deps.largeHandoff ? undefined : budget?.large;
    const skip = (entry: Entry) => delegated.has(scopeId(entry.scope)) || entry.messageIds.every((id) => failed.has(id));
    /** Past the deadline a scope is left for a later batch, unless `anyway`. */
    const inTurn = async (entry: Entry, anyway: boolean) => {
      if (budget && !anyway && budgetNow() >= deadline) {
        budget.defer(entry.messageIds);
        deferred += 1;
        return;
      }
      ranOne = true;
      await pass(entry);
    };
    // Removals first, each at once, but a session too large to read whole only as far as its long read.
    const long = new Set<Entry>();
    if (budget)
      for (const entry of scopes.values())
        if (entry.urgent && !skip(entry) && await pass(entry, large !== undefined)) long.add(entry);
    // Then the rest in batch order. In a batch of waiting work that includes the long reads: the batch is the queue's
    // head, so behind the others one would lose its turn whenever they take the time, on every tick.
    for (const entry of scopes.values())
      if (!skip(entry) && (!budget || !entry.urgent || (long.has(entry) && !large?.first))) await inTurn(entry, !ranOne);
    // In a batch of found work they come last, the one tried least whatever the time.
    if (large?.first) {
      const queue = [...long].map((entry) => ({ entry, tries: large.tries(entry.removed) })).sort((a, b) => (a.tries === b.tries ? 0 : a.tries - b.tries));
      for (const [i, { entry, tries }] of queue.entries()) {
        if (tries === Infinity) {
          budget!.defer(entry.messageIds);
          deferred += 1;
        } else await inTurn(entry, i === 0);
      }
    }
    if (deferred) log.info("search budget spent, scopes left for a later tick", { stage: "search-index", count: deferred });
  }
  if (deps.replay) {
    for (const { scope, messageIds } of scopes.values()) {
      if (delegated.has(scopeId(scope)) || messageIds.every(id => failed.has(id))) continue;
      const started = Date.now();
      try {
        const result = await produceCanonicalReplay(scope, deps.replay);
        log.info("canonical replay materialized", { stage: "replay-pages", org_id: scope.orgId, session_id: scope.sessionId,
          ok: result.published, reason: result.reason, count: result.rows, objects: result.objects, duration_ms: Date.now()-started });
      } catch (error) {
        // Retrying cannot fix a superseded source or a capacity refusal: log it and
        // keep the message (its pointer and search stages already succeeded).
        const refusal = classifyReplayFailure(error);
        const fields = { stage: "replay-pages", org_id: scope.orgId, session_id: scope.sessionId, ok: false,
          ...errorFields(error), duration_ms: Date.now()-started };
        if (refusal?.kind === "superseded") {
          // The newer source write has its own object event, which re-runs this scope.
          log.info("canonical replay superseded", { ...fields, reason: refusal.reason, error_code: refusal.code });
          continue;
        }
        if (refusal?.kind === "capacity") {
          // Oversize scopes go to the large-read path before search/replay run: deps.large
          // (route_session_large_read -> session_large_read_jobs, default off) delegates them
          // above. A capacity refusal here is a scope that was not delegated (handoff off,
          // metadata under the route thresholds, or the route itself refused on capacity);
          // it is logged, not retried.
          log.warn("canonical replay refused", { ...fields, reason: refusal.reason, error_code: refusal.code });
          continue;
        }
        log.error("canonical replay publication failed", fields);
        for (const id of messageIds) failed.add(id);
      }
    }
  }
  if (deps.searchJobs) {
    try {
      await deps.searchJobs.drain();
    } catch (error) {
      log.error("search jobs follow-on failed", { stage: "search-index", ...errorFields(error) });
    }
  }
  return { batchItemFailures: [...failed].map((itemIdentifier) => ({ itemIdentifier })) };
}
