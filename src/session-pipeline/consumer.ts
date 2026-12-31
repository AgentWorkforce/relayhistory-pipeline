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
 */
import { errorFields, log, searchIndexErrorDetail } from "../shared/log.ts";
import { parseQueueBody, sequencerAfter, type LandedEvent } from "./s3-events.ts";
import { indexPointer, type PointerDeps, type SessionScope } from "./pointer.ts";
import { indexSearchScope, searchIndexPhaseMetrics, type SearchIndexDeps } from "./search-index.ts";
import { LEGACY_PROVENANCE_INVALID } from "../session-read-api/legacy-provenance.ts";
import { captureRefusal, classifyReplayFailure, produceCanonicalReplay, type ReplayProducerDeps } from "./replay-publication.ts";
import type { LargeJobState, LargeRoute } from "./large-read-worker.ts";
import { feedBufferedStageByKey, isBufferedStageKey, type BufferedFeedDeps } from "./buffered-search-feed.ts";

export interface QueueRecord {
  messageId: string;
  body: string;
}

export interface BatchResponse {
  batchItemFailures: { itemIdentifier: string }[];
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
  requeue?: (manifestKey: string) => Promise<void>;
  /**
   * Absent by default (INGEST_BUFFERED_SEARCH_FEED=on only): a buffered-stage object event
   * (`…/buffered-batches/v1/…`) feeds that stage into the search index instead of reaching the
   * pointer stage, which ignores such keys anyway. Absent: exactly the previous behavior.
   */
  bufferedFeed?: BufferedFeedDeps;
  /** Absent on the hosted Lambda: every scope of the batch gets its search pass, in batch order, exactly as before. */
  searchBudget?: SearchBudget;
}

const scopeId = (s: SessionScope) => JSON.stringify([s.orgId, s.workspaceId, s.harness, s.sessionId]);

export async function processBatch(records: readonly QueueRecord[], deps: ConsumerDeps): Promise<BatchResponse> {
  const failed = new Set<string>();
  const byKey = new Map<string, { event: LandedEvent; messageIds: string[] }>();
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
    for (const event of parsed.events) {
      const held = byKey.get(event.key);
      if (!held) byKey.set(event.key, { event, messageIds: [record.messageId] });
      else {
        held.messageIds.push(record.messageId);
        if (sequencerAfter(event.sequencer, held.event.sequencer)) held.event = event;
      }
    }
  }

  const scopes = new Map<string, { scope: SessionScope; messageIds: string[]; manifestKey: string; urgent: boolean; removed: string[] }>();
  for (const { event, messageIds } of byKey.values()) {
    const started = Date.now();
    if (deps.bufferedFeed && isBufferedStageKey(event.key)) {
      // KEEP-UP. A delete event is a GC removal: index-row deletes are their own lane, so it is a no-op here.
      if (event.deleted) continue;
      try {
        const fed = await feedBufferedStageByKey(event.key, deps.bufferedFeed);
        if (fed.outcome === "requeue") {
          // The PUT lands before the receipt commits (or a GC lease is in flight): look again later.
          if (!deps.requeue) throw new Error("buffered stage pending and no requeue");
          await deps.requeue(event.key);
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
    try {
      const outcome = await indexPointer(event, deps.pointer);
      if (outcome.status === "ignored") {
        log.info("object event ignored", { stage: "object-landed", reason: outcome.reason });
        continue;
      }
      // With pre-read enabled a delete can complete without changing a pointer row (no row, or the row
      // names another key), so the stamp alone cannot prove that a previously read put stayed live. Check
      // successful inserts/rekeys after their lock is released. A missing key is reconciled through the
      // normal queue path; without a requeue binding, fail this message so its source queue retries it.
      if (deps.pointer.preRead && (outcome.status === "indexed" || outcome.status === "moved") && !(await deps.pointer.exists(outcome.manifestKey))) {
        if (!deps.requeue) throw new Error("pointer changed after pre-read and no requeue");
        await deps.requeue(outcome.manifestKey);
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
        duration_ms: Date.now() - started,
      });
      const id = scopeId(outcome.scope);
      const held = scopes.get(id);
      // A removed or moved manifest never waits for the search budget.
      const urgent = deps.searchBudget?.tombstones.get(event.key) ?? (outcome.status === "deleted" || outcome.status === "moved");
      const removed = outcome.status === "deleted" ? [event.key] : [];
      if (!removed.length) deps.searchBudget?.live?.(event.key);
      if (held) {
        held.messageIds.push(...messageIds);
        held.urgent ||= urgent;
        held.removed.push(...removed);
      } else scopes.set(id, { scope: outcome.scope, messageIds: [...messageIds], manifestKey: outcome.manifestKey, urgent, removed });
    } catch (error) {
      log.error("pointer index failed", { stage: "session-indexed", ...errorFields(error), duration_ms: Date.now() - started });
      for (const id of messageIds) failed.add(id);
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
    const pass = async ({ scope, messageIds, manifestKey, urgent, removed }: Entry, short = false): Promise<boolean> => {
      const started = Date.now();
      const phase = searchIndexPhaseMetrics();
      const phaseFields = () => ({
        source_read_ms: phase.sourceReadMs,
        index_scan_ms: phase.indexScanMs,
        locked_apply_ms: phase.lockedApplyMs,
        write_calls: phase.writeCalls,
        write_batches: phase.writeBatches,
      });
      try {
        const result = await indexSearchScope(scope, { ...search, metrics: phase, ...(short ? { stopBeforeLongRead: true } : {}) });
        if (result.complete) budget?.completed?.(scope, removed);
        if (short && result.deferred) return true;
        if (result.busy) {
          // The running pass may have read S3 before this event's write: run again later.
          if (!deps.requeue) throw new Error("scope busy and no requeue");
          await deps.requeue(manifestKey);
          log.info("search index busy, requeued", { stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, reason: "scope_busy" });
          return false;
        }
        if (result.skipped) {
          // SEARCH_INDEX_SKIP_CURRENT_ENABLED: a complete pass already covers the live source set; done, not retried.
          log.info("search index skipped", {
            stage: "search-index", org_id: scope.orgId, workspace_id: scope.workspaceId, harness: scope.harness, session_id: scope.sessionId,
            reason: result.reasons.join(","), ...phaseFields(), duration_ms: Date.now() - started,
          });
          return false;
        }
        if (result.deferred) {
          // This invocation already streamed a scope (streamSlot): stream this one in a later invocation.
          if (!deps.requeue) throw new Error("stream deferred and no requeue");
          await deps.requeue(manifestKey);
          log.info("search index stream deferred, requeued", { stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, reason: "stream_deferred" });
          return false;
        }
        if (urgent && !result.complete) budget?.large?.unfinished(scope, removed, result.partial === true && result.reasons.includes("scope_too_large"));
        if (result.reasons.includes(LEGACY_PROVENANCE_INVALID))
          log.warn("canonical legacy evidence dropped", {
            stage: "search-index",
            reason: LEGACY_PROVENANCE_INVALID,
          });
        if (result.partial)
          log.warn("search index partial", {
            stage: "search-index", org_id: scope.orgId, session_id: scope.sessionId, manifests: result.manifests,
            // scope_too_large, then the streaming budget that stopped it, if one did.
            reason: result.reasons.join(",") || "scope_too_large",
            ...(result.stream ? { stream: result.stream } : {}),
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
    const large = budget?.large;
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
  return { batchItemFailures: [...failed].map((itemIdentifier) => ({ itemIdentifier })) };
}
