/**
 * `PipelineQueue`: how a producer hands a stage its work, whatever carries it.
 *
 * - `cloudflare`: one Cloudflare Queue per stage (binding from `STAGE_REGISTRY`);
 *   the platform retries and moves exhausted messages to `<queue>-dlq`, and the
 *   Worker's `queue()` handler runs `handleStageQueue`.
 * - `postgres`: one table, `sessions.pipeline_jobs`, for every stage. Consumers
 *   claim with `FOR UPDATE SKIP LOCKED` under a lease, so any number of them can
 *   poll one stage without double delivery; an exhausted job is marked `dlq` and
 *   delivered once more as the stage's DLQ, which quarantines it in
 *   `pipeline_dead_letters`. Unlike a Cloudflare DLQ, a dead-letter delivery
 *   that fails is retried until it lands, never dropped.
 * - `memory`: tests and local runs.
 *
 * Both real backends feed the same `handleStageQueue`, so retry, permanent
 * failure, quarantine, events and replay behave the same on either. Messages
 * carry ids and object keys only, never session content.
 */
import {
  deadLetterId,
  handleStageQueue,
  isStageMessage,
  stageQueueName,
  type StageMessage,
  type StageQueueDeps,
} from "./dlq.js";
import { PipelineError } from "./errors.js";
import { pipelineEventKey } from "./events.js";
import { createWorkerRuntime, type WorkSource } from "../../runtime/workers.js";
import type { PipelineWork, WorkItemIdentity, WorkOutcome } from "../../runtime/contracts.js";
import { isQueuedStage, STAGE_REGISTRY, type QueuedStage } from "./registry.js";

export interface SendOptions {
  /** Hold the message this long before its first delivery. */
  delaySeconds?: number;
}

export interface PipelineQueue {
  readonly backend: "cloudflare" | "postgres" | "memory";
  /** Routes by `message.stage`, which must be a queued stage. */
  send(message: StageMessage, options?: SendOptions): Promise<void>;
  sendBatch(
    messages: readonly StageMessage[],
    options?: SendOptions,
  ): Promise<void>;
}

/** What the Postgres backend needs: PGlite, `pg` and the Neon pool all fit. */
export interface SqlExecutor {
  query<R = Record<string, unknown>>(
    text: string,
    params?: unknown[],
  ): Promise<{ rows: R[] }>;
}

function checked(message: StageMessage): QueuedStage {
  if (!isStageMessage(message) || !isQueuedStage(message.stage))
    throw new PipelineError(
      "invalid_stage_message",
      "not a message for a queued pipeline stage",
      false,
    );
  return message.stage;
}

function delayOf(options?: SendOptions) {
  const delay = options?.delaySeconds ?? 0;
  return Number.isFinite(delay) && delay > 0 ? Math.floor(delay) : 0;
}

/** Cloudflare caps a batch at 100 messages. */
const CLOUDFLARE_BATCH = 100;

export function cloudflarePipelineQueue(
  bindings: Partial<Record<QueuedStage, Queue<StageMessage>>>,
): PipelineQueue {
  const producer = (stage: QueuedStage) => {
    const queue = bindings[stage];
    // Retryable: the binding can arrive with the next deploy.
    if (!queue)
      throw new PipelineError(
        "stage_queue_unbound",
        `no queue bound for pipeline stage ${stage}`,
        true,
      );
    return queue;
  };
  return {
    backend: "cloudflare",
    async send(message, options) {
      const delaySeconds = delayOf(options);
      await producer(checked(message)).send(message, {
        contentType: "json",
        ...(delaySeconds ? { delaySeconds } : {}),
      });
    },
    async sendBatch(messages, options) {
      const delaySeconds = delayOf(options);
      const byStage = new Map<QueuedStage, StageMessage[]>();
      for (const message of messages) {
        const stage = checked(message);
        byStage.set(stage, [...(byStage.get(stage) ?? []), message]);
      }
      for (const [stage, group] of byStage) {
        const queue = producer(stage);
        for (let at = 0; at < group.length; at += CLOUDFLARE_BATCH)
          await queue.sendBatch(
            group.slice(at, at + CLOUDFLARE_BATCH).map((body) => ({
              body,
              contentType: "json" as const,
              ...(delaySeconds ? { delaySeconds } : {}),
            })),
          );
      }
    },
  };
}

export interface PostgresQueueOptions {
  /** Schema holding `pipeline_jobs`. Default `sessions`. */
  schema?: string;
}

function table(options: PostgresQueueOptions) {
  return sibling(options, "pipeline_jobs");
}

/** A pipeline table in the queue's schema (the age-out transfer writes the dead letters and events beside the jobs). */
function sibling(options: PostgresQueueOptions, name: "pipeline_jobs" | "pipeline_dead_letters" | "pipeline_events") {
  const schema = options.schema ?? "sessions";
  if (!/^[a-z_][a-z0-9_]*$/.test(schema))
    throw new Error(`bad pipeline queue schema ${schema}`);
  return `${schema}.${name}`;
}

/** A job the age-out lease took (ageOutLeaseSql's RETURNING). */
type AgedRow = {
  id: string;
  stage: QueuedStage;
  org_id: string;
  workspace_id: string;
  work_key: string;
  trace_id: string;
  attempts: number;
  harness: string | null;
};

export function postgresPipelineQueue(
  sql: SqlExecutor,
  options: PostgresQueueOptions = {},
): PipelineQueue {
  const jobs = table(options);
  const insert = async (
    messages: readonly StageMessage[],
    send?: SendOptions,
  ) => {
    if (!messages.length) return;
    for (const message of messages) checked(message);
    await sql.query(
      `INSERT INTO ${jobs} (stage, work_key, trace_id, org_id, workspace_id,
                            session_id, machine_id, message, visible_at)
       SELECT m->>'stage', m->>'workKey', (m->'ctx'->>'traceId')::uuid,
              m->'ctx'->>'orgId', m->'ctx'->>'workspaceId',
              m->'ctx'->>'sessionId', m->'ctx'->>'machineId', m,
              now() + make_interval(secs => $2::integer)
         FROM jsonb_array_elements($1::jsonb) AS m`,
      [JSON.stringify(messages), delayOf(send)],
    );
  };
  return {
    backend: "postgres",
    send: (message, send) => insert([message], send),
    sendBatch: insert,
  };
}

export interface PostgresConsumerOptions extends PostgresQueueOptions {
  sql: SqlExecutor;
  stage: QueuedStage;
  deps: StageQueueDeps;
  /** Jobs claimed per poll. Default 10. */
  batchSize?: number;
  /**
   * How long a claim holds. A consumer that dies mid-batch leaves its jobs to
   * be claimed again after this; keep it above the slowest handler. Default 300.
   */
  leaseSeconds?: number;
  /** Deliveries before a job is dead-lettered. Default from `STAGE_REGISTRY`. */
  maxAttempts?: number;
  /**
   * Freshness-first claim (SUMMARY_FRESH_FIRST_HOURS), for the stages in
   * `SUMMARY_CLAIM_STAGES` only: an integer number of hours, 1..168. Unset: the
   * FIFO claim (byte for byte when `maxAgeDays` is unset too). Set: each claim
   * first takes jobs enqueued in the last that many hours (oldest of them
   * first), then fills the batch FIFO, in one statement under one lease.
   * Ignored for any other stage; any other value throws. It reorders work; it
   * adds no capacity.
   */
  freshFirstHours?: number;
  /**
   * Maximum job age (SUMMARY_MAX_AGE_DAYS), for the stages in
   * `SUMMARY_CLAIM_STAGES` only: an integer number of days, 1..365. Unset: no
   * age limit. Set: a claim never takes a job enqueued more than that many days
   * ago, and before each claim at most `AGE_OUT_BATCH` such jobs are set aside:
   * each moves, in one transaction fenced by the pass's lease, from the queue to
   * `pipeline_dead_letters` (replayable like any dead letter) with a
   * `dead_lettered` event in `pipeline_events` whose error code is `aged_out`,
   * but only when a letter then holds exactly its message; a job whose work
   * already has a letter with a different message stays queued (fail closed).
   * Ignored for any other stage; any other value throws.
   */
  maxAgeDays?: number;
}

/** The only stages the summary claim settings apply to; every other stage claims FIFO, unchanged. */
export const SUMMARY_CLAIM_STAGES = ["summary-short", "summary-long"] as const satisfies readonly QueuedStage[];
export const FRESH_FIRST_HOURS_MIN = 1;
export const FRESH_FIRST_HOURS_MAX = 168;
export const MAX_AGE_DAYS_MIN = 1;
export const MAX_AGE_DAYS_MAX = 365;
/** Aged jobs set aside per claim, at most: one bounded statement, never the whole backlog. */
export const AGE_OUT_BATCH = 500;
/** How long a job kept on a letter collision waits before a pass looks at it again (it is never claimed meanwhile). */
export const AGE_OUT_RETAIN_SECONDS = 3600;
/** The `dead_lettered` event error code of a job set aside for its age. */
export const AGED_OUT_CODE = "aged_out";

export function isSummaryClaimStage(stage: QueuedStage): boolean {
  return (SUMMARY_CLAIM_STAGES as readonly QueuedStage[]).includes(stage);
}

function boundedSetting(name: string, value: number | undefined, min: number, max: number, stage: QueuedStage) {
  if (value === undefined) return undefined;
  if (!Number.isInteger(value) || value < min || value > max)
    throw new Error(`${name} must be an integer from ${min} to ${max}`);
  return isSummaryClaimStage(stage) ? value : undefined;
}

/**
 * The window in hours a consumer of `stage` claims fresh-first with, or
 * undefined for none. A value outside 1..168 (or not an integer) throws, for
 * every stage, so a bad setting never silently means FIFO.
 */
export function freshFirstHoursFor(stage: QueuedStage, hours: number | undefined): number | undefined {
  return boundedSetting("fresh-first claim hours", hours, FRESH_FIRST_HOURS_MIN, FRESH_FIRST_HOURS_MAX, stage);
}

/** The maximum job age in days for `stage`, or undefined for none; outside 1..365 throws, for every stage. */
export function maxAgeDaysFor(stage: QueuedStage, days: number | undefined): number | undefined {
  return boundedSetting("maximum job age days", days, MAX_AGE_DAYS_MIN, MAX_AGE_DAYS_MAX, stage);
}

/** The literal stage list the partial index (supabase/pending/pipeline_jobs_fresh_first.sql) carries. */
const SUMMARY_STAGE_LIST = SUMMARY_CLAIM_STAGES.map(s => `'${s}'`).join(", ");

/**
 * The summary claim with either setting on: $1 stage, $2 batch size, $3 lease
 * seconds, $4 lease id, then the window hours and/or the maximum age days at the
 * placeholders `ref` names. One statement, one lease, as the FIFO claim.
 *
 * Freshness-first:
 * - `fresh`: claimable jobs enqueued in the window, oldest first, at most $2,
 *   FOR UPDATE SKIP LOCKED. The literal stage list matches the partial index,
 *   so the planner proves it for a generic plan too. Materialized: evaluated
 *   (and locked) once.
 * - `rest`: the FIFO claim (visible_at, id) for whatever room is left, never a
 *   job `fresh` already holds. LIMIT 0 when `fresh` fills the batch, so it then
 *   reads and locks nothing.
 * - `next`: both, capped at $2 (a no-op bound that gives the planner the batch
 *   size, so the UPDATE probes the primary key instead of scanning the table).
 * The rows come back fresh first, then FIFO, in claim order.
 *
 * Maximum age alone: the FIFO claim with one more condition. With a maximum age
 * every selection requires enqueued_at within it, so an aged job not yet set
 * aside is never claimed.
 */
function summaryClaimSql(jobs: string, ref: { hours?: string; days?: string }) {
  const young = ref.days ? `
              AND enqueued_at >= now() - make_interval(days => ${ref.days}::integer)` : "";
  if (!ref.hours)
    return `WITH next AS (
           SELECT id FROM ${jobs}
            WHERE stage = $1 AND visible_at <= now()${young}
            ORDER BY visible_at, id
            LIMIT $2
            FOR UPDATE SKIP LOCKED
         )
         UPDATE ${jobs} AS j
            SET visible_at = now() + make_interval(secs => $3::integer),
                lease_id = $4::uuid
           FROM next
          WHERE j.id = next.id
         RETURNING j.id::text AS id`;
  return `WITH fresh AS MATERIALIZED (
           SELECT id, enqueued_at FROM ${jobs}
            WHERE stage = $1 AND stage IN (${SUMMARY_STAGE_LIST})
              AND visible_at <= now()
              AND enqueued_at >= now() - make_interval(hours => ${ref.hours}::integer)${young}
            ORDER BY enqueued_at, id
            LIMIT $2::integer
            FOR UPDATE SKIP LOCKED
         ), rest AS (
           SELECT id, visible_at FROM ${jobs}
            WHERE stage = $1 AND visible_at <= now()${young}
              AND id NOT IN (SELECT id FROM fresh)
            ORDER BY visible_at, id
            LIMIT greatest($2::integer - (SELECT count(*) FROM fresh), 0)
            FOR UPDATE SKIP LOCKED
         ), next AS (
           SELECT id, 0 AS tier, enqueued_at AS since FROM fresh
           UNION ALL
           SELECT id, 1 AS tier, visible_at AS since FROM rest
           LIMIT $2::integer
         ), claimed AS (
           UPDATE ${jobs} AS j
              SET visible_at = now() + make_interval(secs => $3::integer),
                  lease_id = $4::uuid
             FROM next
            WHERE j.id = next.id
           RETURNING j.id, next.tier, next.since
         )
         SELECT id::text AS id FROM claimed ORDER BY tier, since, id`;
}

/**
 * Age-out step 1, the set-aside lease: $1 stage, $2 maximum age days, $3 batch
 * bound, $4 lease seconds, $5 lease id. Leases at most $3 jobs enqueued before
 * the cutoff, oldest first (a range scan of the partial index from its start),
 * skipping rows another transaction holds (SKIP LOCKED) and rows under a live
 * delivery lease. The lease keeps them out of every claim until step 2 moves
 * them; a crash leaves them to be set aside again once it expires. Nothing is
 * written anywhere else.
 */
function ageOutLeaseSql(jobs: string) {
  return `WITH aged AS (
           SELECT id FROM ${jobs}
            WHERE stage = $1 AND stage IN (${SUMMARY_STAGE_LIST})
              AND enqueued_at < now() - make_interval(days => $2::integer)
              AND (lease_id IS NULL OR visible_at <= now())
            ORDER BY enqueued_at, id
            LIMIT $3::integer
            FOR UPDATE SKIP LOCKED
         )
         UPDATE ${jobs} AS j
            SET visible_at = now() + make_interval(secs => $4::integer),
                lease_id = $5::uuid
           FROM aged
          WHERE j.id = aged.id
         RETURNING j.id::text AS id, j.stage, j.org_id, j.workspace_id, j.work_key,
                   j.trace_id::text AS trace_id, j.attempts, j.message->'ctx'->>'harness' AS harness`;
}

/**
 * Age-out step 2, the transfer: ONE statement, so one transaction. $1 is a JSON
 * array of {job_id, letter_id, event_key, harness} for the leased jobs, $2 this
 * pass's lease id, $3 how long a retained job is held before a pass looks at it
 * again. A source job is deleted ONLY when its own message is durably
 * recoverable after the statement; every other case fails closed and keeps it.
 * - `src`: the leased jobs that still carry this pass's lease, locked.
 * - `pick` / `created`: per canonical letter id (`deadLetterId`, so a successful
 *   replay resolves it like any letter) the oldest source inserts a NEW letter
 *   carrying exactly its message; ON CONFLICT DO NOTHING, so an existing letter
 *   (dead, replaying or resolved, or one a concurrent transaction just wrote) is
 *   never modified: dead_count, state, message and replay state stay as they are.
 * - `held`: the message the letter for each source's work holds after the
 *   statement: the one this statement created, else the existing one (the
 *   statement's snapshot; a letter committed concurrently is unknown, so null).
 * - `moved`: deletes a source only when that message equals its own (it created
 *   the letter, or a letter already holds identical content).
 * - `kept`: every other source (a different message under the same letter id:
 *   a sibling delivery in this batch, or an older letter) stays queued, still
 *   leased, held for $3 seconds; the claims never take it while it is aged.
 * - `events`: one `dead_lettered` event per moved job, error code `aged_out`,
 *   keyed by the source job id: the durable reason, in the same transaction, so
 *   a failed write fails the whole transfer and nothing is deleted.
 */
function ageOutTransferSql(jobs: string, letters: string, events: string) {
  return `WITH input AS (
           SELECT * FROM jsonb_to_recordset($1::jsonb)
             AS x(job_id bigint, letter_id text, event_key text, harness text)
         ), src AS MATERIALIZED (
           SELECT j.id, i.letter_id, i.event_key, i.harness, j.stage, j.trace_id, j.org_id,
                  j.workspace_id, j.session_id, j.machine_id, j.message, j.attempts, j.work_key
             FROM ${jobs} AS j JOIN input AS i ON i.job_id = j.id
            WHERE j.lease_id = $2::uuid
              FOR UPDATE OF j
         ), pick AS (
           SELECT DISTINCT ON (letter_id) id, letter_id FROM src ORDER BY letter_id, id
         ), created AS (
           INSERT INTO ${letters}
             (id, stage, trace_id, org_id, workspace_id, session_id, machine_id, message, first_dead_at, last_dead_at)
           SELECT s.letter_id, s.stage, s.trace_id, s.org_id, s.workspace_id, s.session_id, s.machine_id,
                  s.message, now(), now()
             FROM src AS s JOIN pick AS p ON p.id = s.id
           ON CONFLICT (id) DO NOTHING
           RETURNING id, message
         ), held AS (
           SELECT s.*, coalesce(c.message, d.message) AS letter_message,
                  (c.id IS NOT NULL AND p.id = s.id) AS created
             FROM src AS s
             JOIN pick AS p ON p.letter_id = s.letter_id
             LEFT JOIN created AS c ON c.id = s.letter_id
             LEFT JOIN ${letters} AS d ON d.id = s.letter_id
         ), moved AS (
           DELETE FROM ${jobs} AS j USING held AS h
            WHERE j.id = h.id AND j.lease_id = $2::uuid AND h.letter_message = h.message
           RETURNING h.*
         ), kept AS (
           UPDATE ${jobs} AS j
              SET visible_at = now() + make_interval(secs => $3::integer)
             FROM held AS h
            WHERE j.id = h.id AND j.lease_id = $2::uuid AND h.letter_message IS DISTINCT FROM h.message
           RETURNING j.id
         ), events AS (
           INSERT INTO ${events}
             (trace_id, workspace_id, org_id, machine_id, harness, session_id, stage, status, attempt,
              error, attrs, at, idempotency_key)
           SELECT m.trace_id, m.workspace_id, m.org_id, m.machine_id, m.harness, m.session_id, m.stage,
                  'dead_lettered', greatest(m.attempts, 1),
                  jsonb_build_object('code', '${AGED_OUT_CODE}', 'name', 'PipelineError',
                                     'message', 'job older than the maximum age', 'retryable', false),
                  jsonb_build_object('work_key', m.work_key, 'dead_letter_id', m.letter_id,
                                     'source_job_id', m.id::text,
                                     'letter', CASE WHEN m.created THEN 'created' ELSE 'identical' END),
                  now(), m.event_key
             FROM moved AS m
           RETURNING 1
         )
         SELECT (SELECT count(*) FROM moved)::int AS moved,
                (SELECT count(*) FROM kept)::int AS retained,
                (SELECT count(*) FROM events)::int AS reasons`;
}

/** What the age-out passes since the last `takeAgeOut` did. */
export interface AgeOutResult {
  /** Jobs moved: each removed from the queue with its recoverable letter and its `aged_out` event, atomically. */
  agedOut: number;
  /** Jobs whose transfer failed (or 1 for a lease statement that failed); they stay leased and are set aside again once the lease expires. */
  failed: number;
  /**
   * Jobs kept on a letter collision (`letter_collision`): their work's letter holds a different message, so
   * deleting them would lose theirs. They stay queued, never claimed while aged, and are looked at again after
   * AGE_OUT_RETAIN_SECONDS.
   */
  retained: number;
}

export interface PollResult {
  claimed: number;
  acked: number;
  retried: number;
  /** Jobs that ran out of attempts and were handed to the DLQ path. */
  exhausted: number;
}

type ClaimedJob = {
  id: string;
  dlq: boolean;
  attempts: number;
  message: unknown;
};

/** A started stage delivery; the original message remains opaque to the runtime. */
export interface PostgresStageWorkItem extends WorkItemIdentity {
  readonly type: "stage-message";
  readonly message: unknown;
  readonly deadLetter: boolean;
}

export interface PostgresStageConsumer {
  readonly source: WorkSource<PostgresStageWorkItem>;
  readonly work: PipelineWork<PostgresStageWorkItem>;
  /** Statistics for the last claim batch, including claims whose lease was lost. */
  result(): PollResult;
  /** Age-out totals since the last call (SUMMARY_MAX_AGE_DAYS), then reset; zeros when it is off. */
  takeAgeOut(): AgeOutResult;
}

const emptyPollResult = (): PollResult => ({ claimed: 0, acked: 0, retried: 0, exhausted: 0 });

/**
 * Adapts the existing fenced queue lifecycle to the portable worker runtime.
 * Claiming does not count an attempt. `start` renews waiting claims and starts
 * one delivery; settlement is fenced by that delivery's original lease token.
 * Keep this source/work pair with one binding. Separate consumers may share SQL.
 */
export function postgresStageConsumer(options: PostgresConsumerOptions): PostgresStageConsumer {
  const jobs = table(options);
  const { sql, stage } = options;
  const leaseSeconds = Math.max(1, Math.floor(options.leaseSeconds ?? 300));
  const maxAttempts = Math.max(1, options.maxAttempts ?? STAGE_REGISTRY[stage].maxAttempts);
  const freshHours = freshFirstHoursFor(stage, options.freshFirstHours);
  const maxAgeDays = maxAgeDaysFor(stage, options.maxAgeDays);
  // Either summary setting on: the summary claim, its parameters after the four the FIFO claim takes.
  const policyParams = [...(freshHours === undefined ? [] : [freshHours]), ...(maxAgeDays === undefined ? [] : [maxAgeDays])];
  const policySql = policyParams.length === 0 ? undefined : summaryClaimSql(jobs, {
    ...(freshHours === undefined ? {} : { hours: "$5" }),
    ...(maxAgeDays === undefined ? {} : { days: freshHours === undefined ? "$5" : "$6" }),
  });
  const ageOutLease = maxAgeDays === undefined ? undefined : ageOutLeaseSql(jobs);
  const ageOutTransfer = maxAgeDays === undefined ? undefined
    : ageOutTransferSql(jobs, sibling(options, "pipeline_dead_letters"), sibling(options, "pipeline_events"));
  let ageOutTotals: AgeOutResult = { agedOut: 0, failed: 0, retained: 0 };
  /**
   * One bounded set-aside pass before a claim: lease up to AGE_OUT_BATCH aged
   * jobs, then move them in one transfer statement (ageOutTransferSql), fenced
   * by that lease. It writes the dead letters and events itself, in the same
   * transaction as the delete, so it does not go through `deps.deadLetters` or
   * `deps.sink`. A job is deleted only when its own message is recoverable from
   * a letter afterwards; on a collision it is kept (counted as `retained`).
   * Failures never stop the claim that follows: a job whose transfer failed
   * stays leased, untouched, and is set aside again once the lease expires.
   */
  const setAsideAged = async () => {
    if (ageOutLease === undefined || ageOutTransfer === undefined) return;
    const leaseId = crypto.randomUUID();
    let leased: AgedRow[];
    try {
      leased = (await sql.query<AgedRow>(ageOutLease, [stage, maxAgeDays, AGE_OUT_BATCH, leaseSeconds, leaseId])).rows;
    } catch {
      ageOutTotals.failed += 1;
      return;
    }
    if (!leased.length) return;
    const input = leased.map(row => ({
      job_id: row.id,
      letter_id: deadLetterId(row.stage, { orgId: row.org_id, workspaceId: row.workspace_id }, row.work_key),
      event_key: pipelineEventKey(row.trace_id, row.stage, "dead_lettered", Math.max(1, row.attempts), `${row.work_key}:${AGED_OUT_CODE}:${row.id}`),
      harness: row.harness,
    }));
    try {
      const { rows: [done] } = await sql.query<{ moved: number; retained: number }>(
        ageOutTransfer, [JSON.stringify(input), leaseId, AGE_OUT_RETAIN_SECONDS]);
      ageOutTotals.agedOut += done?.moved ?? 0;
      ageOutTotals.retained += done?.retained ?? 0;
    } catch {
      ageOutTotals.failed += leased.length;
    }
  };
  type Batch = { leaseId: string; ids: string[]; result: PollResult };
  type Claim = { batch: Batch; index: number; row?: ClaimedJob; fatal?: { error: unknown }; leaveLeased?: boolean };
  // Lease authority belongs to the claim object, never a mutable job id or body.
  const claims = new WeakMap<PostgresStageWorkItem, Claim>();
  let lastResult = emptyPollResult();
  const owned = (item: PostgresStageWorkItem): Claim => {
    const claim = claims.get(item);
    if (!claim) throw new PipelineError("invalid_stage_claim", "unknown stage claim", false);
    return claim;
  };
  const source: WorkSource<PostgresStageWorkItem> = {
    async claim(max) {
      // SUMMARY_MAX_AGE_DAYS on (summary stages only): one bounded set-aside pass first.
      await setAsideAged();
      const leaseId = crypto.randomUUID();
      // SUMMARY_FRESH_FIRST_HOURS / SUMMARY_MAX_AGE_DAYS on (summary stages only): the summary
      // claim. Both off: the FIFO claim below, unchanged.
      const { rows } = policySql !== undefined
        ? await sql.query<{ id: string }>(policySql, [stage, Math.max(1, max), leaseSeconds, leaseId, ...policyParams])
        : await sql.query<{ id: string }>(
        `WITH next AS (
           SELECT id FROM ${jobs}
            WHERE stage = $1 AND visible_at <= now()
            ORDER BY visible_at, id
            LIMIT $2
            FOR UPDATE SKIP LOCKED
         )
         UPDATE ${jobs} AS j
            SET visible_at = now() + make_interval(secs => $3::integer),
                lease_id = $4::uuid
           FROM next
          WHERE j.id = next.id
         RETURNING j.id::text AS id`,
        [stage, Math.max(1, max), leaseSeconds, leaseId],
      );
      lastResult = { ...emptyPollResult(), claimed: rows.length };
      const batch: Batch = { leaseId, ids: rows.map(r => r.id), result: lastResult };
      return rows.map((row, index) => {
        // These placeholders are never delivered to PipelineWork: start loads
        // the message and counts the actual attempt immediately before handling.
        const item: PostgresStageWorkItem = { type: "stage-message", id: row.id, attempt: 0, message: undefined, deadLetter: false };
        claims.set(item, { batch, index });
        return item;
      });
    },
    async start(item) {
      const claim = owned(item);
      const { batch, index } = claim;
      if (index + 1 < batch.ids.length) await sql.query(
        `UPDATE ${jobs}
            SET visible_at = now() + make_interval(secs => $3::integer)
          WHERE id = ANY($1::bigint[]) AND lease_id = $2::uuid`,
        [batch.ids.slice(index + 1), batch.leaseId, leaseSeconds],
      );
      const { rows: [row] } = await sql.query<ClaimedJob>(
        `UPDATE ${jobs}
            SET dlq = dlq OR attempts >= $4,
                attempts = CASE WHEN NOT dlq AND attempts >= $4 THEN 1
                                  ELSE attempts + 1 END,
                visible_at = now() + make_interval(secs => $3::integer)
          WHERE id = $1::bigint AND lease_id = $2::uuid
          RETURNING id::text AS id, dlq, attempts, message`,
        [batch.ids[index], batch.leaseId, leaseSeconds, maxAttempts],
      );
      if (!row) return undefined;
      claim.row = row;
      const started: PostgresStageWorkItem = { type: "stage-message", id: row.id, attempt: row.attempts, message: row.message, deadLetter: row.dlq };
      claims.set(started, claim);
      return started;
    },
    async settle(item, outcome) {
      const claim = owned(item);
      if (claim.fatal) throw claim.fatal.error;
      if (claim.leaveLeased) return;
      const { row, batch } = claim;
      if (!row) throw new PipelineError("invalid_stage_claim", "stage delivery was not started", false);
      if (outcome.status === "done") {
        const { rows } = await sql.query(`DELETE FROM ${jobs} WHERE id = $1::bigint AND lease_id = $2::uuid RETURNING id`, [row.id, batch.leaseId]);
        batch.result.acked += rows.length;
        return;
      }
      const exhausted = !row.dlq && (outcome.status === "dead" || row.attempts >= maxAttempts);
      const delay = outcome.status === "retry" ? Math.floor(outcome.delaySeconds) : 0;
      const { rows } = await sql.query(
        `UPDATE ${jobs}
            SET visible_at = now() + make_interval(secs => $3::integer),
                lease_id = NULL,
                dlq = dlq OR $4::boolean,
                attempts = CASE WHEN $4::boolean THEN 0 ELSE attempts END
          WHERE id = $1::bigint AND lease_id = $2::uuid
          RETURNING id`,
        [row.id, batch.leaseId, exhausted ? 0 : delay, exhausted],
      );
      if (!rows.length) return;
      if (exhausted) batch.result.exhausted += 1;
      else batch.result.retried += 1;
    },
  };
  const work: PipelineWork<PostgresStageWorkItem> = {
    schedules: [],
    async handle(items) {
      const outcomes = new Map<string, WorkOutcome>();
      for (const item of items) {
        if (item.type !== "stage-message") {
          outcomes.set(item.id, { status: "dead", code: "unsupported_stage_work" });
          continue;
        }
        const claim = owned(item);
        const row = claim.row;
        if (!row) throw new PipelineError("invalid_stage_claim", "stage delivery was not started", false);
        let decision: { retry?: number } | undefined;
        try {
          await handleStageQueue({
            queue: stageQueueName(stage, row.dlq ? "-dlq" : ""),
            messages: [{
              body: row.message,
              attempts: row.attempts,
              ack: () => { decision ??= {}; },
              retry: (retry?: { delaySeconds?: number }) => { decision ??= { retry: retry?.delaySeconds ?? 0 }; },
            }],
          }, options.deps);
        } catch (error) {
          // Preserve the old poller's fatal infrastructure-error boundary:
          // leave this and later claims leased, abort this batch, let recovery
          // redeliver them. The generic runtime's fallback must not ack them.
          claim.fatal = { error };
          throw error;
        }
        if (!decision) {
          claim.leaveLeased = true;
          continue;
        }
        outcomes.set(item.id, decision.retry === undefined
          ? { status: "done" }
          : { status: "retry", delaySeconds: decision.retry, code: "stage_retry" });
      }
      return outcomes;
    },
  };
  return {
    source,
    work,
    result: () => ({ ...lastResult }),
    takeAgeOut: () => {
      const taken = ageOutTotals;
      ageOutTotals = { agedOut: 0, failed: 0, retained: 0 };
      return taken;
    },
  };
}

/** Compatibility entry point: the portable worker runtime now drives each delivery. */
export async function pollPostgresStage(options: PostgresConsumerOptions): Promise<PollResult> {
  const consumer = postgresStageConsumer(options);
  const binding = createWorkerRuntime({ source: consumer.source, batchSize: options.batchSize ?? 10 }).bind(consumer.work);
  await binding.tick();
  return consumer.result();
}

/** Everything sent, by stage; `drain` runs it through the real consumer. */
export class MemoryPipelineQueue implements PipelineQueue {
  readonly backend = "memory" as const;
  readonly sent: StageMessage[] = [];

  async send(message: StageMessage) {
    checked(message);
    this.sent.push(structuredClone(message));
  }

  async sendBatch(messages: readonly StageMessage[]) {
    for (const message of messages) await this.send(message);
  }

  take(stage?: QueuedStage) {
    const taken = this.sent.filter((m) => !stage || m.stage === stage);
    for (const message of taken)
      this.sent.splice(this.sent.indexOf(message), 1);
    return taken;
  }
}
