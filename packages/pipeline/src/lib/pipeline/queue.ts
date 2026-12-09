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
  options: PostgresProducerOptions = {},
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
  if (options.coalesceSummaries !== true)
    return {
      backend: "postgres",
      send: (message, send) => insert([message], send),
      sendBatch: insert,
    };
  const statement = coalesceSql(jobs);
  const coalesced = async (messages: readonly StageMessage[], send?: SendOptions) => {
    if (!messages.length) return;
    // A send with a delay promises a first-delivery hold: it is never merged with a job due at another time.
    if (delayOf(send) > 0) return insert(messages, send);
    for (const message of messages) checked(message);
    const plain: StageMessage[] = [];
    const keyed: { message: StageMessage; key: NonNullable<ReturnType<typeof coalesceIdentity>>; lock: string }[] = [];
    for (const message of messages) {
      const key = coalesceIdentity(message);
      // One lock per session and machine, shared by both summary stages: a transaction that enqueues both kinds
      // takes it once (advisory locks are re-entrant), in whichever stage order it sends them.
      if (key) keyed.push({ message, key, lock: COALESCE_LOCK_PREFIX + JSON.stringify([key.org, key.workspace, key.harness, key.session, key.machine]) });
      else plain.push(message);
    }
    await insert(plain, send);
    // One lock order for every batch, so two transactions enqueuing several sessions never wait on each other in
    // a cycle (a stable sort: messages for one session keep their order).
    keyed.sort((a, b) => (a.lock < b.lock ? -1 : a.lock > b.lock ? 1 : 0));
    for (const { message, key, lock } of keyed) {
      await sql.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [lock]);
      await sql.query(statement, [
        JSON.stringify(message), key.stage, key.org, key.workspace,
        key.harness, key.session, key.machine, key.revision, key.manifestKey,
      ]);
    }
  };
  return {
    backend: "postgres",
    send: (message, send) => coalesced([message], send),
    sendBatch: coalesced,
  };
}

export interface PostgresProducerOptions extends PostgresQueueOptions {
  /**
   * SUMMARY_ENQUEUE_COALESCE (default off). True: a `COALESCED_STAGES` message
   * with a full session identity and a numeric revision keeps at most one
   * pending, never-delivered job per (org, workspace, harness, session,
   * machine, stage) instead of adding one per revision (`coalesceSql`). Every
   * other message, every send with a delay (`delaySeconds` > 0: its
   * first-delivery hold is never merged with a job due at another time), and
   * every message with this unset, takes today's INSERT.
   *
   * `sql` MUST be ONE open transaction (one connection inside BEGIN ... COMMIT):
   * the per-session advisory lock that makes concurrent enqueuers safe is held until
   * that transaction ends. A pool that runs each query on its own connection
   * would release it at once. Needs exactly table-level SELECT, INSERT and
   * DELETE on pipeline_jobs (`postgresCoalescePrivileged` checks them).
   */
  coalesceSummaries?: boolean;
}

/** The stages `coalesceSummaries` applies to. Every other stage always takes the plain INSERT. */
export const COALESCED_STAGES = ["summary-short", "summary-long"] as const satisfies readonly QueuedStage[];

/** The advisory lock namespace of one session and machine (hashed with hashtextextended, seed 0). */
export const COALESCE_LOCK_PREFIX = "96bulls:summary-enqueue:";

const nonEmpty = (value: unknown): value is string => typeof value === "string" && value.length > 0;

/**
 * The key and revision a message coalesces under, or undefined when it must be
 * inserted as is: not a coalesced stage, no safe-integer revision, no manifest
 * key, a deleted pointer, or an incomplete or self-contradictory identity. The
 * identity is the one the session index keys its row by (hoopdb/index.ts: the
 * pointer's field, else the context's), and the context must agree with the
 * pointer wherever both carry one, because the job row's session and machine
 * columns come from the context.
 */
export function coalesceIdentity(message: StageMessage):
  | { stage: QueuedStage; org: string; workspace: string; harness: string; session: string; machine: string; revision: number; manifestKey: string }
  | undefined {
  if (!(COALESCED_STAGES as readonly string[]).includes(message.stage)) return undefined;
  const revision = message.revision;
  if (typeof revision !== "number" || !Number.isSafeInteger(revision) || revision < 0) return undefined;
  const payload = message.payload as Record<string, unknown> | null;
  if (!payload || typeof payload !== "object" || !nonEmpty(payload.manifestKey) || payload.deleted === true) return undefined;
  const { ctx } = message;
  const same = (field: unknown, value: string | undefined) => field === undefined || field === value;
  if (!nonEmpty(ctx.sessionId) || !nonEmpty(ctx.machineId)) return undefined;
  if (!same(payload.workspaceId, ctx.workspaceId) || !same(payload.sessionId, ctx.sessionId) || !same(payload.machineId, ctx.machineId))
    return undefined;
  if (payload.harness !== undefined && ctx.harness !== undefined && payload.harness !== ctx.harness) return undefined;
  const harness = payload.harness ?? ctx.harness;
  if (!nonEmpty(harness)) return undefined;
  return {
    stage: message.stage as QueuedStage,
    org: ctx.orgId,
    workspace: ctx.workspaceId,
    harness,
    session: ctx.sessionId,
    machine: ctx.machineId,
    revision,
    manifestKey: payload.manifestKey,
  };
}

/**
 * One coalesced enqueue of a message due NOW (a send with a delay never gets
 * here: it takes the plain INSERT), run after `pg_advisory_xact_lock` on the
 * session, in the same transaction. $1 message, $2 stage, $3 org, $4
 * workspace, $5 harness, $6 session, $7 machine, $8 revision, $9 manifest key.
 *
 * - `stored`: this key's jobs that were never delivered and are claimable now:
 *   not dead-lettered, no attempt counted, and visible_at <= statement_timestamp(), i.e.
 *   unleased and due, or under a lease that has expired (a claim that never
 *   started). A job under a live lease (a consumer's claim, or an age-out pass
 *   holding it), a delayed send not yet due, or one retrying after a delivery
 *   is never touched, and never coverage: the message is inserted beside it.
 * - `eligible`: of those, only rows a consumer would accept and that pass
 *   exactly what `checked()` and `coalesceIdentity` require of an incoming
 *   message: the envelope (`v` = 1, the stage, a context object with a valid
 *   non-nil uuid trace id, a non-empty string work key), a payload object with a
 *   non-empty manifest key, not a deleted pointer, a context that names this
 *   org, workspace, session and machine, payload ids that agree with it
 *   wherever present, a harness on which payload and context agree, and a
 *   safe-integer revision >= 0. Any other row (legacy, invalid, deleted,
 *   keyless, self-contradictory) is neither coverage nor a replacement target:
 *   it stays exactly as it is and the message is inserted beside it.
 * - `covering`: the eligible job with the newest revision that already carries
 *   this revision of this manifest key or a newer one. It is REFRESHED, never
 *   merely trusted: deleted and re-inserted with its own message and
 *   visible_at (queue position kept) and a new enqueue time, so it is exactly
 *   as deliverable as the message would have been under every claim policy
 *   (FIFO, fresh-first, SUMMARY_MAX_AGE_DAYS). The message itself is not
 *   written.
 * - otherwise `target`, the eligible job first in claim order (visible_at, id),
 *   is replaced: deleted, and this message inserted with its visible_at (already
 *   due, so never earlier than this message's own due time, which is now) and a
 *   new enqueue time (the id, trace id, work key and context are the new
 *   message's).
 * - either DELETE re-checks the not-in-flight condition on the row's latest
 *   version (READ COMMITTED re-evaluation). If a consumer claim or an age-out
 *   lease took the row meanwhile, nothing is deleted and the message is
 *   inserted as a fresh job: suppression only ever rests on a job this
 *   statement itself just made deliverable. Deleting also fences an expired
 *   claim: its start and settle match on the job id, which no longer exists.
 * - no eligible job: the message is inserted, exactly as the plain INSERT would.
 *
 * "Now" is statement_timestamp(), not now(): now() is this transaction's start,
 * which can precede the start (and so the visible_at) of a producer that
 * committed while this one waited for the session lock; that due job would
 * then look not yet due and a second pending job would be inserted. The
 * statement starts after the lock is granted, so after any such commit.
 *
 * No row lock (FOR UPDATE would need UPDATE privilege): producers are serialized
 * by the advisory lock, consumers and age-out by the DELETE's re-check. The
 * statement needs exactly SELECT, INSERT and DELETE on the table
 * (`COALESCE_PRIVILEGE_SQL`).
 */
function coalesceSql(jobs: string) {
  return `WITH stored AS (
           SELECT id, visible_at, message
             FROM ${jobs}
            WHERE stage = $2 AND org_id = $3 AND workspace_id = $4
              AND session_id = $6 AND machine_id = $7
              AND NOT dlq AND attempts = 0
              AND visible_at <= statement_timestamp()
         ), keyed AS (
           SELECT id, visible_at,
                  CASE WHEN jsonb_typeof(message->'revision') = 'number'
                       THEN (message->'revision')::numeric END AS revision,
                  message#>>'{payload,manifestKey}' AS manifest_key
             FROM stored
            WHERE message->'v' = '1'::jsonb
              AND jsonb_typeof(message->'stage') = 'string' AND message->>'stage' = $2
              AND jsonb_typeof(message->'ctx') = 'object'
              AND jsonb_typeof(message#>'{ctx,traceId}') = 'string'
              AND message#>>'{ctx,traceId}' ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
              AND message#>>'{ctx,traceId}' <> '00000000-0000-0000-0000-000000000000'
              AND jsonb_typeof(message->'workKey') = 'string' AND message->>'workKey' <> ''
              AND jsonb_typeof(message->'payload') = 'object'
              AND jsonb_typeof(message#>'{payload,manifestKey}') = 'string'
              AND message#>>'{payload,manifestKey}' <> ''
              AND message#>'{payload,deleted}' IS DISTINCT FROM 'true'::jsonb
              AND message#>'{ctx,orgId}' = to_jsonb($3::text)
              AND message#>'{ctx,workspaceId}' = to_jsonb($4::text)
              AND message#>'{ctx,sessionId}' = to_jsonb($6::text)
              AND message#>'{ctx,machineId}' = to_jsonb($7::text)
              AND (message#>'{payload,workspaceId}' IS NULL OR message#>'{payload,workspaceId}' = to_jsonb($4::text))
              AND (message#>'{payload,sessionId}' IS NULL OR message#>'{payload,sessionId}' = to_jsonb($6::text))
              AND (message#>'{payload,machineId}' IS NULL OR message#>'{payload,machineId}' = to_jsonb($7::text))
              AND (message#>'{payload,harness}' IS NULL OR message#>'{ctx,harness}' IS NULL
                   OR message#>'{payload,harness}' = message#>'{ctx,harness}')
              AND coalesce(message#>'{payload,harness}', message#>'{ctx,harness}') = to_jsonb($5::text)
         ), eligible AS (
           SELECT id, visible_at, revision, manifest_key FROM keyed
            WHERE revision >= 0 AND revision = trunc(revision) AND revision <= 9007199254740991
         ), covering AS (
           SELECT id, visible_at FROM eligible
            WHERE revision > $8::bigint OR (revision = $8::bigint AND manifest_key = $9)
            ORDER BY revision DESC, visible_at, id
            LIMIT 1
         ), target AS (
           SELECT id, visible_at FROM eligible
            WHERE NOT EXISTS (SELECT 1 FROM covering)
            ORDER BY visible_at, id
            LIMIT 1
         ), chosen AS (
           SELECT id, visible_at, true AS refresh FROM covering
           UNION ALL
           SELECT id, visible_at, false AS refresh FROM target
         ), removed AS (
           DELETE FROM ${jobs} AS j USING chosen
            WHERE j.id = chosen.id
              AND NOT j.dlq AND j.attempts = 0
              AND j.visible_at <= statement_timestamp()
           RETURNING chosen.refresh, chosen.visible_at, j.message
         ), inserted AS (
           INSERT INTO ${jobs} (stage, work_key, trace_id, org_id, workspace_id,
                                session_id, machine_id, message, visible_at)
           SELECT x.m->>'stage', x.m->>'workKey', (x.m->'ctx'->>'traceId')::uuid,
                  x.m->'ctx'->>'orgId', x.m->'ctx'->>'workspaceId',
                  x.m->'ctx'->>'sessionId', x.m->'ctx'->>'machineId', x.m, x.at
             FROM (
               SELECT r.message AS m, r.visible_at AS at FROM removed AS r WHERE r.refresh
               UNION ALL
               SELECT $1::jsonb,
                      coalesce((SELECT r.visible_at FROM removed AS r WHERE NOT r.refresh), now())
                WHERE NOT EXISTS (SELECT 1 FROM removed AS r WHERE r.refresh)
             ) AS x (m, at)
           RETURNING id
         )
         SELECT (SELECT count(*) FROM removed WHERE refresh)::integer AS refreshed,
                (SELECT count(*) FROM removed WHERE NOT refresh)::integer AS replaced,
                (SELECT count(*) FROM inserted)::integer AS inserted`;
}

/** The table privileges `coalesceSql` executes with, all required at table level: nothing more, nothing less. */
export const COALESCE_TABLE_PRIVILEGES = ["SELECT", "INSERT", "DELETE"] as const;

/**
 * Whether the connecting role holds everything `coalesceSql` needs: USAGE on
 * the schema ($1) and table-level SELECT, INSERT and DELETE on the queue table
 * ($2). A column-level grant does not count (the probe then says no, and the
 * caller keeps the plain INSERT). Constants plus two name parameters.
 */
export const COALESCE_PRIVILEGE_SQL = `SELECT has_schema_privilege($1::text, 'USAGE')
          AND has_table_privilege($2::text, 'SELECT')
          AND has_table_privilege($2::text, 'INSERT')
          AND has_table_privilege($2::text, 'DELETE') AS ok`;

/** Runs `COALESCE_PRIVILEGE_SQL` for this queue's table; true only for an explicit true. Throws what the query throws. */
export async function postgresCoalescePrivileged(sql: SqlExecutor, options: PostgresQueueOptions = {}): Promise<boolean> {
  const jobs = table(options);
  const { rows } = await sql.query<{ ok: unknown }>(COALESCE_PRIVILEGE_SQL, [jobs.split(".")[0], jobs]);
  return rows[0]?.ok === true;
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
   * but only when that transaction inserted the job's own letter; a job whose
   * work already has a letter stays queued (fail closed).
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
 * again. A source job is deleted ONLY when this same statement freshly inserted
 * its recovery letter (the INSERT's RETURNING proves it); every other case fails
 * closed and keeps the job. No deletion ever rests on an existing letter.
 * - `src`: the leased jobs that still carry this pass's lease, locked.
 * - `pick` / `created`: per canonical letter id (`deadLetterId`, so a successful
 *   replay resolves it like any letter) the oldest source inserts a NEW letter
 *   carrying exactly its message. ON CONFLICT DO NOTHING: an existing letter
 *   (dead, replaying or resolved, identical or not, or one a concurrent
 *   transaction holds or just committed) is never modified, and its source is
 *   not moved.
 * - `moved`: deletes exactly the sources whose own letter is in `created`.
 * - `kept`: every other source (another queued copy of the same work, or any
 *   collision with an existing letter) stays queued, still leased, held for $3
 *   seconds; the claims never take it while it is aged, and once the colliding
 *   letter is gone a later pass moves it into a fresh letter.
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
           RETURNING id
         ), owned AS (
           SELECT p.id FROM pick AS p JOIN created AS c ON c.id = p.letter_id
         ), moved AS (
           DELETE FROM ${jobs} AS j USING src AS s
            WHERE j.id = s.id AND j.lease_id = $2::uuid AND s.id IN (SELECT id FROM owned)
           RETURNING s.*
         ), kept AS (
           UPDATE ${jobs} AS j
              SET visible_at = now() + make_interval(secs => $3::integer)
             FROM src AS s
            WHERE j.id = s.id AND j.lease_id = $2::uuid AND s.id NOT IN (SELECT id FROM owned)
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
                                     'source_job_id', m.id::text),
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
  /** Jobs moved: each removed from the queue with the letter this pass inserted for it and its `aged_out` event, atomically. */
  agedOut: number;
  /** Jobs whose transfer failed (or 1 for a lease statement that failed); they stay leased and are set aside again once the lease expires. */
  failed: number;
  /**
   * Jobs kept on a letter collision (`letter_collision`): their work already has a letter (any state, any
   * message), or another queued copy of it took the letter this pass. They stay queued, never claimed while
   * aged, and are looked at again after AGE_OUT_RETAIN_SECONDS; once the colliding letter is gone they move.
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
   * `deps.sink`. A job is deleted only when this pass inserted its letter; on any
   * collision with an existing letter it is kept (counted as `retained`).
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
