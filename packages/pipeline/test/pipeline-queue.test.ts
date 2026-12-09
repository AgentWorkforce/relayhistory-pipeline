/**
 * The stage registry and the `PipelineQueue` backends. The Postgres backend runs
 * against the real `supabase/migrations` applied to local PGlite as
 * `service_role`; the Cloudflare backend against a recording stand-in for the
 * queue binding. Synthetic ids only; no hosted database or live queue.
 */
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import type { Bindings } from "../src/env.js";
import {
  AGE_OUT_BATCH,
  cloudflarePipelineQueue,
  InMemoryDeadLetterStore,
  PipelineRecorder,
  STORE_TIMEOUT_MS,
  InMemoryPipelineEventSink,
  isQueuedStage,
  manifestWorkKey,
  MemoryPipelineQueue,
  objectLandedHandler,
  PIPELINE_STAGES,
  PipelineError,
  pipelineErrorInfo,
  pipelineQueueDeps,
  pollPostgresStage,
  postgresDeadLetterStore,
  postgresPipelineQueue,
  postgresStageConsumer,
  type PostgresConsumerOptions,
  QUEUED_STAGES,
  replayDeadLetters,
  sessionIndexedHandler,
  STAGE_REGISTRY,
  stageBindings,
  stageForQueue,
  stageQueueName,
  uuidv7,
  type ObjectLandedPayload,
  type PipelineQueue,
  type QueuedStage,
  type SqlExecutor,
  type RawPointer,
  type StageMessage,
  type StageQueueDeps,
  type TraceContext,
} from "../src/lib/pipeline/index.js";
import { createWorkerRuntime } from "../src/runtime/workers.js";
import { SESSION_BOOTSTRAP_FILES } from "../../../src/hoopdb/session-bootstrap-chain.js";

const SUPABASE = new URL("../../../supabase/", import.meta.url).href;
const supabaseFile = (path: string) =>
  fileURLToPath(new URL(path, SUPABASE).href);
const WORKSPACE = "ws_synthetic";
const ORG = "org_synthetic";
const MANIFEST_KEY = `tenant-a/v1/ws=${WORKSPACE}/m=machine-synthetic/h=claude/d=2026/10/25/s=sess-synthetic-1/manifest.json`;

function ctx(traceId = uuidv7()): TraceContext {
  return { traceId, orgId: ORG, workspaceId: WORKSPACE };
}

function message(
  stage: QueuedStage,
  workKey = `${stage}-work`,
  payload: unknown = {},
): StageMessage {
  return { v: 1, stage, ctx: ctx(), workKey, payload };
}

function landed(payload: Partial<ObjectLandedPayload> = {}): StageMessage {
  const body: ObjectLandedPayload = {
    key: MANIFEST_KEY,
    kind: "manifest",
    etag: "etag-1",
    ...payload,
  };
  return {
    v: 1,
    stage: "object-landed",
    ctx: ctx(),
    workKey: manifestWorkKey(body),
    revision: 1,
    payload: body,
  };
}

beforeEach(() => {
  vi.spyOn(console, "info").mockImplementation(() => {});
  vi.spyOn(console, "warn").mockImplementation(() => {});
  vi.spyOn(console, "error").mockImplementation(() => {});
});
afterEach(() => {
  vi.restoreAllMocks();
});

describe("stage registry", () => {
  it("registers the queued stages", () => {
    expect(QUEUED_STAGES).toEqual([
      "object-landed",
      "session-indexed",
      "summary-short",
      "summary-long",
      "status-classify",
      "file-normalize",
      "file-maintenance",
      "backfill-activation",
      "search-index",
    ]);
    expect(
      QUEUED_STAGES.filter((stage) => STAGE_REGISTRY[stage].implemented),
    ).toEqual(["object-landed", "session-indexed", "backfill-activation", "search-index"]);
    const bindings = new Set<string>();
    for (const stage of QUEUED_STAGES) {
      const definition = STAGE_REGISTRY[stage];
      expect(definition.stage).toBe(stage);
      expect(PIPELINE_STAGES).toContain(stage);
      expect(definition.maxAttempts).toBeGreaterThan(0);
      for (const next of definition.next)
        expect(isQueuedStage(next)).toBe(true);
      bindings.add(definition.binding);
    }
    expect(bindings.size).toBe(QUEUED_STAGES.length);
  });

  it("names a queue and a DLQ for every stage and routes them back", () => {
    for (const stage of QUEUED_STAGES) {
      expect(stageForQueue(stageQueueName(stage))).toEqual({
        stage,
        dlq: false,
      });
      expect(stageForQueue(stageQueueName(stage, "-dev-dlq"))).toEqual({
        stage,
        dlq: true,
      });
    }
    expect(isQueuedStage("ingest")).toBe(false);
    expect(isQueuedStage("storage.event")).toBe(false);
  });

  it("quarantines work for a registered stub stage until it is implemented", async () => {
    const queue = new MemoryPipelineQueue();
    const sink = new InMemoryPipelineEventSink();
    const deadLetters = postgresDeadLetterStore(db);
    const deps = pipelineQueueDeps({} as Bindings, {
      queue,
      sink,
      deadLetters,
    });
    for (const stage of QUEUED_STAGES.filter(
      (stage) => !STAGE_REGISTRY[stage].implemented,
    ))
      expect(deps.handlers[stage]).toBeUndefined();
    await postgresPipelineQueue(db).send(message("summary-short"));
    const result = await pollPostgresStage({
      sql: db,
      stage: "summary-short",
      deps,
    });
    expect(result).toMatchObject({ claimed: 1, acked: 1 });
    expect(await deadLetters.list({ stage: "summary-short" })).toEqual([
      expect.objectContaining({
        id: `summary-short:${ORG}:${WORKSPACE}:summary-short-work`,
      }),
    ]);
    expect(sink.events.at(-1)).toMatchObject({
      stage: "summary-short",
      status: "dead_lettered",
      error: { code: "stage_not_configured" },
    });
  });

  it("takes a handler for a stub stage from the deployment", async () => {
    const deps = pipelineQueueDeps({} as Bindings, {
      queue: new MemoryPipelineQueue(),
      handlers: { "summary-short": async () => {} },
    });
    expect(deps.handlers["summary-short"]).toBeTypeOf("function");
  });
});

describe("object-landed fan-out", () => {
  function deps(queue: MemoryPipelineQueue) {
    return pipelineQueueDeps({} as Bindings, {
      queue,
      sink: new InMemoryPipelineEventSink(),
    });
  }

  it("carries provider, bucket and scrub verdict onto the pointer", async () => {
    const queue = new MemoryPipelineQueue();
    const handler = deps(queue).handlers["object-landed"]!;
    const body = landed({ provider: "s3", bucket: "raw", scrubbed: true });
    await handler(body, { record: async () => {} } as never, 1);
    const [indexed] = queue.take("session-indexed");
    expect(indexed!.workKey).toBe(`${MANIFEST_KEY}@etag-1`);
    expect(indexed!.payload).toMatchObject({
      manifestKey: MANIFEST_KEY,
      provider: "s3",
      bucket: "raw",
      scrubbed: true,
    });
    expect((indexed!.payload as RawPointer).deleted).toBeUndefined();
  });

  it("forwards a deleted manifest to the index only, under its own work key", async () => {
    const queue = new MemoryPipelineQueue();
    const handler = deps(queue).handlers["object-landed"]!;
    const body = landed({ deleted: true, etag: undefined });
    expect(body.workKey).toBe(`${MANIFEST_KEY}@deleted`);
    await handler(body, { record: async () => {} } as never, 1);
    expect(queue.take()).toEqual([
      expect.objectContaining({
        stage: "session-indexed",
        workKey: `${MANIFEST_KEY}@deleted`,
        payload: expect.objectContaining({ deleted: true }),
      }),
    ]);
  });

  it("passes the trace context and a skip through the index", async () => {
    const seen: TraceContext[] = [];
    const handler = sessionIndexedHandler({
      async upsertRawPointer(_pointer, context) {
        seen.push(context);
        return { status: "skipped", reason: "stale_revision" };
      },
    });
    const body = message("session-indexed", "k", { manifestKey: MANIFEST_KEY });
    expect(await handler(body, {} as never, 1)).toEqual({
      status: "skipped",
      reason: "stale_revision",
    });
    expect(seen).toEqual([body.ctx]);
  });
});

describe("replay and log exports", () => {
  it("sends every letter even when a log export stalls, and returns within the deadline", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout"] });
    try {
      vi.spyOn(PipelineRecorder.prototype, "flush").mockImplementation(
        () => new Promise<void>(() => {}),
      );
      const deadLetters = new InMemoryDeadLetterStore();
      for (const key of ["one", "two", "three"])
        await deadLetters.quarantine(
          message("session-indexed", key),
          new Date(),
        );
      const sent: string[] = [];
      let done = false;
      const replay = replayDeadLetters(
        {
          deadLetters,
          send: async (_stage, body) => {
            sent.push(body.workKey);
          },
          sink: new InMemoryPipelineEventSink(),
        },
        { dryRun: false },
      ).then((result) => {
        done = true;
        return result;
      });
      await vi.advanceTimersByTimeAsync(0);
      // Every send happened while the exports hang.
      expect(sent.sort()).toEqual(["one", "three", "two"]);
      expect(done).toBe(false);
      await vi.advanceTimersByTimeAsync(STORE_TIMEOUT_MS);
      expect((await replay).sent).toHaveLength(3);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("cloudflare backend", () => {
  class RecordingQueue {
    readonly sends: { body: StageMessage; options: unknown }[] = [];
    readonly batches: { body: StageMessage }[][] = [];
    async send(body: StageMessage, options: unknown) {
      this.sends.push({ body, options });
    }
    async sendBatch(batch: { body: StageMessage }[]) {
      this.batches.push(batch);
    }
  }

  it("sends to the stage's binding and batches by stage in hundreds", async () => {
    const landedQueue = new RecordingQueue();
    const indexedQueue = new RecordingQueue();
    const env = {
      PIPELINE_OBJECT_LANDED: landedQueue,
      PIPELINE_SESSION_INDEXED: indexedQueue,
    } as unknown as Bindings;
    expect(Object.keys(stageBindings(env))).toEqual([
      "object-landed",
      "session-indexed",
    ]);
    const queue = cloudflarePipelineQueue(stageBindings(env));
    await queue.send(message("object-landed"), { delaySeconds: 5 });
    expect(landedQueue.sends[0]!.options).toEqual({
      contentType: "json",
      delaySeconds: 5,
    });
    await queue.sendBatch([
      ...Array.from({ length: 150 }, (_, i) =>
        message("session-indexed", `k${i}`),
      ),
      message("object-landed"),
    ]);
    expect(indexedQueue.batches.map((batch) => batch.length)).toEqual([
      100, 50,
    ]);
    expect(landedQueue.batches.map((batch) => batch.length)).toEqual([1]);
  });

  it("refuses a stage with no binding (retryable) and a malformed message (permanent)", async () => {
    const queue = cloudflarePipelineQueue({});
    const unbound = await queue
      .send(message("summary-long"))
      .catch((error) => error);
    expect(pipelineErrorInfo(unbound, "x")).toMatchObject({
      code: "stage_queue_unbound",
      retryable: true,
    });
    const bad = await queue
      .send({ ...message("object-landed"), stage: "ingest" })
      .catch((error) => error);
    expect(bad).toBeInstanceOf(PipelineError);
    expect(pipelineErrorInfo(bad, "x")).toMatchObject({
      code: "invalid_stage_message",
      retryable: false,
    });
  });
});

let db: PGlite;

beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(readFileSync(supabaseFile("tests/supabase_shim.sql"), "utf8"));
  // Single-sourced bootstrap chain (session-bootstrap-chain.ts): the grant
  // migration FAILs closed without the bare consumer grantee.
  for (const f of SESSION_BOOTSTRAP_FILES)
    await db.exec(readFileSync(supabaseFile(f.replace(/^supabase\//, '')), "utf8"));
  for (const file of readdirSync(supabaseFile("migrations/")).sort())
    await db.exec(readFileSync(supabaseFile(`migrations/${file}`), "utf8"));
  await db.exec("SET ROLE service_role");
});
afterAll(async () => {
  await db?.close();
});
beforeEach(async () => {
  await db.exec(
    "DELETE FROM sessions.pipeline_jobs; TRUNCATE sessions.pipeline_dead_letters; TRUNCATE sessions.pipeline_events",
  );
});

/** Make every waiting job claimable now (backoff and leases skipped). */
const fastForward = () =>
  db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now()");

async function jobs() {
  return (
    await db.query<{
      stage: string;
      dlq: boolean;
      attempts: number;
      work_key: string;
    }>(
      "SELECT stage, dlq, attempts, work_key FROM sessions.pipeline_jobs ORDER BY id",
    )
  ).rows;
}

describe("postgres backend", () => {
  function postgresDeps(
    handlers: StageQueueDeps["handlers"],
  ): StageQueueDeps & { sink: InMemoryPipelineEventSink } {
    return {
      sink: new InMemoryPipelineEventSink(),
      deadLetters: postgresDeadLetterStore(db),
      handlers,
    };
  }

  function stageRuntime(deps: StageQueueDeps, overrides: Partial<PostgresConsumerOptions> = {}) {
    const consumer = postgresStageConsumer({ sql: db, stage: "session-indexed", deps, ...overrides });
    return { consumer, binding: createWorkerRuntime({ source: consumer.source, batchSize: 3 }).bind(consumer.work) };
  }

  it("drains the started delivery on shutdown and recovers unstarted leases after restart", async () => {
    const controller = new AbortController();
    const calls: string[] = [];
    await postgresPipelineQueue(db).sendBatch(["one", "two", "three"].map(key => message("session-indexed", key)));
    const deps = postgresDeps({ "session-indexed": async body => { calls.push(body.workKey); controller.abort(); } });
    const first = stageRuntime(deps);
    await first.binding.tick(controller.signal);
    expect(first.consumer.result()).toEqual({ claimed: 3, acked: 1, retried: 0, exhausted: 0 });
    expect(calls).toEqual(["one"]);
    expect((await jobs()).map(j => [j.work_key, j.attempts])).toEqual([["two", 0], ["three", 0]]);
    const restarted = stageRuntime(postgresDeps({ "session-indexed": async body => { calls.push(body.workKey); } }));
    expect(await restarted.binding.tick()).toBe(0);
    await fastForward();
    expect(await restarted.binding.tick()).toBe(2);
    expect(calls).toEqual(["one", "two", "three"]);
    expect(await jobs()).toEqual([]);
  });

  it("finishes a delivery when shutdown arrives during its start query", async () => {
    const controller = new AbortController();
    let handled = 0;
    await postgresPipelineQueue(db).send(message("session-indexed", "started"));
    const sql: SqlExecutor = { async query(text, params) {
      const result = await db.query(text, params);
      if (text.includes("SET dlq = dlq OR attempts")) controller.abort();
      return result as never;
    } };
    const { binding } = stageRuntime(postgresDeps({ "session-indexed": async () => { handled++; } }), { sql });
    await binding.tick(controller.signal);
    expect(handled).toBe(1);
    expect(await jobs()).toEqual([]);
  });

  it("does not start a leased delivery when shutdown arrives during claim", async () => {
    const controller = new AbortController();
    await postgresPipelineQueue(db).send(message("session-indexed", "claimed"));
    let handled = 0;
    const sql: SqlExecutor = { async query(text, params) {
      const result = await db.query(text, params);
      if (text.startsWith("WITH next AS")) controller.abort();
      return result as never;
    } };
    const { binding } = stageRuntime(postgresDeps({ "session-indexed": async () => { handled++; } }), { sql });
    await binding.tick(controller.signal);
    expect(handled).toBe(0);
    expect((await jobs()).map(j => [j.work_key, j.attempts])).toEqual([["claimed", 0]]);
  });

  it.each([false, true])("does not settle a new owner's lease when the original handler finishes late (retry=%s)", async retry => {
    await postgresPipelineQueue(db).send(message("session-indexed", "late"));
    const old = stageRuntime(postgresDeps({ "session-indexed": async () => {
      await db.exec("UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid()");
      if (retry) throw new Error("transient failure after lease loss");
    } }));
    await old.binding.tick();
    expect(old.consumer.result().acked).toBe(0);
    expect(old.consumer.result().retried).toBe(0);
    expect((await jobs()).map(j => [j.work_key, j.attempts])).toEqual([["late", 1]]);
    await fastForward();
    const next = stageRuntime(postgresDeps({ "session-indexed": async (_body, _recorder, attempt) => { expect(attempt).toBe(2); } }));
    await next.binding.tick();
    expect(await jobs()).toEqual([]);
  });

  it("recovers an unsettled delivery after an acknowledgment failure without spending waiting attempts", async () => {
    await postgresPipelineQueue(db).sendBatch(["one", "two", "three"].map(key => message("session-indexed", key)));
    const seen: string[] = [];
    const deps = postgresDeps({ "session-indexed": async body => { seen.push(body.workKey); } });
    let failAck = true;
    const sql: SqlExecutor = { async query(text, params) {
      if (text.startsWith("DELETE FROM") && failAck) { failAck = false; throw new Error("ack connection lost"); }
      return await db.query(text, params) as never;
    } };
    const worker = stageRuntime(deps, { sql });
    await expect(worker.binding.tick()).rejects.toThrow("ack connection lost");
    expect(seen).toEqual(["one"]);
    expect((await jobs()).map(j => [j.work_key, j.attempts])).toEqual([["one", 1], ["two", 0], ["three", 0]]);
    await fastForward();
    // The same persistent binding resumes after a transient database failure.
    await worker.binding.tick();
    expect(seen).toEqual(["one", "one", "two", "three"]);
    expect(await jobs()).toEqual([]);
  });

  it("a summary read that never finishes (retryable summary_read_deadline every time) is dead-lettered at the stage's maxAttempts, then never handled again", async () => {
    const queue = postgresPipelineQueue(db);
    const max = STAGE_REGISTRY["summary-long"].maxAttempts;
    let calls = 0;
    const deps = postgresDeps({
      "summary-long": async () => {
        calls += 1;
        throw new PipelineError("summary_read_deadline", "the summary input read passed its deadline", true);
      },
    });
    await queue.send(message("summary-long", "poison"));
    for (let attempt = 1; attempt <= max; attempt += 1) {
      const result = await pollPostgresStage({ sql: db, stage: "summary-long", deps });
      expect(result).toMatchObject(attempt < max ? { retried: 1 } : { exhausted: 1 });
      if (attempt < max) await fastForward();
    }
    expect(calls).toBe(max);
    expect(await jobs()).toEqual([{ stage: "summary-long", dlq: true, attempts: 0, work_key: "poison" }]);
    // The DLQ delivery records the dead letter and acks; the summary is not re-enqueued and not handled again.
    expect(await pollPostgresStage({ sql: db, stage: "summary-long", deps })).toMatchObject({ claimed: 1, acked: 1 });
    expect(calls).toBe(max);
    expect(await jobs()).toEqual([]);
    const [letter] = await deps.deadLetters.list({});
    expect(letter).toMatchObject({ state: "dead", deadCount: 1 });
  });

  it("a poison summary (retrying with backoff) never starves normal summaries: they complete while it waits", async () => {
    const queue = postgresPipelineQueue(db);
    const done: string[] = [];
    let poisonCalls = 0;
    const deps = postgresDeps({
      "summary-long": async body => {
        if (body.workKey === "poison") {
          poisonCalls += 1;
          throw new PipelineError("summary_read_deadline", "the summary input read passed its deadline", true);
        }
        done.push(body.workKey);
      },
    });
    await queue.sendBatch(["poison", "a", "b"].map(key => message("summary-long", key)));
    const first = await pollPostgresStage({ sql: db, stage: "summary-long", deps, batchSize: 1 });
    expect(first).toMatchObject({ claimed: 1, retried: 1 });
    // The poison is backed off (invisible); the next two polls each take a normal summary.
    expect(await pollPostgresStage({ sql: db, stage: "summary-long", deps, batchSize: 1 })).toMatchObject({ claimed: 1, acked: 1 });
    expect(await pollPostgresStage({ sql: db, stage: "summary-long", deps, batchSize: 1 })).toMatchObject({ claimed: 1, acked: 1 });
    expect(done.sort()).toEqual(["a", "b"]);
    expect(poisonCalls).toBe(1);
    expect((await jobs()).map(j => j.work_key)).toEqual(["poison"]);
  });

  it("carries a manifest from object-landed to the index", async () => {
    const queue = postgresPipelineQueue(db);
    const deadLetters = postgresDeadLetterStore(db);
    const indexed: RawPointer[] = [];
    const deps = postgresDeps({
      "object-landed": objectLandedHandler({
        senders: { send: (stage, body) => queue.send({ ...body, stage }) },
        quarantine: (body, at) => deadLetters.quarantine(body, at),
        transformEnabled: false,
      }),
      "session-indexed": sessionIndexedHandler({
        async upsertRawPointer(pointer) {
          indexed.push(pointer);
        },
      }),
    });
    await queue.send(landed());
    expect(
      await pollPostgresStage({ sql: db, stage: "object-landed", deps }),
    ).toEqual({ claimed: 1, acked: 1, retried: 0, exhausted: 0 });
    expect(await jobs()).toEqual([
      {
        stage: "session-indexed",
        dlq: false,
        attempts: 0,
        work_key: `${MANIFEST_KEY}@etag-1`,
      },
    ]);
    await pollPostgresStage({ sql: db, stage: "session-indexed", deps });
    expect(indexed).toEqual([
      expect.objectContaining({ manifestKey: MANIFEST_KEY }),
    ]);
    expect(await jobs()).toEqual([]);
    expect(
      deps.sink.events.map((event) => `${event.stage}:${event.status}`),
    ).toEqual([
      "file-normalize:skipped",
      "object-landed:ok",
      "session-indexed:ok",
    ]);
  });

  it("holds a delayed send, then a retried job, until it is visible", async () => {
    const queue = postgresPipelineQueue(db);
    await queue.send(message("session-indexed"), { delaySeconds: 600 });
    const deps = postgresDeps({ "session-indexed": async () => {} });
    expect(
      (await pollPostgresStage({ sql: db, stage: "session-indexed", deps }))
        .claimed,
    ).toBe(0);
    await fastForward();
    // No handler and no store: the job is retried with backoff, not lost.
    const stuck = { ...deps, handlers: {} };
    stuck.deadLetters = {
      ...deps.deadLetters,
      quarantine: async () => {
        throw new Error("store down");
      },
    };
    await pollPostgresStage({ sql: db, stage: "session-indexed", deps: stuck });
    expect(
      (await pollPostgresStage({ sql: db, stage: "session-indexed", deps }))
        .claimed,
    ).toBe(0);
  });

  it("claims each job once across consumers and ignores an expired lease's ack", async () => {
    const queue = postgresPipelineQueue(db);
    await queue.sendBatch([
      message("session-indexed", "a"),
      message("session-indexed", "b"),
      message("session-indexed", "c"),
    ]);
    const seen: string[] = [];
    const deps = postgresDeps({
      "session-indexed": async (body) => {
        seen.push(body.workKey);
      },
    });
    const first = await pollPostgresStage({
      sql: db,
      stage: "session-indexed",
      deps,
      batchSize: 2,
    });
    const second = await pollPostgresStage({
      sql: db,
      stage: "session-indexed",
      deps,
      batchSize: 2,
    });
    expect([first.claimed, second.claimed]).toEqual([2, 1]);
    expect(seen.sort()).toEqual(["a", "b", "c"]);

    // Only the lease holder can ack: a stale consumer's DELETE matches nothing.
    await queue.send(message("session-indexed", "d"));
    const { rows } = await db.query<{ id: string }>(
      `UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid(), attempts = 1
        RETURNING id::text AS id`,
    );
    await db.query(
      "DELETE FROM sessions.pipeline_jobs WHERE id = $1::bigint AND lease_id = $2::uuid",
      [rows[0]!.id, crypto.randomUUID()],
    );
    expect(await jobs()).toHaveLength(1);
  });

  it("retries with backoff, then dead-letters into pipeline_dead_letters and replays", async () => {
    const queue = postgresPipelineQueue(db);
    let healthy = false;
    let calls = 0;
    const deps = postgresDeps({
      "session-indexed": async () => {
        calls += 1;
        if (!healthy) throw new Error("connection reset");
      },
    });
    await queue.send(message("session-indexed", "w"));
    for (let attempt = 1; attempt <= 3; attempt += 1) {
      const result = await pollPostgresStage({
        sql: db,
        stage: "session-indexed",
        deps,
        maxAttempts: 3,
      });
      expect(result).toMatchObject(
        attempt < 3 ? { retried: 1 } : { exhausted: 1 },
      );
      if (attempt < 3) {
        // Backoff: not visible again until fast-forwarded.
        expect(
          (await pollPostgresStage({ sql: db, stage: "session-indexed", deps }))
            .claimed,
        ).toBe(0);
        await fastForward();
      }
    }
    expect(calls).toBe(3);
    expect(await jobs()).toEqual([
      { stage: "session-indexed", dlq: true, attempts: 0, work_key: "w" },
    ]);
    // The DLQ delivery quarantines and acks; the handler does not run again.
    expect(
      await pollPostgresStage({ sql: db, stage: "session-indexed", deps }),
    ).toMatchObject({ claimed: 1, acked: 1 });
    expect(calls).toBe(3);
    expect(await jobs()).toEqual([]);
    const [letter] = await deps.deadLetters.list({});
    expect(letter).toMatchObject({
      id: `session-indexed:${ORG}:${WORKSPACE}:w`,
      state: "dead",
      deadCount: 1,
    });
    expect(deps.sink.events.at(-1)).toMatchObject({
      status: "dead_lettered",
      error: { code: "retries_exhausted" },
    });

    healthy = true;
    const replay = await replayDeadLetters(
      {
        deadLetters: deps.deadLetters,
        send: (stage, body) => queue.send({ ...body, stage }),
        sink: deps.sink,
      },
      { dryRun: false },
    );
    expect(replay.sent).toEqual([`session-indexed:${ORG}:${WORKSPACE}:w`]);
    // A second replay finds nothing: the letter is claimed.
    expect(
      (
        await replayDeadLetters(
          {
            deadLetters: deps.deadLetters,
            send: (stage, body) => queue.send({ ...body, stage }),
            sink: deps.sink,
          },
          { dryRun: false },
        )
      ).sent,
    ).toEqual([]);
    await pollPostgresStage({ sql: db, stage: "session-indexed", deps });
    expect(calls).toBe(4);
    expect((await deps.deadLetters.list({}))[0]).toMatchObject({
      state: "resolved",
      replayCount: 1,
    });
  });

  it("quarantines a permanent failure on the first delivery", async () => {
    const queue = postgresPipelineQueue(db);
    const deps = postgresDeps({
      "session-indexed": async () => {
        throw new PipelineError("invalid_pointer", "bad pointer", false);
      },
    });
    await queue.send(message("session-indexed", "p"));
    expect(
      await pollPostgresStage({ sql: db, stage: "session-indexed", deps }),
    ).toMatchObject({ claimed: 1, acked: 1 });
    expect(await deps.deadLetters.list({})).toEqual([
      expect.objectContaining({
        id: `session-indexed:${ORG}:${WORKSPACE}:p`,
        state: "dead",
      }),
    ]);
  });

  it("keeps retrying a dead-letter delivery rather than dropping it", async () => {
    const queue = postgresPipelineQueue(db);
    const deps = postgresDeps({
      "session-indexed": async () => {
        throw new Error("down");
      },
    });
    deps.deadLetters = {
      ...deps.deadLetters,
      quarantine: async () => {
        throw new Error("store down");
      },
    };
    await queue.send(message("session-indexed", "x"));
    await pollPostgresStage({
      sql: db,
      stage: "session-indexed",
      deps,
      maxAttempts: 1,
    });
    for (let i = 0; i < 5; i += 1) {
      await fastForward();
      await pollPostgresStage({ sql: db, stage: "session-indexed", deps });
    }
    expect(await jobs()).toEqual([
      { stage: "session-indexed", dlq: true, attempts: 5, work_key: "x" },
    ]);
  });

  it("keeps two tenants' dead letters for the same work key apart", async () => {
    const store = postgresDeadLetterStore(db);
    const a = message("session-indexed", "shared");
    const b = {
      ...message("session-indexed", "shared"),
      ctx: { ...ctx(), orgId: "org_other", workspaceId: WORKSPACE },
    };
    await store.quarantine(a, new Date());
    await store.quarantine(b, new Date());
    const letters = await store.list({});
    expect(letters).toHaveLength(2);
    expect(letters.map((l) => l.deadCount)).toEqual([1, 1]);
    // One tenant's success resolves only its own letter.
    const deps = postgresDeps({ "session-indexed": async () => {} });
    await postgresPipelineQueue(db).send(a);
    await pollPostgresStage({ sql: db, stage: "session-indexed", deps });
    // Both died in the same millisecond, so list order is not the point.
    expect(
      Object.fromEntries(
        (await store.list({})).map((l) => [l.message.ctx.orgId, l.state]),
      ),
    ).toEqual({ [ORG]: "resolved", org_other: "dead" });
  });

  it("dead-letters a job whose consumers keep dying instead of running it forever", async () => {
    const queue = postgresPipelineQueue(db);
    let calls = 0;
    const deps = postgresDeps({
      "session-indexed": async () => {
        calls += 1;
      },
    });
    await queue.send(message("session-indexed", "poison"));
    // Three deliveries started and none finished: each consumer died holding the lease.
    await db.exec(
      "UPDATE sessions.pipeline_jobs SET attempts = 3, lease_id = gen_random_uuid(), visible_at = now()",
    );
    expect(
      await pollPostgresStage({
        sql: db,
        stage: "session-indexed",
        deps,
        maxAttempts: 3,
      }),
    ).toMatchObject({ claimed: 1, acked: 1 });
    expect(calls).toBe(0);
    expect(await jobs()).toEqual([]);
    expect(deps.sink.events.at(-1)).toMatchObject({
      status: "dead_lettered",
      error: { code: "retries_exhausted" },
    });
  });

  it("settles each job before the next starts and keeps the rest of the batch claimed", async () => {
    const queue = postgresPipelineQueue(db);
    await queue.sendBatch([
      message("session-indexed", "one"),
      message("session-indexed", "two"),
      message("session-indexed", "three"),
    ]);
    const seen: { key: string; left: string[]; leased: number }[] = [];
    const deps = postgresDeps({
      "session-indexed": async (body) => {
        const rows = (
          await db.query<{ work_key: string; leased: boolean }>(
            `SELECT work_key, visible_at > now() + interval '200 seconds' AS leased
               FROM sessions.pipeline_jobs ORDER BY id`,
          )
        ).rows;
        seen.push({
          key: body.workKey,
          left: rows.map((r) => r.work_key),
          leased: rows.filter((r) => r.leased).length,
        });
        if (body.workKey === "two")
          // Another consumer took job three after its lease ran out.
          await db.exec(
            "UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid() WHERE work_key = 'three'",
          );
      },
    });
    const result = await pollPostgresStage({
      sql: db,
      stage: "session-indexed",
      deps,
      leaseSeconds: 300,
    });
    expect(seen).toEqual([
      { key: "one", left: ["one", "two", "three"], leased: 3 },
      { key: "two", left: ["two", "three"], leased: 2 },
    ]);
    // Job three's claim was lost, so this consumer left it alone.
    expect(result).toMatchObject({ claimed: 3, acked: 2 });
    expect((await jobs()).map((j) => j.work_key)).toEqual(["three"]);
  });

  it("counts an attempt only when a job starts, not for jobs waiting behind a crash", async () => {
    const queue = postgresPipelineQueue(db);
    await queue.sendBatch([
      message("session-indexed", "first"),
      message("session-indexed", "second"),
      message("session-indexed", "third"),
    ]);
    // The consumer dies while running the first job of its batch.
    const dying = {
      query: async (text: string, params?: unknown[]) => {
        const result = await db.query(text, params);
        if (/SET dlq = dlq OR attempts/.test(text))
          throw new Error("consumer died");
        return result;
      },
    } as SqlExecutor;
    const deps = postgresDeps({ "session-indexed": async () => {} });
    await expect(
      pollPostgresStage({ sql: dying, stage: "session-indexed", deps }),
    ).rejects.toThrow("consumer died");
    expect((await jobs()).map((j) => [j.work_key, j.attempts])).toEqual([
      ["first", 1],
      ["second", 0],
      ["third", 0],
    ]);
  });

  it("uses the deployment's dead letter store inside object-landed too", async () => {
    const deadLetters = postgresDeadLetterStore(db);
    const failing: PipelineQueue = {
      backend: "memory",
      send: async (body) => {
        if (body.stage === "file-normalize") throw new Error("queue down");
      },
      sendBatch: async () => {},
    };
    const deps = pipelineQueueDeps(
      { PIPELINE_FILE_NORMALIZE_ENABLED: "true" } as Bindings,
      {
        queue: failing,
        deadLetters,
        sink: new InMemoryPipelineEventSink(),
        transform: { normalize: async () => ({}) },
      },
    );
    await deps.handlers["object-landed"]!(
      landed(),
      { record: async () => {} } as never,
      1,
    );
    expect((await deadLetters.list({}))[0]).toMatchObject({
      stage: "file-normalize",
      state: "dead",
    });
  });

  it("records the payload's revision on the object-landed outcome", async () => {
    const queue = postgresPipelineQueue(db);
    const deps = postgresDeps({ "object-landed": async () => {} });
    const body = landed({ revision: 7 });
    delete body.revision;
    await queue.send(body);
    await pollPostgresStage({ sql: db, stage: "object-landed", deps });
    expect(deps.sink.events.at(-1)).toMatchObject({
      stage: "object-landed",
      status: "ok",
      attrs: { revision: 7 },
    });
  });

  it("writes the session and machine beside the tenant on jobs and dead letters", async () => {
    const body = {
      ...message("session-indexed", "traced"),
      ctx: { ...ctx(), sessionId: "sess-synthetic-9", machineId: "machine-9" },
    };
    await postgresPipelineQueue(db).send(body);
    await postgresDeadLetterStore(db).quarantine(body, new Date());
    for (const table of ["pipeline_jobs", "pipeline_dead_letters"])
      expect(
        (
          await db.query(
            `SELECT org_id, session_id, machine_id FROM sessions.${table}`,
          )
        ).rows,
      ).toEqual([
        {
          org_id: ORG,
          session_id: "sess-synthetic-9",
          machine_id: "machine-9",
        },
      ]);
  });

  it("fills the session on a later death of a letter that had none", async () => {
    const bare = message("session-indexed", "late-session");
    const store = postgresDeadLetterStore(db);
    await store.quarantine(bare, new Date());
    await store.quarantine(
      {
        ...bare,
        ctx: { ...bare.ctx, sessionId: "sess-late", machineId: "m-late" },
      },
      new Date(),
    );
    // A death without them never clears what is known.
    await store.quarantine(bare, new Date());
    expect(
      (
        await db.query(
          "SELECT session_id, machine_id, dead_count FROM sessions.pipeline_dead_letters",
        )
      ).rows,
    ).toEqual([
      { session_id: "sess-late", machine_id: "m-late", dead_count: 3 },
    ]);
  });

  it("refuses rows the schema does not allow and keeps tenants out", async () => {
    await expect(
      db.query(
        `INSERT INTO sessions.pipeline_jobs (stage, work_key, trace_id, org_id, workspace_id, message)
         VALUES ('ingest', 'k', $1, 'o', 'w', '{}')`,
        [uuidv7()],
      ),
    ).rejects.toThrow(/pipeline_jobs_stage_check/);
    await db.exec("RESET ROLE; SET ROLE authenticated");
    try {
      await expect(
        db.query("SELECT 1 FROM sessions.pipeline_jobs"),
      ).rejects.toThrow(/permission denied/);
    } finally {
      await db.exec("RESET ROLE; SET ROLE service_role");
    }
  });
});

describe("freshness-first summary claim (SUMMARY_FRESH_FIRST_HOURS)", () => {
  // Today's FIFO claim, byte for byte: with the setting off (or on a non-summary stage) the
  // consumer must send exactly this text with exactly these four parameters.
  const FIFO_CLAIM = `WITH next AS (
           SELECT id FROM sessions.pipeline_jobs
            WHERE stage = $1 AND visible_at <= now()
            ORDER BY visible_at, id
            LIMIT $2
            FOR UPDATE SKIP LOCKED
         )
         UPDATE sessions.pipeline_jobs AS j
            SET visible_at = now() + make_interval(secs => $3::integer),
                lease_id = $4::uuid
           FROM next
          WHERE j.id = next.id
         RETURNING j.id::text AS id`;
  const noDeps = (): StageQueueDeps => ({ sink: new InMemoryPipelineEventSink(), deadLetters: postgresDeadLetterStore(db), handlers: {} });
  const recording = () => {
    const calls: { text: string; params: unknown[] }[] = [];
    const sql: SqlExecutor = { async query(text, params) {
      calls.push({ text, params: params ?? [] });
      return await db.query(text, params) as never;
    } };
    return { sql, calls };
  };
  const consumer = (stage: QueuedStage, freshFirstHours?: number, sql: SqlExecutor = db) =>
    postgresStageConsumer({ sql, stage, deps: noDeps(), ...(freshFirstHours === undefined ? {} : { freshFirstHours }) });
  /** One job, enqueued (and first visible) `hoursAgo` hours back; `visibleIn` seconds from now overrides visibility. */
  const seed = async (stage: QueuedStage, key: string, hoursAgo: number, visibleIn?: number) => {
    await postgresPipelineQueue(db).send(message(stage, key));
    await db.query(
      `UPDATE sessions.pipeline_jobs
          SET enqueued_at = now() - make_interval(secs => $2::double precision * 3600),
              visible_at = CASE WHEN $3::integer IS NULL THEN now() - make_interval(secs => $2::double precision * 3600)
                                ELSE now() + make_interval(secs => $3::integer) END
        WHERE work_key = $1`,
      [key, hoursAgo, visibleIn ?? null],
    );
  };
  const keysOf = async (ids: readonly { id: string }[]) => {
    const { rows } = await db.query<{ id: string; work_key: string }>(
      "SELECT id::text AS id, work_key FROM sessions.pipeline_jobs WHERE id = ANY($1::bigint[])", [ids.map(i => i.id)]);
    const byId = new Map(rows.map(r => [r.id, r.work_key]));
    return ids.map(i => byId.get(i.id));
  };
  // Inserted out of time order, so id order is not enqueue order.
  const backlogAndFresh = async (stage: QueuedStage = "summary-long") => {
    await seed(stage, "fresh-2", 1);
    await seed(stage, "old-2", 100);
    await seed(stage, "fresh-1", 23);
    await seed(stage, "old-4", 25);
    await seed(stage, "old-1", 200);
    await seed(stage, "fresh-3", 0.1);
    await seed(stage, "old-3", 48);
  };

  it("off: the summary claim is today's FIFO statement, byte for byte, and claims oldest first", async () => {
    await backlogAndFresh();
    const { sql, calls } = recording();
    const claimed = await consumer("summary-long", undefined, sql).source.claim(5);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.text).toBe(FIFO_CLAIM);
    expect(calls[0]!.params).toEqual(["summary-long", 5, 300, expect.any(String)]);
    expect(await keysOf(claimed)).toEqual(expect.arrayContaining(["old-1", "old-2", "old-3", "old-4", "fresh-1"]));
    expect(claimed).toHaveLength(5);
  });

  it("on: fresh jobs first, oldest fresh first, then the batch is filled FIFO, in one statement", async () => {
    await backlogAndFresh();
    const { sql, calls } = recording();
    const claimed = await consumer("summary-long", 24, sql).source.claim(5);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.text.startsWith("WITH fresh AS MATERIALIZED")).toBe(true);
    expect(calls[0]!.params).toEqual(["summary-long", 5, 300, expect.any(String), 24]);
    expect(await keysOf(claimed)).toEqual(["fresh-1", "fresh-2", "fresh-3", "old-1", "old-2"]);
    // One lease for the whole batch, as the FIFO claim.
    const leases = (await db.query<{ lease_id: string | null; work_key: string }>(
      "SELECT lease_id, work_key FROM sessions.pipeline_jobs ORDER BY work_key")).rows;
    const held = leases.filter(r => r.lease_id !== null);
    expect(held.map(r => r.work_key).sort()).toEqual(["fresh-1", "fresh-2", "fresh-3", "old-1", "old-2"]);
    expect(new Set(held.map(r => r.lease_id)).size).toBe(1);
  });

  it("on: when fresh jobs fill the batch, no backlog job is read into the lease", async () => {
    await backlogAndFresh();
    const long = await consumer("summary-long", 24).source.claim(2);
    expect(await keysOf(long)).toEqual(["fresh-1", "fresh-2"]);
    expect((await db.query("SELECT work_key FROM sessions.pipeline_jobs WHERE lease_id IS NOT NULL ORDER BY work_key")).rows)
      .toEqual([{ work_key: "fresh-1" }, { work_key: "fresh-2" }]);
  });

  it("on: a fresh job not yet visible (backoff or another lease) waits; a job past the window is backlog", async () => {
    await seed("summary-long", "fresh-backoff", 0.5, 600);
    await seed("summary-long", "fresh-ready", 2);
    await seed("summary-long", "edge-25h", 25);
    await seed("summary-long", "old", 30);
    const claimed = await consumer("summary-long", 24).source.claim(10);
    expect(await keysOf(claimed)).toEqual(["fresh-ready", "old", "edge-25h"]);
    // A one-hour window: the 2 h job is backlog too, claimed in visible_at order.
    await db.exec("UPDATE sessions.pipeline_jobs SET lease_id = NULL, visible_at = enqueued_at WHERE work_key <> 'fresh-backoff'");
    expect(await keysOf(await consumer("summary-long", 1).source.claim(10))).toEqual(["old", "edge-25h", "fresh-ready"]);
  });

  it("on: the FIFO fill never re-counts a job the fresh pass already holds", async () => {
    // Only fresh jobs are older than the retried backlog job's visible_at, so a fill that could see
    // them would spend the batch's last slot on fresh-1 again and leave the backlog job behind.
    await seed("summary-long", "fresh-1", 1);
    await seed("summary-long", "old-retried", 50);
    await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 minute' WHERE work_key = 'old-retried'");
    expect(await keysOf(await consumer("summary-long", 24).source.claim(2))).toEqual(["fresh-1", "old-retried"]);
  });

  it("every other stage keeps the FIFO claim with the setting on", async () => {
    for (const stage of QUEUED_STAGES.filter(s => s !== "summary-short" && s !== "summary-long")) {
      const { sql, calls } = recording();
      await consumer(stage, 24, sql).source.claim(3);
      expect(calls.map(c => c.text)).toEqual([FIFO_CLAIM]);
      expect(calls[0]!.params).toHaveLength(4);
    }
    await seed("session-indexed", "si-new", 0.1);
    await seed("session-indexed", "si-old", 50);
    expect(await keysOf(await consumer("session-indexed", 24).source.claim(1))).toEqual(["si-old"]);
  });

  it("start and settlement are unchanged: the same fenced statements, and a lost lease settles nothing", async () => {
    const texts = async (hours: number | undefined) => {
      await db.exec("DELETE FROM sessions.pipeline_jobs");
      await postgresPipelineQueue(db).sendBatch(["a", "b", "c"].map(key => message("summary-long", key)));
      let n = 0;
      const deps = { ...noDeps(), handlers: { "summary-long": async () => { if (n++ === 1) throw new PipelineError("x", "retry me", true); } } };
      const { sql, calls } = recording();
      const result = await pollPostgresStage({ sql, stage: "summary-long", deps, ...(hours === undefined ? {} : { freshFirstHours: hours }) });
      expect(result).toMatchObject({ claimed: 3, acked: 2, retried: 1 });
      return calls.slice(1).map(c => c.text);
    };
    expect(await texts(24)).toEqual(await texts(undefined));
    // Lease stolen mid-delivery: the late handler's ack is fenced off, as with FIFO.
    await db.exec("DELETE FROM sessions.pipeline_jobs");
    await postgresPipelineQueue(db).send(message("summary-long", "late"));
    const stolen = { ...noDeps(), handlers: { "summary-long": async () => {
      await db.exec("UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid()");
    } } };
    expect(await pollPostgresStage({ sql: db, stage: "summary-long", deps: stolen, freshFirstHours: 24 }))
      .toMatchObject({ claimed: 1, acked: 0, retried: 0 });
    expect((await jobs()).map(j => [j.work_key, j.attempts])).toEqual([["late", 1]]);
  });

  it("two claimers never take the same job", async () => {
    for (let i = 0; i < 6; i++) await seed("summary-long", `fresh-${i}`, i);
    for (let i = 0; i < 6; i++) await seed("summary-long", `old-${i}`, 30 + i);
    const a = consumer("summary-long", 24), b = consumer("summary-long", 24);
    const seen: string[] = [];
    for (let round = 0; round < 3; round++) {
      const [x, y] = await Promise.all([a.source.claim(3), b.source.claim(3)]);
      seen.push(...[...x, ...y].map(i => i.id));
    }
    expect(seen).toHaveLength(12);
    expect(new Set(seen).size).toBe(12);
  });

  it.each([0, 169, 1.5, -1, Number.NaN, Number.POSITIVE_INFINITY])("refuses freshFirstHours=%s for every stage", hours => {
    for (const stage of ["summary-long", "summary-short", "session-indexed"] as const)
      expect(() => consumer(stage, hours)).toThrow(/integer from 1 to 168/);
  });

  describe("maximum age (SUMMARY_MAX_AGE_DAYS)", () => {
    const DAY = 24;
    const ageDeps = () => ({ ...noDeps(), sink: new InMemoryPipelineEventSink() });
    const ageConsumer = (stage: QueuedStage, settings: { freshFirstHours?: number; maxAgeDays?: number }, deps = ageDeps(), sql: SqlExecutor = db) =>
      ({ deps, consumer: postgresStageConsumer({ sql, stage, deps, ...settings }) });
    const letters = async () => (await db.query<{ work_key: string; state: string; dead_count: number }>(
      "SELECT message->>'workKey' AS work_key, state, dead_count FROM sessions.pipeline_dead_letters ORDER BY 1")).rows;
    const queued = async () => (await db.query<{ work_key: string }>("SELECT work_key FROM sessions.pipeline_jobs ORDER BY work_key")).rows.map(r => r.work_key);

    const reasons = async () => (await db.query<{ stage: string; status: string; code: string; work_key: string; source: string }>(
      `SELECT stage, status, error->>'code' AS code, attrs->>'work_key' AS work_key,
              attrs->>'source_job_id' AS source
         FROM sessions.pipeline_events WHERE error->>'code' = 'aged_out' ORDER BY attrs->>'work_key', attrs->>'source_job_id'`)).rows;
    const leasedKeys = async () => (await db.query<{ work_key: string }>(
      "SELECT work_key FROM sessions.pipeline_jobs WHERE lease_id IS NOT NULL AND visible_at > now() ORDER BY work_key")).rows.map(r => r.work_key);

    it("on: aged jobs move to dead letters with an aged_out event in one transfer, leave the queue, and are never claimed", async () => {
      await seed("summary-long", "old-10d", 10 * DAY);
      await seed("summary-long", "young-3d", 3 * DAY);
      await seed("summary-long", "old-9d", 9 * DAY);
      await seed("summary-long", "fresh-1h", 1);
      const { sql, calls } = recording();
      const { consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 }, ageDeps(), sql);
      const claimed = await c.source.claim(10);
      expect(await keysOf(claimed)).toEqual(expect.arrayContaining(["young-3d", "fresh-1h"]));
      expect(claimed).toHaveLength(2);
      expect(c.takeAgeOut()).toEqual({ agedOut: 2, failed: 0, retained: 0 });
      expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 0 });
      expect(await letters()).toEqual([
        { work_key: "old-10d", state: "dead", dead_count: 1 },
        { work_key: "old-9d", state: "dead", dead_count: 1 },
      ]);
      expect(await queued()).toEqual(["fresh-1h", "young-3d"]);
      expect((await reasons()).map(r => [r.stage, r.status, r.code, r.work_key])).toEqual([
        ["summary-long", "dead_lettered", "aged_out", "old-10d"],
        ["summary-long", "dead_lettered", "aged_out", "old-9d"],
      ]);
      // The letter id is the canonical one, so a successful replay resolves it like any other letter.
      const ids = (await db.query<{ id: string }>("SELECT id FROM sessions.pipeline_dead_letters ORDER BY id")).rows.map(r => r.id);
      expect(ids).toEqual([`summary-long:${ORG}:${WORKSPACE}:old-10d`, `summary-long:${ORG}:${WORKSPACE}:old-9d`]);
      // The lease, the one-statement transfer, then the claim with the age condition ($5 = days).
      expect(calls.map(q => q.text.slice(0, 15))).toEqual(["WITH aged AS (\n", "WITH input AS (", "WITH next AS (\n"]);
      expect(calls[0]!.params).toEqual(["summary-long", 7, AGE_OUT_BATCH, 300, expect.any(String)]);
      expect(calls[1]!.params[1]).toBe(calls[0]!.params[4]);
      expect(calls[2]!.text).toContain("AND enqueued_at >= now() - make_interval(days => $5::integer)");
      expect(calls[2]!.params).toEqual(["summary-long", 10, 300, expect.any(String), 7]);
    });

    it("a set-aside job is recoverable: replay re-queues it, it is claimed like a new job, and success resolves its letter", async () => {
      await seed("summary-long", "old-10d", 10 * DAY);
      const { deps, consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 });
      expect(await c.source.claim(10)).toEqual([]);
      expect(await queued()).toEqual([]);
      const [letter] = await deps.deadLetters.list({ stage: "summary-long" });
      const replay = await replayDeadLetters(
        { deadLetters: deps.deadLetters, send: (stage, body) => postgresPipelineQueue(db).send({ ...body, stage }), sink: deps.sink },
        { traceId: letter!.traceId, dryRun: false },
      );
      expect(replay.sent).toEqual([letter!.id]);
      expect(await queued()).toEqual(["old-10d"]);
      const handled = { ...ageDeps(), handlers: { "summary-long": async () => {} } };
      expect(await pollPostgresStage({ sql: db, stage: "summary-long", deps: handled, maxAgeDays: 7 })).toMatchObject({ claimed: 1, acked: 1 });
      expect(await letters()).toEqual([{ work_key: "old-10d", state: "resolved", dead_count: 1 }]);
    });

    it("bounded: at most AGE_OUT_BATCH jobs per claim, and the aged rest is still never claimed", async () => {
      await postgresPipelineQueue(db).sendBatch(Array.from({ length: AGE_OUT_BATCH + 3 }, (_, i) => message("summary-short", `aged-${i}`)));
      await db.exec("UPDATE sessions.pipeline_jobs SET enqueued_at = now() - interval '30 days', visible_at = now() - interval '30 days'");
      await seed("summary-short", "young", 2 * DAY);
      const { consumer: c } = ageConsumer("summary-short", { maxAgeDays: 7 });
      expect(await keysOf(await c.source.claim(10))).toEqual(["young"]);
      expect(c.takeAgeOut()).toEqual({ agedOut: AGE_OUT_BATCH, failed: 0, retained: 0 });
      expect((await queued()).filter(k => k.startsWith("aged-"))).toHaveLength(3);
      expect(await c.source.claim(10)).toEqual([]);
      expect(c.takeAgeOut()).toEqual({ agedOut: 3, failed: 0, retained: 0 });
      expect((await letters()).length).toBe(AGE_OUT_BATCH + 3);
      expect((await letters()).every(l => l.dead_count === 1)).toBe(true);
      expect((await reasons()).length).toBe(AGE_OUT_BATCH + 3);
    }, 60_000);

    it("a job under a live delivery lease is not set aside; a failed transfer moves nothing, stays leased and never stalls the claim", async () => {
      await seed("summary-long", "old-in-flight", 10 * DAY);
      await db.exec("UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid(), visible_at = now() + interval '5 minutes'");
      await seed("summary-long", "old-a", 11 * DAY);
      await seed("summary-long", "old-b", 12 * DAY);
      await seed("summary-long", "young", 1 * DAY);
      const broken: SqlExecutor = { async query(text, params) {
        if (text.startsWith("WITH input AS")) throw new Error("synthetic transfer failure");
        return await db.query(text, params) as never;
      } };
      const { consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 }, ageDeps(), broken);
      expect(await keysOf(await c.source.claim(10))).toEqual(["young"]);
      expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 2, retained: 0 });
      expect(await letters()).toEqual([]);
      expect(await reasons()).toEqual([]);
      expect(await leasedKeys()).toEqual(["old-a", "old-b", "old-in-flight", "young"]);
      // Once the lease expires, a later pass moves them, each exactly once.
      await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second' WHERE work_key IN ('old-a', 'old-b')");
      const { consumer: d } = ageConsumer("summary-long", { maxAgeDays: 7 });
      await d.source.claim(10);
      expect(d.takeAgeOut()).toEqual({ agedOut: 2, failed: 0, retained: 0 });
      expect(await letters()).toEqual([
        { work_key: "old-a", state: "dead", dead_count: 1 },
        { work_key: "old-b", state: "dead", dead_count: 1 },
      ]);
    });

    it("a failed lease statement never stalls the claim; a transfer whose lease was taken over moves nothing", async () => {
      await seed("summary-long", "old", 10 * DAY);
      await seed("summary-long", "young", 1 * DAY);
      const broken: SqlExecutor = { async query(text, params) {
        if (text.startsWith("WITH aged AS")) throw new Error("synthetic statement failure");
        return await db.query(text, params) as never;
      } };
      const { consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 }, ageDeps(), broken);
      expect(await keysOf(await c.source.claim(10))).toEqual(["young"]);
      expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 1, retained: 0 });
      expect(await queued()).toEqual(["old", "young"]);
      // Between this pass's lease and its transfer, the lease expires and another pass takes the job.
      const stolen: SqlExecutor = { async query(text, params) {
        if (text.startsWith("WITH input AS"))
          await db.exec("UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid() WHERE work_key = 'old'");
        return await db.query(text, params) as never;
      } };
      const { consumer: d } = ageConsumer("summary-long", { maxAgeDays: 7 }, ageDeps(), stolen);
      await d.source.claim(10);
      expect(d.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 0 });
      expect(await queued()).toEqual(["old", "young"]);
      expect(await letters()).toEqual([]);
      expect(await reasons()).toEqual([]);
    });

    it("an event write that fails fails the whole transfer: nothing deleted, no letter, no reason lost", async () => {
      await seed("summary-long", "old", 10 * DAY);
      await db.exec("RESET ROLE");
      await db.exec(`CREATE FUNCTION public.refuse_aged_event() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic event write failure'; END $$;
        CREATE TRIGGER refuse_aged_event BEFORE INSERT ON sessions.pipeline_events
          FOR EACH ROW EXECUTE FUNCTION public.refuse_aged_event()`);
      await db.exec("SET ROLE service_role");
      try {
        const { consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 });
        await c.source.claim(10);
        expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 1, retained: 0 });
        expect(await queued()).toEqual(["old"]);
        expect(await letters()).toEqual([]);
      } finally {
        await db.exec("RESET ROLE; DROP TRIGGER refuse_aged_event ON sessions.pipeline_events; DROP FUNCTION public.refuse_aged_event(); SET ROLE service_role");
      }
      await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second'");
      const { consumer: d } = ageConsumer("summary-long", { maxAgeDays: 7 });
      await d.source.claim(10);
      expect(d.takeAgeOut()).toEqual({ agedOut: 1, failed: 0, retained: 0 });
      expect((await reasons()).map(r => r.work_key)).toEqual(["old"]);
    });

    const jobRows = async () => (await db.query<{ id: string; work_key: string; message: unknown; hidden: boolean }>(
      "SELECT id::text AS id, work_key, message, visible_at > now() + interval '30 minutes' AS hidden FROM sessions.pipeline_jobs ORDER BY id")).rows;
    const letterRows = async () => (await db.query<{ message: unknown; dead_count: number; state: string }>("SELECT * FROM sessions.pipeline_dead_letters ORDER BY id")).rows;
    /** One aged job whose message is exactly `body` (as the queue writes it). */
    const agedJob = async (body: StageMessage, days = 10) => {
      await postgresPipelineQueue(db).send(body);
      await db.query(`UPDATE sessions.pipeline_jobs SET enqueued_at = now() - make_interval(days => $2), visible_at = now() - make_interval(days => $2)
        WHERE id = (SELECT max(id) FROM sessions.pipeline_jobs WHERE work_key = $1)`, [body.workKey, days]);
    };
    const replayAll = async (force = false) => {
      const sent: StageMessage[] = [];
      await replayDeadLetters(
        { deadLetters: postgresDeadLetterStore(db), send: async (_stage, body) => { sent.push(body); }, sink: new InMemoryPipelineEventSink() },
        { stage: "summary-long", dryRun: false, force });
      return sent.map(({ replay: _replay, ...body }) => body);
    };

    it.each([
      ["dead", "a different"], ["replaying", "a different"], ["resolved", "a different"],
      ["dead", "the identical"], ["replaying", "the identical"], ["resolved", "the identical"],
    ] as const)("a %s letter holding %s message: the source is kept (fail closed), the letter untouched", async (state, which) => {
      const older = message("summary-long", "dup");
      await postgresDeadLetterStore(db).quarantine(older, new Date());
      await postgresDeadLetterStore(db).quarantine(older, new Date());
      if (state !== "dead") await db.exec(`UPDATE sessions.pipeline_dead_letters SET state = '${state}', replay_count = 1,
        last_replay_at = now() - interval '2 hours', resolved_at = ${state === "resolved" ? "now()" : "NULL"}`);
      const before = await letterRows();
      const source = which === "the identical" ? older : message("summary-long", "dup");
      await agedJob(source);
      const { consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 });
      expect(await c.source.claim(10)).toEqual([]);
      expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
      expect(await letterRows()).toEqual(before);
      const [kept] = await jobRows();
      expect(kept).toMatchObject({ work_key: "dup", message: source, hidden: true });
      expect(await reasons()).toEqual([]);
      // Never claimed while aged, even once its hold ends.
      await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second'");
      expect(await c.source.claim(10)).toEqual([]);
      expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
      // The letter replays exactly its own stored message; a resolved one is not replayed.
      expect(await replayAll(true)).toEqual(state === "resolved" ? [] : [older]);
    });

    it("a kept job moves into a fresh letter once the colliding letter is gone and its hold ends, payload intact", async () => {
      const body = message("summary-long", "dup");
      await postgresDeadLetterStore(db).quarantine(body, new Date());
      await db.exec("UPDATE sessions.pipeline_dead_letters SET state = 'resolved', resolved_at = now() - interval '31 days'");
      await agedJob(body);
      const { consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 });
      await c.source.claim(10);
      expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
      // Maintenance prunes the resolved letter; the hold ends.
      await db.exec("DELETE FROM sessions.pipeline_dead_letters WHERE state = 'resolved' AND resolved_at < now() - interval '30 days'");
      await c.source.claim(10);
      expect(c.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 0 });
      await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second'");
      await c.source.claim(10);
      expect(c.takeAgeOut()).toEqual({ agedOut: 1, failed: 0, retained: 0 });
      expect((await letterRows()).map(l => [l.message, l.state, l.dead_count])).toEqual([[body, "dead", 1]]);
      expect(await jobRows()).toEqual([]);
      expect(await replayAll()).toEqual([body]);
    });

    it("two queued deliveries of one work: the older becomes the fresh letter with its exact message; the other is kept, identical or not", async () => {
      for (const same of [false, true]) {
        await db.exec("DELETE FROM sessions.pipeline_jobs; TRUNCATE sessions.pipeline_dead_letters; TRUNCATE sessions.pipeline_events");
        const first = message("summary-long", "twin");
        const second = same ? first : message("summary-long", "twin");
        await agedJob(first, 10);
        await agedJob(second, 9);
        const { consumer: c } = ageConsumer("summary-long", { maxAgeDays: 7 });
        await c.source.claim(10);
        expect(c.takeAgeOut()).toEqual({ agedOut: 1, failed: 0, retained: 1 });
        expect((await letterRows()).map(l => [l.message, l.dead_count, l.state])).toEqual([[first, 1, "dead"]]);
        expect((await jobRows()).map(j => [j.message, j.hidden])).toEqual([[second, true]]);
        expect((await reasons()).map(r => r.work_key)).toEqual(["twin"]);
        expect(await replayAll()).toEqual([first]);
      }
    });

    it("both on: fresh first, then FIFO over the jobs inside the maximum age; aged jobs are set aside", async () => {
      await seed("summary-long", "young-2d", 2 * DAY);
      await seed("summary-long", "old-10d", 10 * DAY);
      await seed("summary-long", "fresh-1h", 1);
      await seed("summary-long", "young-3d", 3 * DAY);
      await seed("summary-long", "fresh-2h", 2);
      const { sql, calls } = recording();
      const { consumer: c } = ageConsumer("summary-long", { freshFirstHours: 24, maxAgeDays: 7 }, ageDeps(), sql);
      expect(await keysOf(await c.source.claim(10))).toEqual(["fresh-2h", "fresh-1h", "young-3d", "young-2d"]);
      expect(await letters()).toEqual([{ work_key: "old-10d", state: "dead", dead_count: 1 }]);
      const claim = calls.at(-1)!;
      expect(claim.text.startsWith("WITH fresh AS MATERIALIZED")).toBe(true);
      expect(claim.params).toEqual(["summary-long", 10, 300, expect.any(String), 24, 7]);
      expect(claim.text.match(/make_interval\(days => \$6::integer\)/g)).toHaveLength(2);
      // A fresh window wider than the maximum age still never claims an aged job.
      await db.exec("DELETE FROM sessions.pipeline_jobs");
      await seed("summary-long", "two-days", 2 * DAY);
      await db.exec("UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid(), visible_at = now() + interval '1 hour'");
      await seed("summary-long", "two-days-ready", 2 * DAY);
      expect(await keysOf(await ageConsumer("summary-long", { freshFirstHours: 168, maxAgeDays: 1 }).consumer.source.claim(10))).toEqual([]);
    });

    it("every other stage ignores it: today's FIFO claim, no set-aside pass", async () => {
      for (const stage of QUEUED_STAGES.filter(s => s !== "summary-short" && s !== "summary-long")) {
        const { sql, calls } = recording();
        await ageConsumer(stage, { maxAgeDays: 7, freshFirstHours: 24 }, ageDeps(), sql).consumer.source.claim(3);
        expect(calls.map(q => q.text)).toEqual([FIFO_CLAIM]);
      }
      await seed("session-indexed", "si-old", 30 * DAY);
      expect(await keysOf(await ageConsumer("session-indexed", { maxAgeDays: 7 }).consumer.source.claim(1))).toEqual(["si-old"]);
      expect(await letters()).toEqual([]);
    });

    it("start and settlement are unchanged with it on", async () => {
      const texts = async (maxAgeDays: number | undefined) => {
        await db.exec("DELETE FROM sessions.pipeline_jobs");
        await postgresPipelineQueue(db).sendBatch(["a", "b"].map(key => message("summary-short", key)));
        const deps = { ...noDeps(), handlers: { "summary-short": async () => {} } };
        const { sql, calls } = recording();
        expect(await pollPostgresStage({ sql, stage: "summary-short", deps, ...(maxAgeDays === undefined ? {} : { maxAgeDays }) }))
          .toMatchObject({ claimed: 2, acked: 2 });
        return calls.filter(q => !q.text.startsWith("WITH aged AS")).slice(1).map(q => q.text);
      };
      expect(await texts(7)).toEqual(await texts(undefined));
    });

    it.each([0, 366, 1.5, -1, Number.NaN])("refuses maxAgeDays=%s for every stage", days => {
      for (const stage of ["summary-long", "summary-short", "session-indexed"] as const)
        expect(() => postgresStageConsumer({ sql: db, stage, deps: noDeps(), maxAgeDays: days })).toThrow(/integer from 1 to 365/);
    });
  });

  it("the operator index matches the claims' stage list, and the fresh scan and the age-out pass use it (generic plans too)", async () => {
    const pending = readFileSync(supabaseFile("pending/pipeline_jobs_fresh_first.sql"), "utf8");
    expect(pending).toContain("CREATE INDEX CONCURRENTLY IF NOT EXISTS pipeline_jobs_fresh_first_idx");
    expect(pending).toContain("ON sessions.pipeline_jobs (stage, enqueued_at, id)");
    expect(pending).toContain("WHERE stage IN ('summary-short', 'summary-long');");
    const { sql, calls } = recording();
    await postgresStageConsumer({ sql, stage: "summary-long", deps: noDeps(), freshFirstHours: 24, maxAgeDays: 7 }).source.claim(1);
    const [aged, text] = [calls[0]!.text, calls.at(-1)!.text];
    expect(aged.startsWith("WITH aged AS")).toBe(true);
    expect(text).toContain("stage IN ('summary-short', 'summary-long')");
    expect(aged).toContain("stage IN ('summary-short', 'summary-long')");
    await db.exec("RESET ROLE");
    try {
      await db.exec(pending);
      await db.exec("SET enable_seqscan = off; SET plan_cache_mode = force_generic_plan");
      await db.exec(`PREPARE fresh_first_probe AS ${text}`);
      const plan = (await db.query<{ "QUERY PLAN": string }>(
        "EXPLAIN EXECUTE fresh_first_probe('summary-long', 10, 300, gen_random_uuid(), 24, 7)")).rows.map(r => r["QUERY PLAN"]).join("\n");
      expect(plan).toMatch(/Index Scan using pipeline_jobs_fresh_first_idx/);
      await db.exec(`PREPARE age_out_probe AS ${aged}`);
      const agePlan = (await db.query<{ "QUERY PLAN": string }>(
        "EXPLAIN EXECUTE age_out_probe('summary-long', 7, 500, 300, gen_random_uuid())")).rows.map(r => r["QUERY PLAN"]).join("\n");
      expect(agePlan).toMatch(/Index Scan using pipeline_jobs_fresh_first_idx/);
    } finally {
      await db.exec("DEALLOCATE ALL; RESET enable_seqscan; RESET plan_cache_mode; DROP INDEX IF EXISTS sessions.pipeline_jobs_fresh_first_idx; SET ROLE service_role");
    }
  });
});

describe("20261025000600 on a database with rows under the old stage names", () => {
  it("renames events and dead letters, ids and messages included", async () => {
    const old = new PGlite({ extensions: { btree_gin, pg_trgm } });
    try {
      await old.exec(
        readFileSync(supabaseFile("tests/supabase_shim.sql"), "utf8"),
      );
      // Single-sourced bootstrap chain: the grant migration FAILs closed
      // without the bare consumer grantee.
      for (const f of SESSION_BOOTSTRAP_FILES)
        await old.exec(readFileSync(supabaseFile(f.replace(/^supabase\//, '')), "utf8"));
      const files = readdirSync(supabaseFile("migrations/")).sort();
      const queue = files.indexOf("20261025000600_pipeline_queue.sql");
      expect(queue).toBeGreaterThan(0);
      for (const file of files.slice(0, queue))
        await old.exec(
          readFileSync(supabaseFile(`migrations/${file}`), "utf8"),
        );
      const traceId = uuidv7();
      await old.query(
        `INSERT INTO sessions.pipeline_events (trace_id, stage, status)
         SELECT $1::uuid, s, 'ok' FROM unnest(ARRAY['storage.event', 'index.upsert', 'transform', 'ingest']) AS s`,
        [traceId],
      );
      await old.query(
        `INSERT INTO sessions.pipeline_dead_letters (id, stage, trace_id, message)
         VALUES ('transform:k@e', 'transform', $1::uuid, '{"v":1,"stage":"transform","workKey":"k@e"}')`,
        [traceId],
      );
      for (const file of files.slice(queue))
        await old.exec(
          readFileSync(supabaseFile(`migrations/${file}`), "utf8"),
        );
      expect(
        (
          await old.query<{ stage: string }>(
            "SELECT stage FROM sessions.pipeline_events ORDER BY stage",
          )
        ).rows.map((row) => row.stage),
      ).toEqual([
        "file-normalize",
        "ingest",
        "object-landed",
        "session-indexed",
      ]);
      expect(
        (
          await old.query(
            "SELECT id, stage, message->>'stage' AS message_stage FROM sessions.pipeline_dead_letters",
          )
        ).rows,
      ).toEqual([
        {
          id: "file-normalize:k@e",
          stage: "file-normalize",
          message_stage: "file-normalize",
        },
      ]);
    } finally {
      await old.close();
    }
    // A second PGlite with every migration: slow beside a parallel suite.
  }, 60_000);
});
