import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  InMemoryPipelineEventSink,
  pollPostgresStage,
  postgresDeadLetterStore,
  postgresPipelineQueue,
  postgresStageConsumer,
  replayDeadLetters,
  type SqlExecutor,
  type StageQueueDeps,
} from "../src/lib/pipeline/index.js";

// The summary claim settings on a real PostgreSQL server, where SKIP LOCKED is concurrent (PGlite has one
// connection) and the age-out transfer runs against real pipeline_jobs / pipeline_dead_letters /
// pipeline_events tables. Skipped unless FRESH_FIRST_CLAIM_PG_URL names a disposable loopback server whose
// role can create a database (and triggers); each case creates and drops its own. Synthetic rows only.
const url = process.env.FRESH_FIRST_CLAIM_PG_URL;
const pendingIndex = fileURLToPath(new URL("../../../supabase/pending/pipeline_jobs_fresh_first.sql", import.meta.url).href);

if (!url) {
  describe.skip("summary claim settings: postgres (real)", () => {
    it("needs FRESH_FIRST_CLAIM_PG_URL", () => {});
  });
} else {
  if (!["127.0.0.1", "localhost", "[::1]"].includes(new URL(url).hostname))
    throw new Error("FRESH_FIRST_CLAIM_PG_URL must name a loopback server");

  type Pool = import("pg").Pool;
  const ORG = "org_synthetic", WS = "ws_synthetic";

  /**
   * A disposable database with the three pipeline tables as the migrations leave them (20261025000000,
   * 20261025000600, 20261105062300: columns, keys and checks the transfer touches), and the operator index
   * built from the pending file.
   */
  const disposable = async () => {
    const { default: pg } = await import("pg");
    const name = `fresh_first_${process.pid}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
    const admin = new pg.Client({ connectionString: url });
    await admin.connect();
    await admin.query(`CREATE DATABASE "${name}"`);
    const target = new URL(url);
    target.pathname = `/${name}`;
    const pool = new pg.Pool({ connectionString: target.toString(), max: 12 });
    // An idle client the server ends (the killed-connection case) must not surface as an unhandled error.
    pool.on("error", () => {});
    await pool.query(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.pipeline_jobs (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        stage text NOT NULL CHECK (stage IN ('object-landed', 'session-indexed', 'summary-short', 'summary-long',
          'status-classify', 'file-normalize', 'file-maintenance', 'backfill-activation', 'search-index')),
        dlq boolean NOT NULL DEFAULT false,
        work_key text NOT NULL,
        trace_id uuid NOT NULL,
        org_id text NOT NULL,
        workspace_id text NOT NULL,
        session_id text,
        machine_id text,
        message jsonb NOT NULL CHECK (jsonb_typeof(message) = 'object'),
        attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
        visible_at timestamptz NOT NULL DEFAULT now(),
        lease_id uuid,
        enqueued_at timestamptz NOT NULL DEFAULT now());
      CREATE INDEX pipeline_jobs_claim_idx ON sessions.pipeline_jobs (stage, visible_at, id);
      CREATE TABLE sessions.pipeline_events (
        trace_id uuid NOT NULL,
        stage text NOT NULL,
        status text NOT NULL CHECK (status IN ('started', 'ok', 'error', 'retrying', 'dead_lettered', 'replayed', 'skipped')),
        error jsonb CHECK (error IS NULL OR (jsonb_typeof(error) = 'object' AND error ? 'code')),
        attrs jsonb NOT NULL DEFAULT '{}',
        at timestamptz NOT NULL DEFAULT now(),
        duration_ms integer CHECK (duration_ms >= 0),
        attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
        idempotency_key text,
        org_id text, workspace_id text, machine_id text, harness text, session_id text
      ) PARTITION BY RANGE (at);
      CREATE TABLE sessions.pipeline_events_default PARTITION OF sessions.pipeline_events DEFAULT;
      CREATE TABLE sessions.pipeline_dead_letters (
        id text PRIMARY KEY,
        stage text NOT NULL,
        trace_id uuid, org_id text, workspace_id text,
        message jsonb NOT NULL,
        state text NOT NULL DEFAULT 'dead' CHECK (state IN ('dead', 'replaying', 'resolved')),
        first_dead_at timestamptz NOT NULL DEFAULT now(),
        last_dead_at timestamptz NOT NULL DEFAULT now(),
        dead_count integer NOT NULL DEFAULT 1 CHECK (dead_count >= 1),
        replay_count integer NOT NULL DEFAULT 0 CHECK (replay_count >= 0),
        last_replay_id uuid, last_replay_at timestamptz, resolved_at timestamptz,
        session_id text, machine_id text,
        resolution text CHECK (resolution IS NULL OR resolution IN ('completed', 'superseded')));`);
    await pool.query(readFileSync(pendingIndex, "utf8"));
    return {
      pool,
      url: target.toString(),
      dispose: async () => {
        await pool.end();
        await admin.query(`DROP DATABASE IF EXISTS "${name}"`);
        await admin.end();
      },
    };
  };

  /** Jobs written the way postgresPipelineQueue writes them, then aged: `fresh-g` g minutes old, `old-g` 2 days + g hours old. */
  const seed = async (pool: Pool, stage: string, fresh: number, old: number) => {
    const keys = [...Array.from({ length: fresh }, (_, i) => ["fresh", i + 1] as const), ...Array.from({ length: old }, (_, i) => ["old", i + 1] as const)];
    if (!keys.length) return;
    await postgresPipelineQueue(executor(pool)).sendBatch(keys.map(([kind, g]) => ({
      v: 1, stage: stage as never, workKey: `${kind}-${g}`, payload: {},
      ctx: { traceId: crypto.randomUUID(), orgId: ORG, workspaceId: WS, sessionId: `s-${kind}-${g}`, machineId: "m" },
    })));
    await pool.query(
      `UPDATE sessions.pipeline_jobs SET enqueued_at = now() - (CASE WHEN work_key LIKE 'fresh-%'
         THEN make_interval(mins => split_part(work_key, '-', 2)::integer)
         ELSE make_interval(hours => 48 + split_part(work_key, '-', 2)::integer) END),
         visible_at = now() - (CASE WHEN work_key LIKE 'fresh-%'
         THEN make_interval(mins => split_part(work_key, '-', 2)::integer)
         ELSE make_interval(hours => 48 + split_part(work_key, '-', 2)::integer) END)
       WHERE stage = $1`, [stage]);
  };

  const executor = (pool: { query(text: string, params?: unknown[]): Promise<{ rows: unknown[] }> }): SqlExecutor =>
    ({ query: async <R,>(text: string, params?: unknown[]) => ({ rows: (await pool.query(text, params)).rows as R[] }) });
  const deps = (pool: Pool): StageQueueDeps =>
    ({ sink: new InMemoryPipelineEventSink(), deadLetters: postgresDeadLetterStore(executor(pool)), handlers: {} });

  const kinds = async (pool: Pool, ids: readonly string[]) => {
    const { rows } = await pool.query<{ id: string; work_key: string }>(
      "SELECT id::text AS id, work_key FROM sessions.pipeline_jobs WHERE id = ANY($1::bigint[])", [ids]);
    const byId = new Map(rows.map(r => [r.id, r.work_key]));
    return ids.map(id => byId.get(id)!);
  };
  const state = async (pool: Pool) => (await pool.query<{ jobs: number; letters: number; reasons: number; dead: number }>(
    `SELECT (SELECT count(*) FROM sessions.pipeline_jobs)::int AS jobs,
            (SELECT count(*) FROM sessions.pipeline_dead_letters)::int AS letters,
            (SELECT count(*) FROM sessions.pipeline_events WHERE error->>'code' = 'aged_out')::int AS reasons,
            (SELECT coalesce(max(dead_count), 0) FROM sessions.pipeline_dead_letters)::int AS dead`)).rows[0]!;
  const expireLeases = (pool: Pool) => pool.query("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second' WHERE lease_id IS NOT NULL");
  /** A trigger that raises on `table` (AFTER `event`), standing in for a crash at that step of the transfer. */
  const failAt = async (pool: Pool, table: string, event: "INSERT" | "DELETE") => {
    await pool.query(`CREATE OR REPLACE FUNCTION public.synthetic_crash() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'synthetic crash'; END $$`);
    await pool.query(`CREATE TRIGGER synthetic_crash AFTER ${event} ON ${table} FOR EACH ROW EXECUTE FUNCTION public.synthetic_crash()`);
    return () => pool.query(`DROP TRIGGER synthetic_crash ON ${table}`);
  };
  const ageOnly = (sql: SqlExecutor, pool: Pool) =>
    postgresStageConsumer({ sql, stage: "summary-long", deps: deps(pool), maxAgeDays: 1 });

  describe("summary claim settings: postgres (real server)", () => {
    it("the operator file builds an index the startup check accepts (valid and exactly as defined)", async () => {
      const { pool, dispose } = await disposable();
      try {
        const text = readFileSync(pendingIndex, "utf8");
        const check = text.slice(text.indexOf("-- check-begin\n") + 15, text.indexOf("-- check-end"))
          .split("\n").map(l => l.replace(/^--/, "")).join("\n");
        expect((await pool.query(check)).rows).toEqual([{ valid: true, matches: true }]);
        await pool.query("DROP INDEX sessions.pipeline_jobs_fresh_first_idx");
        await pool.query("CREATE INDEX pipeline_jobs_fresh_first_idx ON sessions.pipeline_jobs (stage, enqueued_at, id) WHERE stage IN ('summary-long')");
        expect((await pool.query(check)).rows).toEqual([{ valid: true, matches: false }]);
      } finally {
        await dispose();
      }
    });

    it("a claim held open is skipped by a concurrent claimer (SKIP LOCKED), which still takes fresh jobs first", async () => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-long", 6, 6);
        const held = await pool.connect();
        try {
          await held.query("BEGIN");
          const a = await postgresStageConsumer({ sql: executor(held), stage: "summary-long", deps: deps(pool), freshFirstHours: 24 }).source.claim(4);
          // A's row locks are held until it commits; B runs on another connection meanwhile.
          const b = await postgresStageConsumer({ sql: executor(pool), stage: "summary-long", deps: deps(pool), freshFirstHours: 24 }).source.claim(4);
          await held.query("COMMIT");
          expect(await kinds(pool, a.map(i => i.id))).toEqual(["fresh-6", "fresh-5", "fresh-4", "fresh-3"]);
          expect(await kinds(pool, b.map(i => i.id))).toEqual(["fresh-2", "fresh-1", "old-6", "old-5"]);
          expect(new Set([...a, ...b].map(i => i.id)).size).toBe(8);
        } finally {
          held.release();
        }
      } finally {
        await dispose();
      }
    });

    it("eight concurrent claimers drain fresh and backlog jobs with no job claimed twice; every fresh job goes in the first round", async () => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-short", 30, 170);
        await seed(pool, "session-indexed", 5, 5);
        const claimers = Array.from({ length: 8 }, () =>
          postgresStageConsumer({ sql: executor(pool), stage: "summary-short", deps: deps(pool), freshFirstHours: 24 }));
        const seen: string[] = [];
        let first: string[] | undefined;
        for (let round = 0; round < 20; round++) {
          const batches = await Promise.all(claimers.map(c => c.source.claim(5)));
          const ids = batches.flat().map(i => i.id);
          first ??= ids;
          for (const batch of batches) {
            const k = await kinds(pool, batch.map(i => i.id));
            const lastFresh = k.map(x => x.startsWith("fresh-")).lastIndexOf(true);
            const firstOld = k.findIndex(x => x.startsWith("old-"));
            if (lastFresh >= 0 && firstOld >= 0) expect(lastFresh).toBeLessThan(firstOld);
          }
          if (!ids.length) break;
          seen.push(...ids);
        }
        expect(seen).toHaveLength(200);
        expect(new Set(seen).size).toBe(200);
        expect((await kinds(pool, first!)).filter(k => k.startsWith("fresh-"))).toHaveLength(30);
        expect((await pool.query("SELECT count(*)::int AS n FROM sessions.pipeline_jobs WHERE stage = 'session-indexed' AND lease_id IS NULL")).rows[0].n).toBe(10);
      } finally {
        await dispose();
      }
    });

    it("eight concurrent workers with a maximum age move each aged job exactly once, with its letter and reason, and never claim one", async () => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-long", 40, 160);
        const claimers = Array.from({ length: 8 }, () => postgresStageConsumer({
          sql: executor(pool), stage: "summary-long", deps: deps(pool), freshFirstHours: 1, maxAgeDays: 1 }));
        const seen: string[] = [];
        for (let round = 0; round < 20; round++) {
          const ids = (await Promise.all(claimers.map(c => c.source.claim(5)))).flat().map(i => i.id);
          if (!ids.length) break;
          seen.push(...ids);
        }
        expect((await kinds(pool, seen)).every(k => k.startsWith("fresh-"))).toBe(true);
        expect(new Set(seen).size).toBe(40);
        expect(claimers.reduce((n, c) => n + c.takeAgeOut().agedOut, 0)).toBe(160);
        expect(await state(pool)).toEqual({ jobs: 40, letters: 160, reasons: 160, dead: 1 });
      } finally {
        await dispose();
      }
    });

    it.each([
      ["after the source delete", "sessions.pipeline_jobs", "DELETE"],
      ["after the dead letter write", "sessions.pipeline_dead_letters", "INSERT"],
      ["after the reason (event) write: an event-write failure", "sessions.pipeline_events", "INSERT"],
    ] as const)("a crash %s rolls the whole transfer back: the job stays, no letter, no reason; a retry moves it once", async (_step, table, event) => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-long", 0, 3);
        const undo = await failAt(pool, table, event);
        const a = ageOnly(executor(pool), pool);
        await a.source.claim(5);
        expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 3, retained: 0 });
        expect(await state(pool)).toEqual({ jobs: 3, letters: 0, reasons: 0, dead: 0 });
        await undo();
        // Still leased by the failed pass until its lease expires: nobody else moves them meanwhile.
        const b = ageOnly(executor(pool), pool);
        await b.source.claim(5);
        expect(b.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 0 });
        await expireLeases(pool);
        await b.source.claim(5);
        expect(b.takeAgeOut()).toEqual({ agedOut: 3, failed: 0, retained: 0 });
        expect(await state(pool)).toEqual({ jobs: 0, letters: 3, reasons: 3, dead: 1 });
      } finally {
        await dispose();
      }
    });

    it("a crash after the lease, before the transfer, writes nothing; after expiry another worker moves the jobs once", async () => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-long", 0, 2);
        const dies: SqlExecutor = { async query(text, params) {
          if (text.startsWith("WITH input AS")) throw new Error("synthetic process death");
          return { rows: (await pool.query(text, params)).rows };
        } };
        await ageOnly(dies, pool).source.claim(5);
        expect(await state(pool)).toEqual({ jobs: 2, letters: 0, reasons: 0, dead: 0 });
        await expireLeases(pool);
        const b = ageOnly(executor(pool), pool);
        await b.source.claim(5);
        expect(b.takeAgeOut()).toEqual({ agedOut: 2, failed: 0, retained: 0 });
        expect(await state(pool)).toEqual({ jobs: 0, letters: 2, reasons: 2, dead: 1 });
      } finally {
        await dispose();
      }
    });

    it("a connection killed in the middle of the transfer commits nothing", async () => {
      const { pool, url: dbUrl, dispose } = await disposable();
      const { default: pg } = await import("pg");
      const victim = new pg.Client({ connectionString: dbUrl });
      victim.on("error", () => {});
      await victim.connect();
      try {
        await seed(pool, "summary-long", 0, 2);
        await pool.query(`CREATE FUNCTION public.slow_event() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN PERFORM pg_sleep(3); RETURN NEW; END $$;
          CREATE TRIGGER slow_event BEFORE INSERT ON sessions.pipeline_events FOR EACH ROW EXECUTE FUNCTION public.slow_event()`);
        const pid = (await victim.query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
        const a = ageOnly(executor(victim), pool);
        const running = a.source.claim(5).catch(() => []);
        // Wait until the transfer is inside the trigger, then kill its backend.
        for (let i = 0; i < 50; i++) {
          const r = await pool.query("SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND query LIKE 'WITH input AS%'", [pid]);
          if (r.rows.length) break;
          await new Promise(r => setTimeout(r, 100));
        }
        await pool.query("SELECT pg_terminate_backend($1)", [pid]);
        await running;
        await pool.query("DROP TRIGGER slow_event ON sessions.pipeline_events");
        expect(await state(pool)).toEqual({ jobs: 2, letters: 0, reasons: 0, dead: 0 });
        await expireLeases(pool);
        const b = ageOnly(executor(pool), pool);
        await b.source.claim(5);
        expect(await state(pool)).toEqual({ jobs: 0, letters: 2, reasons: 2, dead: 1 });
      } finally {
        await victim.end().catch(() => {});
        await dispose();
      }
    });

    it("a lease that expires mid-batch: a second worker takes and moves the jobs; the first worker's transfer then moves nothing", async () => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-long", 0, 4);
        const b = ageOnly(executor(pool), pool);
        const slow: SqlExecutor = { async query(text, params) {
          if (text.startsWith("WITH input AS")) {
            await expireLeases(pool);
            await b.source.claim(5);
          }
          return { rows: (await pool.query(text, params)).rows };
        } };
        const a = ageOnly(slow, pool);
        await a.source.claim(5);
        expect(b.takeAgeOut()).toEqual({ agedOut: 4, failed: 0, retained: 0 });
        expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 0 });
        expect(await state(pool)).toEqual({ jobs: 0, letters: 4, reasons: 4, dead: 1 });
      } finally {
        await dispose();
      }
    });

    it("a replay during a transfer sees no letter while the source row exists; after the commit it sees the letter and no row", async () => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-long", 0, 1);
        await pool.query(`CREATE FUNCTION public.slow_event() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN PERFORM pg_sleep(1.5); RETURN NEW; END $$;
          CREATE TRIGGER slow_event BEFORE INSERT ON sessions.pipeline_events FOR EACH ROW EXECUTE FUNCTION public.slow_event()`);
        const replay = () => replayDeadLetters(
          { deadLetters: postgresDeadLetterStore(executor(pool)), send: (stage, body) => postgresPipelineQueue(executor(pool)).send({ ...body, stage }), sink: new InMemoryPipelineEventSink() },
          { stage: "summary-long", dryRun: false });
        let observed: { considered: number; jobs: number } | undefined;
        const inner = executor(pool);
        const watching: SqlExecutor = { async query(text, params) {
          if (!text.startsWith("WITH input AS")) return inner.query(text, params) as never;
          const transfer = inner.query(text, params) as never;
          await new Promise(r => setTimeout(r, 500));
          const during = await replay();
          observed = { considered: during.considered, jobs: (await pool.query("SELECT count(*)::int AS n FROM sessions.pipeline_jobs")).rows[0].n };
          return transfer;
        } };
        await ageOnly(watching, pool).source.claim(5);
        expect(observed).toEqual({ considered: 0, jobs: 1 });
        await pool.query("DROP TRIGGER slow_event ON sessions.pipeline_events");
        expect(await state(pool)).toEqual({ jobs: 0, letters: 1, reasons: 1, dead: 1 });
        const after = await replay();
        expect(after.sent).toHaveLength(1);
        expect((await pool.query("SELECT work_key FROM sessions.pipeline_jobs")).rows).toEqual([{ work_key: "old-1" }]);
      } finally {
        await dispose();
      }
    });

    /** One aged job whose message is exactly `body`, written as the queue writes it. */
    const agedJob = async (pool: Pool, body: object, days: number) => {
      await postgresPipelineQueue(executor(pool)).send(body as never);
      await pool.query(`UPDATE sessions.pipeline_jobs SET enqueued_at = now() - make_interval(days => $1), visible_at = now() - make_interval(days => $1)
        WHERE id = (SELECT max(id) FROM sessions.pipeline_jobs)`, [days]);
    };
    const summary = (traceId = crypto.randomUUID()) => ({ v: 1, stage: "summary-long", workKey: "shared-work", payload: { synthetic: traceId },
      ctx: { traceId, orgId: ORG, workspaceId: WS, sessionId: "s-shared", machineId: "m" } });
    /**
     * Replays the stage's letters through the real store into the real queue (force: a `replaying` letter too) and
     * returns the messages the queue received, replay marker removed.
     */
    const replayed = async (pool: Pool) => {
      const before = (await pool.query("SELECT coalesce(max(id), 0) AS id FROM sessions.pipeline_jobs")).rows[0].id;
      await replayDeadLetters({ deadLetters: postgresDeadLetterStore(executor(pool)),
        send: (stage, body) => postgresPipelineQueue(executor(pool)).send({ ...body, stage }), sink: new InMemoryPipelineEventSink() },
        { stage: "summary-long", dryRun: false, force: true });
      return (await pool.query("SELECT message - 'replay' AS message FROM sessions.pipeline_jobs WHERE id > $1 ORDER BY id", [before])).rows.map(r => r.message);
    };
    const letterRows = async (pool: Pool) => (await pool.query("SELECT * FROM sessions.pipeline_dead_letters ORDER BY id")).rows;
    const JOB_COLUMNS = "id, stage, work_key, trace_id, org_id, workspace_id, session_id, machine_id, message, attempts, enqueued_at, dlq";
    const jobsNow = async (pool: Pool) => (await pool.query(`SELECT ${JOB_COLUMNS} FROM sessions.pipeline_jobs ORDER BY id`)).rows;
    /** An existing letter for `body`'s work in `letterState`, its replay state set as a replay would leave it. */
    const existingLetter = async (pool: Pool, body: object, letterState: string, resolvedDaysAgo = 0) => {
      const store = postgresDeadLetterStore(executor(pool));
      await store.quarantine(body as never, new Date());
      await store.quarantine(body as never, new Date());
      if (letterState !== "dead")
        await pool.query(`UPDATE sessions.pipeline_dead_letters SET state = $1, replay_count = 1, last_replay_id = $2,
          last_replay_at = now() - interval '10 minutes',
          resolved_at = CASE WHEN $1 = 'resolved' THEN now() - make_interval(days => $3) END`, [letterState, crypto.randomUUID(), resolvedDaysAgo]);
    };

    it("two queued deliveries sharing one canonical letter id (distinct or identical messages): exactly the older moves into a fresh letter with its exact message, the other is kept intact", async () => {
      for (const same of [false, true]) {
        const { pool, dispose } = await disposable();
        try {
          const first = summary(), second = same ? first : summary();
          await agedJob(pool, first, 10);
          await agedJob(pool, second, 9);
          const keptBefore = (await jobsNow(pool)).slice(1);
          const a = ageOnly(executor(pool), pool);
          await a.source.claim(5);
          expect(a.takeAgeOut()).toEqual({ agedOut: 1, failed: 0, retained: 1 });
          expect((await letterRows(pool)).map(l => [l.message, l.state, l.dead_count, l.replay_count])).toEqual([[first, "dead", 1, 0]]);
          expect(await jobsNow(pool)).toEqual(keptBefore);
          await expireLeases(pool);
          expect(await a.source.claim(5)).toEqual([]);
          expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
          expect(await state(pool)).toEqual({ jobs: 1, letters: 1, reasons: 1, dead: 1 });
          expect(await replayed(pool)).toEqual([first]);
        } finally {
          await dispose();
        }
      }
    });

    it.each([
      ["dead", "a different"], ["replaying", "a different"], ["resolved", "a different"],
      ["dead", "the identical"], ["replaying", "the identical (in-flight replay)"], ["resolved", "the identical (prunable)"],
    ] as const)("a collision with an existing %s letter holding %s message keeps the source intact and leaves the letter and its replay state untouched", async (letterState, which) => {
      const { pool, dispose } = await disposable();
      try {
        const older = summary();
        const source = which.startsWith("the identical") ? older : summary();
        await existingLetter(pool, older, letterState, which.includes("prunable") ? 31 : 0);
        const before = await letterRows(pool);
        await agedJob(pool, source, 10);
        const jobBefore = await jobsNow(pool);
        const a = ageOnly(executor(pool), pool);
        expect(await a.source.claim(5)).toEqual([]);
        expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
        expect(await letterRows(pool)).toEqual(before);
        expect(await jobsNow(pool)).toEqual(jobBefore);
        expect(await state(pool)).toEqual({ jobs: 1, letters: 1, reasons: 0, dead: 2 });
        // The in-flight replay finishing resolves its letter; the kept job is still there.
        if (letterState === "replaying") {
          await postgresDeadLetterStore(executor(pool)).resolve(before[0].id, new Date());
          expect(await jobsNow(pool)).toEqual(jobBefore);
        } else {
          // Each surviving letter replays exactly its stored message; a resolved letter is never replayed.
          expect(await replayed(pool)).toEqual(letterState === "resolved" ? [] : [older]);
        }
      } finally {
        await dispose();
      }
    });

    it("a kept job recovers once the colliding letter is pruned and its hold ends: it moves into a fresh letter with its original payload", async () => {
      const { pool, dispose } = await disposable();
      try {
        const body = summary();
        await existingLetter(pool, body, "resolved", 31);
        await agedJob(pool, body, 10);
        const jobBefore = await jobsNow(pool);
        const a = ageOnly(executor(pool), pool);
        await a.source.claim(5);
        expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
        // pipeline_events_maintain's rule: resolved letters older than 30 days go.
        await pool.query("DELETE FROM sessions.pipeline_dead_letters WHERE state = 'resolved' AND resolved_at < now() - interval '30 days'");
        await a.source.claim(5);
        expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 0 });
        await expireLeases(pool);
        await a.source.claim(5);
        expect(a.takeAgeOut()).toEqual({ agedOut: 1, failed: 0, retained: 0 });
        const [letter] = await letterRows(pool);
        expect([letter.message, letter.state, letter.dead_count, letter.replay_count, letter.trace_id])
          .toEqual([body, "dead", 1, 0, jobBefore[0].trace_id]);
        expect(await replayed(pool)).toEqual([body]);
      } finally {
        await dispose();
      }
    });

    it("a kept job is delivered normally, original payload intact, once the maximum age is unset and its hold ends", async () => {
      const { pool, dispose } = await disposable();
      try {
        const body = summary();
        await existingLetter(pool, body, "resolved", 1);
        await agedJob(pool, body, 10);
        const a = ageOnly(executor(pool), pool);
        await a.source.claim(5);
        expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
        await expireLeases(pool);
        const handled: unknown[] = [];
        const result = await pollPostgresStage({ sql: executor(pool), stage: "summary-long",
          deps: { ...deps(pool), handlers: { "summary-long": async (message) => { handled.push(message); } } } });
        expect(result).toMatchObject({ claimed: 1, acked: 1 });
        expect(handled).toEqual([body]);
        expect(await state(pool)).toEqual({ jobs: 0, letters: 1, reasons: 0, dead: 2 });
      } finally {
        await dispose();
      }
    });

    it.each([
      ["a concurrent prune of the existing letter (commits)", "DELETE FROM sessions.pipeline_dead_letters", "COMMIT", "moved"],
      ["a concurrent prune of the existing letter (rolls back)", "DELETE FROM sessions.pipeline_dead_letters", "ROLLBACK", "kept"],
      ["a concurrent change of the existing letter", "UPDATE sessions.pipeline_dead_letters SET state = 'dead', resolved_at = NULL, dead_count = dead_count + 1", "COMMIT", "kept"],
    ] as const)("%s while the transfer runs loses nothing", async (_name, change, end, outcome) => {
      const { pool, dispose } = await disposable();
      const other = await pool.connect();
      try {
        const body = summary();
        await existingLetter(pool, body, "resolved", 31);
        await agedJob(pool, body, 10);
        const jobBefore = await jobsNow(pool);
        await other.query("BEGIN");
        await other.query(change);
        const a = ageOnly(executor(pool), pool);
        const running = a.source.claim(5);
        // The transfer's insert waits on the letter row the other transaction holds.
        let waited = false;
        for (let i = 0; i < 100 && !waited; i++) {
          waited = (await pool.query("SELECT 1 FROM pg_stat_activity WHERE query LIKE 'WITH input AS%' AND wait_event_type = 'Lock'")).rows.length > 0;
          if (!waited) await new Promise(r => setTimeout(r, 50));
        }
        expect(waited).toBe(true);
        await other.query(end);
        await running;
        const after = await letterRows(pool);
        if (outcome === "moved") {
          expect(a.takeAgeOut()).toEqual({ agedOut: 1, failed: 0, retained: 0 });
          expect(after.map(l => [l.message, l.state, l.dead_count])).toEqual([[body, "dead", 1]]);
          expect(await jobsNow(pool)).toEqual([]);
        } else {
          expect(a.takeAgeOut()).toEqual({ agedOut: 0, failed: 0, retained: 1 });
          expect(after).toHaveLength(1);
          expect(await jobsNow(pool)).toEqual(jobBefore);
        }
      } finally {
        other.release();
        await dispose();
      }
    });
  });
}
