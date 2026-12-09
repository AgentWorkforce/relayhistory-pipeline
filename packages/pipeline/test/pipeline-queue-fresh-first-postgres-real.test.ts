import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  postgresStageConsumer,
  type SqlExecutor,
  type StageQueueDeps,
  InMemoryPipelineEventSink,
  InMemoryDeadLetterStore,
} from "../src/lib/pipeline/index.js";

// The freshness-first summary claim on a real PostgreSQL server, where SKIP LOCKED
// is concurrent (PGlite has one connection). Skipped unless FRESH_FIRST_CLAIM_PG_URL
// names a disposable loopback server whose role can create a database; the test
// creates and drops its own. Synthetic rows only.
const url = process.env.FRESH_FIRST_CLAIM_PG_URL;
const pendingIndex = fileURLToPath(new URL("../../../supabase/pending/pipeline_jobs_fresh_first.sql", import.meta.url).href);

if (!url) {
  describe.skip("freshness-first claim: postgres (real)", () => {
    it("needs FRESH_FIRST_CLAIM_PG_URL", () => {});
  });
} else {
  if (!["127.0.0.1", "localhost", "[::1]"].includes(new URL(url).hostname))
    throw new Error("FRESH_FIRST_CLAIM_PG_URL must name a loopback server");

  const deps = (): StageQueueDeps => ({ sink: new InMemoryPipelineEventSink(), deadLetters: new InMemoryDeadLetterStore(), handlers: {} });

  /** A disposable database with pipeline_jobs as 20261025000600 creates it, plus the operator index. */
  const disposable = async () => {
    const { default: pg } = await import("pg");
    const name = `fresh_first_${process.pid}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
    const admin = new pg.Client({ connectionString: url });
    await admin.connect();
    await admin.query(`CREATE DATABASE "${name}"`);
    const target = new URL(url);
    target.pathname = `/${name}`;
    const pool = new pg.Pool({ connectionString: target.toString(), max: 10 });
    await pool.query(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.pipeline_jobs (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        stage text NOT NULL,
        dlq boolean NOT NULL DEFAULT false,
        work_key text NOT NULL,
        message jsonb NOT NULL,
        attempts integer NOT NULL DEFAULT 0,
        visible_at timestamptz NOT NULL DEFAULT now(),
        lease_id uuid,
        enqueued_at timestamptz NOT NULL DEFAULT now());
      CREATE INDEX pipeline_jobs_claim_idx ON sessions.pipeline_jobs (stage, visible_at, id);`);
    await pool.query(readFileSync(pendingIndex, "utf8"));
    return {
      pool,
      dispose: async () => {
        await pool.end();
        await admin.query(`DROP DATABASE IF EXISTS "${name}"`);
        await admin.end();
      },
    };
  };

  /** `fresh` jobs in the last hours and `old` jobs from 2..12 days back, for one stage. */
  const seed = async (pool: import("pg").Pool, stage: string, fresh: number, old: number) => {
    await pool.query(
      `INSERT INTO sessions.pipeline_jobs (stage, work_key, message, visible_at, enqueued_at)
       SELECT $1, kind || '-' || g, '{}'::jsonb, at, at
         FROM (SELECT 'fresh' AS kind, g, now() - make_interval(secs => g * 60) AS at FROM generate_series(1, $2::integer) g
               UNION ALL
               SELECT 'old', g, now() - interval '2 days' - make_interval(secs => g * 3600) FROM generate_series(1, $3::integer) g) s`,
      [stage, fresh, old],
    );
  };

  const executor = (pool: import("pg").Pool): SqlExecutor => ({ query: async (text, params) => ({ rows: (await pool.query(text, params)).rows }) });

  const kinds = async (pool: import("pg").Pool, ids: readonly string[]) => {
    const { rows } = await pool.query<{ id: string; work_key: string }>(
      "SELECT id::text AS id, work_key FROM sessions.pipeline_jobs WHERE id = ANY($1::bigint[])", [ids]);
    const byId = new Map(rows.map(r => [r.id, r.work_key]));
    return ids.map(id => byId.get(id)!);
  };

  describe("freshness-first claim: postgres (real server)", () => {
    it("a claim held open is skipped by a concurrent claimer (SKIP LOCKED), which still takes fresh jobs first", async () => {
      const { pool, dispose } = await disposable();
      try {
        await seed(pool, "summary-long", 6, 6);
        const held = await pool.connect();
        try {
          await held.query("BEGIN");
          const inTx: SqlExecutor = { query: async (text, params) => ({ rows: (await held.query(text, params)).rows }) };
          const a = await postgresStageConsumer({ sql: inTx, stage: "summary-long", deps: deps(), freshFirstHours: 24 }).source.claim(4);
          // A's row locks are held until it commits; B runs on another connection meanwhile.
          const b = await postgresStageConsumer({ sql: executor(pool), stage: "summary-long", deps: deps(), freshFirstHours: 24 }).source.claim(4);
          await held.query("COMMIT");
          const ka = await kinds(pool, a.map(i => i.id)), kb = await kinds(pool, b.map(i => i.id));
          expect(ka).toEqual(["fresh-6", "fresh-5", "fresh-4", "fresh-3"]);
          expect(kb).toEqual(["fresh-2", "fresh-1", "old-6", "old-5"]);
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
          postgresStageConsumer({ sql: executor(pool), stage: "summary-short", deps: deps(), freshFirstHours: 24 }));
        const seen: string[] = [];
        let first: string[] | undefined;
        for (let round = 0; round < 20; round++) {
          const batches = await Promise.all(claimers.map(c => c.source.claim(5)));
          const ids = batches.flat().map(i => i.id);
          first ??= ids;
          // Within each batch the fresh jobs come first.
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
        // Another stage's rows were never touched.
        expect((await pool.query("SELECT count(*)::int AS n FROM sessions.pipeline_jobs WHERE stage = 'session-indexed' AND lease_id IS NULL")).rows[0].n).toBe(10);
      } finally {
        await dispose();
      }
    });

    it("with a maximum age, eight concurrent claimers set each aged job aside exactly once and never claim one", async () => {
      const { pool, dispose } = await disposable();
      try {
        // 'old' jobs are 2..12 days old: with a one-day maximum every one of them is aged.
        await seed(pool, "summary-long", 40, 160);
        await pool.query("UPDATE sessions.pipeline_jobs SET message = jsonb_build_object('v', 1, 'stage', stage, 'workKey', work_key, 'payload', '{}'::jsonb, " +
          "'ctx', jsonb_build_object('traceId', gen_random_uuid(), 'orgId', 'org_synthetic', 'workspaceId', 'ws_synthetic'))");
        const letters = new InMemoryDeadLetterStore();
        const claimers = Array.from({ length: 8 }, () => postgresStageConsumer({
          sql: executor(pool), stage: "summary-long", deps: { ...deps(), deadLetters: letters }, freshFirstHours: 1, maxAgeDays: 1 }));
        const seen: string[] = [];
        for (let round = 0; round < 20; round++) {
          const ids = (await Promise.all(claimers.map(c => c.source.claim(5)))).flat().map(i => i.id);
          if (!ids.length) break;
          seen.push(...ids);
        }
        const claimedKinds = await kinds(pool, seen);
        expect(claimedKinds.every(k => k.startsWith("fresh-"))).toBe(true);
        expect(new Set(seen).size).toBe(40);
        const all = await letters.list({ limit: 1000 });
        expect(all).toHaveLength(160);
        expect(all.every(l => l.deadCount === 1 && l.message.workKey.startsWith("old-"))).toBe(true);
        expect(claimers.reduce((n, c) => n + c.takeAgeOut().agedOut, 0)).toBe(160);
        expect((await pool.query("SELECT count(*)::int AS n FROM sessions.pipeline_jobs WHERE work_key LIKE 'old-%'")).rows[0].n).toBe(0);
      } finally {
        await dispose();
      }
    });
  });
}
