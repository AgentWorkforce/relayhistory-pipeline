import { describe, expect, it } from "vitest";
import { postgresCoalescePrivileged, postgresPipelineQueue, uuidv7, type SqlExecutor, type StageMessage } from "../src/lib/pipeline/index.js";

// SUMMARY_ENQUEUE_COALESCE on a real PostgreSQL server, where producers really run concurrently
// (PGlite has one connection). Skipped unless SUMMARY_COALESCE_PG_URL names a disposable loopback
// server whose role can create a database; the test creates and drops its own. Synthetic rows only.
const url = process.env.SUMMARY_COALESCE_PG_URL;

if (!url) {
  describe.skip("summary enqueue coalescing: postgres (real)", () => {
    it("needs SUMMARY_COALESCE_PG_URL", () => {});
  });
} else {
  if (!["127.0.0.1", "localhost", "[::1]"].includes(new URL(url).hostname))
    throw new Error("SUMMARY_COALESCE_PG_URL must name a loopback server");

  /** A disposable database with pipeline_jobs as 20261025000600 creates it (the columns the queue touches). */
  const disposable = async () => {
    const { default: pg } = await import("pg");
    const name = `coalesce_${process.pid}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
    const admin = new pg.Client({ connectionString: url });
    await admin.connect();
    await admin.query(`CREATE DATABASE "${name}"`);
    const target = new URL(url);
    target.pathname = `/${name}`;
    const pool = new pg.Pool({ connectionString: target.toString(), max: 12 });
    await pool.query(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.pipeline_jobs (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        stage text NOT NULL,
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
      CREATE INDEX pipeline_jobs_session_idx ON sessions.pipeline_jobs (org_id, session_id);`);
    /** One producer transaction with the publication path's timeouts, as hoopdb/index.ts runs its fan-out. */
    const transact = async (work: (tx: SqlExecutor) => Promise<void>) => {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        await client.query("SET LOCAL statement_timeout='5s';SET LOCAL lock_timeout='1s'");
        await work({ query: async (text, params) => ({ rows: (await client.query(text, params as unknown[])).rows }) });
        await client.query("COMMIT");
      } catch (error) {
        await client.query("ROLLBACK").catch(() => {});
        throw error;
      } finally {
        client.release();
      }
    };
    // Restricted roles for the privilege cases: cluster-wide, so uniquely named per database and dropped with it.
    const roles: string[] = [];
    const role = async (suffix: string, grants: string) => {
      const r = `${name}_${suffix}`;
      await pool.query(`CREATE ROLE "${r}" NOLOGIN`);
      roles.push(r);
      await pool.query(`GRANT USAGE ON SCHEMA sessions TO "${r}"; ${grants.replaceAll("$ROLE", `"${r}"`)}`);
      return r;
    };
    return {
      pool,
      transact,
      role,
      dispose: async () => {
        await pool.end();
        await admin.query(`DROP DATABASE IF EXISTS "${name}"`);
        for (const r of roles) await admin.query(`DROP ROLE IF EXISTS "${r}"`);
        await admin.end();
      },
    };
  };

  const summary = (stage: "summary-short" | "summary-long", revision: number, session = "sess-1", machine = "machine-1"): StageMessage => {
    const traceId = uuidv7();
    return {
      v: 1, stage,
      ctx: { traceId, orgId: "org_synthetic", workspaceId: "ws_synthetic", sessionId: session, machineId: machine, harness: "claude" },
      workKey: `k/manifest.json@etag-${revision}`, revision,
      payload: { traceId, workspaceId: "ws_synthetic", machineId: machine, harness: "claude", sessionId: session, manifestKey: "k/manifest.json" },
    };
  };
  const shuffled = <T>(items: T[]) => items.map((v) => [Math.random(), v] as const).sort((a, b) => a[0] - b[0]).map(([, v]) => v);

  // Each case creates its own database and runs 120+ transactions: well past vitest's 5 s default on a busy host.
  describe("summary enqueue coalescing: postgres (real)", () => {
    it("8 parallel producers per round leave exactly one pending job per key, carrying the newest revision", async () => {
      const { pool, transact, dispose } = await disposable();
      try {
        const keys = [
          ["summary-short", "sess-1", "machine-1"], ["summary-long", "sess-1", "machine-1"],
          ["summary-short", "sess-1", "machine-2"], ["summary-short", "sess-2", "machine-1"],
        ] as const;
        let top = 0;
        for (let round = 0; round < 15; round++) {
          // 8 concurrent transactions, each enqueuing one new revision for every key (in a random key order).
          const revisions = shuffled(Array.from({ length: 8 }, (_, i) => top + i + 1));
          await Promise.all(revisions.map((revision) => transact((tx) =>
            postgresPipelineQueue(tx, { coalesceSummaries: true }).sendBatch(
              shuffled([...keys]).map(([stage, session, machine]) => summary(stage, revision, session, machine))))));
          top += 8;
          const { rows } = await pool.query<{ stage: string; session_id: string; machine_id: string; n: number; revision: number }>(
            `SELECT stage, session_id, machine_id, count(*)::int AS n, max((message->>'revision')::int) AS revision
               FROM sessions.pipeline_jobs WHERE lease_id IS NULL GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`);
          expect(rows).toEqual([...keys].sort().map(([stage, session, machine]) => ({ stage, session_id: session, machine_id: machine, n: 1, revision: top })));
        }
      } finally {
        await dispose();
      }
    }, 60_000);

    it("with a consumer claiming concurrently, a leased job is never changed and one pending job holds the newest revision", async () => {
      const { pool, transact, dispose } = await disposable();
      try {
        const leased = new Map<string, unknown>();
        let stop = false;
        const claimer = (async () => {
          while (!stop) {
            // The FIFO claim's locking shape: FOR UPDATE SKIP LOCKED, then a lease.
            const { rows } = await pool.query<{ id: string; message: unknown }>(
              `WITH next AS (SELECT id FROM sessions.pipeline_jobs WHERE stage = 'summary-short' AND visible_at <= now()
                               ORDER BY visible_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
               UPDATE sessions.pipeline_jobs AS j SET visible_at = now() + interval '5 minutes', lease_id = gen_random_uuid()
                 FROM next WHERE j.id = next.id RETURNING j.id::text AS id, j.message`);
            for (const row of rows) leased.set(row.id, row.message);
            await new Promise((resolve) => setTimeout(resolve, 3));
          }
        })();
        let top = 0;
        for (let round = 0; round < 15; round++) {
          const revisions = shuffled(Array.from({ length: 8 }, (_, i) => top + i + 1));
          await Promise.all(revisions.map((revision) => transact((tx) =>
            postgresPipelineQueue(tx, { coalesceSummaries: true }).send(summary("summary-short", revision)))));
          top += 8;
        }
        stop = true;
        await claimer;
        const { rows } = await pool.query<{ id: string; message: StageMessage; lease_id: string | null }>(
          "SELECT id::text AS id, message, lease_id::text AS lease_id FROM sessions.pipeline_jobs ORDER BY pipeline_jobs.id");
        expect(leased.size).toBeGreaterThan(0);
        for (const row of rows.filter((r) => r.lease_id !== null)) expect(row.message).toEqual(leased.get(row.id));
        const pending = rows.filter((r) => r.lease_id === null);
        expect(pending.length).toBeLessThanOrEqual(1);
        // The newest revision is never lost: it is pending, or a consumer already holds it.
        expect(rows.some((r) => r.message.revision === top)).toBe(true);
      } finally {
        await dispose();
      }
    }, 60_000);

    it("restricted roles: the probe admits exactly the executable grants; every other role falls back and its publication commits", async () => {
      const { pool, transact, role, dispose } = await disposable();
      try {
        // The publication's own write, so a commit (or an abort) of the whole transaction is observable.
        await pool.query("CREATE TABLE sessions.publication_marker (role text NOT NULL, revision integer NOT NULL)");
        const marker = "GRANT INSERT ON sessions.publication_marker TO $ROLE;";
        const cases = [
          // [suffix, grants, coalesces]
          ["insert_only", "GRANT INSERT ON sessions.pipeline_jobs TO $ROLE;", false],
          ["exact", "GRANT SELECT, INSERT, DELETE ON sessions.pipeline_jobs TO $ROLE;", true],
          ["no_delete", "GRANT SELECT, INSERT, UPDATE ON sessions.pipeline_jobs TO $ROLE;", false],
          ["no_select", "GRANT INSERT, DELETE ON sessions.pipeline_jobs TO $ROLE;", false],
          ["column_select", "GRANT INSERT, DELETE ON sessions.pipeline_jobs TO $ROLE; GRANT SELECT (id, stage) ON sessions.pipeline_jobs TO $ROLE;", false],
        ] as const;
        for (const [suffix, grants, coalesces] of cases) {
          const r = await role(suffix, `${grants} ${marker}`);
          const session = `sess-${suffix}`;
          // Two publications for one session, each as the producer runs it: probe, then the fan-out queue it allows.
          for (const revision of [1, 2])
            await transact(async (tx) => {
              await tx.query(`SET LOCAL ROLE "${r}"`);
              await tx.query("INSERT INTO sessions.publication_marker VALUES ($1, $2)", [suffix, revision]);
              const ok = await postgresCoalescePrivileged(tx);
              expect(ok, suffix).toBe(coalesces);
              const queue = ok ? postgresPipelineQueue(tx, { coalesceSummaries: true }) : postgresPipelineQueue(tx);
              await queue.send(summary("summary-short", revision, session));
            });
          expect((await pool.query("SELECT count(*)::int AS n FROM sessions.publication_marker WHERE role = $1", [suffix])).rows, suffix)
            .toEqual([{ n: 2 }]);
          const { rows } = await pool.query<{ revision: number }>(
            "SELECT (message->>'revision')::int AS revision FROM sessions.pipeline_jobs WHERE session_id = $1 ORDER BY id", [session]);
          expect(rows.map((x) => x.revision), suffix).toEqual(coalesces ? [2] : [1, 2]);
        }
        // Control: forcing the statement on a role the probe refused aborts the whole publication (42501), which is
        // exactly what the probe prevents.
        const insertOnly = `${(await pool.query<{ n: string }>("SELECT current_database() AS n")).rows[0]!.n}_insert_only`;
        await expect(transact(async (tx) => {
          await tx.query(`SET LOCAL ROLE "${insertOnly}"`);
          await tx.query("INSERT INTO sessions.publication_marker VALUES ('forced', 1)");
          await postgresPipelineQueue(tx, { coalesceSummaries: true }).send(summary("summary-short", 1, "sess-forced"));
        })).rejects.toMatchObject({ code: "42501" });
        expect((await pool.query("SELECT count(*)::int AS n FROM sessions.publication_marker WHERE role = 'forced'")).rows).toEqual([{ n: 0 }]);
      } finally {
        await dispose();
      }
    }, 60_000);

    it("off: the same 8 parallel producers insert one job each, as today", async () => {
      const { pool, transact, dispose } = await disposable();
      try {
        await Promise.all(Array.from({ length: 8 }, (_, i) => transact((tx) => postgresPipelineQueue(tx).send(summary("summary-short", i + 1)))));
        expect((await pool.query("SELECT count(*)::int AS n FROM sessions.pipeline_jobs")).rows).toEqual([{ n: 8 }]);
      } finally {
        await dispose();
      }
    }, 60_000);
  });
}
