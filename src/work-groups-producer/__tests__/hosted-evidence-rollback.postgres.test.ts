/** Native PostgreSQL proof that a later ledger row committed during the down's lock wait is visible under its
 * pinned READ COMMITTED transaction, so the rollback refuses and preserves both RPC and ledger rows. */
import { afterEach, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import pg from "pg";

const url = process.env.SESSION_INGEST_TEST_PG_URL;
if (process.env.SESSION_INGEST_TEST_PG_REQUIRED === "1" && !url)
  throw Error("SESSION_INGEST_TEST_PG_URL required (SESSION_INGEST_TEST_PG_REQUIRED=1)");
if (url) {
  const parsed = new URL(url);
  if (!["127.0.0.1", "localhost", "[::1]"].includes(parsed.hostname) || parsed.username !== "postgres" ||
      parsed.password || parsed.pathname !== "/postgres" || parsed.search || parsed.hash)
    throw Error("owned_loopback_fixture_required");
}

const root = join(import.meta.dir, "../../..");
const DOWN = readFileSync(join(root, "supabase/rollbacks/20261208010000_work_group_hosted_evidence.down.sql"), "utf8");
const STEP = "upstream:20261208010000_work_group_hosted_evidence.sql";
const LATER = "upstream:20261208020000_concurrent_fixture.sql";
const SHA = "69684c9ad2346255626928f369d9aedf774ffc60723d49f8a06d4c02435532b0";
const cleanup: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const dispose of cleanup.splice(0).reverse()) await dispose();
}, 60_000);

const databaseUrl = (database: string) => {
  const parsed = new URL(url!);
  parsed.pathname = `/${database}`;
  return parsed.toString();
};

async function database() {
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  const name = `work_groups_hosted_evidence_down_${crypto.randomUUID().replaceAll("-", "")}`;
  await admin.query(`CREATE DATABASE ${name}`);
  const pool = new pg.Pool({ connectionString: databaseUrl(name), max: 4 });
  pool.on("error", () => {});
  cleanup.push(async () => {
    await pool.end();
    await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);
    await admin.end();
  });
  await pool.query(`
    CREATE SCHEMA sessions;
    CREATE TABLE sessions.__96bulls_migrations(
      name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE sessions.session_directory(
      id integer PRIMARY KEY,
      task_title_event jsonb,
      work_group_spawn_evidence_version smallint NOT NULL DEFAULT 0,
      work_group_spawn_evidence_projected_at timestamptz
    );
    INSERT INTO sessions.session_directory(id) VALUES(1);
    CREATE TABLE sessions.work_group_evidence_bootstrap_members(
      run_id uuid NOT NULL,
      member_no smallint NOT NULL,
      org_id text,
      workspace_id text,
      harness text,
      session_id text,
      erased boolean NOT NULL DEFAULT false,
      PRIMARY KEY(run_id,member_no)
    );
    CREATE FUNCTION sessions.work_groups_task_rows_v1(text,text,integer)
      RETURNS integer LANGUAGE sql AS 'SELECT 1';
  `);
  await pool.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)", [STEP, SHA]);
  return pool;
}

async function waitUntilBlocked(observer: pg.Pool, waiter: number, blocker: number) {
  for (let attempt = 0; attempt < 200; attempt++) {
    const row = (await observer.query<{ blocked: boolean }>(
      "SELECT $2=ANY(pg_blocking_pids($1)) AND EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock') AS blocked",
      [waiter, blocker],
    )).rows[0];
    if (row?.blocked) return;
    await Bun.sleep(20);
  }
  throw new Error("hosted_evidence_down_lock_wait_not_observed");
}

describe.skipIf(!url)("hosted-evidence rollback ledger arrival on actual PostgreSQL", () => {
  test("a later committed row is seen after the wait and the down preserves RPC and ledger", async () => {
    const pool = await database();
    const writer = await pool.connect();
    const rollback = await pool.connect();
    cleanup.push(async () => { writer.release(true); rollback.release(true); });
    await writer.query("SET statement_timeout='30s'; BEGIN");
    await writer.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,'fixture')", [LATER]);
    await rollback.query("SET default_transaction_isolation='repeatable read'; SET statement_timeout='30s'");

    const outcome = rollback.query(DOWN).then(
      () => ({ code: "accepted" }),
      (error: unknown) => ({ code: (error as { code?: string }).code, message: (error as Error).message }),
    );
    await waitUntilBlocked(pool, rollback.processID, writer.processID);
    await writer.query("COMMIT");
    expect(await outcome).toMatchObject({ code: "55000", message: expect.stringContaining("later migration") });
    await rollback.query("ROLLBACK");

    expect((await pool.query(
      "SELECT to_regprocedure('sessions.work_groups_task_rows_v1(text,text,integer)') IS NOT NULL AS present",
    )).rows).toEqual([{ present: true }]);
    expect((await pool.query("SELECT name FROM sessions.__96bulls_migrations ORDER BY name COLLATE \"C\"")).rows)
      .toEqual([{ name: STEP }, { name: LATER }]);
  }, 60_000);

  test("bootstrap membership committed during the lock wait makes the down refuse and preserve state", async () => {
    const pool = await database();
    const writer = await pool.connect();
    const rollback = await pool.connect();
    cleanup.push(async () => { writer.release(true); rollback.release(true); });
    await writer.query("SET statement_timeout='30s'; BEGIN");
    await writer.query("LOCK TABLE sessions.session_directory IN ROW EXCLUSIVE MODE");
    await writer.query(`INSERT INTO sessions.work_group_evidence_bootstrap_members
      (run_id,member_no,org_id,workspace_id,harness,session_id)
      VALUES('019b023d-e900-7000-8000-000000000002',1,'org','workspace','codex','session')`);
    await rollback.query("SET default_transaction_isolation='repeatable read'; SET statement_timeout='30s'");

    const outcome = rollback.query(DOWN).then(
      () => ({ code: "accepted" }),
      (error: unknown) => ({ code: (error as { code?: string }).code, message: (error as Error).message }),
    );
    const rollbackPid = rollback.processID;
    const writerPid = writer.processID;
    if (rollbackPid === undefined || writerPid === undefined) throw new Error("postgres_backend_pid_missing");
    await waitUntilBlocked(pool, rollbackPid, writerPid);
    await writer.query("COMMIT");

    expect(await outcome).toMatchObject({
      code: "55000", message: expect.stringContaining("projected evidence remains"),
    });
    expect((await pool.query("SELECT count(*)::int AS count FROM sessions.work_group_evidence_bootstrap_members")).rows)
      .toEqual([{ count: 1 }]);
    expect((await pool.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows)
      .toEqual([{ name: STEP }]);
    expect((await pool.query("SELECT to_regprocedure('sessions.work_groups_task_rows_v1(text,text,integer)') IS NOT NULL AS present")).rows)
      .toEqual([{ present: true }]);
  }, 60_000);
});
