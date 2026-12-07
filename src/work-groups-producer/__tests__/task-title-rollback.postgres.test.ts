/**
 * The task-title down against a real, disposable loopback PostgreSQL. The rollback session defaults to REPEATABLE
 * READ, fixes its snapshot before waiting for the ledger table, and then races a later ledger insert. Its explicit
 * READ COMMITTED BEGIN must see the committed arrival after the wait and refuse without dropping the RPC or rows.
 */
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
const DOWN = readFileSync(join(root, "supabase/rollbacks/20261206212000_work_group_task_titles.down.sql"), "utf8");
const STEP = "upstream:20261206212000_work_group_task_titles.sql";
const LATER = "upstream:20261206212500_concurrent_fixture.sql";
const SHA = "b8a25f2ea1fa1bafa99e33d35cc8d917408fb3c0cc23567065d20d7fe9b52817";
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
  const name = `work_groups_task_title_down_${crypto.randomUUID().replaceAll("-", "")}`;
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
      name text PRIMARY KEY,
      sha256 text NOT NULL,
      applied_at timestamptz NOT NULL DEFAULT now()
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
  throw new Error("task_title_down_lock_wait_not_observed");
}

describe.skipIf(!url)("task-title rollback ledger arrival on actual PostgreSQL", () => {
  test("a later row committed during the lock wait is seen, so the down refuses and preserves RPC and ledger", async () => {
    const pool = await database();
    const writer = await pool.connect();
    const rollback = await pool.connect();
    cleanup.push(async () => { writer.release(true); rollback.release(true); });
    await writer.query("SET statement_timeout='30s'; BEGIN");
    await writer.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,'fixture')", [LATER]);
    await rollback.query("SET default_transaction_isolation='repeatable read'; SET statement_timeout='30s'");
    expect((await rollback.query<{ default_transaction_isolation: string }>("SHOW default_transaction_isolation")).rows[0])
      .toEqual({ default_transaction_isolation: "repeatable read" });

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
});
