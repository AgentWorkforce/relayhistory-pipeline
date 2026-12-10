/**
 * Native concurrency proofs for hosted evidence: trusted-pointer catch-up
 * versus erasure, and bootstrap-activation rollback versus a later forward
 * migration. The former must not recreate an erased identifier in the queue;
 * the latter must wait on the migrator lock and preserve both generations.
 *
 * Opt in with the hold harness's owned, synthetic loopback
 * SESSION_INGEST_TEST_PG_URL. Every run creates and drops a scratch database.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import pg from "pg";
import {
  fixturePgUrl,
  migrateAsOwner,
  scratchDatabase,
  type ScratchDatabase,
} from "../../session-ingest/__tests__/hold-harness/pg.ts";

const url = fixturePgUrl();
const root = join(import.meta.dir, "../../..");
const ACTIVATION_DOWN = readFileSync(
  join(root, "supabase/rollbacks/20261208012000_work_group_evidence_bootstrap_activation.down.sql"),
  "utf8",
);
const ACTIVATION_STEP = "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql";
const LATER_STEP = "upstream:20261208013000_concurrent_activation_fixture.sql";

async function waitUntilBlocked(observer: pg.Client, waiter: number, blocker: number) {
  for (let attempt = 0; attempt < 200; attempt++) {
    const row = (await observer.query<{ blocked: boolean }>(
      "SELECT $2=ANY(pg_blocking_pids($1)) AND EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock') AS blocked",
      [waiter, blocker],
    )).rows[0];
    if (row?.blocked) return;
    await Bun.sleep(20);
  }
  throw new Error("activation_down_migrator_lock_wait_not_observed");
}

describe.skipIf(!url)("work-group evidence catch-up vs trusted-pointer erasure (native PostgreSQL)", () => {
  let db: ScratchDatabase;
  let owner: pg.Client;
  let erase: pg.Client;
  let runtime: pg.Client;
  let observer: pg.Client;

  beforeAll(async () => {
    db = await scratchDatabase(url!, { prefix: "wgecatch", bootstrap: true });
    await migrateAsOwner(db.ownerUrl);
    owner = new pg.Client({ connectionString: db.fixtureUrl });
    erase = new pg.Client({ connectionString: db.fixtureUrl });
    runtime = new pg.Client({
      connectionString: db.fixtureUrl,
      application_name: "work_group_evidence_erase_race",
    });
    observer = new pg.Client({ connectionString: db.fixtureUrl });
    await Promise.all([owner.connect(), erase.connect(), runtime.connect(), observer.connect()]);
  }, 300_000);

  afterAll(async () => {
    await Promise.allSettled([
      owner?.end(), erase?.end(), runtime?.end(), observer?.end(),
    ]);
    await db?.drop();
  }, 60_000);

  test("a tombstone committed after discovery prevents the second trusted wake", async () => {
    const run = crypto.randomUUID();
    for (const [index, sessionId] of ["first", "second"].entries()) {
      await owner.query(
        `INSERT INTO sessions.session_index
          (org_id,workspace_id,harness,session_id,machine_id,user_id,
           created_at,last_activity_at,storage_provider,bucket,manifest_key,
           raw_format,trace_id,revision,event_count)
         VALUES('org','workspace','codex',$1,'machine','user',now(),now(),
                's3','bucket',$2,'ndjson',gen_random_uuid(),1,1)`,
        [sessionId, `trusted/import/${sessionId}/manifest.json`],
      );
      await owner.query(
        `INSERT INTO sessions.session_directory
          (org_id,workspace_id,harness,session_id,created_at,last_activity_at,
           task_title,event_projection_version,event_projection_ready,
           event_projection_epoch)
         VALUES('org','workspace','codex',$1,now(),now(),'Hosted task',1,false,7)`,
        [sessionId],
      );
      await owner.query(
        `INSERT INTO sessions.work_group_evidence_bootstrap_members
          (run_id,member_no,org_id,workspace_id,harness,session_id,created_at)
         VALUES($1::uuid,$2,'org','workspace','codex',$3,
                '2026-12-07 00:00:00+00')`,
        [run, index + 1, sessionId],
      );
    }

    await owner.query(`
      CREATE FUNCTION sessions.test_wait_at_first_evidence_wake()
      RETURNS trigger LANGUAGE plpgsql AS $wait$
      BEGIN
        IF NEW.stage='search-index' AND NEW.session_id='first' THEN
          PERFORM pg_sleep(2);
        END IF;
        RETURN NEW;
      END
      $wait$;
      CREATE TRIGGER test_wait_at_first_evidence_wake
      BEFORE INSERT ON sessions.pipeline_jobs
      FOR EACH ROW EXECUTE FUNCTION sessions.test_wait_at_first_evidence_wake();
    `);

    const catchUp = runtime.query<{ visited: number; enqueued: number; skipped: number }>(
      "SELECT * FROM sessions.work_group_evidence_catch_up_v1(2)",
    );
    const deadline = Date.now() + 10_000;
    let paused = false;
    while (!paused && Date.now() < deadline) {
      paused = (await observer.query(
        `SELECT 1 FROM pg_stat_activity
          WHERE application_name='work_group_evidence_erase_race'
            AND wait_event='PgSleep'`,
      )).rowCount === 1;
      if (!paused) await Bun.sleep(10);
    }
    expect(paused).toBe(true);

    await erase.query("BEGIN");
    try {
      await erase.query(
        "UPDATE sessions.session_index SET deleted_at=clock_timestamp() WHERE session_id='second'",
      );
      await erase.query(
        "UPDATE sessions.session_directory SET deleted_at=clock_timestamp() WHERE session_id='second'",
      );
      await erase.query("COMMIT");
    } catch (error) {
      await erase.query("ROLLBACK").catch(() => {});
      throw error;
    }

    expect((await owner.query(
      `SELECT erased,org_id,workspace_id,harness,session_id
         FROM sessions.work_group_evidence_bootstrap_members
        WHERE run_id=$1::uuid AND member_no=2`,
      [run],
    )).rows).toEqual([{
      erased: true, org_id: null, workspace_id: null, harness: null, session_id: null,
    }]);

    expect((await catchUp).rows).toEqual([{ visited: 2, enqueued: 1, skipped: 1 }]);
    expect((await owner.query(
      `SELECT session_id,message->'ctx'->>'sessionId' AS scope
         FROM sessions.pipeline_jobs
        WHERE stage='search-index'
        ORDER BY session_id`,
    )).rows).toEqual([{ session_id: "first", scope: "first" }]);
  }, 300_000);

  test("activation down waits for a concurrent later forward step and preserves both ledger rows", async () => {
    const rollbackPid = owner.processID;
    const writerPid = erase.processID;
    if (rollbackPid === undefined || writerPid === undefined)
      throw new Error("postgres_backend_pid_missing");

    await erase.query("SET statement_timeout='30s'; BEGIN");
    await erase.query("SELECT pg_advisory_xact_lock(961996,1)");
    // A later forward step has committed DDL inside its transaction but has
    // not yet recorded its ledger row. The down must wait on the migrator
    // lock before it can inspect or mutate the ledger.
    await erase.query("CREATE TABLE sessions.activation_later_ddl_fixture(n integer)");
    const outcome = owner.query(ACTIVATION_DOWN).then(
      () => ({ code: "accepted" }),
      (error: unknown) => ({ code: (error as { code?: string }).code, message: (error as Error).message }),
    );
    await waitUntilBlocked(observer, rollbackPid, writerPid);
    await erase.query(
      "INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,repeat('1',64))",
      [LATER_STEP],
    );
    await erase.query("COMMIT");

    expect(await outcome).toMatchObject({
      code: "55000", message: expect.stringContaining("later migration"),
    });
    await owner.query("ROLLBACK");
    expect((await owner.query(
      `SELECT to_regclass('sessions.activation_later_ddl_fixture') IS NOT NULL AS later_ddl,
              to_regclass('sessions.work_group_evidence_catch_up_health') IS NOT NULL AS health,
              to_regprocedure('sessions.work_group_evidence_catch_up_run_v1(integer)') IS NOT NULL AS wrapper`,
    )).rows).toEqual([{ later_ddl: true, health: true, wrapper: true }]);
    expect((await owner.query(
      "SELECT name FROM sessions.__96bulls_migrations WHERE name IN ($1,$2) ORDER BY name COLLATE \"C\"",
      [ACTIVATION_STEP, LATER_STEP],
    )).rows).toEqual([{ name: ACTIVATION_STEP }, { name: LATER_STEP }]);
  }, 300_000);
});
