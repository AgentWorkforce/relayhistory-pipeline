/**
 * Native two-session proof for the hosted-evidence trusted-pointer lane. The
 * catch-up discovers two members, pauses while inserting the first wake, and
 * a second connection tombstones the other pointer and directory row. The
 * second member must be revalidated after the tombstone commits and must not
 * recreate its erased identifier in the durable queue.
 *
 * Opt in with the hold harness's owned, synthetic loopback
 * SESSION_INGEST_TEST_PG_URL. Every run creates and drops a scratch database.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import pg from "pg";
import {
  fixturePgUrl,
  migrateAsOwner,
  scratchDatabase,
  type ScratchDatabase,
} from "../../session-ingest/__tests__/hold-harness/pg.ts";

const url = fixturePgUrl();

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
});
