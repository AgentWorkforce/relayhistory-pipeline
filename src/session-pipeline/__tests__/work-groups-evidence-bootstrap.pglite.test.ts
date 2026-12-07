import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import {
  clearEvidenceBatch,
  decodeEvidenceCursor,
  evidenceBootstrapArgs,
  assertEvidenceCatchUpHealthy,
  HOSTED_EVIDENCE_ACTIVATION_MIGRATION,
  markEvidenceBatch,
  markEvidenceBatchIfHealthy,
  runEvidenceBootstrap,
  runEvidenceBootstrapMain,
  WorkGroupsEvidenceBootstrapRefused,
} from "../work-groups-evidence-bootstrap.ts";

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
let db: PGlite;

beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort())
    await db.exec(read(`supabase/migrations/${file}`));
}, 120_000);
afterAll(async () => { await db?.close(); });

const locator = (sessionId: string) => JSON.stringify({
  session_id: sessionId,
  event_id: `event-${sessionId}`,
  machine_id: "machine",
  kind: "trajectory",
  source: "codex",
  ts: "2026-12-07T00:00:00.000Z",
  fingerprint: "s30123456789abcd",
});

async function activationExpected() {
  const migration = read("supabase/migrations/20261208012000_work_group_evidence_bootstrap_activation.sql");
  const sha256 = createHash("sha256").update(migration).digest("hex");
  const expected = {
    names: [HOSTED_EVIDENCE_ACTIVATION_MIGRATION],
    shas: { [HOSTED_EVIDENCE_ACTIVATION_MIGRATION]: sha256 },
  };
  await db.exec(`CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(
    name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())`);
  await db.query(
    `INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)
     ON CONFLICT(name) DO UPDATE SET sha256=EXCLUDED.sha256`,
    [HOSTED_EVIDENCE_ACTIVATION_MIGRATION, sha256],
  );
  return expected;
}

async function seed(sessionId: string) {
  await db.query(
    `INSERT INTO sessions.session_index
       (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
        storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
     VALUES('org','workspace','codex',$1,'machine','user',now(),now(),
            's3','bucket',$2,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
    [sessionId, `manifest-${sessionId}`],
  );
  await db.query(
    `INSERT INTO sessions.session_directory
       (org_id,workspace_id,harness,session_id,created_at,last_activity_at,
        task_title,event_projection_version,event_projection_ready,event_projected_at,event_projection_sources)
     VALUES('org','workspace','codex',$1,now(),now(),'Hosted task',1,true,now(),'{"fixture":1}'::jsonb)`,
    [sessionId],
  );
}

describe("hosted work-groups evidence bootstrap", () => {
  test("arguments and cursors default apply to one page of 100 and fail closed", async () => {
    expect(evidenceBootstrapArgs([])).toMatchObject({ apply: false, pageSize: 100 });
    expect(evidenceBootstrapArgs(["--apply"]))
      .toMatchObject({ apply: true, pageSize: 100, maxPages: 1 });
    expect(evidenceBootstrapArgs(["--apply", "--page", "2", "--max-pages", "1"]))
      .toMatchObject({ apply: true, pageSize: 2, maxPages: 1 });
    expect(() => evidenceBootstrapArgs(["--apply", "--plan"])).toThrow(WorkGroupsEvidenceBootstrapRefused);
    expect(() => decodeEvidenceCursor("bad")).toThrow(WorkGroupsEvidenceBootstrapRefused);
    expect(() => decodeEvidenceCursor(Buffer.from(JSON.stringify({
      v: 1,
      after: null,
      pending: { through: ["org", "workspace", "codex", "session"] },
    })).toString("base64url"))).toThrow(WorkGroupsEvidenceBootstrapRefused);
    await expect(runEvidenceBootstrapMain({}, ["--apply"]))
      .rejects.toMatchObject({ code: "database_url_missing" });
  });

  test("apply qualification refuses missing or stale runtime health and accepts a recent successful tick", async () => {
    const expected = await activationExpected();
    await db.exec("DELETE FROM sessions.work_group_evidence_catch_up_health");
    await expect(assertEvidenceCatchUpHealthy(db as never, expected))
      .rejects.toMatchObject({ code: "hosted_drain_unavailable" });
    await db.exec(`INSERT INTO sessions.work_group_evidence_catch_up_health
      (singleton,last_success_at,visited,enqueued,skipped)
      VALUES(true,clock_timestamp()-interval '301 seconds',0,0,0)`);
    await expect(assertEvidenceCatchUpHealthy(db as never, expected))
      .rejects.toMatchObject({ code: "hosted_drain_unavailable" });
    await db.exec("UPDATE sessions.work_group_evidence_catch_up_health SET last_success_at=clock_timestamp()");
    await expect(assertEvidenceCatchUpHealthy(db as never, expected)).resolves.toBeUndefined();
  });

  test("apply rechecks health in every page transaction and starts no page after expiry", async () => {
    const expected = await activationExpected();
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await db.exec("DELETE FROM sessions.work_group_evidence_catch_up_health");
    await db.exec(`INSERT INTO sessions.work_group_evidence_catch_up_health
      (singleton,last_success_at,visited,enqueued,skipped)
      VALUES(true,clock_timestamp(),0,0,0)`);
    await seed("health-page-a");
    await seed("health-page-b");
    let repaired = false;
    await expect(runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0,
    }, {
      markPage: (after, limit, runId) => markEvidenceBatchIfHealthy(
        db as never, expected, after, limit, runId,
      ),
      sleep: async () => {
        if (repaired) return;
        repaired = true;
        await db.query(
          `UPDATE sessions.session_directory SET event_projection_ready=true,
             task_title_event=$1::jsonb WHERE session_id='health-page-a'`,
          [locator("health-page-a")],
        );
        await db.exec(`UPDATE sessions.work_group_evidence_catch_up_health
          SET last_success_at=clock_timestamp()-interval '301 seconds'`);
      },
    })).rejects.toMatchObject({ code: "hosted_drain_unavailable" });
    expect((await db.query(
      `SELECT session_id,event_projection_epoch::int AS epoch,event_projection_ready AS ready
         FROM sessions.session_directory ORDER BY session_id`,
    )).rows).toEqual([
      { session_id: "health-page-a", epoch: 1, ready: true },
      { session_id: "health-page-b", epoch: 0, ready: true },
    ]);
  });

  test("a heartbeat crossing the age limit during the fenced mark rolls the whole page back", async () => {
    const expected = await activationExpected();
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("health-crossing");
    await db.exec("DELETE FROM sessions.work_group_evidence_catch_up_health");
    await db.exec(`INSERT INTO sessions.work_group_evidence_catch_up_health
      (singleton,last_success_at,visited,enqueued,skipped)
      VALUES(true,clock_timestamp()-interval '299 seconds',0,0,0)`);
    let delayed = false;
    const crossing = {
      query: async <R>(text: string, params?: unknown[]) => {
        if (!delayed && text.includes("WITH candidates AS MATERIALIZED")) {
          delayed = true;
          await Bun.sleep(1_500);
        }
        return db.query<R>(text, params);
      },
    };

    await expect(markEvidenceBatchIfHealthy(
      crossing as never, expected, null, 1, crypto.randomUUID(),
    )).rejects.toMatchObject({ code: "hosted_drain_unavailable" });
    expect(delayed).toBe(true);
    expect((await db.query(
      `SELECT event_projection_epoch::int AS epoch,event_projection_ready AS ready
         FROM sessions.session_directory WHERE session_id='health-crossing'`,
    )).rows).toEqual([{ epoch: 0, ready: true }]);
    expect((await db.query(
      "SELECT count(*)::int AS count FROM sessions.work_group_evidence_bootstrap_members",
    )).rows).toEqual([{ count: 0 }]);
  });

  test("stale health permits orphan recovery but refuses the first new mark afterward", async () => {
    const expected = await activationExpected();
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("health-recover-a");
    await seed("health-recover-b");
    const run = crypto.randomUUID();
    expect(await markEvidenceBatch(db as never, null, 1, run)).toHaveLength(1);
    await db.query(
      `UPDATE sessions.session_directory SET event_projection_ready=true,
         task_title_event=$1::jsonb WHERE session_id='health-recover-a'`,
      [locator("health-recover-a")],
    );
    await db.exec("DELETE FROM sessions.work_group_evidence_catch_up_health");
    await db.exec(`INSERT INTO sessions.work_group_evidence_catch_up_health
      (singleton,last_success_at,visited,enqueued,skipped)
      VALUES(true,clock_timestamp()-interval '301 seconds',0,0,0)`);

    await expect(runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0,
    }, {
      markPage: (after, limit, runId) => markEvidenceBatchIfHealthy(
        db as never, expected, after, limit, runId,
      ),
    })).rejects.toMatchObject({ code: "hosted_drain_unavailable" });
    expect((await db.query(
      "SELECT count(*)::int AS count FROM sessions.work_group_evidence_bootstrap_members",
    )).rows).toEqual([{ count: 0 }]);
    expect((await db.query(
      `SELECT session_id,event_projection_epoch::int AS epoch,event_projection_ready AS ready
         FROM sessions.session_directory ORDER BY session_id`,
    )).rows).toEqual([
      { session_id: "health-recover-a", epoch: 1, ready: true },
      { session_id: "health-recover-b", epoch: 0, ready: true },
    ]);
  });

  test("plan is read-only and a bounded apply resumes after the last completed page", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("a");
    await seed("b");
    const plan = await runEvidenceBootstrap(db as never, {
      apply: false, pageSize: 1, deadlineMs: 1_000,
    });
    expect(plan).toMatchObject({ mode: "plan", pages: 2, candidates: 2, marked: 0, outstanding: 2, complete: true });
    expect((await db.query("SELECT bool_and(event_projection_ready) AS ready FROM sessions.session_directory")).rows)
      .toEqual([{ ready: true }]);

    let repaired = false;
    const first = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, maxPages: 1, deadlineMs: 1_000, pollMs: 0,
    }, {
      sleep: async () => {
        if (repaired) return;
        repaired = true;
        await db.query(
          `UPDATE sessions.session_directory SET event_projection_ready=true,
             task_title_event=$1::jsonb WHERE session_id='a'`,
          [locator("a")],
        );
      },
    });
    expect(first).toMatchObject({ pages: 1, candidates: 1, marked: 1, outstanding: 1, complete: false });
    expect(first.next_after).toBeString();
    const resumed = decodeEvidenceCursor(first.next_after!);
    expect(resumed.after).toEqual(["org", "workspace", "codex", "a"]);

    let repairedSecond = false;
    const second = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0, after: resumed,
    }, {
      sleep: async () => {
        if (repairedSecond) return;
        repairedSecond = true;
        await db.query(
          `UPDATE sessions.session_directory SET event_projection_ready=true,
             task_title_event=$1::jsonb WHERE session_id='b'`,
          [locator("b")],
        );
      },
    });
    expect(second).toMatchObject({ pages: 1, candidates: 1, marked: 1, outstanding: 0, complete: true });
    expect((await db.query(
      "SELECT session_id,event_projection_epoch::int AS epoch,task_title_event->>'event_id' AS event_id FROM sessions.session_directory ORDER BY session_id",
    )).rows).toEqual([
      { session_id: "a", epoch: 1, event_id: "event-a" },
      { session_id: "b", epoch: 1, event_id: "event-b" },
    ]);
  });

  test("a timed-out page resumes from exact durable membership and starts no later page", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("pending-a");
    await seed("pending-b");
    let tick = 0;
    const first = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1, pollMs: 0,
    // Startup first checks for an orphaned committed page, then checks again
    // before marking. Expire only after that first mark commits.
    }, { now: () => tick++ < 3 ? 0 : 2 });
    expect(first).toMatchObject({ marked: 1, complete: false });
    expect(first.next_after!.length).toBeLessThan(8_192);
    const cursor = decodeEvidenceCursor(first.next_after!);
    expect(cursor).toMatchObject({
      v: 1,
      after: null,
      pending: {
        count: 1,
      },
    });
    expect(cursor.pending?.run).toMatch(/^[0-9a-f-]{36}$/u);
    expect((await db.query(
      "SELECT session_id,event_projection_epoch::int AS epoch FROM sessions.session_directory ORDER BY session_id",
    )).rows).toEqual([
      { session_id: "pending-a", epoch: 1 },
      { session_id: "pending-b", epoch: 0 },
    ]);
    await db.query(
      `UPDATE sessions.session_directory SET task_title_event=$1::jsonb
        WHERE session_id='pending-b'`,
      [locator("pending-b")],
    );

    let repaired = false;
    const resumed = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 500, deadlineMs: 1_000, pollMs: 0, after: cursor,
    }, { sleep: async () => {
      if (repaired) return;
      repaired = true;
      await db.query(
        `UPDATE sessions.session_directory SET event_projection_ready=true,
          task_title_event=$1::jsonb WHERE session_id='pending-a'`,
        [locator("pending-a")],
      );
    } });
    expect(resumed).toMatchObject({ pages: 0, marked: 0, outstanding: 0, complete: true });
    expect((await db.query(
      "SELECT count(*)::int AS count FROM sessions.work_group_evidence_bootstrap_members",
    )).rows).toEqual([{ count: 0 }]);
  });

  test("a restart without a returned cursor discovers and clears exact committed membership", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("crash-marked");
    await expect(runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0,
    }, {
      sleep: async () => { throw new Error("injected_process_exit"); },
    })).rejects.toThrow("injected_process_exit");
    expect((await db.query(
      "SELECT session_id FROM sessions.work_group_evidence_bootstrap_members",
    )).rows).toEqual([{ session_id: "crash-marked" }]);

    await db.query(
      `UPDATE sessions.session_directory SET event_projection_ready=true,
         task_title_event=$1::jsonb WHERE session_id='crash-marked'`,
      [locator("crash-marked")],
    );
    const restarted = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0,
    });
    expect(restarted).toMatchObject({ pages: 0, marked: 0, outstanding: 0, complete: true });
    expect((await db.query(
      "SELECT count(*)::int AS count FROM sessions.work_group_evidence_bootstrap_members",
    )).rows).toEqual([{ count: 0 }]);
  });

  test("a restart after membership clear safely rescans instead of skipping the next candidate", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("clear-a");
    await seed("clear-b");
    const run = crypto.randomUUID();
    expect(await markEvidenceBatch(db as never, null, 1, run)).toHaveLength(1);
    await db.query(
      `UPDATE sessions.session_directory SET event_projection_ready=true,
         task_title_event=$1::jsonb WHERE session_id='clear-a'`,
      [locator("clear-a")],
    );
    expect(await clearEvidenceBatch(db as never, run)).toBe(1);

    let repaired = false;
    const restarted = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0,
    }, { sleep: async () => {
      if (repaired) return;
      repaired = true;
      await db.query(
        `UPDATE sessions.session_directory SET event_projection_ready=true,
           task_title_event=$1::jsonb WHERE session_id='clear-b'`,
        [locator("clear-b")],
      );
    } });
    expect(restarted).toMatchObject({ pages: 1, marked: 1, outstanding: 0, complete: true });
    expect((await db.query(
      "SELECT session_id,task_title_event->>'event_id' AS event_id FROM sessions.session_directory ORDER BY session_id",
    )).rows).toEqual([
      { session_id: "clear-a", event_id: "event-clear-a" },
      { session_id: "clear-b", event_id: "event-clear-b" },
    ]);
  });

  test("a saved pending cursor replays after its membership clear committed", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("saved-a");
    await seed("saved-b");
    let tick = 0;
    const first = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1, pollMs: 0,
    }, { now: () => tick++ < 3 ? 0 : 2 });
    const saved = decodeEvidenceCursor(first.next_after!);
    expect(saved.pending?.count).toBe(1);

    await db.query(
      `UPDATE sessions.session_directory SET event_projection_ready=true,
         task_title_event=$1::jsonb WHERE session_id='saved-a'`,
      [locator("saved-a")],
    );
    expect(await clearEvidenceBatch(db as never, saved.pending!.run)).toBe(1);

    let repaired = false;
    const replayed = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0, after: saved,
    }, { sleep: async () => {
      if (repaired) return;
      repaired = true;
      await db.query(
        `UPDATE sessions.session_directory SET event_projection_ready=true,
           task_title_event=$1::jsonb WHERE session_id='saved-b'`,
        [locator("saved-b")],
      );
    } });
    expect(replayed).toMatchObject({ pages: 1, marked: 1, outstanding: 0, complete: true });
  });

  test("an orphan timeout resumes from its original source and does not strand an earlier candidate", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("a-earlier");
    await seed("z-orphan");
    const run = crypto.randomUUID();
    await db.query(
      `UPDATE sessions.session_directory SET event_projection_ready=false,
         event_projection_epoch=event_projection_epoch+1 WHERE session_id='z-orphan'`,
    );
    await db.query(
      `INSERT INTO sessions.work_group_evidence_bootstrap_members
         (run_id,member_no,org_id,workspace_id,harness,session_id)
       VALUES($1::uuid,1,'org','workspace','codex','z-orphan')`,
      [run],
    );

    let clock = 0;
    const timedOut = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 100, pollMs: 0,
    }, { now: () => clock, sleep: async () => { clock = 100; } });
    const saved = decodeEvidenceCursor(timedOut.next_after!);
    expect(saved).toMatchObject({
      after: null,
      pending: { run, count: 1 },
    });

    await db.query(
      `UPDATE sessions.session_directory SET event_projection_ready=true,
         task_title_event=$1::jsonb WHERE session_id='z-orphan'`,
      [locator("z-orphan")],
    );
    let repaired = false;
    const resumed = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, deadlineMs: 1_000, pollMs: 0, after: saved,
    }, { sleep: async () => {
      if (repaired) return;
      repaired = true;
      await db.query(
        `UPDATE sessions.session_directory SET event_projection_ready=true,
           task_title_event=$1::jsonb WHERE session_id='a-earlier'`,
        [locator("a-earlier")],
      );
    } });
    expect(resumed).toMatchObject({ pages: 1, marked: 1, outstanding: 0, complete: true });
    expect((await db.query(
      "SELECT session_id,task_title_event->>'event_id' AS event_id FROM sessions.session_directory ORDER BY session_id",
    )).rows).toEqual([
      { session_id: "a-earlier", event_id: "event-a-earlier" },
      { session_id: "z-orphan", event_id: "event-z-orphan" },
    ]);
  });

  test("tombstone and hard-delete erasure scrub identifiers while preserving resume count", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("erase-tombstone");
    await seed("erase-delete");
    let tick = 0;
    const first = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 2, deadlineMs: 1, pollMs: 0,
    }, { now: () => tick++ < 3 ? 0 : 2 });
    const saved = decodeEvidenceCursor(first.next_after!);
    expect(saved).toMatchObject({ after: null, pending: { count: 2 } });

    await db.query(
      "UPDATE sessions.session_directory SET deleted_at=now() WHERE session_id='erase-tombstone'",
    );
    await db.query(
      "DELETE FROM sessions.session_directory WHERE session_id='erase-delete'",
    );

    expect((await db.query(
      `SELECT count(*)::int AS count,
              count(*) FILTER (WHERE erased)::int AS erased,
              count(*) FILTER (WHERE org_id IS NOT NULL OR workspace_id IS NOT NULL
                                OR harness IS NOT NULL OR session_id IS NOT NULL)::int AS identified
         FROM sessions.work_group_evidence_bootstrap_members`,
    )).rows).toEqual([{ count: 2, erased: 2, identified: 0 }]);

    const resumed = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 2, deadlineMs: 1_000, pollMs: 0, after: saved,
    });
    expect(resumed).toMatchObject({ pages: 0, marked: 0, outstanding: 0, complete: true });
    expect((await db.query(
      "SELECT count(*)::int AS count FROM sessions.work_group_evidence_bootstrap_members",
    )).rows).toEqual([{ count: 0 }]);
  });

  test("an unrelated already-not-ready row cannot wedge the exact marked page", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("a-unrelated");
    await seed("b-marked");
    await db.query(
      "UPDATE sessions.session_directory SET event_projection_ready=false WHERE session_id='a-unrelated'",
    );
    let clock = 0;
    let repaired = false;
    const result = await runEvidenceBootstrap(db as never, {
      apply: true, pageSize: 1, maxPages: 1, deadlineMs: 100, pollMs: 0,
    }, {
      now: () => clock,
      sleep: async () => {
        clock += 20;
        if (repaired) return;
        repaired = true;
        await db.query(
          `UPDATE sessions.session_directory SET event_projection_ready=true,
             task_title_event=$1::jsonb WHERE session_id='b-marked'`,
          [locator("b-marked")],
        );
      },
    });
    expect(result).toMatchObject({ pages: 1, marked: 1, outstanding: 1, complete: false });
    const completedCursor = decodeEvidenceCursor(result.next_after!);
    expect(completedCursor).toEqual({
      v: 1, after: ["org", "workspace", "codex", "b-marked"],
    });
    expect((await db.query(
      "SELECT count(*)::int AS count FROM sessions.work_group_evidence_bootstrap_members",
    )).rows).toEqual([{ count: 0 }]);
  });

  test("ignores directory rows without a live index pointer", async () => {
    await db.exec(
      "TRUNCATE sessions.work_group_evidence_bootstrap_members, sessions.session_directory CASCADE",
    );
    await seed("stale");
    await db.query(
      "UPDATE sessions.session_index SET deleted_at=now() WHERE session_id='stale'",
    );

    const plan = await runEvidenceBootstrap(db as never, {
      apply: false, pageSize: 1, deadlineMs: 1_000,
    });
    expect(plan).toMatchObject({
      pages: 0, candidates: 0, marked: 0, outstanding: 0, complete: true,
    });
  });
});
