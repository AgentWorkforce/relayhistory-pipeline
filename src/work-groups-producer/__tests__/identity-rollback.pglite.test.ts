import { afterEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const FILE = "20261206211000_work_group_agent_identity.sql";
const STEP = `upstream:${FILE}`;
const UP = read(`supabase/migrations/${FILE}`);
const DOWN = read("supabase/rollbacks/20261206211000_work_group_agent_identity.down.sql");
const SHA = createHash("sha256").update(UP).digest("hex");
const open: PGlite[] = [];

afterEach(async () => {
  await Promise.all(open.splice(0).map((db) => db.close()));
});

async function database() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort().filter((name) =>
    !["20261206212000_work_group_task_titles.sql", "20261206213000_session_claim_analysis_coverage.sql",
      "20261208010000_work_group_hosted_evidence.sql", "20261208011000_work_group_evidence_catch_up.sql",
      "20261208012000_work_group_evidence_bootstrap_activation.sql"].includes(name)))
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec("CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())");
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)", [STEP, SHA]);
  return db;
}

async function rollback(db: PGlite) {
  try {
    await db.exec(DOWN);
    return "accepted";
  } catch (error) {
    await db.exec("ROLLBACK");
    return error as { code?: string; message?: string };
  }
}

test("agent-identity rollback is checksum/newest/data guarded and restores the first spawn-row contract", async () => {
  // The ACCESS EXCLUSIVE lock only closes the check/drop race if the post-lock emptiness read gets a fresh
  // READ COMMITTED snapshot. A caller's REPEATABLE READ default must not leak into this rollback.
  expect(DOWN).toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
  expect(DOWN).not.toMatch(/\nBEGIN;\n/);
  const lock = DOWN.indexOf("LOCK TABLE sessions.session_directory_agents IN ACCESS EXCLUSIVE MODE");
  const emptyCheck = DOWN.indexOf("SELECT 1 FROM sessions.session_directory_agents WHERE registration_ref IS NOT NULL");
  expect(lock).toBeGreaterThan(-1);
  expect(emptyCheck).toBeGreaterThan(lock);
  const db = await database();
  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=repeat('0',64) WHERE name=$1", [STEP]);
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("own applied checksum required") });

  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=$1 WHERE name=$2", [SHA, STEP]);
  await db.exec(`INSERT INTO sessions.session_directory
    (org_id,workspace_id,harness,session_id,created_at,last_activity_at)
    VALUES('org','workspace','codex','session',now(),now());
    INSERT INTO sessions.session_directory_agents
    (org_id,workspace_id,harness,session_id,agent_name,agent_name_normalized,last_activity_at,registration_ref)
    VALUES('org','workspace','codex','session','relay-worker','relay-worker',now(),'agent_worker');`);
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("registration references remain") });
  await db.exec("DELETE FROM sessions.session_directory_agents WHERE registration_ref IS NOT NULL");

  await db.exec("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES('upstream:20990101000000_later.sql','fixture')");
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("later migration") });
  await db.exec("DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20990101000000_later.sql'");

  expect(await rollback(db)).toBe("accepted");
  expect((await db.query(
    "SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='sessions.session_directory_agents'::regclass AND attname='registration_ref' AND NOT attisdropped) AS present",
  )).rows).toEqual([{ present: false }]);
  const result = (await db.query<{ result: string }>(
    "SELECT pg_get_function_result('sessions.work_groups_spawn_rows_v1(text,text,integer)'::regprocedure) AS result",
  )).rows[0]!.result;
  expect(result).not.toContain("registration");
  expect((await db.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([]);
}, 120_000);
