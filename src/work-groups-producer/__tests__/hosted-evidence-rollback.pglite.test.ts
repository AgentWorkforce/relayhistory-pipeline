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
const FILE = "20261208010000_work_group_hosted_evidence.sql";
const STEP = `upstream:${FILE}`;
const UP = read(`supabase/migrations/${FILE}`);
const DOWN = read("supabase/rollbacks/20261208010000_work_group_hosted_evidence.down.sql");
const SHA = createHash("sha256").update(UP).digest("hex");
const open: PGlite[] = [];

afterEach(async () => { await Promise.all(open.splice(0).map((db) => db.close())); });

async function database() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).filter((name) =>
    !["20261208011000_work_group_evidence_catch_up.sql",
      "20261208012000_work_group_evidence_bootstrap_activation.sql"].includes(name)).sort())
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec("CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())");
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)", [STEP, SHA]);
  return db;
}

async function rollback(db: PGlite) {
  try { await db.exec(DOWN); return "accepted" as const; }
  catch (error) { await db.exec("ROLLBACK"); return error as { code?: string; message?: string }; }
}

test("hosted-evidence rollback is checksum/newest/data guarded and restores the fact-backed readers", async () => {
  expect(DOWN).toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
  expect(DOWN).toContain("sessions.work_group_evidence_bootstrap_members\n    IN ACCESS EXCLUSIVE MODE;");
  expect(DOWN).toContain(SHA);
  const db = await database();
  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=repeat('0',64) WHERE name=$1", [STEP]);
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("own applied checksum required") });

  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=$1 WHERE name=$2", [SHA, STEP]);
  await db.exec(`INSERT INTO sessions.session_directory
    (org_id,workspace_id,harness,session_id,created_at,last_activity_at)
    VALUES('org','workspace','codex','session',now(),now())`);
  await db.query("UPDATE sessions.session_directory SET work_group_spawn_evidence_version=1,work_group_spawn_evidence_projected_at=now() WHERE session_id='session'");
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("projected evidence remains") });
  await db.query("UPDATE sessions.session_directory SET work_group_spawn_evidence_version=0,work_group_spawn_evidence_projected_at=NULL WHERE session_id='session'");

  await db.exec(`INSERT INTO sessions.work_group_evidence_bootstrap_members
    (run_id,member_no,org_id,workspace_id,harness,session_id)
    VALUES('019b023d-e900-7000-8000-000000000001',1,'org','workspace','codex','session')`);
  expect(await rollback(db)).toMatchObject({
    code: "55000", message: expect.stringContaining("projected evidence remains"),
  });
  await db.exec("TRUNCATE sessions.work_group_evidence_bootstrap_members");

  expect(await rollback(db)).toBe("accepted");
  expect((await db.query(
    "SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='sessions.session_directory'::regclass AND attname='task_title_event' AND NOT attisdropped) AS present",
  )).rows).toEqual([{ present: false }]);
  expect((await db.query<{ source: string }>(
    "SELECT prosrc AS source FROM pg_proc WHERE oid='sessions.work_groups_task_rows_v1(text,text,integer)'::regprocedure",
  )).rows[0]!.source).toContain("sessions.session_event_facts");
  expect((await db.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([]);
}, 120_000);
