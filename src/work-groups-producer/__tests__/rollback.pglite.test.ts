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
const FILE = "20261206210000_work_groups.sql";
const STEP = `upstream:${FILE}`;
const UP = read(`supabase/migrations/${FILE}`);
const DOWN = read("supabase/rollbacks/20261206210000_work_groups.down.sql");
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
    !["20261206211000_work_group_agent_identity.sql", "20261206212000_work_group_task_titles.sql",
      "20261206213000_session_claim_analysis_coverage.sql",
      "20261208010000_work_group_hosted_evidence.sql",
      "20261208011000_work_group_evidence_catch_up.sql",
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
    return (error as { code?: string; message?: string });
  }
}

test("work-groups rollback is checksum/newest guarded and restores the previous controls and directory shape", async () => {
  // The ledger lock closes the later-migration race only when the read after it gets a fresh snapshot. Do not inherit
  // a caller's REPEATABLE READ default; the native PostgreSQL test exercises the actual two-connection interleaving.
  expect(DOWN).toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
  expect(DOWN).not.toMatch(/\nBEGIN;\n/);
  const db = await database();
  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=repeat('0',64) WHERE name=$1", [STEP]);
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("own applied checksum required") });
  expect((await db.query("SELECT to_regclass('sessions.work_group_snapshots') AS table_name")).rows).toEqual([{ table_name: "sessions.work_group_snapshots" }]);

  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=$1 WHERE name=$2", [SHA, STEP]);
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES('upstream:20990101000000_later.sql','fixture')");
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("later migration") });
  await db.exec("DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20990101000000_later.sql'");
  await db.exec("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global','work_groups',true,'rollback-test')");

  expect(await rollback(db)).toBe("accepted");
  expect((await db.query("SELECT to_regclass('sessions.work_group_snapshots') AS table_name")).rows).toEqual([{ table_name: null }]);
  expect((await db.query("SELECT to_regprocedure('sessions.work_groups_page_v1(text,text,text,text,text,integer)') AS fn")).rows).toEqual([{ fn: null }]);
  expect((await db.query<{ column_name: string }>(
    `SELECT attname AS column_name FROM pg_attribute
      WHERE attrelid='sessions.session_directory_relationships'::regclass AND NOT attisdropped
        AND attname IN ('relationship_kind','evidence_kind','evidence_event_id','evidence_observed_at')`,
  )).rows).toEqual([]);
  expect((await db.query<{ feature: string }>("SELECT feature FROM sessions.session_intel_controls_v1('org','workspace') ORDER BY feature")).rows)
    .toEqual(["advisor", "claims", "conflicts", "dm", "regen"].map((feature) => ({ feature })));
  expect((await db.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([]);
}, 120_000);
