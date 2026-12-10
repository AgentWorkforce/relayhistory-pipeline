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
const FILE = "20261206212000_work_group_task_titles.sql";
const STEP = `upstream:${FILE}`;
const UP = read(`supabase/migrations/${FILE}`);
const DOWN = read("supabase/rollbacks/20261206212000_work_group_task_titles.down.sql");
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
  for (const file of readdirSync(join(root, "supabase/migrations")).sort()
    .filter((name) => !["20261206213000_session_claim_analysis_coverage.sql",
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

test("task-title reader rollback is checksum/newest guarded and removes only its function", async () => {
  // The ledger lock closes the later-migration race only when the read after it gets a fresh snapshot. Do not inherit
  // a caller's REPEATABLE READ default; the native PostgreSQL test exercises the actual two-connection interleaving.
  expect(DOWN).toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
  expect(DOWN).not.toMatch(/\nBEGIN;\n/);
  const db = await database();
  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=repeat('0',64) WHERE name=$1", [STEP]);
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("own applied checksum required") });
  expect((await db.query("SELECT to_regprocedure('sessions.work_groups_task_rows_v1(text,text,integer)') AS fn")).rows[0]?.fn).not.toBeNull();

  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=$1 WHERE name=$2", [SHA, STEP]);
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES('upstream:20990101000000_later.sql','fixture')");
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("later migration") });
  await db.exec("DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20990101000000_later.sql'");

  expect(await rollback(db)).toBe("accepted");
  expect((await db.query("SELECT to_regprocedure('sessions.work_groups_task_rows_v1(text,text,integer)') AS fn")).rows)
    .toEqual([{ fn: null }]);
  expect((await db.query("SELECT to_regprocedure('sessions.work_groups_page_v1(text,text,text,text,text,integer)') AS fn")).rows[0]?.fn)
    .not.toBeNull();
  expect((await db.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([]);
}, 120_000);
