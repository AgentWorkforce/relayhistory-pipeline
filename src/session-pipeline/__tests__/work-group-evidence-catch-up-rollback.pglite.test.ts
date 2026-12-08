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
const FILE = "20261208011000_work_group_evidence_catch_up.sql";
const STEP = `upstream:${FILE}`;
const UP = read(`supabase/migrations/${FILE}`);
const DOWN = read("supabase/rollbacks/20261208011000_work_group_evidence_catch_up.down.sql");
const SHA = createHash("sha256").update(UP).digest("hex");
const open: PGlite[] = [];

afterEach(async () => { await Promise.all(open.splice(0).map((db) => db.close())); });

async function database() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations"))
    .filter((f) => f.endsWith(".sql") && f !== "20261208012000_work_group_evidence_bootstrap_activation.sql").sort())
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec("CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())");
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)", [STEP, SHA]);
  return db;
}

async function databaseWithPoisonedDefaultAcl() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations"))
    .filter((f) => f.endsWith(".sql") && f !== FILE).sort())
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec(`CREATE ROLE catch_up_acl_probe NOLOGIN;
    ALTER DEFAULT PRIVILEGES IN SCHEMA sessions
      GRANT SELECT,UPDATE,TRUNCATE ON TABLES TO catch_up_acl_probe;
    CREATE TABLE sessions.catch_up_acl_control(n integer);`);
  expect((await db.query<{ allowed: boolean }>(
    "SELECT has_table_privilege('catch_up_acl_probe','sessions.catch_up_acl_control','SELECT') AS allowed",
  )).rows).toEqual([{ allowed: true }]);
  await db.exec("DROP TABLE sessions.catch_up_acl_control");
  await db.exec(UP);
  return db;
}

async function rollback(db: PGlite) {
  try { await db.exec(DOWN); return "accepted" as const; }
  catch (error) { await db.exec("ROLLBACK"); return error as { code?: string; message?: string }; }
}

test("evidence catch-up rollback is checksum/newest guarded and cleanly reapplies", async () => {
  expect(DOWN).toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
  expect(DOWN).toContain(SHA);
  const db = await database();
  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=repeat('0',64) WHERE name=$1", [STEP]);
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("own applied checksum required") });

  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=$1 WHERE name=$2", [SHA, STEP]);
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES('upstream:20261208012000_fixture.sql',repeat('1',64))");
  expect(await rollback(db)).toMatchObject({ code: "55000", message: expect.stringContaining("a later migration is applied") });
  await db.query("DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261208012000_fixture.sql'");

  expect(await rollback(db)).toBe("accepted");
  expect((await db.query("SELECT to_regprocedure('sessions.work_group_evidence_catch_up_v1(integer)') IS NULL AS gone")).rows)
    .toEqual([{ gone: true }]);
  expect((await db.query("SELECT to_regclass('sessions.work_group_evidence_catch_up_cursor') IS NULL AS gone")).rows)
    .toEqual([{ gone: true }]);
  expect((await db.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([]);

  await db.exec(UP);
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)", [STEP, SHA]);
  expect((await db.query("SELECT to_regprocedure('sessions.work_group_evidence_catch_up_v1(integer)') IS NOT NULL AS present")).rows)
    .toEqual([{ present: true }]);
  expect((await db.query("SELECT to_regclass('sessions.work_group_evidence_catch_up_cursor') IS NOT NULL AS present")).rows)
    .toEqual([{ present: true }]);
});

test("evidence catch-up cursor strips an unexpected schema-owner default table ACL", async () => {
  const db = await databaseWithPoisonedDefaultAcl();
  expect((await db.query<{
    select_allowed: boolean; update_allowed: boolean; truncate_allowed: boolean;
  }>(
    `SELECT has_table_privilege('catch_up_acl_probe',
                                'sessions.work_group_evidence_catch_up_cursor','SELECT') AS select_allowed,
            has_table_privilege('catch_up_acl_probe',
                                'sessions.work_group_evidence_catch_up_cursor','UPDATE') AS update_allowed,
            has_table_privilege('catch_up_acl_probe',
                                'sessions.work_group_evidence_catch_up_cursor','TRUNCATE') AS truncate_allowed`,
  )).rows).toEqual([{
    select_allowed: false,
    update_allowed: false,
    truncate_allowed: false,
  }]);
  expect((await db.query<{ grants: number }>(
    `SELECT count(*)::int AS grants
       FROM pg_class AS c
       CROSS JOIN LATERAL
         aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) AS a
      WHERE c.oid='sessions.work_group_evidence_catch_up_cursor'::regclass
        AND a.grantee<>c.relowner`,
  )).rows).toEqual([{ grants: 0 }]);
});
