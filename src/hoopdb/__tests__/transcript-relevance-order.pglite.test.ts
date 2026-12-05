import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { join } from "node:path";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { createPostgresSearchIndex } from "../../../packages/pipeline/src/search-index/postgres.ts";
import { logLine } from "../../shared/log.ts";
import { migrateExitLogFields, plan, runMigrations, type MigrationClient, type MigrationProfile } from "../migrate.ts";
import { sequencePreflight } from "../migrate-guards.ts";

setDefaultTimeout(240_000);
const PROFILE: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
const LAST_OLD = "upstream:20261105062220_coordination_advisories_incarnation.sql";
const RELEVANCE = "upstream:20261204201052_transcript_search_relevance.sql";
const open: PGlite[] = [];
afterEach(async () => { await Promise.all(open.splice(0).map((db) => db.close())); });
const client = (db: PGlite): MigrationClient => ({ query: async <R>(sql: string, params?: unknown[]) => {
  if (params?.length) return await db.query<R>(sql, params) as { rows: R[] };
  const results = await db.exec(sql);
  return { rows: (results.at(-1)?.rows ?? []) as R[] };
} });
const make = () => { const db = new PGlite({ extensions: { btree_gin, pg_trgm } }); open.push(db); return db; };
const bootstrap = (db: PGlite) => createPostgresSearchIndex({ client: db }).ensureSchema();
const ledgered = async (db: PGlite) => (await db.query<{ n: number }>(
  "SELECT count(*)::int AS n FROM sessions.__96bulls_migrations WHERE name=$1", [RELEVANCE],
)).rows[0]!.n === 1;
const refusal = (work: Promise<unknown>) => work.then(() => null, (e: unknown) => e as { code?: string; message?: string });

test("existing 062220 ledger: consumer bootstrap first, then migrate adopts the exact relevance set", async () => {
  const db = make();
  const prefix = (await plan(PROFILE)).filter((s) => !s.name.startsWith("upstream:") && !s.name.startsWith("96bulls:") || s.name.startsWith("upstream:") && s.name <= LAST_OLD);
  await runMigrations(client(db), { profile: PROFILE, steps: prefix });
  expect(await ledgered(db)).toBe(false);
  await bootstrap(db);
  expect(await ledgered(db)).toBe(false);
  const result = await runMigrations(client(db), { profile: PROFILE });
  expect(result.applied).toBeGreaterThan(0);
  expect(await ledgered(db)).toBe(true);
  expect((await db.query("SELECT obj_description(to_regprocedure($1), 'pg_proc') AS marker", ["search_index.transcript_search_vector_v1(text,text,text,text[],text[])"])).rows[0]).toEqual({ marker: "Transcript relevance migration 20261204201052" });
});

test("changed, partial and extra-privileged bootstrap objects refuse before migration writes", async () => {
  const mutations = [
    "DROP INDEX search_index.transcript_events_search_vector_gin; CREATE INDEX transcript_events_search_vector_gin ON search_index.transcript_events USING btree (org_id)",
    "CREATE OR REPLACE FUNCTION search_index.invalidate_transcript_search_folded_v1() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $x$ BEGIN RETURN NEW; END $x$",
    "DROP TRIGGER invalidate_transcript_search_folded ON search_index.transcript_events",
    "ALTER TABLE search_index.transcript_events DROP COLUMN content_search_folded CASCADE",
    "GRANT EXECUTE ON FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[]) TO PUBLIC",
  ];
  for (const mutation of mutations) {
    const db = make();
    const prefix = (await plan(PROFILE)).filter((s) => !s.name.startsWith("upstream:") && !s.name.startsWith("96bulls:") || s.name.startsWith("upstream:") && s.name <= LAST_OLD);
    await runMigrations(client(db), { profile: PROFILE, steps: prefix });
    await bootstrap(db);
    await db.exec(mutation);
    const before = (await db.query("SELECT * FROM sessions.__96bulls_role_validation")).rows;
    const error = await refusal(runMigrations(client(db), { profile: PROFILE }));
    expect(error?.code).toBe("unledgered_schema");
    expect(error?.message).toContain("20261204201052");
    const logged = JSON.parse(logLine("error", "hoopdb migrate exited", migrateExitLogFields(error)));
    expect(logged.migration_refusal_detail).toContain("20261204201052");
    expect(await ledgered(db)).toBe(false);
    expect((await db.query("SELECT * FROM sessions.__96bulls_role_validation")).rows).toEqual(before);
  }
});

test("absent runtime role never admits another vector-function grantee", async () => {
  const db = make();
  await db.exec("CREATE EXTENSION pg_trgm; CREATE ROLE unrelated NOLOGIN");
  await bootstrap(db);
  expect((await db.query("SELECT to_regrole('search_consumer_runtime') AS runtime")).rows[0]).toEqual({ runtime: null });
  await db.exec("GRANT EXECUTE ON FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[]) TO unrelated");
  const before = (await db.query("SELECT proacl FROM pg_proc WHERE oid=to_regprocedure('search_index.transcript_search_vector_v1(text,text,text,text[],text[])')")).rows;
  const error = await refusal(sequencePreflight(client(db), [{
    name: RELEVANCE,
    path: join(import.meta.dir, "../../../supabase/migrations/20261204201052_transcript_search_relevance.sql"),
  }], new Map()));
  expect(error?.code).toBe("unledgered_schema");
  expect(error?.message).toContain("transcript_search_vector_v1");
  expect((await db.query("SELECT proacl FROM pg_proc WHERE oid=to_regprocedure('search_index.transcript_search_vector_v1(text,text,text,text[],text[])')")).rows).toEqual(before);
  expect((await db.query("SELECT to_regclass('sessions.__96bulls_migrations') AS ledger")).rows[0]).toEqual({ ledger: null });
});

test("a numeric pg_depend OID match without opclass extension membership refuses adoption", async () => {
  const db = make();
  await db.exec("CREATE EXTENSION pg_trgm");
  await bootstrap(db);
  const [{ op_oid, ext_oid }] = (await db.query<{ op_oid: number; ext_oid: number }>(
    "SELECT op.oid AS op_oid, ext.oid AS ext_oid FROM pg_opclass op CROSS JOIN pg_extension ext WHERE op.opcname=$1 AND ext.extname=$2",
    ["gin_trgm_ops", "pg_trgm"],
  )).rows;
  // PGlite permits catalog writes. Remove the real extension-membership edge,
  // then forge edges that the old numeric-only join would have mistaken for it.
  await db.query(`DELETE FROM pg_depend WHERE classid='pg_opclass'::regclass
    AND objid=$1 AND refclassid='pg_extension'::regclass AND refobjid=$2 AND deptype='e'`, [op_oid, ext_oid]);
  const relevanceStep = [{
    name: RELEVANCE,
    path: join(import.meta.dir, "../../../supabase/migrations/20261204201052_transcript_search_relevance.sql"),
  }];
  for (const [classid, refclassid, deptype] of [
    ["pg_class", "pg_extension", "e"],
    ["pg_opclass", "pg_class", "e"],
    ["pg_opclass", "pg_extension", "n"],
  ]) {
    await db.query(`INSERT INTO pg_depend (classid,objid,objsubid,refclassid,refobjid,refobjsubid,deptype)
      VALUES ($1::regclass,$2,0,$3::regclass,$4,0,$5)`, [classid, op_oid, refclassid, ext_oid, deptype]);
    const error = await refusal(sequencePreflight(client(db), relevanceStep, new Map()));
    expect(error?.code).toBe("unledgered_schema");
    expect(error?.message).toContain("transcript_events_search_folded_trgm");
    await db.query(`DELETE FROM pg_depend WHERE classid=$1::regclass AND objid=$2
      AND refclassid=$3::regclass AND refobjid=$4 AND deptype=$5`, [classid, op_oid, refclassid, ext_oid, deptype]);
  }
  expect((await db.query("SELECT to_regclass('sessions.__96bulls_migrations') AS ledger")).rows[0]).toEqual({ ledger: null });
});

test("migrate exit detail is bounded and backend error text stays out of logs", () => {
  const blocked = Object.assign(new Error(`96bulls: objects of unrecorded migrations already exist: ${"index x; ".repeat(300)}`), { code: "unledgered_schema" });
  expect(migrateExitLogFields(blocked).migration_refusal_detail?.length).toBe(1200);
  expect(migrateExitLogFields(Object.assign(new Error("secret connection text"), { code: "08006" }))).toEqual({ error_code: "08006" });
});

test("migrate first on an existing legacy table, and both fresh orders converge", async () => {
  const existing = make();
  const prefix = (await plan(PROFILE)).filter((s) => !s.name.startsWith("upstream:") && !s.name.startsWith("96bulls:") || s.name.startsWith("upstream:") && s.name <= LAST_OLD);
  await runMigrations(client(existing), { profile: PROFILE, steps: prefix });
  await bootstrap(existing);
  await existing.exec(`DROP INDEX search_index.transcript_events_search_folded_trgm;
    DROP INDEX search_index.transcript_events_search_fold_pending;
    DROP INDEX search_index.transcript_events_search_vector_gin;
    DROP TRIGGER invalidate_transcript_search_folded ON search_index.transcript_events;
    ALTER TABLE search_index.transcript_events DROP COLUMN content_search_folded, DROP COLUMN content_search_vector;
    DROP FUNCTION search_index.invalidate_transcript_search_folded_v1();
    DROP FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[])`);
  await runMigrations(client(existing), { profile: PROFILE });
  await bootstrap(existing);
  expect(await ledgered(existing)).toBe(true);
  const migrated = make();
  await runMigrations(client(migrated), { profile: PROFILE });
  await bootstrap(migrated);
  expect(await ledgered(migrated)).toBe(true);
  expect((await migrated.query("SELECT count(*)::int n FROM pg_index WHERE indrelid=to_regclass('search_index.transcript_events') AND indexrelid::regclass::text LIKE '%search_vector_gin'")).rows[0]).toEqual({ n: 1 });
  const fresh = make();
  await fresh.exec("CREATE EXTENSION pg_trgm");
  await bootstrap(fresh);
  await runMigrations(client(fresh), { profile: PROFILE });
  expect(await ledgered(fresh)).toBe(true);
});
