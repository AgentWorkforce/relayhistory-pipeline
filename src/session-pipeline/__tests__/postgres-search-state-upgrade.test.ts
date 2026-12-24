/**
 * SEARCH_INDEX_LAG_CERTIFY's schema change is not a ledger migration: the consumer's owner bootstrap
 * (postgres-search-state.ts ensureSchema) adds the nullable lag-safe columns with ADD COLUMN IF NOT EXISTS. The
 * three-way proof, as for a migration:
 *   - fresh: a database bootstrapped by this tree;
 *   - main lineage: a database bootstrapped by main's ensureSchema (the cut-1 self-host release has the same
 *     projection_state DDL), holding rows, then bootstrapped again by this tree;
 *   - re-run: this tree's bootstrap a second time;
 * all end with exactly the same projection_state catalog (column order, types, nullability, defaults, column and
 * table privileges, row-level security and policy). The upgrade keeps every row, and its new columns are NULL, so
 * nothing reads as certified. PGlite always; a real PostgreSQL with SEARCH_STATE_UPGRADE_PG_URL (pg-proof, a
 * disposable server: each case creates its own database and drops it).
 *
 * The read role is cluster-wide, so dropping the databases does not remove it. pg-proof runs this test on the same
 * cluster as scripts/pg-proof/auth-upgrade-proof.ts, which refuses a bulls96_read_api that does not match
 * supabase/bootstrap/session_read_api_roles.sql (a plain CREATE ROLE is INHERIT). So the role is dropped again at
 * the end when this run created it, and a role that already existed is left alone. Ownership is proven, not
 * remembered: the run stamps the role it creates with a per-run nonce (COMMENT ON ROLE) and drops it only while
 * the stamp is still its own and nothing in any database depends on it (pg_shdepend is cluster-wide), so a role
 * someone else created or still uses is never dropped. Cleanup attempts every step on its own: each database is
 * dropped even if another's drop failed, the role step runs after all of them, and every failure is reported.
 */
import { expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import pg from "pg";
import { LAG_CERTIFY_COLUMNS, LAG_CERTIFY_READ_COLUMNS, postgresSearchState } from "../postgres-search-state.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";

const READER = "bulls96_read_api";

/** main's ensureSchema DDL for projection_state, verbatim (postgres-search-state.ts at 3853cca0). */
const MAIN_DDL = `
CREATE SCHEMA IF NOT EXISTS "search_index";
CREATE TABLE IF NOT EXISTS "search_index".projection_state (
  backend_id text NOT NULL, org_id text NOT NULL, workspace_id text NOT NULL,
  source text NOT NULL, session_id text NOT NULL, canonical_session_id text NOT NULL,
  source_epoch bigint NOT NULL, coverage_from_ms bigint NOT NULL,
  revision bigint NOT NULL CHECK(revision>=0), row_count bigint NOT NULL CHECK(row_count>=0),
  complete boolean NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY(backend_id,org_id,workspace_id,source,session_id)
);
ALTER TABLE "search_index".projection_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE "search_index".projection_state FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_only ON "search_index".projection_state
  USING(org_id=current_setting('bulls96_read.org_id',true) AND workspace_id=current_setting('bulls96_read.workspace_id',true))
  WITH CHECK(org_id=current_setting('bulls96_read.org_id',true) AND workspace_id=current_setting('bulls96_read.workspace_id',true));
GRANT USAGE ON SCHEMA "search_index" TO ${READER};
GRANT SELECT (backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,complete)
  ON "search_index".projection_state TO ${READER};
`;

/** The projection_state catalog: no OIDs or timestamps. */
const CATALOG = `
SELECT 'column' AS kind, a.attname::text AS name,
       a.attnum||' '||format_type(a.atttypid,a.atttypmod)||' notnull='||a.attnotnull||' default='||coalesce(pg_get_expr(d.adbin,d.adrelid),'')||' acl='||coalesce(a.attacl::text,'') AS def
  FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
 WHERE a.attrelid='"search_index".projection_state'::regclass AND a.attnum>0 AND NOT a.attisdropped
UNION ALL
SELECT 'relation', c.relname::text, 'rls='||c.relrowsecurity||'/'||c.relforcerowsecurity||' acl='||coalesce(c.relacl::text,'')
  FROM pg_class c WHERE c.oid='"search_index".projection_state'::regclass
UNION ALL
SELECT 'constraint', k.conname::text, pg_get_constraintdef(k.oid) FROM pg_constraint k WHERE k.conrelid='"search_index".projection_state'::regclass
UNION ALL
SELECT 'policy', p.polname::text, p.polcmd::text||' '||coalesce(pg_get_expr(p.polqual,p.polrelid),'')||' '||coalesce(pg_get_expr(p.polwithcheck,p.polrelid),'')
  FROM pg_policy p WHERE p.polrelid='"search_index".projection_state'::regclass
ORDER BY 1, 2`;

interface Db { exec(sql: string): Promise<void>; query<T>(sql: string, params?: unknown[]): Promise<{ rows: T[] }>; close(): Promise<void> }

/** This run's ownership stamp for a read role it creates; a role without exactly this comment is not ours. */
const RUN_STAMP = `search-state-upgrade-test:${process.pid}:${Date.now()}:${Math.floor(Math.random() * 1e9)}`;

/**
 * Drop the cluster-wide read role only if this run created it (its comment is still RUN_STAMP) and no object or
 * privilege in any database depends on it. Returns what it did; a role left in place because something still
 * depends on it is reported, not dropped.
 */
async function dropReaderIfOurs(): Promise<"absent" | "not_ours" | "dropped"> {
  const url = process.env.SEARCH_STATE_UPGRADE_PG_URL;
  if (!url) return "absent";
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  try {
    const role = (await admin.query<{ oid: string; stamp: string | null; deps: number }>(
      `SELECT r.oid::text AS oid, shobj_description(r.oid,'pg_authid') AS stamp,
              (SELECT count(*)::int FROM pg_shdepend d WHERE d.refclassid='pg_authid'::regclass AND d.refobjid=r.oid) AS deps
         FROM pg_roles r WHERE r.rolname=$1`, [READER])).rows[0];
    if (!role) return "absent";
    if (role.stamp !== RUN_STAMP) return "not_ours";
    if (role.deps > 0) throw new Error(`read_role_still_depended_on deps=${role.deps}`);
    await admin.query(`DROP ROLE ${READER}`);
    return "dropped";
  } finally {
    await admin.end();
  }
}

/**
 * Run every cleanup step even when an earlier one fails, then the final step (the role) after all of them, and
 * throw every failure together. The failure regressions below drive it directly.
 */
async function cleanupAll(steps: Array<() => Promise<unknown>>, last: () => Promise<unknown>): Promise<void> {
  const errors: unknown[] = [];
  for (const step of steps) {
    try { await step(); } catch (error) { errors.push(error); }
  }
  try { await last(); } catch (error) { errors.push(error); }
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "cleanup_failed");
}

/** A fresh database with the read role: PGlite, or a new database on the real server (dropped by close). */
async function database(): Promise<Db> {
  const url = process.env.SEARCH_STATE_UPGRADE_PG_URL;
  if (!url) {
    const lite = new PGlite();
    await lite.exec(`DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='${READER}') THEN CREATE ROLE ${READER}; END IF; END $$`);
    return { exec: async (sql) => { await lite.exec(sql); }, query: (sql, params) => lite.query(sql, params) as never, close: () => lite.close() };
  }
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  const name = `search_state_upgrade_${Date.now()}_${Math.floor(Math.random() * 1e6)}`;
  let created = false;
  let client: pg.Client | null = null;
  // A partial setup undoes what it made (the client, the database, the admin connection), each step on its own.
  const undo = () => cleanupAll([
    async () => { if (client) await client.end(); },
    async () => { if (created) await admin.query(`DROP DATABASE IF EXISTS ${name}`); },
  ], () => admin.end());
  try {
    await admin.query(`CREATE DATABASE ${name}`);
    created = true;
    // Create-and-stamp is one statement block, so a role this run did not create is never stamped as ours.
    await admin.query(`DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='${READER}') THEN
      CREATE ROLE ${READER}; COMMENT ON ROLE ${READER} IS '${RUN_STAMP}'; END IF; END $$`);
    const target = new URL(url);
    target.pathname = `/${name}`;
    client = new pg.Client({ connectionString: target.toString() });
    await client.connect();
  } catch (error) {
    await undo().catch(() => undefined);
    throw error;
  }
  const db = client;
  return {
    exec: async (sql) => { await db.query(sql); },
    query: (sql, params) => db.query(sql, params as never[]) as never,
    close: undo,
  };
}

const bootstrap = (db: Db) => postgresSearchState({ backendId: "upgrade-pg", fromMs: 0 }).ensureSchema(db as unknown as SqlExecutor);
const catalog = async (db: Db) => (await db.query<{ kind: string; name: string; def: string }>(CATALOG)).rows;

test("fresh, main-lineage upgrade and re-run end with the same projection_state catalog; rows survive, uncertified", async () => {
  const opened: Db[] = [];
  const cleanup = () => cleanupAll(opened.map((db) => () => db.close()), () => dropReaderIfOurs());
  try {
    const fresh = await database();
    opened.push(fresh);
    const upgraded = await database();
    opened.push(upgraded);
    await bootstrap(fresh);
    const expected = await catalog(fresh);
    // Every lag-safe column is there, nullable, and the read role can read exactly the readable ones.
    const columns = new Map(expected.filter((r) => r.kind === "column").map((r) => [r.name, r.def]));
    for (const c of LAG_CERTIFY_COLUMNS) expect(columns.get(c)).toContain("notnull=false");
    for (const c of LAG_CERTIFY_READ_COLUMNS) expect(columns.get(c)).toContain(READER);
    expect(columns.get("last_complete_sources")).not.toContain(READER);

    // Main lineage: main's bootstrap, rows written by main's writer, then this tree's bootstrap.
    await upgraded.exec(MAIN_DDL);
    await upgraded.exec(`INSERT INTO "search_index".projection_state VALUES ('upgrade-pg','org-a','ws-a','codex','s1','s1',3,0,1,10,true,now())`);
    await bootstrap(upgraded);
    expect(await catalog(upgraded)).toEqual(expected);
    const row = (await upgraded.query<Record<string, unknown>>(`SELECT complete, source_epoch::text AS e, ${LAG_CERTIFY_COLUMNS.join(",")} FROM "search_index".projection_state`)).rows;
    expect(row).toHaveLength(1);
    expect(row[0]).toMatchObject({ complete: true, e: "3" });
    for (const c of LAG_CERTIFY_COLUMNS) expect(row[0]![c]).toBeNull();

    // Re-run: a no-op on either.
    await bootstrap(upgraded);
    await bootstrap(fresh);
    expect(await catalog(upgraded)).toEqual(expected);
    expect(await catalog(fresh)).toEqual(expected);
  } finally {
    await cleanup();
  }
}, 120_000);

test("cleanup runs every step and the role step even when a database drop fails, and reports each failure", async () => {
  const ran: string[] = [];
  const fail = (label: string) => async () => { ran.push(label); throw new Error(label); };
  const ok = (label: string) => async () => { ran.push(label); };
  await expect(cleanupAll([fail("fresh"), ok("upgraded")], ok("role"))).rejects.toThrow("fresh");
  expect(ran).toEqual(["fresh", "upgraded", "role"]);
  ran.length = 0;
  const both = await cleanupAll([fail("fresh"), fail("upgraded")], fail("role")).catch((error: unknown) => error);
  expect(both).toBeInstanceOf(AggregateError);
  expect((both as AggregateError).errors.map((e) => (e as Error).message)).toEqual(["fresh", "upgraded", "role"]);
  expect(ran).toEqual(["fresh", "upgraded", "role"]);
  ran.length = 0;
  await cleanupAll([ok("only")], ok("role"));
  expect(ran).toEqual(["only", "role"]);
});

test("a setup that fails after its first database leaves nothing open and still closes the first", async () => {
  // The case's own shape: the second database() throws, the first is already in `opened`, cleanup closes it.
  const ran: string[] = [];
  const opened = [{ close: async () => { ran.push("first"); } }];
  const second = async () => { throw new Error("second_setup_failed"); };
  const result = await (async () => {
    try { await second(); return "no_error"; } finally {
      await cleanupAll(opened.map((db) => () => db.close()), async () => { ran.push("role"); });
    }
  })().catch((error: unknown) => (error as Error).message);
  expect(result).toBe("second_setup_failed");
  expect(ran).toEqual(["first", "role"]);
});
