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
 * Drop the cluster-wide read role only if this run created it (its comment is still RUN_STAMP) and nothing in any
 * database depends on it. Identity is held from the check through the drop: one transaction locks the role's
 * pg_authid row (FOR UPDATE), so the role can be neither dropped, renamed nor replaced until it commits, and the
 * DROP by name can only reach the role that was checked. A concurrent DROP ROLE either waits, or deadlocks and
 * one side aborts; an abort here drops nothing and is reported. A role someone else created, or one that something
 * still depends on, is left in place.
 */
async function dropReaderIfOurs(stamp: string = RUN_STAMP, onBackend?: (pid: number) => void): Promise<"absent" | "no_custody" | "not_ours" | "dropped"> {
  const url = process.env.SEARCH_STATE_UPGRADE_PG_URL;
  if (!url) return "absent";
  // Without disposable custody nothing was created, so cleanup makes no connection at all.
  if (process.env.SEARCH_STATE_UPGRADE_PG_DISPOSABLE !== "1") return "no_custody";
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  if (onBackend) onBackend((await admin.query<{ pid: number }>("SELECT pg_backend_pid() AS pid")).rows[0]!.pid);
  try {
    await admin.query("BEGIN");
    try {
      const locked = (await admin.query<{ oid: string }>(
        `SELECT oid::text AS oid FROM pg_authid WHERE rolname=$1 FOR UPDATE`, [READER])).rows[0];
      if (!locked) { await admin.query("ROLLBACK"); return "absent"; }
      const role = (await admin.query<{ stamp: string | null; deps: number }>(
        `SELECT shobj_description($1::oid,'pg_authid') AS stamp,
                (SELECT count(*)::int FROM pg_shdepend d WHERE d.refclassid='pg_authid'::regclass AND d.refobjid=$1::oid) AS deps`,
        [locked.oid])).rows[0]!;
      if (role.stamp !== stamp) { await admin.query("ROLLBACK"); return "not_ours"; }
      if (role.deps > 0) throw new Error(`read_role_still_depended_on deps=${role.deps}`);
      await admin.query(`DROP ROLE ${READER}`);
      await admin.query("COMMIT");
      return "dropped";
    } catch (error) {
      await admin.query("ROLLBACK").catch(() => undefined);
      throw error;
    }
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

/**
 * The real server may only be used under disposable custody: pg-proof's lane cluster, which flows/lib/lane.sh marks
 * with SEARCH_STATE_UPGRADE_PG_DISPOSABLE=1 and runs serially. Without it this test refuses to create or drop the
 * cluster-wide role at all.
 */
function requireDisposable(): void {
  if (process.env.SEARCH_STATE_UPGRADE_PG_DISPOSABLE !== "1")
    throw new Error("search_state_upgrade_requires_disposable_cluster: set SEARCH_STATE_UPGRADE_PG_DISPOSABLE=1 only on a disposable server");
}

/** Where a setup may be made to fail, for the partial-setup regressions. */
type SetupFault = "after_create_database" | "after_role" | "after_connect";

/** A fresh database with the read role: PGlite, or a new database on the real server (dropped by close). */
async function database(fault?: SetupFault): Promise<Db> {
  const url = process.env.SEARCH_STATE_UPGRADE_PG_URL;
  if (!url) {
    const lite = new PGlite();
    await lite.exec(`DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='${READER}') THEN CREATE ROLE ${READER}; END IF; END $$`);
    return { exec: async (sql) => { await lite.exec(sql); }, query: (sql, params) => lite.query(sql, params) as never, close: () => lite.close() };
  }
  requireDisposable();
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
    if (fault === "after_create_database") throw new Error("injected_setup_fault after_create_database");
    // Create-and-stamp is one statement block, so a role this run did not create is never stamped as ours.
    await admin.query(`DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='${READER}') THEN
      CREATE ROLE ${READER}; COMMENT ON ROLE ${READER} IS '${RUN_STAMP}'; END IF; END $$`);
    if (fault === "after_role") throw new Error("injected_setup_fault after_role");
    const target = new URL(url);
    target.pathname = `/${name}`;
    client = new pg.Client({ connectionString: target.toString() });
    await client.connect();
    if (fault === "after_connect") throw new Error("injected_setup_fault after_connect");
  } catch (error) {
    // The setup error and any undo error are reported together; neither hides the other.
    const undoError = await undo().then(() => null, (e: unknown) => e);
    throw undoError ? new AggregateError([error, undoError], "setup_and_undo_failed") : error;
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


const REAL = !!process.env.SEARCH_STATE_UPGRADE_PG_URL && process.env.SEARCH_STATE_UPGRADE_PG_DISPOSABLE === "1";

/** Admin queries on the disposable server, for the regressions below. */
async function adminQuery<T = Record<string, unknown>>(sql: string, params: unknown[] = []): Promise<T[]> {
  const admin = new pg.Client({ connectionString: process.env.SEARCH_STATE_UPGRADE_PG_URL });
  await admin.connect();
  try { return (await admin.query(sql, params as never[])).rows as T[]; } finally { await admin.end(); }
}
const scratchDatabases = async () =>
  Number((await adminQuery<{ n: number }>(`SELECT count(*)::int AS n FROM pg_database WHERE datname LIKE 'search_state_upgrade_%'`))[0]!.n);
const readerStamp = async () =>
  (await adminQuery<{ stamp: string | null }>(`SELECT shobj_description(oid,'pg_authid') AS stamp FROM pg_roles WHERE rolname='${READER}'`))[0];

/**
 * An owned fixture: opens and closes a database so the read role exists, then reports whether this run owns it.
 * A role that existed before the run (someone else's) is not ours, and the ownership regressions leave it alone.
 */
async function ownedReader(): Promise<boolean> {
  const db = await database();
  await db.close();
  return (await readerStamp())?.stamp === RUN_STAMP;
}

/**
 * Replace OUR role with a uniquely stamped replacement, under the row lock: refuses (returns null) unless the
 * locked role still carries RUN_STAMP, so it can never drop a role this run does not own.
 */
async function replaceOurReader(): Promise<string | null> {
  const replacement = `replacement:${RUN_STAMP}`;
  const admin = new pg.Client({ connectionString: process.env.SEARCH_STATE_UPGRADE_PG_URL });
  await admin.connect();
  try {
    await admin.query("BEGIN");
    const locked = (await admin.query<{ oid: string }>(`SELECT oid::text AS oid FROM pg_authid WHERE rolname=$1 FOR UPDATE`, [READER])).rows[0];
    const stamp = locked ? (await admin.query<{ s: string | null }>(`SELECT shobj_description($1::oid,'pg_authid') AS s`, [locked.oid])).rows[0]!.s : null;
    if (stamp !== RUN_STAMP) { await admin.query("ROLLBACK"); return null; }
    await admin.query(`DROP ROLE ${READER}`);
    await admin.query(`CREATE ROLE ${READER} NOINHERIT`);
    await admin.query(`COMMENT ON ROLE ${READER} IS '${replacement}'`);
    await admin.query("COMMIT");
    return replacement;
  } catch (error) {
    await admin.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    await admin.end();
  }
}

test.skipIf(!REAL)("disposable only: a setup that fails at each step leaves no scratch database and reports the fault", async () => {
  const before = await scratchDatabases();
  const preexisting = await readerStamp();
  for (const fault of ["after_create_database", "after_role", "after_connect"] as const) {
    await expect(database(fault)).rejects.toThrow(`injected_setup_fault ${fault}`);
    expect(await scratchDatabases()).toBe(before);
  }
  if (preexisting) {
    expect(await dropReaderIfOurs()).toBe("not_ours");
    expect(await readerStamp()).toEqual(preexisting);
  } else {
    expect(await dropReaderIfOurs()).toBe("dropped");
    expect(await readerStamp()).toBeUndefined();
  }
}, 60_000);

test.skipIf(!REAL)("disposable only: a role something still depends on is refused, kept, and dropped once free", async () => {
  if (!(await ownedReader())) return; // someone else's role: never add a dependency to it
  await adminQuery(`CREATE DATABASE search_state_upgrade_foreign_dep`);
  try {
    await adminQuery(`GRANT CONNECT ON DATABASE search_state_upgrade_foreign_dep TO ${READER}`);
    await expect(dropReaderIfOurs()).rejects.toThrow("read_role_still_depended_on");
    expect((await readerStamp())?.stamp).toBe(RUN_STAMP);
  } finally {
    await adminQuery(`DROP DATABASE IF EXISTS search_state_upgrade_foreign_dep`);
  }
  expect(await dropReaderIfOurs()).toBe("dropped");
  expect(await readerStamp()).toBeUndefined();
}, 60_000);

test.skipIf(!REAL)("disposable only: a replacement role created after ours is never dropped", async () => {
  if (!(await ownedReader())) return;
  const replacement = await replaceOurReader();
  expect(replacement).not.toBeNull();
  try {
    expect(await dropReaderIfOurs()).toBe("not_ours");
    expect((await readerStamp())?.stamp).toBe(replacement);
  } finally {
    // Only the uniquely stamped replacement this test made, under the same lock and checks.
    if (replacement) await dropReaderIfOurs(replacement);
  }
}, 60_000);

test.skipIf(!REAL)("disposable only: a drop waits on a holder of the role row and never drops the holder's replacement", async () => {
  if (!(await ownedReader())) return;
  const replacement = `replacement:${RUN_STAMP}`;
  const holder = new pg.Client({ connectionString: process.env.SEARCH_STATE_UPGRADE_PG_URL });
  await holder.connect();
  let replaced = false;
  try {
    await holder.query("BEGIN");
    const locked = (await holder.query<{ oid: string }>(`SELECT oid::text AS oid FROM pg_authid WHERE rolname=$1 FOR UPDATE`, [READER])).rows[0]!;
    expect((await holder.query<{ s: string | null }>(`SELECT shobj_description($1::oid,'pg_authid') AS s`, [locked.oid])).rows[0]!.s).toBe(RUN_STAMP);
    const holderPid = (await holder.query<{ pid: number }>(`SELECT pg_backend_pid() AS pid`)).rows[0]!.pid;
    let dropPid: number | null = null;
    const pending = dropReaderIfOurs(RUN_STAMP, (pid) => { dropPid = pid; })
      .then((r) => ({ r }), (e: unknown) => ({ e: e as Error & { code?: string } }));
    // Bounded, observed wait: the pending drop itself must be blocked by the holder before the holder replaces the role.
    let waited = false;
    for (let i = 0; i < 100 && !waited; i++) {
      // Only the pending drop's own backend counts: an unrelated waiter on the holder must not satisfy the wait.
      const rows = dropPid === null ? [{ n: 0 }]
        : await adminQuery<{ n: number }>(`SELECT (CASE WHEN $1 = ANY(pg_blocking_pids($2)) THEN 1 ELSE 0 END)::int AS n`, [holderPid, dropPid]);
      waited = rows[0]!.n > 0;
      if (!waited) await new Promise((r) => setTimeout(r, 100));
    }
    expect(waited).toBe(true);
    await holder.query(`DROP ROLE ${READER}`);
    await holder.query(`CREATE ROLE ${READER} NOINHERIT`);
    await holder.query(`COMMENT ON ROLE ${READER} IS '${replacement}'`);
    await holder.query("COMMIT");
    replaced = true;
    const outcome = await pending;
    // The waiting drop re-reads after the holder commits: its locked row is gone ("absent"), or it finds the
    // replacement and refuses it ("not_ours"). Any error fails the test.
    expect("e" in outcome ? outcome.e.message : null).toBeNull();
    expect(["absent", "not_ours"]).toContain("r" in outcome ? outcome.r : "");
    expect((await readerStamp())?.stamp).toBe(replacement);
  } finally {
    if (!replaced) await holder.query("ROLLBACK").catch(() => undefined);
    await holder.end();
    if (replaced) await dropReaderIfOurs(replacement);
    else await dropReaderIfOurs();
  }
}, 60_000);
