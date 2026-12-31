/**
 * Native-Postgres proof for the self-host writer contract.
 * Runs against real Postgres only (PGlite cannot express the creator
 * edge or SET ROLE denial faithfully); skipped without a URL.
 *
 *   SESSION_PIPELINE_TEST_PG_URL          owner URL of a database with every
 *                                         Supabase + HoopDb migration applied
 *   SESSION_PIPELINE_TEST_WRITER_PG_URL   direct search_consumer_runtime URL
 *                                         (password set by the operator; the
 *                                         bootstrap never handles it)
 *
 * Owner sections prove: the bootstrap converges twice (idempotent rerun),
 * verify fails closed on drift, the failure rolls back atomically, the lock
 * names hashtextextended, reserved names are refused, and an owner
 * session_user is refused by assertRuntimeIdentity.
 * Writer sections prove: RLS visibility through the writer policy, the full
 * write surface as the role (including the tombstone retire), checkOwner
 * refusal, and the exact committed grant set.
 */
import { afterAll, beforeAll, describe, expect, spyOn, test } from "bun:test";
import { readFileSync, readdirSync } from "node:fs";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import pg from "pg";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { sha256Hex } from "../../../packages/object-store/src/crypto.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import { postgresSearchState } from "../postgres-search-state.ts";
import { writerTransactionSql } from "../transaction-sql.ts";
import { sessionsFunctionAclPreview } from "../../hoopdb/migrate-guards.ts";
import { postgresPipelineQueue, type StageMessage } from "../../shared/vendor.ts";
import { projectSessionDirectory } from "../../hoopdb/session-directory-projector.ts";
import {
  writeDirectoryCatalog,
  type DirectoryCatalog,
} from "../../hoopdb/session-directory-catalog.ts";
import {
  assertRuntimeIdentity,
  assertSearchTenantGate,
  collectFreshnessSend,
  createServiceTick,
  deletePending,
  loadPendingDue,
  loadPendingWaiting,
  makeDedupe,
  reconcileTombstonedScopes,
  runConsumerTick,
  settleWaiting,
  storeDeferred,
  writerComposition,
  writerTenantRunner,
  MAX_PENDING_ROWS,
} from "../consumer-service.ts";
import { processBatch } from "../consumer.ts";
import type { FolderStore } from "../discovery.ts";
import { INGEST_LOGIN_PG16_SQL } from "../../session-ingest/ingest-login.ts";
import { postgresOutputFactsStore } from "../output-facts-store.ts";
import * as searchIndexModule from "../search-index.ts";
import { droppedFanout, scopeLockKey, type PointerDeps, type ScopeLock, type SessionScope } from "../pointer.ts";
import type { SearchIndexDeps } from "../search-index.ts";
import { reconcileRecent, transaction } from "../lambda.ts";
import { inTransaction, type HoopDb } from "../../shared/db.ts";
import { expectedSchema } from "../../hoopdb/migrate.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import {
  computeContentSha256,
  manifestKey,
  objectKey,
  objectStoreManifestReader,
  prefixAllowed,
  prefixOrgResolver,
  rawChunkKey,
  type ChunkEntry,
  type ManifestV1,
  type ObjectStore,
  type RelayhistoryStreamRecord,
  type SessionLocation,
} from "../../shared/vendor.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";
import {
  bootstrapCheckOwner,
  bootstrapLock,
  ensureServiceTables,
  runBootstrap,
  stripPsqlMeta,
} from "../consumer-bootstrap.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { manyDeletions } from "./many-deletions.ts";

const ownerUrl = process.env.SESSION_PIPELINE_TEST_PG_URL;
const writerUrl = process.env.SESSION_PIPELINE_TEST_WRITER_PG_URL;
const ORG = "pgtest";
const BACKEND = "pgtest-backend";
const ROLE_SQL = fileURLToPath(new URL("../../../supabase/bootstrap/session_consumer_role.sql", import.meta.url));
const VERIFY_SQL = fileURLToPath(new URL("../../../supabase/bootstrap/session_consumer_role_verify.sql", import.meta.url));

function ownerPool(): pg.Pool {
  return new pg.Pool({ connectionString: ownerUrl });
}

/** The repo's SqlExecutor shape over one pg client. */
function asSql(client: pg.PoolClient): {
  query: <R>(text: string, params?: unknown[]) => Promise<{ rows: R[] }>;
} {
  return {
    query: async <R>(text: string, params?: unknown[]): Promise<{ rows: R[] }> => {
      const r = await client.query(text, params as unknown[]);
      return { rows: r.rows as R[] };
    },
  };
}

/**
 * TEST SEAM (labelled): the test clusters use trust auth, which leaves
 * system_user NULL on PG16+. The seam answers only that one statement with
 * a password-auth identity; the base login statement runs for real, so
 * session_user, current_user, role_setting and the backend usename stay
 * genuine. Mirrors the labelled seam in
 * buffered-feed-login.postgres.test.ts.
 */
function asSeamedSql(client: pg.PoolClient, systemUser: string | null = "SCRAM-SHA-256:search_consumer_runtime"): {
  query: <R>(text: string, params?: unknown[]) => Promise<{ rows: R[] }>;
} {
  const inner = asSql(client);
  return {
    query: async <R>(text: string, params?: unknown[]): Promise<{ rows: R[] }> => {
      if (text === INGEST_LOGIN_PG16_SQL) return { rows: [{ system_user: systemUser } as R] };
      return inner.query<R>(text, params);
    },
  };
}

async function files(): Promise<{ role: string; verify: string }> {
  return { role: stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")), verify: stripPsqlMeta(readFileSync(VERIFY_SQL, "utf8")) };
}

/**
 * Self-provisioning for CI and reruns: the test database gains the migrated
 * schema (shim, bootstrap roles, every Supabase + HoopDb migration) when it
 * is absent, exactly like the PGlite migratedPg fixture but on real
 * Postgres. The migrator's own PUBLIC-EXECUTE revoke runs too, mirroring the
 * hardening migrate performs before this bootstrap ever runs.
 * Fresh-cluster discipline: the writer role is cluster-global and the
 * rollback test drops it, so reruns need a cluster where no other database
 * holds the role's dependents (DROP ROLE refuses with cross-db 2BP01).
 */
const repoRoot = join(import.meta.dir, "../../..");
const readSql = (path: string): string =>
  readFileSync(join(repoRoot, path), "utf8")
    .split("\n")
    .filter((line) => !line.startsWith("\\"))
    .join("\n");

// Single-sourced bootstrap chain (session-bootstrap-chain.ts): mirrors
// migrate's bootstrap-before-schema order — the consumer grant migration
// needs the bare role to exist (migrations never create roles).
const BASE_ROLE_FILES: readonly string[] = SESSION_BOOTSTRAP_FILES;

async function ensureProvisioned(pool: pg.Pool): Promise<void> {
  const { rows } = await pool.query<{ r: string | null }>(
    `SELECT to_regclass('sessions.session_index') AS r`,
  );
  if (rows[0]?.r) return;
  // The shim's service_role carries BYPASSRLS, which only a superuser can
  // create: when the base roles are absent the connected user must be a
  // superuser (CI pre-provisions them in its setup step, so the owner run
  // skips this branch). The bare consumer role needs no privilege to
  // create, so the owner provisions just it when the shim is present but
  // the role is not (CI setup versions that predate the roles file, or a
  // database created before the grant migration existed).
  const base = await pool.query<{ n: string }>(
    `SELECT count(*) AS n FROM pg_roles WHERE rolname IN ('service_role', 'anon', 'authenticated')`,
  );
  const consumer = await pool.query<{ n: string }>(
    `SELECT count(*) AS n FROM pg_roles WHERE rolname = 'search_consumer_runtime'`,
  );
  if (base.rows[0]?.n !== "3") {
    const [{ rolsuper }] = (await pool.query(`SELECT rolsuper FROM pg_roles WHERE rolname = current_user`)).rows as { rolsuper: boolean }[];
    if (!rolsuper)
      throw new Error("writer proof needs its base roles once (service_role/anon/authenticated, incl BYPASSRLS): apply supabase_shim + the five bootstrap role files as a superuser, then rerun");
    await pool.query(readSql("supabase/tests/supabase_shim.sql"));
    for (const file of BASE_ROLE_FILES) await pool.query(readSql(file));
  } else if (consumer.rows[0]?.n !== "1") {
    // The grant migration FAILs without a grantee and migrations never
    // create roles, so the sentinel covers the bare role too: a present
    // shim with an absent consumer role means the provisioner predates the
    // roles file, and the owner (CREATEROLE suffices) closes the gap here.
    await pool.query(readSql("supabase/bootstrap/session_consumer_roles.sql"));
  }
  await pool.query("CREATE EXTENSION IF NOT EXISTS pg_trgm; CREATE EXTENSION IF NOT EXISTS btree_gin");
  for (const file of readdirSync(join(repoRoot, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort())
    await pool.query(readSql(`supabase/migrations/${file}`));
  for (const file of readdirSync(join(repoRoot, "src/hoopdb/migrations")).filter((f) => f.endsWith(".sql")).sort())
    await pool.query(readSql(`src/hoopdb/migrations/${file}`));
  await pool.query("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC");
  await pool.query(
    `CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text NOT NULL);
     CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation(name text PRIMARY KEY, generation text, status text, updated_at timestamptz DEFAULT now())`,
  );
}

describe.skipIf(!ownerUrl)("self-host writer bootstrap on real Postgres", () => {
  let pool: pg.Pool;

  beforeAll(async () => {
    pool = ownerPool();
    await ensureProvisioned(pool);
    // Explicit opt-in operator ceremony on the disposable native fixture only.
    // Product bootstrap never discovers or borrows a privileged connection.
    if (process.env.SESSION_PIPELINE_TEST_OPERATOR_PG_URL) {
      await pool.query("CREATE SCHEMA IF NOT EXISTS search_index");
      const operator = new pg.Pool({ connectionString: process.env.SESSION_PIPELINE_TEST_OPERATOR_PG_URL });
      try { await operator.query(readSql("supabase/bootstrap/session_consumer_credential_probe.sql")); }
      finally { await operator.end(); }
    }
  });

  afterAll(async () => {
    await pool.query(`DELETE FROM sessions.session_index WHERE org_id=$1`, [ORG]);
    // Forced RLS filters even the table owner, so the search-table residue
    // cleanup binds the tenant GUCs first: without them the DELETE silently
    // removes nothing and the next run inherits rows. ORG/BACKEND are
    // file constants, safe to inline (multi-statement cleanup takes no
    // parameters under the simple protocol).
    await pool.query(
      `BEGIN; SELECT set_config('bulls96_read.org_id','${ORG}',true),set_config('bulls96_read.workspace_id','w',true);
       DELETE FROM search_index.transcript_events WHERE org_id='${ORG}';
       DELETE FROM search_index.projection_state WHERE backend_id='${BACKEND}'; COMMIT`,
    ).catch(() => {});
    await pool.query(`DELETE FROM sessions.search_consumer_pending WHERE backend_id=$1`, [BACKEND]).catch(() => {});
    await pool.query(`DELETE FROM sessions.search_consumer_progress WHERE backend_id=$1`, [BACKEND]).catch(() => {});
    await pool.end();
  });

  // Models serve(): one outer transaction around every owner step, so a
  // failed verify rolls back role, grants, policies and tables together.
  async function bootstrapInTx(
    client: pg.PoolClient,
    overrides?: { verifyRole?: (o: ReturnType<typeof asSql>) => Promise<void> },
  ): Promise<void> {
    const db = asSql(client);
    const binding = composeSearchService(
      writerComposition(BACKEND, 0),
      { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: writerTransactionSql(db).sql, secrets: {} },
      "writer",
    );
    const { role, verify } = await files();
    await client.query("BEGIN");
    try {
      await runBootstrap({
        owner: db,
        lock: () => bootstrapLock(db),
        checkOwner: () => bootstrapCheckOwner(db),
        ensureIndexSchema: () => binding.index.ensureSchema(),
        ensureProjectionState: (o) => postgresSearchState({ backendId: BACKEND, fromMs: 0 }).ensureSchema(o),
        ensureServiceTables,
        ensureRole: (o) => o.query(role).then(() => {}),
        verifyRole: overrides?.verifyRole ?? ((o) => o.query(verify).then(() => {})),
        generation: "native-test",
      });
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    }
  }

  async function bootstrapOnce(): Promise<void> {
    const client = await pool.connect();
    try {
      await bootstrapInTx(client);
    } finally {
      client.release();
    }
  }

  // Drop a leftover writer install (grants and policies first: DROP ROLE
  // refuses while anything depends on the role). Tables go too, so the
  // rollback below can prove the bootstrap recreated nothing.
  async function dropWriterInstall(client: pg.PoolClient): Promise<void> {
    const { rows } = await client.query<{ n: string }>(
      `SELECT count(*) AS n FROM pg_roles WHERE rolname='search_consumer_runtime'`,
    );
    if (rows[0]?.n === "0") {
      await client.query(`DROP TABLE IF EXISTS sessions.search_consumer_pending, sessions.search_consumer_progress`);
      return;
    }
    for (const table of [
      "session_index", "session_index_ext", "session_directory", "session_directory_users",
      "session_directory_machines", "session_briefs", "session_directory_event_pending",
      "session_directory_event_times", "session_directory_agents", "session_directory_relationships",
      "session_directory_resurrection_fences", "pipeline_jobs", "repos", "repo_names",
    ])
      await client.query(`DROP POLICY IF EXISTS search_consumer_trusted ON sessions.${table}`);
    // The search_index schema is operator-created (the role bootstrap makes
    // it, not the migrations), so on a fresh database it may not exist yet:
    // only revoke where the schema is present, or the cleanup itself fails
    // 3F000 and the rollback test is order-dependent.
    const schemas = (
      await client.query<{ nspname: string }>(
        `SELECT nspname FROM pg_namespace WHERE nspname IN ('sessions', 'search_index')`,
      )
    ).rows.map((r) => r.nspname);
    for (const schema of schemas) {
      await client.query(`REVOKE ALL ON SCHEMA ${schema} FROM search_consumer_runtime`);
      await client.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${schema} FROM search_consumer_runtime`);
      await client.query(`REVOKE ALL ON ALL FUNCTIONS IN SCHEMA ${schema} FROM search_consumer_runtime`);
    }
    await client.query(`DROP TABLE IF EXISTS sessions.search_consumer_pending, sessions.search_consumer_progress`);
    await client.query(`DROP ROLE search_consumer_runtime`);
  }

  // Runs first: it starts from no role and no service tables (dropping any
  // leftovers from an earlier run), so the rollback can prove everything the
  // bootstrap created is gone.
  test("a failed verify rolls the full bootstrap back atomically", async () => {
    const client = await pool.connect();
    try {
      await dropWriterInstall(client);
      const { verify } = await files();
      // The whole bootstrap runs inside one transaction (exactly like
      // serve): the role, grants, policies and service tables install, then
      // an injected drift makes the real verify fail, and the rollback must
      // remove everything the bootstrap created.
      await expect(
        bootstrapInTx(client, {
          verifyRole: async (o) => {
            await o.query(`GRANT TRUNCATE ON sessions.search_consumer_pending TO search_consumer_runtime`);
            await o.query(verify);
          },
        }),
      ).rejects.toThrow("forbidden grant sessions.search_consumer_pending TRUNCATE");
      const gone = await client.query(
        `SELECT count(*)::int AS n FROM pg_roles WHERE rolname='search_consumer_runtime'`,
      );
      expect(gone.rows[0]).toMatchObject({ n: 0 });
      const tables = await client.query(
        `SELECT count(*)::int AS n FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname='sessions' AND c.relname IN ('search_consumer_pending', 'search_consumer_progress')`,
      );
      expect(tables.rows[0]).toMatchObject({ n: 0 });
      // And the same bootstrap converges cleanly on retry.
      await bootstrapInTx(client);
      const back = await client.query(
        `SELECT count(*)::int AS n FROM pg_roles WHERE rolname='search_consumer_runtime'`,
      );
      expect(back.rows[0]).toMatchObject({ n: 1 });
    } finally {
      client.release();
    }
  }, 180_000);

  test("bootstrap converges twice: role, grants, policies, verify", async () => {
    await bootstrapOnce();
    await bootstrapOnce();
    const role = await pool.query(`SELECT rolcanlogin, rolsuper FROM pg_roles WHERE rolname='search_consumer_runtime'`);
    expect(role.rows[0]).toMatchObject({ rolcanlogin: true, rolsuper: false });
    const usage = await pool.query(`SELECT has_schema_privilege('search_consumer_runtime','sessions','USAGE') AS u`);
    expect(usage.rows[0]).toMatchObject({ u: true });
    // The creator edge, pinned exactly where the catalog allows. A
    // superuser creator gets no automatic admin-membership edge (so CI must
    // bootstrap as the CREATEROLE owner, like the operator model), and
    // pg_auth_members only carries inherit_option/set_option on PG16+, so
    // older servers get the portable invariant instead of the exact shape.
    const [{ n: versionNum }] = (await pool.query(`SELECT current_setting('server_version_num')::int AS n`)).rows as { n: number }[];
    const [{ rolsuper }] = (await pool.query(`SELECT rolsuper FROM pg_roles WHERE rolname = current_user`)).rows as { rolsuper: boolean }[];
    if (!rolsuper && versionNum >= 160000) {
      const members = await pool.query(
        `SELECT m.rolname AS member, a.admin_option, a.inherit_option, a.set_option
         FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member
         WHERE a.roleid = (SELECT oid FROM pg_roles WHERE rolname='search_consumer_runtime')`,
      );
      expect(members.rowCount).toBe(1);
      expect(members.rows[0]).toMatchObject({ admin_option: true, inherit_option: false, set_option: false });
    } else {
      const edges = await pool.query(
        `SELECT a.admin_option FROM pg_auth_members a
         WHERE a.roleid = (SELECT oid FROM pg_roles WHERE rolname='search_consumer_runtime')`,
      );
      expect(edges.rowCount).toBeLessThanOrEqual(1);
      for (const edge of edges.rows) expect(edge.admin_option).toBe(true);
    }
  }, 180_000);

  // An owner that dropped its temporary CREATEROLE after the first bootstrap
  // (the documented operator model) must still rerun the Job: the role is
  // already claimed, so the bootstrap alters no role and needs only schema
  // ownership. The superuser operator connection strips and restores the
  // attribute; the bootstrap itself runs as the owner, like serve().
  test.skipIf(!process.env.SESSION_PIPELINE_TEST_OPERATOR_PG_URL)(
    "a claimed role reruns the full bootstrap as an owner without CREATEROLE",
    async () => {
      await bootstrapOnce(); // claimed by the CREATEROLE owner first
      const [{ owner, rolsuper }] = (
        await pool.query(`SELECT current_user AS owner, rolsuper FROM pg_roles WHERE rolname = current_user`)
      ).rows as { owner: string; rolsuper: boolean }[];
      // A superuser owner keeps role authority regardless, which would make
      // this proof vacuous: fail loudly (the CI owner is the non-superuser
      // CREATEROLE owner).
      expect(rolsuper).toBe(false);
      const claim = async () =>
        (await pool.query(
          `SELECT r.rolcanlogin, r.rolinherit, r.rolcreaterole,
                  (SELECT count(*)::int FROM pg_db_role_setting s WHERE s.setrole = r.oid) AS settings,
                  (SELECT count(*)::int FROM pg_db_role_setting s WHERE s.setrole = r.oid AND s.setdatabase = 0
                     AND s.setconfig = ARRAY['statement_timeout=60s']::text[]) AS claim
             FROM pg_roles r WHERE r.rolname = 'search_consumer_runtime'`,
        )).rows[0];
      const before = await claim();
      expect(before).toMatchObject({ rolcanlogin: true, rolinherit: false, settings: 1, claim: 1 });
      const operator = new pg.Pool({ connectionString: process.env.SESSION_PIPELINE_TEST_OPERATOR_PG_URL });
      try {
        await operator.query(`ALTER ROLE ${pg.escapeIdentifier(owner)} NOCREATEROLE`);
        const [{ rolcreaterole }] = (
          await pool.query(`SELECT rolcreaterole FROM pg_roles WHERE rolname = current_user`)
        ).rows as { rolcreaterole: boolean }[];
        expect(rolcreaterole).toBe(false);
        // Negative control: the owner really lost role authority, so the
        // previous unconditional ALTER ROLE would have failed this rerun.
        const client = await pool.connect();
        try {
          await client.query("BEGIN");
          await expect(
            client.query(`ALTER ROLE search_consumer_runtime SET statement_timeout = '60s'`),
          ).rejects.toMatchObject({ code: "42501" });
          await client.query("ROLLBACK");
        } finally {
          client.release();
        }
        // The full bootstrap (owner check, lock, schemas, tables, role SQL,
        // verify) converges as the NOCREATEROLE owner.
        await bootstrapOnce();
        expect(await claim()).toEqual(before);
      } finally {
        await operator.query(`ALTER ROLE ${pg.escapeIdentifier(owner)} CREATEROLE`);
        await operator.end();
      }
      const [{ restored }] = (
        await pool.query(`SELECT rolcreaterole AS restored FROM pg_roles WHERE rolname = current_user`)
      ).rows as { restored: boolean }[];
      expect(restored).toBe(true);
    },
    180_000,
  );

  test("the advisory lock names hashtextextended (typo fails 42883)", async () => {
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await bootstrapLock(asSql(client));
      await client.query("ROLLBACK");
    } finally {
      client.release();
    }
  }, 120_000);

  test("reserved role names are refused before any role lookup", async () => {
    const { role } = await files();
    for (const name of ["postgres", "pg_read_all_data"]) {
      const swapped = role.replace(
        "v_name text := 'search_consumer_runtime'",
        `v_name text := '${name}'`,
      );
      expect(swapped).not.toBe(role);
      await expect(pool.query(swapped)).rejects.toThrow("reserved role name");
    }
    const missing = await pool.query(`SELECT count(*)::int AS n FROM pg_roles WHERE rolname='search_consumer_runtime'`);
    expect(missing.rows[0]).toMatchObject({ n: 1 }); // the install test's role, untouched by refusals
  }, 120_000);

  test("assertRuntimeIdentity refuses the owner login", async () => {
    const client = await pool.connect();
    try {
      await expect(assertRuntimeIdentity(asSql(client))).rejects.toThrow("refusing to run as");
    } finally {
      client.release();
    }
  }, 120_000);

  test("ambient PGOPTIONS cannot smuggle GUCs into a pooled writer connection", async () => {
    // P1-a: node-pg resolves a missing pool `options` from PGOPTIONS. The
    // writer pools pin a non-empty options (mirroring owner-pg-config),
    // which shadows the environment. With a hostile role spoof set, the
    // connection still authenticates as the login. This is the critical
    // case on PG15, where no system_user signal exists to catch the spoof
    // any other way. Without the pin this fails at connect (the server
    // honors the spoofed role for a non-member login with 42501).
    const login = new URL(ownerUrl!).username;
    const saved = process.env.PGOPTIONS;
    try {
      process.env.PGOPTIONS = "-c role=search_consumer_runtime";
      const pinned = new pg.Pool({
        connectionString: ownerUrl,
        options: "-c idle_in_transaction_session_timeout=60000",
      });
      try {
        const me = await pinned.query(`SELECT session_user, current_user`);
        expect(me.rows[0]).toMatchObject({ session_user: login, current_user: login });
      } finally {
        await pinned.end();
      }
    } finally {
      if (saved === undefined) delete process.env.PGOPTIONS;
      else process.env.PGOPTIONS = saved;
    }
  }, 120_000);

  test("the identity gate refuses an owner login even with a PGOPTIONS role spoof", async () => {
    // The spoof reaches the session as current_user only (session_user
    // stays the login), so the both-names-must-match gate refuses. A
    // startup session_authorization cannot spoof at all: the server
    // clobbers it with the authenticated identity on every version probed.
    const saved = process.env.PGOPTIONS;
    try {
      process.env.PGOPTIONS = "-c role=search_consumer_runtime";
      const pinned = new pg.Pool({
        connectionString: ownerUrl,
        options: "-c idle_in_transaction_session_timeout=60000",
      });
      try {
        const client = await pinned.connect();
        try {
          await expect(assertRuntimeIdentity(asSql(client))).rejects.toThrow("foreign session_user");
        } finally {
          client.release();
        }
      } finally {
        await pinned.end();
      }
    } finally {
      if (saved === undefined) delete process.env.PGOPTIONS;
      else process.env.PGOPTIONS = saved;
    }
  }, 120_000);
});

describe.skipIf(!writerUrl)("self-host writer surface as the role on real Postgres", () => {
  let wpool: pg.Pool;
  let admin: pg.Pool;
  let writerRun: TenantRunner;

  /** Writer-side tenant transaction: the search tables are gated by the
   * tenant_only policies, so every writer write binds the GUCs first. */
  function tenantRunner(pool: pg.Pool): TenantRunner {
    return async (orgId, workspaceId, work) => {
      const c = await pool.connect();
      try {
        await c.query("BEGIN");
        await c.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
        try {
          const out = await work(asSql(c));
          await c.query("COMMIT");
          return out;
        } catch (error) {
          await c.query("ROLLBACK");
          throw error;
        }
      } finally {
        c.release();
      }
    };
  }

  beforeAll(async () => {
    wpool = new pg.Pool({ connectionString: writerUrl });
    admin = ownerPool();
    writerRun = tenantRunner(wpool);
    await admin.query(
      `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
       VALUES($1,'w','h','wlive','m','u',now(),now(),'s3','b','96bulls/pgtest/wlive.json','00000000-0000-0000-0000-000000000000')
       ON CONFLICT DO NOTHING`,
      [ORG],
    );
    await admin.query(
      `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,deleted_at)
       VALUES($1,'w','h','wdead','m','u',now(),now(),'s3','b','96bulls/pgtest/wdead.json','00000000-0000-0000-0000-000000000000',now())
       ON CONFLICT DO NOTHING`,
      [ORG],
    );
    await writerRun(ORG, "w", (tx) =>
      tx.query(
        `INSERT INTO search_index.projection_state(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at)
         VALUES($1,$2,'w','h','wdead','wdead',3,0,1,4,true,now()) ON CONFLICT DO NOTHING`,
        [BACKEND, ORG],
      ),
    );
    // Forced tenant_only RLS binds the owner too: the transcript seed goes
    // through the writer with the tenant GUCs, like every production write.
    await writerRun(ORG, "w", (tx) =>
      tx.query(
        `INSERT INTO search_index.transcript_events(org_id,workspace_id,ts_ms,session_id,source,machine_id,kind,event_id,type,user_id,actor_name,actor_role,subagent_id,project_id,task_title,task_ref,task_ref_id,tags,files_touched,tool_name,tool_status,delivery_record_id,content,content_bytes,content_prefix_folded,task_title_folded,fingerprint,version)
         VALUES($1,'w',1,'wdead','h','m','message','e1','user','u','user','r','','','t','ref','ref1','{}','{}','','','', 'x',1,'x','t','fp',1)
         ON CONFLICT DO NOTHING`,
        [ORG],
      ),
    );
  });

  afterAll(async () => {
    await wpool.end();
    await admin.query(`DELETE FROM sessions.session_index WHERE org_id=$1`, [ORG]);
    // Same forced-RLS owner-blindness as the owner block: bind the tenant
    // GUCs or the search-table DELETEs silently remove nothing.
    await admin.query(
      `BEGIN; SELECT set_config('bulls96_read.org_id','${ORG}',true),set_config('bulls96_read.workspace_id','w',true);
       DELETE FROM search_index.transcript_events WHERE org_id='${ORG}';
       DELETE FROM search_index.projection_state WHERE backend_id='${BACKEND}'; COMMIT`,
    ).catch(() => {});
    await admin.query(`DELETE FROM sessions.search_consumer_pending WHERE backend_id=$1`, [BACKEND]).catch(() => {});
    await admin.query(`DELETE FROM sessions.search_consumer_progress WHERE backend_id=$1`, [BACKEND]).catch(() => {});
    await admin.end();
  });

  test("writer sees seeded rows through RLS but checkOwner refuses it", async () => {
    const client = await wpool.connect();
    try {
      const seen = await client.query(`SELECT count(*)::int AS n FROM sessions.session_index WHERE org_id=$1`, [ORG]);
      expect(seen.rows[0].n).toBeGreaterThanOrEqual(2);
      await expect(assertRuntimeIdentity(asSeamedSql(client))).resolves.toBeUndefined();
      const refused = await bootstrapCheckOwner(asSql(client)).then(
        () => null,
        (e: unknown) => e as { code?: string; message?: string },
      );
      expect(refused?.code).toBe("42501");
      expect(refused?.message).toContain("does not own");
    } finally {
      client.release();
    }
  }, 120_000);

  test("pointer upsert and tombstone run as the role (trigger INSERT needs no extra grant)", async () => {
    const client = await wpool.connect();
    try {
      // A live pointer upsert fires sessions.session_directory_events_changed
      // as the writer: the trigger INSERTs the dirty marker, so this fails
      // 42501 without the event_pending INSERT grant.
      const payload = (revision: number, deletedAt: string | null) =>
        JSON.stringify([
          {
            org_id: ORG, workspace_id: "w", harness: "h", session_id: "wtrig", machine_id: "m",
            user_id: "u", created_at: new Date().toISOString(), last_activity_at: new Date().toISOString(),
            storage_provider: "s3", bucket: "b", manifest_key: "96bulls/pgtest/wtrig.json",
            trace_id: "00000000-0000-0000-0000-000000000000", revision, deleted_at: deletedAt,
          },
        ]);
      const live = await client.query(`SELECT applied FROM sessions.upsert_session_index($1::jsonb)`, [payload(1, null)]);
      expect(live.rows[0]).toMatchObject({ applied: true });
      const mark = await client.query(
        `SELECT dirty FROM sessions.session_directory_event_pending WHERE org_id=$1 AND source_session_id='wtrig'`,
        [ORG],
      );
      expect(mark.rows[0]).toMatchObject({ dirty: true });
      // Tombstone the same pointer: the trigger path fires again and the
      // pointer row carries deleted_at.
      const tombed = await client.query(`SELECT applied FROM sessions.upsert_session_index($1::jsonb)`, [payload(2, new Date().toISOString())]);
      expect(tombed.rows[0]).toMatchObject({ applied: true });
      const gone = await client.query(
        `SELECT deleted_at IS NOT NULL AS tombed FROM sessions.session_index WHERE org_id=$1 AND session_id='wtrig'`,
        [ORG],
      );
      expect(gone.rows[0]).toMatchObject({ tombed: true });
    } finally {
      client.release();
    }
  }, 120_000);

  test("a genuine writer login passes admission", async () => {
    // The BYPASSRLS negative runs in PGlite (only a BYPASSRLS role may flip
    // the attribute, which the CREATEROLE owner is not): here the genuine
    // writer login must pass with the pinned shape. The labelled seam answers
    // only the trust-NULL system_user; the backend usename is genuinely the
    // writer's.
    const client = await wpool.connect();
    try {
      await assertRuntimeIdentity(asSeamedSql(client));
    } finally {
      client.release();
    }
  }, 120_000);

  test("a superuser spoof behind SET SESSION AUTHORIZATION refuses at the backend identity", async () => {
    // A superuser's SET SESSION AUTHORIZATION leaves session_user and
    // current_user naming the writer, so only the backend usename signal
    // catches it — the new check the shared login assertion adds. A
    // dedicated client is used and closed: the spoofed identity would
    // otherwise leak into the pool.
    const probe = new pg.Client({ connectionString: ownerUrl });
    try {
      await probe.connect();
      const [{ rolsuper }] = (
        await probe.query(`SELECT rolsuper FROM pg_roles WHERE rolname = current_user`)
      ).rows as Array<{ rolsuper: boolean }>;
      if (!rolsuper) {
        // A non-superuser cannot spoof at all: the server refuses first.
        await expect(probe.query(`SET SESSION AUTHORIZATION search_consumer_runtime`)).rejects.toMatchObject({
          code: "42501",
        });
        return;
      }
      await probe.query(`SET SESSION AUTHORIZATION search_consumer_runtime`);
      const me = (await probe.query(`SELECT session_user AS s, current_user AS c`)).rows[0] as {
        s: string;
        c: string;
      };
      expect(me).toMatchObject({ s: "search_consumer_runtime", c: "search_consumer_runtime" });
      const client = probe as unknown as pg.PoolClient;
      await expect(assertRuntimeIdentity(asSeamedSql(client))).rejects.toThrow(
        "foreign authenticated backend identity",
      );
    } finally {
      await probe.end();
    }
  }, 120_000);

  test("tombstone retire runs as the role and converges", async () => {
    const client = await wpool.connect();
    try {
      const db = asSql(client);
      // Erase wdead the way indexSearchScope does, then the backstop retires
      // the residue itself: nothing re-sent, state row gone. The search
      // writes bind the tenant GUCs; the backstop's tenant enumeration runs
      // on the plain writer connection (sessions writer policy, no GUCs).
      await writerRun(ORG, "w", (tx) =>
        tx.query(`DELETE FROM search_index.transcript_events WHERE org_id=$1 AND session_id='wdead'`, [ORG]),
      );
      await writerRun(ORG, "w", (tx) =>
        tx.query(
          `INSERT INTO search_index.projection_state(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at)
           VALUES($1,$2,'w','h','wdead','wdead',3,0,1,0,true,now())
           ON CONFLICT(backend_id,org_id,workspace_id,source,session_id) DO UPDATE SET row_count=0, complete=true`,
          [BACKEND, ORG],
        ),
      );
      const sent: string[] = [];
      const out = await reconcileTombstonedScopes(db, writerRun, BACKEND, "96bulls/pgtest", 100, async (b) => {
        sent.push(b);
      });
      expect(out).toMatchObject({ tombstoned: 0, overflow: false });
      expect(sent).toHaveLength(0);
      const left = await writerRun(ORG, "w", (tx) =>
        tx.query<{ n: number }>(`SELECT count(*)::int AS n FROM search_index.projection_state WHERE backend_id=$1 AND session_id='wdead'`, [BACKEND]),
      );
      expect(left.rows[0]).toMatchObject({ n: 0 });
    } finally {
      client.release();
    }
  }, 120_000);

  test("scopes left by the search budget are stored, loaded and gated as the role", async () => {
    const client = await wpool.connect();
    try {
      const db = asSql(client);
      const at = new Date("2026-11-01T12:00:00Z");
      const left = [[{ key: "96bulls/pgtest/b1", etag: "e1" }, { key: "96bulls/pgtest/b2" }], [{ key: "96bulls/pgtest/a", version: "v1" }]];
      await storeDeferred(db, BACKEND, left, at);
      await storeDeferred(db, BACKEND, [[{ key: "96bulls/pgtest/a", version: "v2" }], [{ key: "96bulls/pgtest/b1" }]], new Date(at.getTime() + 60_000));
      const later = new Date(at.getTime() + 120_000);
      expect((await loadPendingDue(db, BACKEND, 10, later, 10)).map((r) => [r.manifestKey, r.manifestEtag, r.manifestVersion, r.attempts])).toEqual([
        ["96bulls/pgtest/b1", "e1", null, 0], ["96bulls/pgtest/b2", null, null, 0], ["96bulls/pgtest/a", null, "v2", 0]]);
      expect((await loadPendingDue(db, BACKEND, 10, later, 1)).map((r) => r.manifestKey)).toEqual(["96bulls/pgtest/b1", "96bulls/pgtest/b2"]);
      expect((await loadPendingWaiting(db, BACKEND)).size).toBe(3);
      // A complete pass of a scope settles its waiting rows, and only those.
      await storeDeferred(db, BACKEND, [[{ key: "96bulls/pgtest/wlive.json" }]], at);
      await settleWaiting(db, BACKEND, [{ orgId: ORG, workspaceId: "w", harness: "h", sessionId: "wlive" }]);
      expect((await loadPendingWaiting(db, BACKEND)).size).toBe(3);
      await deletePending(db, BACKEND, left.flat().map((r) => r.key));
    } finally {
      client.release();
    }
  }, 120_000);

  test("writer executes exactly the reviewed composed-path functions, nothing else in sessions", async () => {
    // The closed call-graph of the production tick (pointer upsert through
    // the publication-authority retry, directory projection, repo catalog).
    // Reachability, precisely: eight fail 42501 in the composed e2e below
    // (pointer upsert + projection with the seed shapes); lock_repo_catalog,
    // resolve_repo and repo_live are reached only by a direct upsert
    // carrying git fields (the e2e seeds carry none, so resolve_repo
    // returns before the catalog lock); session_publication_is_managed is
    // reachable by code path only (srv_ machine prefix, pointer.ts).
    // session_directory_project_text (045030) is reached by no statement:
    // the partial expression index session_directory_tenant_project_text_trgm_idx
    // evaluates it as the writing role on every directory write that
    // carries a project id, project key or repository (proved below).
    // The optional operator wrapper is a narrow definer capability (050020), used only
    // with fence enforcement. Bootstrap must restore it even after role recreation.
    // index.ts selects the namespace-qualified Azure upsert (174327), or its
    // fenced operator wrapper, when the reader supplies an Azure namespace.
    // Both signatures are explicitly granted to this role by that migration
    // and the function-ACL manifest; the generic Azure upsert remains an invoker.
    // The static closure in the merge notes proves no other sessions
    // function is reachable.
    const fns = await wpool.query<{ fn: string }>(
      `SELECT p.oid::regprocedure::text AS fn FROM pg_proc p
       WHERE p.pronamespace = to_regnamespace('sessions')
         AND has_function_privilege('search_consumer_runtime', p.oid, 'EXECUTE')
       ORDER BY 1`,
    );
    // regprocedure punctuation sorts differently under C and locale collations.
    // Compare the same exact signatures in one deterministic order.
    expect(fns.rows.map((r) => r.fn).sort()).toEqual([
      "sessions.applied_repo_evidence(jsonb,jsonb)",
      "sessions.canonical_remote(text)",
      "sessions.clean_root_commit(text)",
      "sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text)",
      "sessions.ingest_operator_runtime_upsert(jsonb,text,text)",
      "sessions.legacy_remote(text)",
      "sessions.lock_repo_catalog(text)",
      "sessions.repo_live(text,uuid)",
      "sessions.resolve_repo(text,text,text,timestamp with time zone)",
      "sessions.session_directory_project_text(text,text,text)",
      "sessions.session_directory_search_text(text,text,text,text,text,text,text,text)",
      "sessions.session_index_batch(jsonb)",
      "sessions.session_publication_is_managed(text,text,text,text,text)",
      "sessions.session_publication_lock(jsonb)",
      "sessions.upsert_session_index_azure(jsonb,text)",
      "sessions.upsert_session_index(jsonb)",
    ].sort());
  }, 120_000);

  test("function ACL drift is zero: consumer grants are manifest-authorized", async () => {
    // The original 043900 grants, 045030 project-text grant, 050020 operator
    // wrapper and two 174327 Azure entrypoints are manifest-authorized.
    // The preview must report no extra writer grant outside that manifest.
    // Missing is not pinned for a non-runtime role (the migrator installs
    // runtime grants itself); the exact installed set is pinned above.
    const client = await admin.connect();
    try {
      const preview = await sessionsFunctionAclPreview(asSql(client), "search_consumer_runtime", true);
      expect(preview.function_acl_drift_extra).toEqual([]);
    } finally {
      client.release();
    }
  }, 120_000);

  test("directory writes carrying project fields need the project-text EXECUTE (045030): success, then revoke, 42501", async () => {
    // The partial expression index session_directory_tenant_project_text_trgm_idx
    // (20261101050000) calls sessions.session_directory_project_text, and
    // PostgreSQL evaluates index expressions as the role doing the INSERT or
    // UPDATE. Every live directory row with a project id, project key or
    // repository therefore needs the writer's EXECUTE: the projector INSERT
    // (session-directory-projector.ts:98) and its ON CONFLICT UPDATE, and the
    // catalog UPDATE that sets project_key. Rows without those fields miss
    // the index predicate, which is why the plain seeds above never hit it.
    const adminClient = await admin.connect();
    const sessions = ["wproj", "wproj2"];
    const keyOf = (sessionId: string) => ({ orgId: ORG, workspaceId: "w", harness: "h", sessionId });
    const catalogWith = (projectKey: string): DirectoryCatalog => ({
      models: [], agentNames: [], projectKey, projectKeyMethod: "git_remote",
      projectId: null, gitRepo: null, gitBranch: null, initialCommit: null,
      originator: null, agentVersion: null, relationships: [],
    });
    const seed = (sessionId: string, projectId: string) =>
      adminClient.query(
        `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,project_id,git_repo)
         VALUES($1,'w','h',$2,'m','u',now(),now(),'s3','b',$3,'00000000-0000-0000-0000-000000000000',$4,'https://github.com/acme/widget')
         ON CONFLICT (org_id,workspace_id,harness,session_id,machine_id) DO UPDATE SET project_id = excluded.project_id`,
        [ORG, sessionId, `96bulls/pgtest/${sessionId}.json`, projectId],
      );
    const epochOf = async (sessionId: string) =>
      (await writerRun(ORG, "w", (tx) =>
        tx.query<{ e: string }>(
          `SELECT event_projection_epoch::text AS e FROM sessions.session_directory WHERE org_id=$1 AND session_id=$2`,
          [ORG, sessionId],
        ),
      )).rows[0]!.e;
    const refusal = (p: Promise<unknown>) =>
      p.then(
        () => null,
        (error: { code?: unknown; message?: unknown }) => error,
      );
    try {
      // Success as the writer: INSERT, catalog UPDATE (project_key), and the
      // projector's ON CONFLICT UPDATE with a changed project id.
      await seed("wproj", "proj-1");
      await expect(writerRun(ORG, "w", (tx) => projectSessionDirectory(tx, keyOf("wproj"))))
        .resolves.toMatchObject({ projected: true });
      const firstEpoch = await epochOf("wproj");
      await expect(
        writerRun(ORG, "w", (tx) =>
          writeDirectoryCatalog(tx, keyOf("wproj"), catalogWith("github.com/acme/widget"), { expectedEpoch: firstEpoch })),
      ).resolves.toMatchObject({ written: true });
      await seed("wproj", "proj-2");
      await expect(writerRun(ORG, "w", (tx) => projectSessionDirectory(tx, keyOf("wproj"))))
        .resolves.toMatchObject({ projected: true });
      const row = await writerRun(ORG, "w", (tx) =>
        tx.query(
          `SELECT project_id, project_key, git_repo FROM sessions.session_directory WHERE org_id=$1 AND session_id='wproj'`,
          [ORG],
        ),
      );
      expect(row.rows[0]).toMatchObject({
        project_id: "proj-2",
        project_key: "github.com/acme/widget",
        git_repo: "https://github.com/acme/widget",
      });

      // Without the grant the same writes fail 42501 naming the function.
      await adminClient.query(
        `REVOKE EXECUTE ON FUNCTION sessions.session_directory_project_text(text, text, text) FROM search_consumer_runtime`,
      );
      try {
        await seed("wproj2", "proj-9");
        const inserted = await refusal(writerRun(ORG, "w", (tx) => projectSessionDirectory(tx, keyOf("wproj2"))));
        expect(inserted).toMatchObject({ code: "42501" });
        expect(String(inserted?.message ?? "")).toContain("session_directory_project_text");
        await seed("wproj", "proj-3");
        const upserted = await refusal(writerRun(ORG, "w", (tx) => projectSessionDirectory(tx, keyOf("wproj"))));
        expect(upserted).toMatchObject({ code: "42501" });
        expect(String(upserted?.message ?? "")).toContain("session_directory_project_text");
        const epoch = await epochOf("wproj");
        const updated = await refusal(
          writerRun(ORG, "w", (tx) =>
            writeDirectoryCatalog(tx, keyOf("wproj"), catalogWith("github.com/acme/gadget"), { expectedEpoch: epoch })),
        );
        expect(updated).toMatchObject({ code: "42501" });
        expect(String(updated?.message ?? "")).toContain("session_directory_project_text");
      } finally {
        await adminClient.query(
          `GRANT EXECUTE ON FUNCTION sessions.session_directory_project_text(text, text, text) TO search_consumer_runtime`,
        );
      }
      // Restored: the refused insert now lands.
      await expect(writerRun(ORG, "w", (tx) => projectSessionDirectory(tx, keyOf("wproj2"))))
        .resolves.toMatchObject({ projected: true });
    } finally {
      for (const sessionId of sessions) {
        await adminClient.query(`DELETE FROM sessions.session_directory WHERE org_id=$1 AND session_id=$2`, [ORG, sessionId]).catch(() => {});
        await adminClient.query(`DELETE FROM sessions.session_directory_event_pending WHERE org_id=$1 AND source_session_id=$2`, [ORG, sessionId]).catch(() => {});
        await adminClient.query(`DELETE FROM sessions.session_index WHERE org_id=$1 AND session_id=$2`, [ORG, sessionId]).catch(() => {});
      }
      adminClient.release();
    }
  }, 180_000);

  test("exact committed grant set, no TRUNCATE, nothing unlisted", async () => {
    const grants = await wpool.query(
      `SELECT c.oid::regclass::text AS obj, a.privilege_type AS priv
       FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace,
            aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
       WHERE n.nspname IN ('sessions','search_index') AND r.rolname='search_consumer_runtime'
       ORDER BY 1,2`,
    );
    const pairs = grants.rows.map((r: { obj: string; priv: string }) => `${r.obj} ${r.priv}`).sort();
    expect(pairs).not.toContainEqual(expect.stringContaining("TRUNCATE"));
    // The full evidence set is pinned: any added or missing grant fails here.
    expect(pairs).toEqual([
      "search_index.projection_state DELETE",
      "search_index.projection_state INSERT",
      "search_index.projection_state SELECT",
      "search_index.projection_state UPDATE",
      "search_index.transcript_events DELETE",
      "search_index.transcript_events INSERT",
      "search_index.transcript_events SELECT",
      "search_index.transcript_events UPDATE",
      "sessions.__96bulls_migrations SELECT",
      "sessions.__96bulls_role_validation SELECT",
      "sessions.pipeline_jobs INSERT",
      "sessions.repo_names INSERT",
      "sessions.repo_names SELECT",
      "sessions.repo_names UPDATE",
      "sessions.repos INSERT",
      "sessions.repos SELECT",
      "sessions.repos UPDATE",
      "sessions.search_consumer_pending DELETE",
      "sessions.search_consumer_pending INSERT",
      "sessions.search_consumer_pending SELECT",
      "sessions.search_consumer_pending UPDATE",
      "sessions.search_consumer_progress INSERT",
      "sessions.search_consumer_progress SELECT",
      "sessions.search_consumer_progress UPDATE",
      "sessions.session_briefs SELECT",
      "sessions.session_directory DELETE",
      "sessions.session_directory INSERT",
      "sessions.session_directory SELECT",
      "sessions.session_directory UPDATE",
      "sessions.session_directory_agents DELETE",
      "sessions.session_directory_agents INSERT",
      "sessions.session_directory_agents SELECT",
      "sessions.session_directory_agents UPDATE",
      "sessions.session_directory_event_pending INSERT",
      "sessions.session_directory_event_pending SELECT",
      "sessions.session_directory_event_pending UPDATE",
      "sessions.session_directory_event_times DELETE",
      "sessions.session_directory_event_times INSERT",
      "sessions.session_directory_event_times SELECT",
      "sessions.session_directory_machines DELETE",
      "sessions.session_directory_machines INSERT",
      "sessions.session_directory_machines SELECT",
      "sessions.session_directory_machines UPDATE",
      "sessions.session_directory_relationships DELETE",
      "sessions.session_directory_relationships INSERT",
      "sessions.session_directory_relationships SELECT",
      "sessions.session_directory_relationships UPDATE",
      "sessions.session_directory_resurrection_fences SELECT",
      "sessions.session_directory_users DELETE",
      "sessions.session_directory_users INSERT",
      "sessions.session_directory_users SELECT",
      "sessions.session_directory_users UPDATE",
      "sessions.session_index DELETE",
      "sessions.session_index INSERT",
      "sessions.session_index SELECT",
      "sessions.session_index UPDATE",
      "sessions.session_index_ext INSERT",
      "sessions.session_index_ext SELECT",
      "sessions.session_index_ext UPDATE",
    ]);
  }, 120_000);

  test("each search-sessions table grant is load-bearing: revoke, exercise the production path, 42501", async () => {
    // H1: the four table grants are accepted only with a code path and a
    // live refusal. Each block revokes one grant, runs the smallest
    // production-path operation that touches it as the writer, and expects
    // 42501 naming the table; the grant is restored in the same block so
    // the later tests (and the e2e) converge. Residue from the successful
    // projection is deleted at the end so the e2e's staleness assertions
    // stay exact.
    const adminClient = await admin.connect();
    const w = await wpool.connect();
    const key = { orgId: ORG, workspaceId: "w", harness: "h", sessionId: "wgrant" };
    const catalog: DirectoryCatalog = {
      models: [], agentNames: [], projectKey: null, projectKeyMethod: null,
      projectId: null, gitRepo: null, gitBranch: null, initialCommit: null,
      originator: null, agentVersion: null, relationships: [],
    };
    try {
      // Seed a live pointer, then project it so a directory row exists for
      // the catalog writes below.
      await adminClient.query(
        `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
         VALUES($1,'w','h','wgrant','m','u',now(),now(),'s3','b','96bulls/pgtest/wgrant.json','00000000-0000-0000-0000-000000000000')
         ON CONFLICT DO NOTHING`,
        [ORG],
      );
      await writerRun(ORG, "w", (tx) => projectSessionDirectory(tx, key));
      const epoch = await writerRun(ORG, "w", (tx) =>
        tx.query<{ e: string }>(
          `SELECT event_projection_epoch::text AS e FROM sessions.session_directory WHERE org_id=$1 AND session_id='wgrant'`,
          [ORG],
        ),
      );
      // pipeline_jobs INSERT: the publication-authority retry queues fanout
      // on the writer's own transaction (hoopdb/index.ts authority path), so
      // the exact statement that path issues is exercised here.
      await adminClient.query(`REVOKE INSERT ON sessions.pipeline_jobs FROM search_consumer_runtime`);
      try {
        const raw = await wpool.connect();
        try {
          await raw.query("BEGIN");
          const msg = { v: 1, stage: "object-landed", workKey: "grant-proof",
            ctx: { traceId: crypto.randomUUID(), orgId: ORG, workspaceId: "w", sessionId: "x", machineId: "m" }, payload: {} } as StageMessage;
          const refused = await postgresPipelineQueue(asSql(raw)).send(msg).then(
            () => null,
            (error: { code?: unknown; message?: unknown }) => error,
          );
          expect(refused).toMatchObject({ code: "42501" });
          expect(String(refused?.message ?? "")).toContain("pipeline_jobs");
          await raw.query("ROLLBACK");
        } finally {
          raw.release();
        }
      } finally {
        await adminClient.query(`GRANT INSERT ON sessions.pipeline_jobs TO search_consumer_runtime`);
      }
      // resurrection_fences SELECT: every directory projection evaluates the
      // resurrection gate (session-directory-projector.ts).
      await adminClient.query(`REVOKE SELECT ON sessions.session_directory_resurrection_fences FROM search_consumer_runtime`);
      try {
        const refused = await writerRun(ORG, "w", (tx) => projectSessionDirectory(tx, key)).then(
          () => null,
          (error: { code?: unknown; message?: unknown }) => error,
        );
        expect(refused).toMatchObject({ code: "42501" });
        expect(String(refused?.message ?? "")).toContain("resurrection_fences");
      } finally {
        await adminClient.query(`GRANT SELECT ON sessions.session_directory_resurrection_fences TO search_consumer_runtime`);
      }
      // agents + relationships RW: the catalog write diffs existing edges
      // after a pointer write (session-directory-catalog.ts via the search
      // write path).
      await adminClient.query(`REVOKE ALL ON sessions.session_directory_agents FROM search_consumer_runtime`);
      try {
        const refused = await writerRun(ORG, "w", (tx) =>
          writeDirectoryCatalog(tx, key, catalog, { expectedEpoch: epoch.rows[0]!.e }),
        ).then(
          () => null,
          (error: { code?: unknown; message?: unknown }) => error,
        );
        expect(refused).toMatchObject({ code: "42501" });
        expect(String(refused?.message ?? "")).toContain("session_directory_agents");
      } finally {
        await adminClient.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON sessions.session_directory_agents TO search_consumer_runtime`);
      }
      await adminClient.query(`REVOKE ALL ON sessions.session_directory_relationships FROM search_consumer_runtime`);
      try {
        const refused = await writerRun(ORG, "w", (tx) =>
          writeDirectoryCatalog(tx, key, catalog, { expectedEpoch: epoch.rows[0]!.e }),
        ).then(
          () => null,
          (error: { code?: unknown; message?: unknown }) => error,
        );
        expect(refused).toMatchObject({ code: "42501" });
        expect(String(refused?.message ?? "")).toContain("session_directory_relationships");
      } finally {
        await adminClient.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON sessions.session_directory_relationships TO search_consumer_runtime`);
      }
    } finally {
      await adminClient.query(`DELETE FROM sessions.session_directory_agents WHERE org_id=$1 AND session_id='wgrant'`, [ORG]).catch(() => {});
      await adminClient.query(`DELETE FROM sessions.session_directory_relationships WHERE org_id=$1 AND session_id='wgrant'`, [ORG]).catch(() => {});
      await adminClient.query(`DELETE FROM sessions.session_directory WHERE org_id=$1 AND session_id='wgrant'`, [ORG]).catch(() => {});
      await adminClient.query(`DELETE FROM sessions.session_index WHERE org_id=$1 AND session_id='wgrant'`, [ORG]).catch(() => {});
      w.release();
      adminClient.release();
    }
  }, 180_000);

  test("the serve-time gate activates on the composed bootstrap with no staging", async () => {
    // P1-a activation: the composed ensureSchema provisions exactly
    // tenant_only with forced RLS on both search tables, so the gate the
    // service runs at startup passes here with nothing staged. The writer
    // reads its own gate catalogs through its table grants. (The owner
    // block's bootstrap already ran: this block logs in as its product.)
    const client = await wpool.connect();
    try {
      await assertSearchTenantGate(asSql(client));
    } finally {
      client.release();
    }
  }, 120_000);

  /** The service's own composition over the writer pool and this store, as serve() builds it. */
  async function composedWriter(store: ObjectStore) {
    // Serve-identical composition on the writer pool: the ledgered writer
    // binding, the pass-scoped writer SQL, and the writer's own tenant
    // runner (every tenant statement binds the GUCs as the runtime role).
    const wdb: HoopDb = {
      pool: wpool,
      query: async (text, params) => ({ rows: (await wpool.query(text, params as never[])).rows as Record<string, unknown>[] }),
      end: async () => {},
    };
    const writerSql = writerTransactionSql(wpool);
    const tenantRunner = writerTenantRunner(wdb);
    const binding = composeSearchService(
      writerComposition(BACKEND, 0),
      { env: { SEARCH_INDEX_BACKEND: "postgres", SEARCH_INDEX_POSTGRES_BACKEND_ID: BACKEND }, sql: writerSql.sql, secrets: {} },
      "writer",
      tenantRunner,
    );
    const expected = await expectedSchema();
    // The operator step the lock requires: the worker bootstrap marked
    // pass at this generation (runbooks/session-directory-search-worker-bootstrap.md).
    // Without it every pointer lock fails "generation not ready", in
    // production exactly as here.
    await admin.query(
      `INSERT INTO sessions.__96bulls_role_validation(name, generation, status) VALUES ('session_directory_search_worker', $1, 'pass')
       ON CONFLICT (name) DO UPDATE SET generation = EXCLUDED.generation, status = 'pass', updated_at = now()`,
      [expected.generation],
    );
    const reader = objectStoreManifestReader(store, { provider: "s3", bucket: "b" });
    const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
    const pointer: PointerDeps = {
      db: wdb,
      lock: ((scope: SessionScope, work: () => Promise<never>) =>
        transaction(wdb, async (tx) => {
          await tx.query("SET LOCAL lock_timeout = '30s'");
          await tx.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [scopeLockKey(scope)]);
          return work();
        })) as ScopeLock,
      reader,
      exists: async (k) => (await store.head(objectKey(k))) !== undefined,
      orgs: prefixOrgResolver,
      allowPrefix: (prefix, orgId) => prefixAllowed(bindings, prefix, orgId),
      fanout: droppedFanout,
      publication: {
        schemaGeneration: expected.generation,
        transact: (work) =>
          inTransaction(wdb, async (tx) => {
            await tx.query("SET LOCAL statement_timeout='5s';SET LOCAL lock_timeout='1s'");
            return work(tx);
          }),
      },
    };
    const search: SearchIndexDeps = {
      transact: (work) => transaction(wdb, (tx) => writerSql.run(tx, () => work(tx))),
      reader,
      store,
      adapter: binding,
      prefixFor: (orgId) => `96bulls/${orgId}`,
    };
    return { wdb, tenantRunner, binding, pointer, search };
  }

  /** One session's chunk and manifest; returns the manifest key. `sessionId`: the original id in the manifest, when the key holds its stored form. */
  async function putSession(store: ObjectStore, location: SessionLocation, stream: RelayhistoryStreamRecord[], at: string, revision = 1, sessionId = location.sessionId): Promise<string> {
    const source = new TextEncoder().encode(`${stream.map((r) => JSON.stringify(r)).join("\n")}\n`);
    const stored = new Uint8Array(zstdCompressSync(source));
    const sha = await sha256Hex(source);
    const chunk: ChunkEntry = {
      seq: 0, epoch: 0, start_offset: 0, bytes: source.byteLength, stored_bytes: stored.byteLength,
      sha256: sha, sha256_8: sha.slice(0, 8), stored_sha256: await sha256Hex(stored),
      stored_raw_bytes: source.byteLength, raw_sha256: sha, compression: "zstd", records: stream.length,
    };
    await store.put(rawChunkKey(location, chunk.seq, 0, sha, "ndjson"), stored, {});
    const manifest: ManifestV1 = {
      schema_v: 1, layout: "v1", trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18", revision,
      created_at: at, updated_at: at,
      session: { workspace_id: location.workspaceId, machine_id: location.machineId, harness: location.harness, session_id: location.sessionId, started_at: at },
      writer: { delivery_instance_id: "m", plugin_version: "test" },
      raw: {
        owner: "m", state: "open", updated_at: at, format: "ndjson", compression: "zstd",
        scrub: { ruleset: "relayhistory-scrub", version: 1 }, chunk_count: 1,
        raw_bytes: chunk.bytes, stored_bytes: chunk.stored_bytes, content_sha256: await computeContentSha256([chunk]),
        epoch: 0, epochs: [{ epoch: 0, opened_at: at, reason: "initial", first_seq: chunk.seq, opened_by: "m" }],
        next_offset: source.byteLength, chunks: [chunk],
      },
      extensions: { "96bulls": { user_id: "u", ...(sessionId === location.sessionId ? {} : { canonical_session_id: sessionId }) } },
    } as ManifestV1;
    const key = manifestKey(location);
    await store.put(objectKey(key), new TextEncoder().encode(JSON.stringify(manifest)), { contentType: "application/json" });

    return key;
  }

  test("composed writer e2e: a reconcile body through processBatch lands the projection", async () => {
    // This test runs LAST in the file (bun runs in file order): the sibling
    // seeds (wlive/wdead) have already served the tests that need them, so
    // their session state is cleared here to give the tick a pristine
    // database. complete:true below is then genuine, not masked by harness
    // dirt. If a later test needs the seeds, move this test after it.
    await admin.query(`DELETE FROM sessions.session_index WHERE org_id=$1 AND session_id IN ('wlive','wdead')`, [ORG]);
    await admin.query(`DELETE FROM search_index.projection_state WHERE backend_id=$1 AND session_id IN ('wlive','wdead')`, [BACKEND]);
    // The object-store driver is orthogonal (pipeline.test.ts proves the
    // same indexSearchScope driver-independent on a file store); the
    // composed Postgres path is what's under proof here.
    const root = await mkdtemp(join(tmpdir(), "96bulls-consumer-e2e-"));
    try {
      const store: ObjectStore = createFsStore({ root });
      const location: SessionLocation = {
        prefix: "96bulls/pgtest", workspaceId: "w", machineId: "m", harness: "h", sessionId: "we2e", startDate: "2026-11-02",
      };
      const at = "2026-11-02T10:00:00.000Z";
      const stream: RelayhistoryStreamRecord[] = [
        {
          kind: "session_event", origin_id: "desktop-origin", record_id: "e1", revision: "1",
          operation: "upsert", received_at: at, payload: { ts_ms: Date.parse("2026-11-02T10:00:01Z"), text: "first", role: "assistant" },
        },
        {
          kind: "session_event", origin_id: "desktop-origin", record_id: "e2", revision: "1",
          operation: "upsert", received_at: at, payload: { ts_ms: Date.parse("2026-11-02T10:00:02Z"), text: "second", role: "assistant" },
        },
      ];
      const key = await putSession(store, location, stream, at);
      const { wdb, tenantRunner, binding, pointer, search } = await composedWriter(store);
      const bodies: string[] = [];
      const io = {
        reconcile: async (send: (body: string) => Promise<void>) => {
          const body = JSON.stringify({ reconcile: { key, etag: "e1" } });
          bodies.push(body);
          await send(body);
          return { enqueued: 1, complete: true };
        },
        checkFreshness: async (send: (body: string) => Promise<void>) => {
          const collected = await collectFreshnessSend(
            wdb, BACKEND, "96bulls",
            (tenant, after) => binding.state.partials(tenant, { limit: 1000, ...(after === undefined ? {} : { after }) }),
            tenantRunner, MAX_PENDING_ROWS, new Set<string>(), send,
          );
          return { stale: collected.stale, tombstoned: collected.tombstoned, overflow: collected.overflow };
        },
        dedupe: makeDedupe(wdb, BACKEND),
        consume: (records: { messageId: string; body: string }[]) =>
          processBatch(records, { pointer, search, requeue: async () => {} }),
        pending: [] as string[],
        requeued: [] as string[],
        now: () => new Date(),
      };
      const summary = await runConsumerTick(io, new Date());
      expect(summary.failedKeys).toEqual([]);
      // The harness siblings (wlive/wdead) ride the same freshness send and
      // are ignored (legacy keys); the e2e key must be among the consumed.
      expect(summary.consumedKeys).toContain(key);
      expect(summary).toMatchObject({ failed: 0, requeued: 0, pending: 0, stale: 0, tombstoned: 0, complete: true });
      // The pointer landed, both transcript rows landed in the writer's
      // tenant, and the projection recorded complete.
      const ptr = await admin.query(`SELECT manifest_key FROM sessions.session_index WHERE org_id=$1 AND session_id='we2e'`, [ORG]);
      expect(ptr.rows[0]).toMatchObject({ manifest_key: key });
      const seen = await writerRun(ORG, "w", (tx) =>
        tx.query(`SELECT count(*)::int AS n FROM search_index.transcript_events WHERE session_id='we2e'`),
      );
      expect(seen.rows[0]).toMatchObject({ n: 2 });
      const proj = await writerRun(ORG, "w", (tx) =>
        tx.query(`SELECT complete FROM search_index.projection_state WHERE backend_id=$1 AND session_id='we2e'`, [BACKEND]),
      );
      expect(proj.rows[0]).toMatchObject({ complete: true });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 300_000);

  test("the service tick e2e: a new session, an update to an old one, and an erasure, with real passes as the role", async () => {
    const root = await mkdtemp(join(tmpdir(), "96bulls-consumer-tick-"));
    try {
      const store = createFsStore({ root });
      const { wdb, tenantRunner, binding, pointer, search } = await composedWriter(store);
      const event = (id: string, at: string): RelayhistoryStreamRecord => ({
        kind: "session_event", origin_id: "desktop-origin", record_id: id, revision: "1", operation: "upsert", received_at: at,
        payload: { ts_ms: Date.parse(at), text: `text ${id}`, role: "assistant" },
      });
      const loc = (sessionId: string, startDate: string): SessionLocation => ({ prefix: "96bulls/pgtest", workspaceId: "w", machineId: "m", harness: "h", sessionId, startDate });
      const today = new Date().toISOString(), old = "2026-06-01T10:00:00.000Z";
      const events = async (session: string) => Number((await writerRun(ORG, "w", (tx) =>
        tx.query<{ n: number }>("SELECT count(*)::int AS n FROM search_index.transcript_events WHERE session_id=$1", [session]))).rows[0]!.n);
      // The ingest's own state, ahead of every session in key order.
      for (let i = 0; i < 50; i++) await store.put(objectKey(`96bulls/.admission-inbox/pgtest/r=${i}.json`), new Uint8Array([1]), {});
      const oldKey = await putSession(store, loc("tick-old", "2026-06-01"), [event("o1", old)], old);
      const tick = createServiceTick({
        db: wdb, config: { backendId: BACKEND, keyPrefix: "96bulls", lookbackMinutes: 30, everyMinutes: 5, searchBackend: "postgres" },
        store: store as FolderStore, pointer, search, tenantRunner,
        partials: (tenant, after) => binding.state.partials(tenant, { limit: 1000, ...(after === undefined ? {} : { after }) }),
      });
      // The e2e before this one left a pointer whose file is gone; the first tick tombstones and erases it.
      await tick();
      expect(await events("we2e")).toBe(0);
      expect(await events("tick-old")).toBe(1);
      expect(await tick()).toMatchObject({ collected: 0, complete: true });

      await putSession(store, loc("tick-new", today.slice(0, 10)), [event("n1", today)], today);
      await putSession(store, loc("tick-old", "2026-06-01"), [event("o1", old), event("o2", old)], old, 2);
      const found = await tick();
      expect(found).toMatchObject({ failed: 0, listingComplete: true });
      expect(found.consumedKeys.length).toBe(2);
      expect(await events("tick-new")).toBe(1);
      expect(await events("tick-old")).toBe(2);

      await store.delete(objectKey(oldKey));
      await tick();
      expect(await events("tick-old")).toBe(0);
      expect(await tick()).toMatchObject({ collected: 0, complete: true });
      expect((await admin.query("SELECT 1 FROM sessions.search_consumer_pending WHERE backend_id=$1", [BACKEND])).rows.length).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 300_000);

  test("the service tick e2e: a session with its original id on one machine and the stored form on another, all stale", async () => {
    const root = await mkdtemp(join(tmpdir(), "96bulls-consumer-mixed-"));
    try {
      const store = createFsStore({ root });
      const { wdb, tenantRunner, binding, pointer, search } = await composedWriter(store);
      const at = "2026-06-01T10:00:00.000Z";
      const event = (id: string): RelayhistoryStreamRecord => ({
        kind: "session_event", origin_id: `origin-${id}`, record_id: id, revision: "1", operation: "upsert", received_at: at,
        payload: { ts_ms: Date.parse(at), text: `text ${id}`, role: "assistant" },
      });
      const loc = (sessionId: string, machineId: string): SessionLocation => ({ prefix: "96bulls/pgtest", workspaceId: "w", machineId, harness: "h", sessionId, startDate: "2026-06-01" });
      await putSession(store, loc("mixed_x", "m1"), [event("a")], at, 1, "mixed/x");
      await putSession(store, loc("mixed_x", "m2"), [event("b")], at);
      const tick = createServiceTick({
        db: wdb, config: { backendId: BACKEND, keyPrefix: "96bulls", lookbackMinutes: 30, everyMinutes: 5, searchBackend: "postgres" },
        store: store as FolderStore, pointer, search, tenantRunner,
        partials: (tenant, after) => binding.state.partials(tenant, { limit: 1000, ...(after === undefined ? {} : { after }) }),
      });
      await tick();
      const forms = (await admin.query("SELECT coalesce(canonical_session_id,session_id) AS id FROM sessions.session_index WHERE session_id='mixed_x' AND deleted_at IS NULL ORDER BY 1")).rows.map((r) => r.id);
      expect(forms).toEqual(["mixed/x", "mixed_x"]);
      // As after a full re-index: every session owes a pass, this one under both ids.
      await writerRun(ORG, "w", (tx) => tx.query("DELETE FROM search_index.projection_state WHERE backend_id=$1", [BACKEND]));
      expect((await binding.state.partials({ orgId: ORG, workspaceId: "w" }, { limit: 100 })).sessions).toEqual(expect.arrayContaining(["mixed/x", "mixed_x"]));
      await putSession(store, loc("beside", "m1"), [event("c")], at);
      for (let i = 0; i < 3; i++) expect(await tick()).toMatchObject({ failed: 0 });
      expect((await admin.query("SELECT 1 FROM sessions.session_index WHERE session_id='beside' AND deleted_at IS NULL")).rows.length).toBe(1);
      expect((await admin.query("SELECT 1 FROM sessions.search_consumer_pending WHERE backend_id=$1 AND attempts>0", [BACKEND])).rows.length).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 300_000);

  test("the service tick e2e: a deleted machine's text goes, whichever id form its session had there", async () => {
    const root = await mkdtemp(join(tmpdir(), "96bulls-consumer-forms-"));
    try {
      const store = createFsStore({ root });
      const { wdb, tenantRunner, binding, pointer, search } = await composedWriter(store);
      const at = "2026-06-01T10:00:00.000Z";
      const event = (id: string): RelayhistoryStreamRecord => ({
        kind: "session_event", origin_id: `origin-${id}`, record_id: id, revision: "1", operation: "upsert", received_at: at,
        payload: { ts_ms: Date.parse(at), text: `text ${id}`, role: "assistant" },
      });
      const put = (session: string, machineId: string, original = session) =>
        putSession(store, { prefix: "96bulls/pgtest", workspaceId: "w", machineId, harness: "h", sessionId: session, startDate: "2026-06-01" }, [event(`${session}-${machineId}`)], at, 1, original);
      const service = (deps: typeof search) => createServiceTick({
        db: wdb, config: { backendId: BACKEND, keyPrefix: "96bulls", lookbackMinutes: 30, everyMinutes: 5, searchBackend: "postgres" },
        store: store as FolderStore, pointer, search: deps, tenantRunner,
        partials: (tenant, after) => binding.state.partials(tenant, { limit: 1000, ...(after === undefined ? {} : { after }) }),
      });
      const tick = service(search);
      const settle = async () => { for (let i = 0; i < 3; i++) expect(await tick()).toMatchObject({ failed: 0 }); };
      const indexed = async (session: string) => (await writerRun(ORG, "w", (tx) => tx.query<{ session_id: string; content: string }>(
        "SELECT session_id, content FROM search_index.transcript_events WHERE translate(session_id, '/:', '__')=$1 ORDER BY 1, 2", [session]))).rows.map((r) => `${r.session_id}: ${r.content}`);

      const leave = (id: string, machineId: string) => binding.index.upsert([{
        orgId: ORG, workspaceId: "w", tsMs: Date.parse(at), sessionId: id, source: "h", machineId, kind: "session_event", eventId: "left",
        type: "", userId: "u", actorName: "", actorRole: "assistant", subagentId: "", projectId: "", taskTitle: "", taskRef: "", taskRefId: "", tags: [], filesTouched: [],
        toolName: "", toolStatus: "", deliveryRecordId: "left", content: "left behind", fingerprint: "left", version: 1,
      }]);

      // Either machine may sort first, either may be uploaded first, and the last one may go too.
      let n = 0;
      for (const [original, stored] of [["m1", "m2"], ["m2", "m1"]] as const) for (const originalFirst of [true, false]) {
        const session = `form${n += 1}_x`, id = `form${n}/x`, keys = new Map<string, string>();
        for (const machine of originalFirst ? [original, stored] : [stored, original]) {
          keys.set(machine, await put(session, machine, machine === original ? id : session));
          await settle();
        }
        await store.delete(keys.get(original)!);
        await settle();
        expect(await indexed(session)).toEqual([`${session}: text ${session}-${stored}`]);

        // A row an earlier release left behind, in a session it recorded as complete: found and removed with no new upload.
        await leave(id, original);
        expect(await indexed(session)).toContain(`${id}: left behind`);
        await settle();
        expect(await indexed(session)).toEqual([`${session}: text ${session}-${stored}`]);

        await store.delete(keys.get(stored)!);
        await settle();
        expect(await indexed(session)).toEqual([]);
      }

      // An id a live machine carries is never cleared, neither the one it shares with the deleted machine nor another.
      const gone = await put("live_x", "m1", "live/x");
      await put("live_x", "m2", "live/x");
      await settle();
      await store.delete(gone);
      await settle();
      expect(await indexed("live_x")).toEqual(["live/x: text live_x-m2"]);
      const other = await put("two_x", "m1", "two/x");
      await put("two_x", "m2", "two:x");
      await settle();
      await store.delete(other);
      await settle();
      expect(await indexed("two_x")).toEqual(["two:x: text two_x-m2"]);
      // Even when the live machine's own session is too large to read now: its text stays and the deleted text goes.
      await put("big_x", "m1");
      await settle();
      const small = await put("big_x", "m2", "big/x");
      await settle();
      await leave("big/x", "m2");
      await store.delete(small);
      const cramped = service({ ...search, limits: { ...search.limits, maxScopeEvents: 0 } });
      for (let i = 0; i < 3; i++) await cramped();
      expect(await indexed("big_x")).toEqual(["big_x: text big_x-m1"]);
      // A live machine carries it, but a pass reads the session under the first machine's id.
      await put("three_x", "m2", "three/x");
      const third = await put("three_x", "m3", "three/x");
      await settle();
      await put("three_x", "m1");
      await settle();
      await store.delete(third);
      await settle();
      expect(await indexed("three_x")).toEqual(expect.arrayContaining(["three/x: text three_x-m2", "three_x: text three_x-m1"]));
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 300_000);

  test("the service tick e2e: a deleted machine in a session no pass can read whole", async () => {
    const root = await mkdtemp(join(tmpdir(), "96bulls-consumer-large-"));
    try {
      const store = createFsStore({ root });
      const { wdb, tenantRunner, binding, pointer, search } = await composedWriter(store);
      const at = "2026-06-01T10:00:00.000Z";
      const put = (session: string, machineId: string, original = session) =>
        putSession(store, { prefix: "96bulls/pgtest", workspaceId: "w", machineId, harness: "h", sessionId: session, startDate: "2026-06-01" }, [{
          kind: "session_event", origin_id: `origin-${session}-${machineId}`, record_id: `${session}-${machineId}`, revision: "1", operation: "upsert", received_at: at,
          payload: { ts_ms: Date.parse(at), text: `text ${session}-${machineId}`, role: "assistant" },
        }], at, 1, original);
      let clock = Date.now(), broken = false;
      const index = { ...binding.index, eraseScope: async (...args: Parameters<typeof binding.index.eraseScope>) => {
        if (broken) throw new Error("index unavailable");
        return binding.index.eraseScope(...args);
      } };
      const service = (deps: typeof search) => createServiceTick({
        db: wdb, config: { backendId: BACKEND, keyPrefix: "96bulls", lookbackMinutes: 30, everyMinutes: 5, searchBackend: "postgres" },
        store: store as FolderStore, pointer, search: deps, tenantRunner, now: () => clock,
        partials: (tenant, after) => binding.state.partials(tenant, { limit: 1000, ...(after === undefined ? {} : { after }) }),
      });
      const whole = service(search);
      const cramped = service({ ...search, adapter: { ...binding, index }, limits: { ...search.limits, maxScopeEvents: 0 }, stream: { maxReadBytes: 1, maxReadEvents: 1 } });
      const run = async (tick: typeof whole, times = 1) => { let out; for (let i = 0; i < times; i++) { out = await tick(); clock += 1_000; } return out!; };
      const indexed = async (session: string) => (await writerRun(ORG, "w", (tx) => tx.query<{ content: string }>(
        "SELECT content FROM search_index.transcript_events WHERE translate(session_id, '/', '_')=$1 ORDER BY 1", [session]))).rows.map((r) => r.content);
      const complete = async (session: string) => (await writerRun(ORG, "w", (tx) => tx.query<{ complete: boolean }>(
        "SELECT complete FROM search_index.projection_state WHERE session_id=$1", [session]))).rows.map((r) => r.complete);

      const passes: string[] = [];
      const real = searchIndexModule.indexSearchScope;
      const spy = spyOn(searchIndexModule, "indexSearchScope").mockImplementation(async (scope, deps) => {
        passes.push(scope.sessionId);
        return real(scope, deps);
      });
      try {
        // Its own id form: the rows go in the short pass, whatever the long one does; not while the erase fails.
        await put("wide_x", "m1");
        await run(whole, 2);
        const other = await put("wide_x", "m2", "wide/x");
        await binding.index.upsert([{
          orgId: ORG, workspaceId: "w", tsMs: Date.parse(at), sessionId: "wide/x", source: "h", machineId: "m2", kind: "session_event", eventId: "left",
          type: "", userId: "u", actorName: "", actorRole: "assistant", subagentId: "", projectId: "", taskTitle: "", taskRef: "", taskRefId: "", tags: [], filesTouched: [],
          toolName: "", toolStatus: "", deliveryRecordId: "left", content: "text of m2", fingerprint: "left", version: 1,
        }]);
        await run(whole);
        await store.delete(other);
        broken = true;
        await run(cramped);
        expect(await indexed("wide_x")).toContain("text of m2");
        expect((await admin.query("SELECT attempts FROM sessions.search_consumer_pending WHERE manifest_key=$1", [other])).rows).toEqual([{ attempts: 1 }]);
        broken = false;
        // Its backoff is over.
        await admin.query("UPDATE sessions.search_consumer_pending SET next_at=now() - interval '1 minute' WHERE manifest_key=$1", [other]);
        await run(cramped);
        expect(await indexed("wide_x")).toEqual(["text wide_x-m1"]);
        expect(await complete("wide_x")).toEqual([false]);

        // The same id as a live machine: only a whole read can tell the rows apart, so they stay, and stay owed.
        await put("same", "m1");
        const gone = await put("same", "m2");
        await run(whole, 2);
        expect(await complete("same")).toEqual([true]);
        await store.delete(gone);
        await run(cramped);
        for (let i = 0; i < 3; i++) expect(await run(cramped)).toMatchObject({ complete: false, tombstoned: 1 });
        expect(await complete("same")).toEqual([false]);
        expect(await indexed("same")).toEqual(["text same-m1", "text same-m2"]);
        // Readable again: removed, and settled.
        await run(whole, 2);
        expect(await indexed("same")).toEqual(["text same-m1"]);

        // The stored form deleted, the original live. It is listed for as long as the session has rows; once a complete
        // pass has removed its own, none is sent for it.
        await put("form_x", "m2", "form/x");
        await run(whole);
        const stored = await put("form_x", "m1");
        await run(whole);
        await store.delete(stored);
        await run(whole, 3);
        expect(await indexed("form_x")).toEqual(["text form_x-m2"]);
        expect(await complete("form_x")).toEqual([true]);
        passes.length = 0;
        await run(whole, 3);
        expect(passes).not.toContain("form_x");
        // A removal that waits for its long pass leaves the session owing, though it was complete.
        const scope = { orgId: ORG, workspaceId: "w", harness: "h", sessionId: "form_x" }, stream = { maxReadBytes: 1, maxReadEvents: 1 };
        const facts = async () => (await admin.query("SELECT complete FROM sessions.output_facts_session_state WHERE org_id=$1 AND session_id='form/x'", [ORG])).rows.map((r) => r.complete);
        // The migration's own grants, which an earlier test of this file takes away.
        await admin.query(`GRANT EXECUTE ON FUNCTION sessions.output_facts_state(text,text,text,text[],text),
          sessions.output_facts_reconcile(text,text,text,text[],text,jsonb,jsonb,boolean,bigint), sessions.output_facts_erase(text,text,text,text[]),
          sessions.output_facts_record_state(text,text,text,text[],text,boolean,timestamptz,timestamptz,bigint,timestamptz) TO search_consumer_runtime`);
        expect(await real(scope, { ...search, outputFactsStore: postgresOutputFactsStore })).toMatchObject({ complete: true });
        expect(await facts()).toEqual([true]);
        expect(await real(scope, {
          ...search, outputFactsStore: postgresOutputFactsStore, staged: { keyedRecordsCap: 1000 }, limits: { ...search.limits, maxScopeEvents: 0 }, stream, stopBeforeLongRead: true,
        })).toMatchObject({ complete: false, deferred: true });
        expect(await complete("form_x")).toEqual([false]);
        expect(await facts()).toEqual([false]);
        expect(await indexed("form_x")).toEqual(["text form_x-m2"]);
      } finally {
        spy.mockRestore();
      }
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 300_000);

  test("as the writer role: the freshness check stays linear with thousands of deletions beside thousands of live and stale sessions", async () => {
    // The operator: only a superuser may load rows with the triggers off.
    const operator = new pg.Pool({ connectionString: process.env.SESSION_PIPELINE_TEST_OPERATOR_PG_URL ?? ownerUrl, max: 1 });
    try {
      await manyDeletions({ exec: (sql) => operator.query(sql) }, wpool, writerRun, `${BACKEND}-many`, "96bulls-many", `${ORG}-many`);
    } finally {
      await operator.end();
    }
  }, 300_000);
});
