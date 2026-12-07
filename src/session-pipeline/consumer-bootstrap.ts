/**
 * One-shot schema bootstrap for the self-host search-index writer
 * (SERVICE=session-pipeline-consumer-bootstrap).
 *
 * This is the ONLY entrypoint that uses the schema-owner/migrator identity.
 * In one transaction it runs, in order: an owner check, an advisory lock, a
 * schema-ledger check (every HoopDb step this image plans is recorded; a newer
 * ledger passes), the adapter `ensureSchema`, the projection-state
 * `ensureSchema`, the service tables, the dedicated writer role SQL, and the
 * role verify SQL. Then it commits and exits zero. Any failure rolls back and
 * exits non-zero. The role SQL holds no transaction statements of its own, so
 * a failed verify rolls back role, grants, policies and tables together. The
 * dormant path exits zero without touching the database.
 *
 * Idempotent by catalog, not by IF NOT EXISTS: every step reads the live
 * catalog first and issues DDL or a GRANT only for what is missing or has
 * drifted (search-index/postgres-catalog.ts, and the per-object ACL and policy
 * checks in session_consumer_role.sql). A rerun against a converged database
 * issues no DDL and no GRANT/REVOKE, so it takes no lock that a live writer or
 * indexer from the previous release holds or waits on (an upgrade's rerun
 * otherwise deadlocked, 40P01, on staging). A present object with an
 * incompatible shape is refused, never replaced, so a newer release's schema
 * is preserved. Each step's outcome is logged (object names and counts only).
 *
 * The long-running reconciler (SERVICE=session-pipeline-consumer) never
 * holds owner credentials: it connects as the dedicated `search_consumer_runtime`
 * role created here (password set separately by the operator; shape enforced
 * by the verify step). The reader stays bulls96_read_api; after both search
 * tables pass their forced tenant-policy checks, this job grants that role only
 * schema USAGE, table SELECT for transcript events, and the projection-state
 * columns its completeness check reads. It grants no writes or membership.
 */
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { log } from "../shared/log.ts";
import { initScrubEngine } from "@rhc/lib/scrub-engine/index.ts";
import { expectedSchema } from "../hoopdb/migrate.ts";
import { migrationChecksumMatches, resolveRenamedLedger } from "../hoopdb/migrate-guards.ts";
import { isPrerequisiteStep } from "../shared/db.ts";
import type { SearchIndexAdapter, SearchSchemaStep } from "@rhc/search-index/contracts.ts";
import {
  columnMatches,
  columnMismatches,
  primaryKeyColumns,
  readColumns,
  readIndex,
  canonicalSql,
  externalDependencies,
  relationKind,
  relationOwnedByCaller,
  type ColumnSpec,
} from "@rhc/search-index/postgres-catalog.ts";
import { postgresTlsOptions } from "../shared/postgres-tls.ts";
import {
  composeSearchService,
  searchSecret,
} from "../shared/search-composition.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { assertTenant, type SearchTenant } from "@rhc/search-index/contracts.ts";
import { createPostgresSearchIndex, TENANT_SETTINGS_SQL } from "@rhc/search-index/postgres.ts";
import { writerTransactionSql } from "./transaction-sql.ts";
import { supabasePool } from "./lambda.ts";
import { writerComposition, writerSearchEnv, type WriterProjectionState } from "./consumer-service.ts";
import {
  CONSUMER_BACKEND_ID_VAR,
  consumerServiceConfig,
} from "./consumer-config.ts";

const ROLE_SQL_PATH = fileURLToPath(new URL("../../supabase/bootstrap/session_consumer_role.sql", import.meta.url));
const ROLE_VERIFY_SQL_PATH = fileURLToPath(new URL("../../supabase/bootstrap/session_consumer_role_verify.sql", import.meta.url));

/**
 * The bootstrap SQL files are written for `psql -v ON_ERROR_STOP=1` (the
 * repo's operator pattern) and start with a `\set` line. The node driver
 * sends them as SQL, so strip psql meta-commands first. DO blocks and
 * dollar-quoted bodies pass through untouched.
 */
export function stripPsqlMeta(sql: string): string {
  return sql
    .split("\n")
    .filter((line) => !/^\s*\\/.test(line))
    .join("\n");
}

export interface BootstrapIo {
  owner: SqlExecutor;
  lock: () => Promise<void>;
  checkOwner: () => Promise<void>;
  /** The HoopDb ledger is at or above this image's target (bootstrapCheckSchema). */
  checkSchema: () => Promise<void>;
  ensureIndexSchema: () => Promise<void>;
  ensureProjectionState: (owner: SqlExecutor) => Promise<void>;
  ensureServiceTables: (owner: SqlExecutor) => Promise<void>;
  ensureRole: (owner: SqlExecutor) => Promise<void>;
  verifyRole: (owner: SqlExecutor) => Promise<void>;
  generation: string;
}

/** Advisory single-writer lock for the bootstrap transaction. Exported so the
 * real lock statement (not a mock) runs against real Postgres in tests: the
 * function name is hashtextextended, and a typo fails every run with 42883. */
export async function bootstrapLock(owner: SqlExecutor): Promise<void> {
  await owner.query("SET LOCAL lock_timeout = '30s'");
  await owner.query("SELECT pg_advisory_xact_lock(hashtextextended('search-consumer-bootstrap', 0))");
}

/**
 * Owner proof, not a superuser demand: the invoker must own the schemas it
 * writes and, while the dedicated role still has to be created or promoted,
 * be able to do that. A CNPG hoop owner or a managed-platform CREATEROLE
 * owner passes; a bare reader or an unrelated role fails here, before any
 * DDL. On RDS and Cloud SQL the owner creates search_consumer_runtime itself
 * through the bootstrap chain (supabase/bootstrap/session_consumer_roles.sql,
 * same pattern as hoopdb_runtime_role_rds.sql) and keeps the unavoidable
 * ADMIN creator edge: the managed-platform trampolines deliberately never
 * provision the consumer role, because a trampoline copy would leave the
 * owner unable to promote it.
 *
 * CREATEROLE (or superuser) is demanded only when the role SQL will ALTER
 * the role: the role is absent, NOLOGIN (the bare role awaiting promotion),
 * INHERIT, or lacks exactly the one global statement_timeout=60s claim row.
 * Once the role is claimed (converged), the role SQL changes no attribute or
 * setting, so schema ownership alone passes: an owner that dropped its
 * temporary CREATEROLE after the first bootstrap can rerun the Job. The
 * convergence predicate mirrors the conditional claim block in
 * session_consumer_role.sql; the role SQL itself still fails closed on any
 * other role state.
 */
export async function bootstrapCheckOwner(owner: SqlExecutor): Promise<void> {
  const { rows } = await owner.query<{ ok: boolean; canCreateRole: boolean; roleConverged: boolean }>(
    `SELECT
       bool_and(n.nspowner = current_user::regrole) AS ok,
       EXISTS (SELECT 1 FROM pg_roles WHERE rolname = current_user AND (rolsuper OR rolcreaterole)) AS "canCreateRole",
       EXISTS (
         SELECT 1 FROM pg_catalog.pg_roles r
          WHERE r.rolname = 'search_consumer_runtime' AND r.rolcanlogin AND NOT r.rolinherit
            AND EXISTS (SELECT 1 FROM pg_catalog.pg_db_role_setting s
                         WHERE s.setrole = r.oid AND s.setdatabase = 0
                           AND s.setconfig = ARRAY['statement_timeout=60s']::text[])
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_db_role_setting s
                             WHERE s.setrole = r.oid
                               AND NOT (s.setdatabase = 0 AND s.setconfig = ARRAY['statement_timeout=60s']::text[]))
       ) AS "roleConverged"
     FROM pg_namespace n WHERE n.nspname IN ('sessions', 'search_index')`,
  );
  if (!rows[0]?.ok)
    throw Object.assign(new Error("pipeline consumer bootstrap: current role does not own the sessions/search_index schemas"), {
      code: "42501",
    });
  if (!rows[0]?.canCreateRole && rows[0]?.roleConverged !== true)
    throw Object.assign(
      new Error("pipeline consumer bootstrap: current role may not create roles (needs CREATEROLE or superuser)"),
      { code: "42501" },
    );
}

/** Run every owner step once, in order. Exported for tests. */
export async function runBootstrap(io: BootstrapIo): Promise<{ generation: string }> {
  await io.checkOwner();
  await io.lock();
  await io.checkSchema();
  await io.ensureIndexSchema();
  await io.ensureProjectionState(io.owner);
  await io.ensureServiceTables(io.owner);
  await io.ensureRole(io.owner);
  await io.verifyRole(io.owner);
  return { generation: io.generation };
}

/** What bootstrapCheckSchema needs of expectedSchema(). */
export interface LedgerTarget {
  names: readonly string[];
  shas?: Record<string, string>;
}

/**
 * The configured HoopDb schema is at or above this image's target: every
 * schema step the image plans is recorded in sessions.__96bulls_migrations
 * with a checksum the migrator accepts (the same rename-alias and checksum
 * rules as readiness, schemaVerdict). Steps the image does not know are a
 * newer release's and pass untouched; nothing here writes the ledger. A
 * missing ledger or a pending step refuses (55000) before any DDL: the role
 * SQL grants on objects the migrations create, and the bootstrap must never
 * stand in for the migrator. Refusals carry counts only.
 */
export async function bootstrapCheckSchema(owner: SqlExecutor, expected: LedgerTarget): Promise<void> {
  const refuse = (message: string) =>
    Object.assign(new Error(`pipeline consumer bootstrap: ${message}; run SERVICE=hoopdb-migrate first`), { code: "55000" });
  const { rows: ledger } = await owner.query<{ t: string | null }>("SELECT to_regclass('sessions.__96bulls_migrations')::text AS t");
  if (!ledger[0]?.t) throw refuse("the HoopDb migration ledger is missing");
  const physical = new Map(
    (await owner.query<{ name: string; sha256: string }>("SELECT name, sha256 FROM sessions.__96bulls_migrations")).rows
      .map((r) => [r.name, r.sha256]),
  );
  const shas = expected.shas ?? {};
  const { effective } = resolveRenamedLedger(physical, (n) => (Object.hasOwn(shas, n) ? shas[n] : undefined));
  const missing = expected.names.filter((n) => {
    if (isPrerequisiteStep(n)) return false;
    const recorded = effective.get(n);
    return recorded === undefined || (Object.hasOwn(shas, n) && !migrationChecksumMatches(n, recorded, shas[n]!));
  });
  if (missing.length > 0) throw refuse(`the HoopDb schema is behind this image (${missing.length} step(s) pending)`);
}

const PENDING_TABLE = "sessions.search_consumer_pending";
const PROGRESS_TABLE = "sessions.search_consumer_progress";
const PENDING_DUE_INDEX = "search_consumer_pending_due_idx";
const PENDING_COLUMNS: readonly ColumnSpec[] = [
  { name: "backend_id", type: "text", notNull: true }, { name: "manifest_key", type: "text", notNull: true },
  { name: "manifest_etag", type: "text", notNull: false }, { name: "manifest_version", type: "text", notNull: false },
  { name: "attempts", type: "integer", notNull: true }, { name: "next_at", type: "timestamp with time zone", notNull: true },
  { name: "last_error_code", type: "text", notNull: true }, { name: "dead", type: "boolean", notNull: true },
  { name: "updated_at", type: "timestamp with time zone", notNull: true },
];
const PROGRESS_COLUMNS: readonly ColumnSpec[] = [
  { name: "backend_id", type: "text", notNull: true },
  { name: "last_complete_at", type: "timestamp with time zone", notNull: false },
  { name: "updated_at", type: "timestamp with time zone", notNull: true },
];
/** Added after the table first shipped: a rerun against an older table adds each missing one. */
const PROGRESS_CURSOR_COLUMNS: readonly ColumnSpec[] = [
  { name: "reconcile_cursor", type: "text", notNull: false },
  { name: "reconcile_since", type: "timestamp with time zone", notNull: false },
  { name: "reconcile_window_minutes", type: "integer", notNull: false },
  { name: "reconcile_key_prefix", type: "text", notNull: false },
];
const DDL_TYPE: Record<string, string> = { "timestamp with time zone": "timestamptz" };

function serviceDrift(object: string): Error {
  return Object.assign(new Error(`pipeline consumer bootstrap: ${object} exists with an incompatible shape; nothing was changed`), {
    code: "55000",
  });
}

/**
 * Owner-created service tables plus, via the role SQL, the least-privilege
 * runtime grants. Pending rows are keyed by (backend_id, manifest_key): the
 * manifest key is unique per reconciliation unit, so no scope columns are
 * needed and the ON CONFLICT target always matches the primary key.
 * Idempotent by catalog: each table, index and column is created only when
 * absent (CREATE INDEX IF NOT EXISTS still takes SHARE on the live queue, and
 * ADD COLUMN IF NOT EXISTS takes ACCESS EXCLUSIVE); a present one with another
 * shape is refused. Safe to re-run on every deploy.
 */
export async function ensureServiceTables(owner: SqlExecutor, onStep?: (step: SearchSchemaStep) => void): Promise<void> {
  const step = (object: string, action: SearchSchemaStep["action"]) => onStep?.({ object, action });
  const pendingKind = await relationKind(owner, PENDING_TABLE);
  if (pendingKind === null) {
    await owner.query(`CREATE TABLE IF NOT EXISTS sessions.search_consumer_pending(
    backend_id text NOT NULL, manifest_key text NOT NULL,
    manifest_etag text, manifest_version text,
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
    next_at timestamptz NOT NULL, last_error_code text NOT NULL DEFAULT '',
    dead boolean NOT NULL DEFAULT false, updated_at timestamptz NOT NULL,
    PRIMARY KEY(backend_id,manifest_key))`);
    step(`table ${PENDING_TABLE}`, "created");
  } else {
    if ((pendingKind !== "r" && pendingKind !== "p") || !(await relationOwnedByCaller(owner, PENDING_TABLE)) ||
        columnMismatches(await readColumns(owner, PENDING_TABLE), PENDING_COLUMNS).length > 0 ||
        JSON.stringify(await primaryKeyColumns(owner, PENDING_TABLE)) !== JSON.stringify(["backend_id", "manifest_key"]))
      throw serviceDrift(PENDING_TABLE);
    step(`table ${PENDING_TABLE}`, "present");
  }
  const indexDef = `CREATE INDEX ${PENDING_DUE_INDEX} ON ${PENDING_TABLE} USING btree (backend_id, next_at)`;
  const index = await readIndex(owner, `sessions.${PENDING_DUE_INDEX}`, PENDING_TABLE);
  if (index.state === "absent") {
    await owner.query(`CREATE INDEX IF NOT EXISTS ${PENDING_DUE_INDEX}
    ON sessions.search_consumer_pending(backend_id,next_at)`);
    step(`index sessions.${PENDING_DUE_INDEX}`, "created");
  } else if (index.state !== "index" || !index.onTable || !index.valid || !index.ready ||
             canonicalSql(index.def, ["sessions"]) !== canonicalSql(indexDef, ["sessions"]) ||
             (await externalDependencies(owner, "pg_class", index.oid)).length > 0)
    throw serviceDrift(`sessions.${PENDING_DUE_INDEX}`);
  else step(`index sessions.${PENDING_DUE_INDEX}`, "present");

  const progressKind = await relationKind(owner, PROGRESS_TABLE);
  if (progressKind === null) {
    await owner.query(`CREATE TABLE IF NOT EXISTS sessions.search_consumer_progress(
    backend_id text NOT NULL PRIMARY KEY,
    last_complete_at timestamptz, updated_at timestamptz NOT NULL,
    reconcile_cursor text, reconcile_since timestamptz, reconcile_window_minutes integer,
    reconcile_key_prefix text)`);
    step(`table ${PROGRESS_TABLE}`, "created");
    return;
  }
  if ((progressKind !== "r" && progressKind !== "p") || !(await relationOwnedByCaller(owner, PROGRESS_TABLE)) ||
      columnMismatches(await readColumns(owner, PROGRESS_TABLE), PROGRESS_COLUMNS).length > 0 ||
      JSON.stringify(await primaryKeyColumns(owner, PROGRESS_TABLE)) !== JSON.stringify(["backend_id"]))
    throw serviceDrift(PROGRESS_TABLE);
  step(`table ${PROGRESS_TABLE}`, "present");
  // A rerun against a table created before the cursor columns existed.
  const columns = await readColumns(owner, PROGRESS_TABLE);
  for (const column of PROGRESS_CURSOR_COLUMNS) {
    const found = columns.get(column.name);
    if (found === undefined) {
      await owner.query(`ALTER TABLE sessions.search_consumer_progress ADD COLUMN IF NOT EXISTS ${column.name} ${DDL_TYPE[column.type] ?? column.type}`);
      step(`column ${PROGRESS_TABLE}.${column.name}`, "created");
    } else if (!columnMatches(found, column)) throw serviceDrift(`${PROGRESS_TABLE}.${column.name}`);
    else step(`column ${PROGRESS_TABLE}.${column.name}`, "present");
  }
}

async function backfillContentFolds(owner: SqlExecutor, tenant: SearchTenant): Promise<number> {
  const index = createPostgresSearchIndex({
    client: owner,
    tenantRunner: async (orgId, workspaceId, work) => {
      await owner.query("BEGIN");
      try {
        await owner.query("SET LOCAL lock_timeout = '5s'");
        await owner.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]);
        const result = await work(owner);
        await owner.query("COMMIT");
        return result;
      } catch (error) {
        await owner.query("ROLLBACK").catch(() => {});
        throw error;
      }
    },
  });
  let total = 0;
  for (;;) {
    const batch = await index.backfillFoldedContent(tenant);
    if (batch === 0) return total;
    total += batch;
  }
}

/** Role SQL NOTICE lines this job turns into log lines (session_consumer_role.sql). */
const ROLE_NOTICE_SECTION = /^search_consumer_runtime bootstrap: (grants|policies) unchanged=(\d+) converged=(\d+)$/;
const ROLE_NOTICE_OBJECT = /^search_consumer_runtime bootstrap: (unchanged|converged) (grant|policy) on ([A-Za-z0-9_.,() \[\]]{1,200})$/;

/**
 * One log line per bootstrap step, the role file's per-object grants and
 * policies included (`stage` = the schema object, `outcome` = present |
 * created | repaired), each counted once; the role file's section totals are
 * logged as a cross-check and never added to the counts; a closing summary
 * carries the counts. Object names only: never a credential, a connection
 * string or backend text. Exported for tests.
 */
export function bootstrapStepLog(sink: (message: string, fields: Record<string, unknown>) => void = (m, f) => log.info(m, f)) {
  const counts = { present: 0, created: 0, repaired: 0 };
  const record = (step: SearchSchemaStep) => {
    counts[step.action] += 1;
    sink("pipeline consumer bootstrap step", { stage: step.object, outcome: step.action });
  };
  return {
    record,
    roleNotice: (message: string | undefined) => {
      if (message === undefined) return;
      const object = ROLE_NOTICE_OBJECT.exec(message);
      if (object) {
        record({ object: `role ${object[2]} ${object[3]}`, action: object[1] === "unchanged" ? "present" : "repaired" });
        return;
      }
      const section = ROLE_NOTICE_SECTION.exec(message);
      if (section)
        sink("pipeline consumer bootstrap role step", { stage: `role ${section[1]}`, skipped: Number(section[2]), count: Number(section[3]) });
    },
    summary: () =>
      sink("pipeline consumer bootstrap steps", { skipped: counts.present, inserted: counts.created, count: counts.repaired }),
    counts: () => ({ ...counts }),
  };
}

export type BootstrapStepLog = ReturnType<typeof bootstrapStepLog>;

/**
 * The one owner transaction serve() runs (exported so the real-Postgres proofs
 * drive exactly this wiring): BEGIN, every runBootstrap step, COMMIT; any
 * failure rolls everything back and rethrows. `owner` is one connection.
 */
export async function ownerBootstrap(input: {
  owner: SqlExecutor;
  index: SearchIndexAdapter;
  remoteIndex?: SearchIndexAdapter;
  state: WriterProjectionState;
  expected: LedgerTarget & { generation: string };
  roleSql: string;
  verifySql: string;
  steps: BootstrapStepLog;
}): Promise<void> {
  const { owner, steps } = input;
  await owner.query("BEGIN");
  try {
    await runBootstrap({
      owner,
      lock: () => bootstrapLock(owner),
      checkOwner: () => bootstrapCheckOwner(owner),
      checkSchema: () => bootstrapCheckSchema(owner, input.expected),
      ensureIndexSchema: async () => {
        await input.index.ensureSchema({ onSchemaStep: steps.record });
        await input.remoteIndex?.ensureSchema();
      },
      ensureProjectionState: (o) => input.state.ensureSchema(o, steps.record),
      ensureServiceTables: (o) => ensureServiceTables(o, steps.record),
      ensureRole: (o) => o.query(stripPsqlMeta(input.roleSql)).then(() => {}),
      verifyRole: (o) => o.query(stripPsqlMeta(input.verifySql)).then(() => {}),
      generation: input.expected.generation,
    });
    await owner.query("COMMIT");
  } catch (error) {
    await owner.query("ROLLBACK").catch(() => {});
    throw error;
  }
}

export async function serve(env: NodeJS.ProcessEnv = process.env): Promise<never> {
  const config = consumerServiceConfig(env);
  if (!config.enabled) {
    // A default-off one-shot Job must not report failure when disabled: exit
    // zero without touching the database.
    log.info("pipeline consumer bootstrap dormant; nothing to do", {
      service: "session-pipeline-consumer-bootstrap",
    });
    process.exit(0);
    throw new Error("unreachable");
  }
  const orgId = env.SEARCH_INDEX_POSTGRES_BACKFILL_FOLD_ORG_ID;
  const workspaceId = env.SEARCH_INDEX_POSTGRES_BACKFILL_FOLD_WORKSPACE_ID;
  const foldTenant = orgId !== undefined || workspaceId !== undefined ? { orgId: orgId ?? "", workspaceId: workspaceId ?? "" } : undefined;
  if (foldTenant) {
    if (config.searchBackend !== "postgres") throw new Error("folded search backfill requires the postgres backend");
    assertTenant(foldTenant);
  }
  const expected = await expectedSchema();
  const db = supabasePool(config.secret.hoopdb_url, 1, postgresTlsOptions());
  const roleSql = readFileSync(ROLE_SQL_PATH, "utf8");
  const roleVerifySql = readFileSync(ROLE_VERIFY_SQL_PATH, "utf8");
  const client = await db.pool.connect();
  try {
    const owner: SqlExecutor = {
      query: async <R>(text: string, params?: unknown[]): Promise<{ rows: R[] }> => {
        const r = await client.query(text, params as unknown[]);
        return { rows: r.rows as R[] };
      },
    };
    const composition = writerComposition(config.backendId, config.floorMs);
    const writerSql = writerTransactionSql({ query: (text: string, params?: unknown[]) => owner.query(text, params) });
    // The Postgres index schema is always created: the consumer role, its
    // verifier and the serve-time tenant gate name transcript_events, and with
    // OpenSearch selected it simply stays empty.
    const binding = composeSearchService(
      composition,
      {
        env: { SEARCH_INDEX_BACKEND: "postgres", [CONSUMER_BACKEND_ID_VAR]: config.backendId },
        sql: writerSql.sql,
        secrets: searchSecret(config.secret.search),
      },
      "writer",
    );
    const remoteIndex = config.searchBackend === "postgres"
      ? undefined
      : composeSearchService(
          writerComposition(config.backendId, config.floorMs, config.searchBackend, env),
          { env: writerSearchEnv(config, env), sql: writerSql.sql, secrets: searchSecret(config.secret.search) },
          "writer",
        ).index;
    const steps = bootstrapStepLog();
    // The role SQL reports its per-object outcome as NOTICEs (object names and
    // counts only); they become log lines here.
    const onNotice = (notice: { message?: string }) => steps.roleNotice(notice.message);
    client.on("notice", onNotice);
    try {
      await ownerBootstrap({
        owner,
        index: binding.index,
        remoteIndex,
        state: binding.state as WriterProjectionState,
        expected,
        roleSql,
        verifySql: roleVerifySql,
        steps,
      });
    } finally {
      client.off("notice", onNotice);
    }
    steps.summary();
    if (foldTenant) {
      const rows = await backfillContentFolds(owner, foldTenant);
      log.info("pipeline consumer folded content backfill complete", { rows });
    }
  } finally {
    client.release();
    // The pool must close on the failure path too: without this a failed
    // one-shot Job holds its socket open instead of exiting.
    await db.end().catch(() => {});
  }
  log.info("pipeline consumer schema bootstrapped", { generation: expected.generation, backendId: config.backendId });
  process.exit(0);
  throw new Error("unreachable");
}

// SCRUB_ENGINE (docs/scrub-engine.md): select, and for wasm verify the pinned engine, before serving.
if (import.meta.main) {
  await initScrubEngine();
  await serve();
}
