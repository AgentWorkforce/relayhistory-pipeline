/** HoopDb access: a pg Pool that satisfies the vendored SqlExecutor, plus readiness gates. */
import { readFileSync } from "node:fs";
import {
  CONSUMER_RUNTIME_FUNCTIONS,
  CONSUMER_RUNTIME_FUNCTIONS_ROLE,
  migrationChecksumMatches,
  resolveRenamedLedger,
  RUNTIME_APPLICATION_FUNCTIONS,
} from "../hoopdb/migrate-guards.ts";
import { isHeldScope } from "../hoopdb/held-scope.ts";
import { fileURLToPath } from "node:url";
import pg from "pg";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { log } from "./log.ts";
import { required } from "./env.ts";

export interface HoopDb extends SqlExecutor {
  pool: pg.Pool;
  end(): Promise<void>;
}
/**
 * Runs `work` in one transaction on one pooled connection: COMMIT when it
 * resolves, ROLLBACK when it throws (then rethrows). Used by the migration
 * assertion ledger so its row and the pipeline_jobs row commit together.
 */
export async function inTransaction<T>(db: Pick<HoopDb, "pool">, work: (tx: SqlExecutor) => Promise<T>): Promise<T> {
  const client = await db.pool.connect();
  try {
    await client.query("BEGIN");
    const tx: SqlExecutor = {
      async query<R = Record<string, unknown>>(text: string, params?: unknown[]) {
        const r = await client.query(text, params as unknown[]);
        return { rows: r.rows as R[] };
      },
    };
    const result = await work(tx);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK").catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export const HOOPDB_POOL_MAX_ENV = "HOOPDB_POOL_MAX";
const HOOPDB_POOL_MAX_DEFAULT = 8;

/** Strict: unset is 8, otherwise a plain decimal 1..64; anything else throws (never clamps, never echoes the value). */
function hoopDbPoolMax(raw: string | undefined): number {
  if (raw === undefined) return HOOPDB_POOL_MAX_DEFAULT;
  if (/^[1-9][0-9]{0,2}$/.test(raw)) {
    const n = Number(raw);
    if (n >= 1 && n <= 64) return n;
  }
  throw new Error(`96bulls: ${HOOPDB_POOL_MAX_ENV} must be an integer from 1 to 64 (plain decimal digits) when set`);
}

/**
 * Connection bounds for every HoopDb pool. pg's defaults are unbounded: a connection lives forever, a
 * connect waits forever, and no keepalive runs, so a connection a middlebox or pooler silently drops
 * leaves every query on it hanging until the kernel gives up (the 2026-11-28 summary-worker incident:
 * every container wedged about 60 min after start, a stage in flight and then silence).
 *   HOOPDB_POOL_MAX_LIFETIME_SECONDS  connection age before it is retired on release (default 1800, so
 *                                     well inside any 60 min limit; 0 = never; 60..86400).
 *   HOOPDB_CONNECT_TIMEOUT_MS         connect AND pool-acquire timeout (default OFF: it would change every
 *                                     caller's wait for a free client; a service opts in; 1000..600000).
 *   HOOPDB_QUERY_TIMEOUT_MS           per-query deadline (default OFF: migrations and reconciles can run long;
 *                                     a worker opts in; 1000..3600000). When set, the SERVER is told too
 *                                     (statement_timeout = it minus max(1 s, 10%), sent as a startup parameter) so the
 *                                     statement is cancelled and the connection stays aligned; and any client
 *                                     whose query fails with a non-SQL error (client-side timeout, broken
 *                                     connection) is DESTROYED on release, never handed out again.
 * TCP keepalive is always on (30 s initial delay) so a dead peer is detected rather than waited on.
 */
export interface HoopDbPoolBounds { maxLifetimeSeconds: number; connectionTimeoutMillis?: number; queryTimeoutMillis?: number }

function boundedInt(env: NodeJS.ProcessEnv, name: string, fallback: number | undefined, min: number, max: number, allowZero = false): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw.trim() === "") return fallback;
  if (/^(0|[1-9][0-9]{0,8})$/.test(raw)) {
    const n = Number(raw);
    if ((allowZero && n === 0) || (n >= min && n <= max)) return n;
  }
  throw new Error(`96bulls: ${name} must be an integer from ${min} through ${max}${allowZero ? " (or 0)" : ""} when set`);
}

export function hoopDbPoolBounds(env: NodeJS.ProcessEnv = process.env): HoopDbPoolBounds {
  const query = boundedInt(env, "HOOPDB_QUERY_TIMEOUT_MS", undefined, 1_000, 3_600_000);
  const connect = boundedInt(env, "HOOPDB_CONNECT_TIMEOUT_MS", undefined, 1_000, 600_000);
  return {
    maxLifetimeSeconds: boundedInt(env, "HOOPDB_POOL_MAX_LIFETIME_SECONDS", 1_800, 60, 86_400, true)!,
    ...(connect === undefined ? {} : { connectionTimeoutMillis: connect }),
    ...(query === undefined ? {} : { queryTimeoutMillis: query }),
  };
}

export function hoopDbPoolOptions(url: string, env: NodeJS.ProcessEnv = process.env): pg.PoolConfig {
  const bounds = hoopDbPoolBounds(env);
  return {
    connectionString: url,
    max: hoopDbPoolMax(env[HOOPDB_POOL_MAX_ENV]),
    application_name: env.OTEL_SERVICE_NAME ?? "96bulls",
    keepAlive: true,
    keepAliveInitialDelayMillis: 30_000,
    maxLifetimeSeconds: bounds.maxLifetimeSeconds,
    ...(bounds.connectionTimeoutMillis === undefined ? {} : { connectionTimeoutMillis: bounds.connectionTimeoutMillis }),
    ...(bounds.queryTimeoutMillis === undefined ? {} : {
      query_timeout: bounds.queryTimeoutMillis,
      // The server cancels first (57014, connection still aligned); the client deadline is the backstop.
      // At least 1 s (or 10%) of headroom so the server's cancel and its error reply arrive first.
      statement_timeout: Math.max(250, bounds.queryTimeoutMillis - Math.max(1_000, Math.floor(bounds.queryTimeoutMillis * 0.1))),
    }),
  };
}

/**
 * A server SQL error is a pg.DatabaseError (an ErrorResponse from the server, connection still aligned). A
 * five-letter code alone is not enough: Node socket codes such as EPIPE, EBADF and ENXIO match a SQLSTATE
 * pattern too. Anything else (client read timeout, socket failure) leaves the connection suspect.
 */
export const isSqlError = (err: unknown) => err instanceof pg.DatabaseError && typeof err.code === "string" && err.code.length === 5;

/**
 * Wraps pool.connect so a checked-out client whose query failed with a non-SQL error (a client-side
 * query_timeout, a dropped connection) is destroyed on release instead of being handed out again with a
 * query still in flight. Callers keep their plain `client.release()`; pool.query is covered too.
 */
export function guardPoolClients(pool: pg.Pool): pg.Pool {
  const state = new WeakMap<pg.PoolClient, { suspect: boolean }>();
  const submitted = new WeakSet<object>();
  type Cb = (err: Error | undefined, c?: pg.PoolClient, done?: (e?: unknown) => void) => void;
  const connect = pool.connect.bind(pool) as (cb?: Cb) => Promise<pg.PoolClient> | void;
  /** Once per client: note any non-SQL query failure, in every query form (promise, callback, config.callback, submittable). */
  const watch = (client: pg.PoolClient) => {
    if (state.has(client)) return state.get(client)!;
    const s = { suspect: false };
    state.set(client, s);
    const query = client.query.bind(client) as (...a: unknown[]) => unknown;
    const mark = (err: unknown) => { if (err && !isSqlError(err)) s.suspect = true; };
    // Marked BEFORE the caller's callback runs, so a release() inside the callback already sees it.
    type QCb = (err: unknown, res?: unknown) => unknown;
    const wrapCb = (cb: QCb): QCb => (err, res) => { mark(err); return cb(err, res); };
    (client as unknown as { query: (...a: unknown[]) => unknown }).query = (config: unknown, values?: unknown, callback?: unknown) => {
      const c = config as { submit?: unknown; handleError?: unknown; callback?: unknown } | null;
      if (c && typeof c.submit === "function") {
        // Submittable (pg.Query, pg-cursor, pg-query-stream): every error, the read timeout included, reaches handleError.
        // A callback-bearing one (own .callback, or one pg adopts from the values/callback argument) has that callback
        // invoked by the read timeout BEFORE handleError runs (nextTick), so wrap the effective callback before pg
        // captures it; handleError stays wrapped for the callback-less forms.
        if (!submitted.has(c)) {
          submitted.add(c);
          const he = c.handleError;
          if (typeof he === "function")
            c.handleError = function (this: unknown, err: unknown, ...rest: unknown[]) { mark(err); return (he as (...a: unknown[]) => unknown).call(this, err, ...rest); };
          const own = typeof c.callback === "function" ? c.callback : typeof values === "function" ? values : typeof callback === "function" ? callback : undefined;
          if (own) c.callback = wrapCb(own as QCb);
        }
        return query(config);
      }
      if (typeof values === "function") return query(config, wrapCb(values as QCb));
      if (typeof callback === "function") return query(config, values, wrapCb(callback as QCb));
      if (c && typeof c === "object" && typeof c.callback === "function") return query({ ...c, callback: wrapCb(c.callback as QCb) }, values);
      const out = query(config, values, callback) as Promise<unknown> | undefined;
      if (out && typeof out.catch === "function") void out.catch(mark);
      return out;
    };
    return s;
  };
  /** Every checkout: pg-pool assigns a fresh release(); a suspect client is released with an error (destroyed). */
  const checkout = (client: pg.PoolClient): pg.PoolClient => {
    const s = watch(client);
    const release = client.release;
    client.release = ((err?: Error | boolean) =>
      release.call(client, err || (s.suspect ? new Error("hoopdb client suspect after a non-SQL query failure") : undefined))) as typeof client.release;
    return client;
  };
  (pool as unknown as { connect: unknown }).connect = (cb?: Cb) => {
    // done() is bound to THIS checkout's release (captured now, never re-read from the client): a stale done() called
    // after the client was re-checked-out hits pg-pool's own already-released refusal instead of freeing the new borrower.
    if (cb) return connect((err, c, done) => {
      if (!c) return cb(err, c, done);
      const mine = checkout(c).release;
      cb(err, c, (e?: unknown) => mine(e as Error));
    });
    return (connect() as Promise<pg.PoolClient>).then(checkout);
  };
  return pool;
}

export function openHoopDb(url = required("HOOPDB_URL")): HoopDb {
  const pool = guardPoolClients(new pg.Pool(hoopDbPoolOptions(url)));
  pool.on("error", (err) => log.error("hoopdb pool error", { error_code: (err as { code?: string }).code ?? "pool_error" }));
  return {
    pool,
    async query<R = Record<string, unknown>>(text: string, params?: unknown[]) {
      const r = await pool.query(text, params as unknown[]);
      return { rows: r.rows as R[] };
    },
    end: () => pool.end(),
  };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Blocks until HoopDb answers. Services start before the database in a plain container stack. */
export async function waitForHoopDb(db: HoopDb, timeoutMs = 120_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let attempt = 0;
  for (;;) {
    try {
      await db.query("SELECT 1");
      return;
    } catch (err) {
      attempt += 1;
      if (Date.now() > deadline) throw err;
      if (attempt % 5 === 1) log.info("waiting for hoopdb", { attempt });
      await sleep(2_000);
    }
  }
}

/** Plan steps that provision or check roles (`shim:`, `bootstrap:`, `verify:`): never schema, never awaited. */
export function isPrerequisiteStep(name: string): boolean {
  return name.startsWith("shim:") || name.startsWith("bootstrap:") || name.startsWith("verify:");
}

/**
 * Readiness marker written by the migrator (src/hoopdb/migrate.ts) or an external
 * verifier: one row per validated role. `status` is 'pending' from the moment a migrator
 * starts (before any migration step) until phase 2
 * (supabase/bootstrap/session_directory_search_worker_verify.sql) passes for that
 * `generation` (the migration-set digest), in the same transaction.
 */
export const ROLE_VALIDATION_TABLE = "sessions.__96bulls_role_validation";
export const ROLE_VALIDATION_NAME = "session_directory_search_worker";

/** What a reader requires: every schema step ledgered, and PASS for its own generation. */
export interface ExpectedSchema {
  names: string[];
  generation: string;
  /**
   * Each schema step's file sha256 by name (expectedSchema()). Readiness uses it only
   * for resolveRenamedLedger; absent, no renamed row is adopted.
   */
  shas?: Record<string, string>;
  /** Exact database mode bound into the role verifier; absent/invalid never enables compatibility exceptions. */
  dbMode?: "local" | "selfhosted" | "cloudsql" | "supabase" | "rds";
  /**
   * Release-target prefix scope (heldScope() in src/hoopdb/migrate.ts; absent for a
   * full-tree image, which stays strict): the held suffix steps, never in `names`, each
   * with the sessions function signatures that step alone creates. The live function
   * gate tolerates an allowlisted signature being ABSENT only when it is listed here
   * exactly (same name and argument types) for a held step the ledger does not have.
   * Only a heldScope() result is accepted (see src/hoopdb/held-scope.ts): any other
   * value, including a copy or a hand-built map, is refused release_target_held_untrusted.
   */
  held?: readonly { name: string; creates: readonly string[] }[];
}

export type SchemaVerdict =
  | { ok: true }
  | { ok: false; reason: "schema_pending"; count: number }
  | { ok: false; reason: "validation_pending" }
  | { ok: false; reason: "role_validation_failed"; error_code: string };

/**
 * The one phase 2 source. The migrator (src/hoopdb/migrate.ts), the external
 * verifier (supabase/bootstrap/session_directory_search_worker_mark_pass.sql, via
 * \ir) and the live readiness gate below all execute this same file.
 */
export const ROLE_VERIFY_SQL_PATH = fileURLToPath(
  new URL("../../supabase/bootstrap/session_directory_search_worker_verify.sql", import.meta.url),
);
const ROLE_VERIFY_SQL = readFileSync(ROLE_VERIFY_SQL_PATH, "utf8");
// The auth token verifier's phase 2 (supabase/bootstrap/session_token_verifier_verify.sql):
// the same contract for session_token_verifier — run by the migrator's verify step, the
// external mark_pass wrapper, and this live gate. Read-only.
export const INGEST_SEED_VERIFY_SQL_PATH=fileURLToPath(new URL("../../supabase/bootstrap/session_ingest_seeder_verify.sql",import.meta.url));
export const TOKEN_VERIFIER_VERIFY_SQL_PATH=fileURLToPath(new URL("../../supabase/bootstrap/session_token_verifier_verify.sql",import.meta.url));
export const INGEST_ROLE_VERIFY_SQL_PATH=fileURLToPath(new URL("../../supabase/bootstrap/session_ingest_verify.sql",import.meta.url));
const INGEST_SEED_VERIFY_SQL=readFileSync(INGEST_SEED_VERIFY_SQL_PATH,"utf8");
const TOKEN_VERIFIER_VERIFY_SQL=readFileSync(TOKEN_VERIFIER_VERIFY_SQL_PATH,"utf8");
const INGEST_ROLE_VERIFY_SQL=readFileSync(INGEST_ROLE_VERIFY_SQL_PATH,"utf8");
export interface SchemaVerifierSql {searchWorker:string;tokenVerifier:string;ingestSeeder:string;ingest:string}

/**
 * Live sessions-function boundary, read-only, part of every readiness check: no sessions
 * function may be EXECUTE-able through PUBLIC, nor by the connected (runtime) role unless
 * it owns the function (owner-run local mode) or is a superuser. The migrator revokes
 * PUBLIC EXECUTE on every migrate, but a function created in sessions after a migrate,
 * outside the migrator, is PUBLIC-executable by PostgreSQL's built-in default until the
 * next migrate; this check turns readiness (and worker claiming) off at the next probe
 * instead (55000). The self-host consumer writers (CONSUMER_RUNTIME_FUNCTIONS) are accepted
 * only when current_user is the consumer login (CONSUMER_RUNTIME_FUNCTIONS_ROLE); the PUBLIC and
 * missing-ACL checks still apply to them for every role.
 */
// An allowlisted signature is cast with ::regprocedure, which raises 42883 when it does
// not exist (typo, wrong overload, function missing from the applied schema). Only a
// signature in `absentOk` (created by a held release-target step that is not ledgered,
// see ExpectedSchema.held) uses to_regprocedure, and its NULL is removed from the array.
// With no such signature the text is the plain strict ARRAY[...]::oid[] form.
const regprocedures = (fns: readonly string[], absentOk: ReadonlySet<string>) => {
  const lit = (fn: string) => `'${fn.replaceAll("'", "''")}'`;
  if (!fns.some((fn) => absentOk.has(fn))) return `ARRAY[${fns.map((fn) => `${lit(fn)}::regprocedure`).join(", ")}]::oid[]`;
  return `array_remove(ARRAY[${fns
    .map((fn) => (absentOk.has(fn) ? `to_regprocedure(${lit(fn)})::oid` : `${lit(fn)}::regprocedure::oid`))
    .join(", ")}]::oid[], NULL)`;
};

/**
 * The live gate SQL; `absentOk` is empty except for a release-target prefix image.
 * `allow` is the allowlists (tests pass altered copies; production never does).
 */
export function sessionsFunctionGateSql(
  absentOk: ReadonlySet<string> = new Set(),
  allow: { runtime: readonly string[]; consumer: readonly string[] } = {
    runtime: RUNTIME_APPLICATION_FUNCTIONS,
    consumer: CONSUMER_RUNTIME_FUNCTIONS,
  },
): string {
  return `DO $sessions_fn_gate$
DECLARE v text;
BEGIN
  SELECT string_agg(p.oid::regprocedure::text, ', ' ORDER BY 1) INTO v
    FROM pg_proc p
   WHERE p.pronamespace = coalesce(to_regnamespace('sessions')::oid, 0)
     AND (p.proacl IS NULL
          OR EXISTS (SELECT 1 FROM aclexplode(p.proacl) a WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE')
          OR (has_function_privilege(current_user, p.oid, 'EXECUTE')
              AND p.proowner <> (SELECT oid FROM pg_roles WHERE rolname = current_user)
              AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
              AND p.oid <> ALL (${regprocedures(allow.runtime, absentOk)})
              AND NOT (current_user = '${CONSUMER_RUNTIME_FUNCTIONS_ROLE}'
                       AND p.oid = ANY (${regprocedures(allow.consumer, absentOk)}))));
  IF v IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE = '55000',
      MESSAGE = 'live gate: sessions functions executable by PUBLIC or the runtime role: ' || v;
  END IF;
END
$sessions_fn_gate$`;
}
export const SESSIONS_FUNCTION_GATE_SQL = sessionsFunctionGateSql();

/** Runs `work` in one transaction on one connection (inTransaction, or a test double). */
export type Transact = <T>(work: (tx: SqlExecutor) => Promise<T>) => Promise<T>;

/** Upper bound for HOOPDB_ROLE_GATE_TIMEOUT_MS: a gate slower than this is misconfigured. */
export const ROLE_GATE_TIMEOUT_MAX_MS = 10_000;

function gateTimeoutMs(): number {
  const raw = process.env.HOOPDB_ROLE_GATE_TIMEOUT_MS;
  const ms = raw === undefined || raw === "" ? 2_000 : Number(raw);
  if (!Number.isInteger(ms) || ms < 1 || ms > ROLE_GATE_TIMEOUT_MAX_MS)
    throw Object.assign(new Error(`HOOPDB_ROLE_GATE_TIMEOUT_MS must be an integer 1..${ROLE_GATE_TIMEOUT_MAX_MS}`), {
      code: "gate_timeout_invalid",
    });
  return ms;
}

const MARKER_SQL = `SELECT generation, status FROM ${ROLE_VALIDATION_TABLE} WHERE name = $1`;

/**
 * Is HoopDb ready for this image, now? One transaction, READ ONLY and pinned to
 * READ COMMITTED, with its own statement_timeout (HOOPDB_ROLE_GATE_TIMEOUT_MS, default
 * 2000, at most ROLE_GATE_TIMEOUT_MAX_MS), never the migrator's advisory lock and never
 * cached. In order:
 *   1. the ledger is complete (else schema_pending);
 *   2. the marker is 'pass' for expected.generation (else validation_pending; cheap
 *      early exit, phase 2 is not run);
 *   3. phase 2 itself, the shared supabase/bootstrap/session_directory_search_worker_verify.sql
 *      (any error: role_validation_failed with its SQLSTATE, logged);
 *   4. the marker again, as the FINAL read (else validation_pending).
 * READ COMMITTED is deliberate: every statement takes a fresh snapshot, so the final read
 * sees a migrator that flipped the marker to 'pending' while phase 2 ran. Under
 * REPEATABLE READ it would reuse step 1's snapshot and miss that flip.
 *
 * The verdict holds as of the final read only (current-tick semantics): the caller acts
 * on it for one probe response or one claim. Any other error fails closed: a missing
 * ledger is schema_pending, a missing marker table validation_pending, anything else
 * role_validation_failed. The marker is generation, coordination and audit evidence; it
 * is never the sole authority.
 */
export async function schemaVerdict(
  expected: ExpectedSchema,
  transact: Transact,
  opts: { afterVerify?: () => Promise<void> } = {},
): Promise<SchemaVerdict> {
  type Stage = "config" | "ledger" | "marker" | "verify" | "final";
  let stage = "config" as Stage; // widened: it is advanced inside the transaction callback
  // Every input is read from `expected` exactly once, here, before any guard or await:
  // the caller's object is mutable, and a re-read after a SQL await could see a value
  // (e.g. an unregistered `held`) the checks below never validated. Only these locals
  // are used afterwards; `names` and `shas` are copied, `held` is deep-frozen.
  const held = expected.held;
  const names = [...expected.names];
  const shas = expected.shas === undefined ? undefined : { ...expected.shas };
  const { generation, dbMode } = expected;
  // `creates` is trusted only from heldScope(), which derives it from the tree's SQL
  // bytes; anything else could excuse a prefix-owned function. Refused before any SQL.
  if (held !== undefined && !isHeldScope(held)) {
    log.warn("live role validation gate closed", { error_code: "release_target_held_untrusted", reason: stage });
    return { ok: false, reason: "role_validation_failed", error_code: "release_target_held_untrusted" };
  }
  try {
    const timeoutMs = gateTimeoutMs();
    return await transact(async (tx): Promise<SchemaVerdict> => {
      await tx.query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY");
      await tx.query(`SET LOCAL statement_timeout = ${timeoutMs}`);
      await tx.query("SELECT set_config('hoopdb.db_mode', $1, true)", [dbMode ?? "unspecified"]);
      stage = "ledger";
      // The physical ledger goes through the migrator's own rename-alias verdict
      // (resolveRenamedLedger, in memory, never a write): exact original-name rows count
      // as their release names; any alias state the migrator refuses (collision, wrong
      // sha, missing repair, original or any other unaccepted sha under the release
      // name) leaves it missing, as does any row whose sha the migrator would refuse.
      const physical = new Map(
        (await tx.query<{ name: string; sha256: string }>("SELECT name, sha256 FROM sessions.__96bulls_migrations")).rows
          .map((r) => [r.name, r.sha256]),
      );
      const digests = shas ?? {};
      const { effective } = resolveRenamedLedger(physical, (n) => (Object.hasOwn(digests, n) ? digests[n] : undefined));
      // A recorded row counts only with a checksum the migrator would accept for the
      // planned file (its migration_changed guard), alias-adopted or not.
      const have = new Set(
        [...effective].filter(([n, sha]) => !Object.hasOwn(digests, n) || migrationChecksumMatches(n, sha, digests[n]!)).map(([n]) => n),
      );
      // The role shim, bootstrap and verify steps are not schema; the marker covers verify.
      const missing = names.filter((n) => !isPrerequisiteStep(n) && !have.has(n));
      if (missing.length) return { ok: false, reason: "schema_pending", count: missing.length };
      const passed = async () => {
        const m = (await tx.query<{ generation: string; status: string }>(MARKER_SQL, [ROLE_VALIDATION_NAME])).rows[0];
        return m?.status === "pass" && m.generation === generation;
      };
      // Release-target scope: a held step is never one of this image's steps (and is one
      // of the tree's, when shas are known), and only the functions of held steps the
      // ledger does not have may be absent.
      const scope = held ?? [];
      if (scope.some((h) => names.includes(h.name) || (shas && !Object.hasOwn(shas, h.name))))
        return { ok: false, reason: "role_validation_failed", error_code: "release_target_held_mismatch" };
      const absentOk = new Set(scope.filter((h) => !effective.has(h.name)).flatMap((h) => h.creates));
      stage = "marker";
      if (!(await passed())) return { ok: false, reason: "validation_pending" };
      stage = "verify";
      await tx.query(ROLE_VERIFY_SQL);
      await tx.query(TOKEN_VERIFIER_VERIFY_SQL);
      await tx.query(INGEST_SEED_VERIFY_SQL);
      await tx.query(INGEST_ROLE_VERIFY_SQL);
      await tx.query(absentOk.size ? sessionsFunctionGateSql(absentOk) : SESSIONS_FUNCTION_GATE_SQL);
      if (opts.afterVerify) await opts.afterVerify(); // test seam: a concurrent flip lands here
      stage = "final";
      if (!(await passed())) return { ok: false, reason: "validation_pending" };
      return { ok: true };
    });
  } catch (err) {
    const error_code = (err as { code?: string }).code ?? "role_gate_error";
    if (error_code === "42P01" && stage === "ledger")
      return { ok: false, reason: "schema_pending", count: names.filter((n) => !isPrerequisiteStep(n)).length };
    if (error_code === "42P01" && (stage === "marker" || stage === "final")) return { ok: false, reason: "validation_pending" };
    log.warn("live role validation gate closed", { error_code, reason: stage });
    return { ok: false, reason: "role_validation_failed", error_code };
  }
}

/**
 * Blocks until HoopDb is ready for this build (schemaVerdict): every migration
 * recorded in `sessions.__96bulls_migrations` and the Worker role validation marked
 * PASS for this build's generation.
 */
export async function waitForSchema(db: HoopDb, expected: ExpectedSchema, timeoutMs = 300_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let attempt = 0;
  let reason = "unreachable";
  for (;;) {
    try {
      const v = await schemaVerdict(expected, (work) => inTransaction(db, work));
      if (v.ok) return;
      reason = v.reason;
    } catch {
      // ledger not there yet
      reason = "schema_pending";
    }
    attempt += 1;
    if (Date.now() > deadline) throw new Error(`96bulls: hoopdb schema did not become ready (${reason})`);
    if (attempt % 5 === 1) log.info("waiting for hoopdb schema", { attempt, reason });
    await sleep(2_000);
  }
}
