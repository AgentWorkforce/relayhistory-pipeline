import pg, { type PoolClient } from "pg";
import { setTimeout as delay } from "node:timers/promises";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { log } from "../shared/log.ts";
import { postgresConnectionString, postgresTlsOptions } from "../shared/postgres-tls.ts";
import { tenant } from "./contract.ts";
import { linearControl } from "./control.ts";
import { verifyLinearBundle } from "./manifest.ts";
import { linearRunner } from "./runner.ts";
import { linearStore, type Transaction } from "./store.ts";

const ROLE = "bulls96_plugin_runner";
const locked = `hashtextextended(jsonb_build_array('linear-plugin-worker-v1', $1::text, $2::text)::text, 0)`;

async function assertPrincipal(db: PoolClient): Promise<void> {
  const { rows } = await db.query<{ ok: boolean }>(`
    SELECT current_user = $1 AND session_user = $1 AND NOT (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)
      AND NOT pg_has_role(current_user, 'service_role', 'MEMBER') AS ok
      FROM pg_roles WHERE rolname = current_user`, [ROLE]);
  if (rows[0]?.ok !== true) throw new Error("linear_plugin_database_role_invalid");
}

function transaction(client: PoolClient): Transaction {
  const query: SqlExecutor = {
    async query<R>(sql: string, values?: unknown[]) {
      const result = await client.query(sql, values);
      return { rows: result.rows as R[] };
    },
  };
  return async (run) => {
    await client.query("BEGIN ISOLATION LEVEL READ COMMITTED");
    try {
      const value = await run(query);
      await client.query("COMMIT");
      return value;
    } catch (error) {
      await client.query("ROLLBACK").catch(() => {});
      throw error;
    }
  };
}

export async function linearPluginMain(env: NodeJS.ProcessEnv, signal: AbortSignal): Promise<void> {
  if (env.LINEAR_PLUGIN_RUNNER_ENABLED !== "true") return;
  if (!verifyLinearBundle()) throw new Error("linear_plugin_bundle_invalid");
  const scope = tenant.parse({ orgId: env.LINEAR_PLUGIN_ORG_ID, workspaceId: env.LINEAR_PLUGIN_WORKSPACE_ID });
  const dsn = env.LINEAR_PLUGIN_DATABASE_URL;
  if (!dsn || !env.LINEAR_PLUGIN_CONTROL_ORIGIN || !env.LINEAR_PLUGIN_CONTROL_BEARER)
    throw new Error("linear_plugin_settings_missing");
  const control = linearControl({
    origin: env.LINEAR_PLUGIN_CONTROL_ORIGIN, scope, bearer: () => env.LINEAR_PLUGIN_CONTROL_BEARER ?? "",
  });
  const pool = new pg.Pool({
    connectionString: postgresConnectionString(dsn), ssl: postgresTlsOptions(env),
    max: 1, connectionTimeoutMillis: 5000, statement_timeout: 5000, application_name: "linear-plugin-runner",
  });
  const key = [scope.orgId, scope.workspaceId];
  try {
    while (!signal.aborted) {
      let client: PoolClient | undefined;
      try {
        client = await pool.connect();
        await assertPrincipal(client);
        const lock = await client.query<{ ok: boolean }>(`SELECT pg_try_advisory_lock(${locked}) AS ok`, key);
        if (lock.rows[0]?.ok) {
          const run = linearRunner({
            scope, control, store: linearStore(scope, transaction(client)),
            live: env.LINEAR_PLUGIN_LIVE_WRITES === "true",
            report: (outcome) => log.info("Linear plugin tick", { stage: "linear-plugin", outcome }),
          });
          while (!signal.aborted) {
            await run();
            await delay(10_000, undefined, { signal });
          }
        }
      } catch {
        if (!signal.aborted) log.warn("Linear plugin tick failed", { stage: "linear-plugin", outcome: "retry" });
      } finally {
        // A closed session always relinquishes a lock, including a broken connection.
        client?.release(true);
      }
      if (!signal.aborted) await delay(10_000, undefined, { signal }).catch(() => {});
    }
  } finally {
    await pool.end();
  }
}

if (import.meta.main) {
  const controller = new AbortController();
  const shutdown = () => controller.abort();
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);
  await linearPluginMain(process.env, controller.signal);
}
