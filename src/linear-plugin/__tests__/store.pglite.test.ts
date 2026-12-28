import { afterAll, beforeAll, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { PGlite, type Transaction as LiteTransaction } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { runMigrations } from "../../hoopdb/migrate.ts";
import { linearStore, type Transaction } from "../store.ts";

setDefaultTimeout(60_000);
const socket = process.env.LINEAR_PLUGIN_TEST_PG_SOCKET;
const db = socket ? postgres(socket) : new PGlite({ extensions: { btree_gin, pg_trgm } });

/** The opt-in PostgreSQL proof uses an isolated temporary Unix socket and the same fixtures. */
function postgres(socketPath: string) {
  const pool = new pg.Pool({ host: socketPath, database: "postgres", user: "postgres", port: 55470 });
  const executor = (client: Pick<pg.Pool, "query"> | Pick<pg.PoolClient, "query">) => ({
    async query<R>(text: string, values?: unknown[]) {
      const answer = await client.query(text, values);
      return { rows: (Array.isArray(answer) ? answer.at(-1)?.rows ?? [] : answer.rows) as R[] };
    },
    async exec(text: string) { await client.query(text); },
  });
  return {
    ...executor(pool),
    async transaction<R>(run: (tx: Pick<LiteTransaction, "query" | "exec">) => Promise<R>) {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        const value = await run(executor(client) as Pick<LiteTransaction, "query" | "exec">);
        await client.query("COMMIT");
        return value;
      } catch (error) {
        await client.query("ROLLBACK");
        throw error;
      } finally { client.release(); }
    },
    close: () => pool.end(),
  };
}
const read = (file: string) => readFileSync(new URL(`../../../supabase/plugins/linear/${file}`, import.meta.url), "utf8");
const scope = { orgId: "org-a", workspaceId: "workspace-a" };
const tenant = [scope.orgId, scope.workspaceId];
const issue = { id: randomUUID(), key: "ENG-123", title: "Repair runner timeout" };
const as = <T>(role: string, work: (tx: Pick<LiteTransaction, "query" | "exec">) => Promise<T>) => db.transaction(async (tx) => {
  await tx.exec(`SET LOCAL ROLE ${role}`);
  return work(tx);
});
const runner: Transaction = (work) => as("bulls96_plugin_runner", work);
const store = linearStore(scope, runner);

beforeAll(async () => {
  await runMigrations({
    async query<R>(text: string, params?: unknown[]) {
      if (socket || params?.length) return db.query<R>(text, params);
      const results = await db.exec(text);
      return { rows: (results?.at(-1)?.rows ?? []) as R[] };
    },
  }, { profile: { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" } });
  await db.exec(read("20261228090000_linear_plugin.sql"));
});
afterAll(async () => { await db.close(); });

async function add(session: string) {
  const { rows } = await db.query<{ id: string }>(`
    INSERT INTO sessions.session_analysis_jobs_v2
      (org_id, workspace_id, session_id, harness, status, analysis_version, schema_version, model_version,
       result_s3_key, result_sha256, result_bytes, completed_at)
    VALUES ($1, $2, $3, 'claude', 'completed', 'v1', 1, 'test', 'fake/result', repeat('a', 64), 1, now())
    RETURNING id`, [...tenant, session]);
  const enqueue = () => as("service_role", (tx) => tx.query<{ queued: boolean }>(
    "SELECT sessions.linear_plugin_enqueue_v1($1, $2, $3) AS queued", [rows[0]!.id, [issue.key], []],
  ));
  expect((await enqueue()).rows[0]?.queued).toBe(true);
  return enqueue;
}

test("dedicated role only, tenant isolation, replay, shared rewrite, and last-session verified erase", async () => {
  await store.saveIndex([issue]);
  await expect(as("service_role", (tx) => tx.query("SELECT * FROM sessions.linear_plugin_tickets"))).rejects.toThrow();
  expect(await linearStore({ orgId: "org-b", workspaceId: "workspace-a" }, runner).tickets()).toEqual([]);
  expect(await store.tickets()).toEqual([issue]);

  const replay = await add("session-a");
  expect((await replay()).rows[0]?.queued).toBe(false);
  await add("session-b");
  const itemA = (await store.takeCompletion())!;
  await store.finish(itemA, "group-a", "owner-a", [issue]);
  const itemB = (await store.takeCompletion())!;
  await store.finish(itemB, "group-a", "owner-a", [issue]);
  const initial = (await store.takeComment(true, []))!;
  expect(initial.sessions).toBe(2);
  await store.settle(initial, "rewritten");

  await db.query(`INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id)
    VALUES ($1, $2, 'claude', $3)`, [...tenant, itemA.session_id]);
  await db.exec("UPDATE sessions.linear_plugin_budget SET next_attempt_at = now()");
  const rewrite = (await store.takeComment(false, []))!;
  expect(rewrite).toMatchObject({ sessions: 1, erasure: true, comment_id: initial.comment_id });
  await store.settle(rewrite, "rewritten");

  await db.query(`INSERT INTO sessions.relayfacts_erasure_fences (org_id, workspace_id, source, session_id, request_id)
    VALUES ($1, $2, 'claude', $3, $4)`, [...tenant, itemB.session_id, randomUUID()]);
  await db.exec("UPDATE sessions.linear_plugin_budget SET next_attempt_at = now()");
  const remove = (await store.takeComment(false, []))!;
  expect(remove).toMatchObject({ sessions: 0, erasure: true, comment_id: initial.comment_id });
  await store.settle(remove, "absent");
  const receipts = await db.query(
    "SELECT result, verified_at IS NOT NULL AS verified FROM sessions.linear_plugin_erase_receipts ORDER BY revision",
  );
  expect(receipts.rows).toEqual([{ result: "rewritten", verified: true }, { result: "absent", verified: true }]);
  expect((await replay()).rows[0]?.queued).toBe(false);
});
