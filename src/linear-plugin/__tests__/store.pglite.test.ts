import { afterAll, beforeAll, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { PGlite, type Transaction as LiteTransaction } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { runMigrations, type MigrationProfile } from "../../hoopdb/migrate.ts";
import { sessionsFunctionAclPreview } from "../../hoopdb/migrate-guards.ts";
import { SESSIONS_FUNCTION_GATE_SQL } from "../../shared/db.ts";
import { erasureRewriteRule, renderComment, sha256, type Aggregate, type Operation, type Output } from "../contract.ts";
import { ERASE_REWRITE_REQUIRES_DELETE, linearControl } from "../control.ts";
import { reconcile } from "../runner.ts";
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

const profile: MigrationProfile = {
  mode: "selfhosted", shim: true, bootstrap: true, verify: true,
  runtimeRole: "bulls96_runtime", runtimeLogin: true, functionBoundary: "global-default-revoke",
};
const client = {
  async query<R>(text: string, params?: unknown[]) {
    if (socket || params?.length) return db.query<R>(text, params);
    const results = await db.exec(text);
    return { rows: (results?.at(-1)?.rows ?? []) as R[] };
  },
};
const migrate = () => runMigrations(client, { profile });

beforeAll(async () => {
  await db.exec(`CREATE ROLE bulls96_runtime LOGIN NOINHERIT;
    ALTER DEFAULT PRIVILEGES FOR ROLE postgres REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
    DO $$ BEGIN EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC', current_database()); END $$;`);
  await migrate();
  // No optional schema: the same migrator must accept the base ACL.
  await migrate();
  await db.exec(read("20261228090000_linear_plugin.sql"));
});
afterAll(async () => { await db.close(); });

async function add(session: string, target = tenant, ticket = issue, role = "service_role") {
  const { rows } = await db.query<{ id: string }>(`
    INSERT INTO sessions.session_analysis_jobs_v2
      (org_id, workspace_id, session_id, harness, status, analysis_version, schema_version, model_version,
       result_s3_key, result_sha256, result_bytes, completed_at)
    VALUES ($1, $2, $3, 'claude', 'completed', 'v1', 1, 'test', 'fake/result', repeat('a', 64), 1, now())
    RETURNING id`, [...target, session]);
  const enqueue = () => as(role, (tx) => tx.query<{ queued: boolean }>(
    "SELECT sessions.linear_plugin_enqueue_v1($1, $2, $3) AS queued", [rows[0]!.id, [ticket.key], []],
  ));
  expect((await enqueue()).rows[0]?.queued).toBe(true);
  return enqueue;
}

test("B5 migrate grants the installed enqueue function to bulls96_runtime and preserves it", async () => {
  const preview = await sessionsFunctionAclPreview(client, profile.runtimeRole);
  expect(preview.function_acl_missing).toContain("sessions.linear_plugin_enqueue_v1(uuid,text[],text[]): bulls96_runtime:EXECUTE");
  expect(preview.function_acl_missing_refused).toEqual([]);
  expect(await migrate()).toMatchObject({ applied: 0 });
  const target = ["org-runtime", "workspace-runtime"];
  const replay = await add("runtime-session", target, issue, profile.runtimeRole);
  await as(profile.runtimeRole, (tx) => tx.exec(SESSIONS_FUNCTION_GATE_SQL));
  const grants = await db.query<{ function_name: string; allowed: boolean }>(`
    SELECT signature AS function_name, has_function_privilege($1, signature, 'EXECUTE') AS allowed
    FROM unnest(ARRAY[
      'sessions.linear_plugin_enqueue_v1(uuid,text[],text[])',
      'sessions.linear_plugin_context_v1(text,text,text,text)',
      'sessions.linear_plugin_fence_v1()',
      'sessions.linear_plugin_lock_v1(text,text)'
    ]) AS signature ORDER BY signature`, [profile.runtimeRole]);
  expect(grants.rows.filter(({ allowed }) => allowed).map(({ function_name }) => function_name))
    .toEqual(["sessions.linear_plugin_enqueue_v1(uuid,text[],text[])"]);
  await expect(as(profile.runtimeRole, (tx) => tx.query("SELECT * FROM sessions.linear_plugin_outbox"))).rejects.toMatchObject({ code: "42501" });

  expect(await migrate()).toMatchObject({ applied: 0 });
  expect((await replay()).rows[0]?.queued).toBe(false);
  await add("runtime-session-second-pass", target, issue, profile.runtimeRole);
});

test("migrate succeeds after opt-in install and refuses an extra grant or routine", async () => {
  expect(await migrate()).toMatchObject({ applied: 0 });
  const extra = await sessionsFunctionAclPreview(client, profile.runtimeRole);
  expect(extra.function_acl_drift_extra).toEqual([]);
  expect(extra.function_acl_missing_refused).toEqual([]);
  await db.exec(`GRANT EXECUTE ON FUNCTION sessions.linear_plugin_enqueue_v1(uuid,text[],text[]) TO authenticated;
    CREATE FUNCTION sessions.linear_plugin_unreviewed() RETURNS integer LANGUAGE sql AS 'SELECT 1';`);
  try {
    await expect(migrate()).rejects.toMatchObject({ code: "function_acl_drift" });
    const drift = await sessionsFunctionAclPreview(client, profile.runtimeRole);
    expect(drift.function_acl_drift_extra.join("\n")).toContain("linear_plugin_enqueue_v1(uuid,text[],text[]): authenticated:EXECUTE");
    expect(drift.function_acl_drift_extra.join("\n")).toContain("linear_plugin_unreviewed()");
  } finally {
    await db.exec(`REVOKE EXECUTE ON FUNCTION sessions.linear_plugin_enqueue_v1(uuid,text[],text[]) FROM authenticated;
      DROP FUNCTION sessions.linear_plugin_unreviewed();`);
  }
  expect(await migrate()).toMatchObject({ applied: 0 });
});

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

/** Real storage and HTTPS client with a simulated Control response using the shared rewrite rule. */
function erasureWorld(workspaceId: string) {
  const identity = { orgId: "org-erase", workspaceId };
  const state = linearStore(identity, runner);
  const ticket = { ...issue, id: randomUUID() };
  const remote = new Map<string, string>();
  const retired = new Set<string>();
  const control = linearControl({
    origin: "https://control.example.test", scope: identity, bearer: () => "plg_linear_" + "x".repeat(32),
    fetcher: (async (url: URL, init: RequestInit) => {
      const operation = url.pathname.split("/").at(-1) as Operation;
      const { input } = JSON.parse(String(init.body)) as { input: { commentId: string; aggregate: Aggregate; erasure: boolean } };
      const prior = remote.get(input.commentId);
      if (operation === "findComment")
        return Response.json(prior ? { present: true, digest: sha256(prior) } : { present: false } satisfies Output<"findComment">);
      if (operation === "deleteComment") {
        retired.add(input.commentId);
        remote.delete(input.commentId);
      } else if (operation === "createComment") {
        expect(retired.has(input.commentId)).toBe(false);
        remote.set(input.commentId, renderComment(input.aggregate));
      } else if (operation === "updateComment") {
        if (input.erasure && erasureRewriteRule(prior!, input.aggregate) !== "allow")
          return Response.json({ error: ERASE_REWRITE_REQUIRES_DELETE }, { status: 409 });
        remote.set(input.commentId, renderComment(input.aggregate));
      } else throw new Error("unexpected operation");
      return Response.json({ accepted: true });
    }) as typeof fetch,
  });
  const date = (daysAgo: number) => new Date(Date.now() - daysAgo * 86_400_000);
  return {
    async complete(session: string, owner: string, daysAgo: number) {
      await add(session, [identity.orgId, workspaceId], ticket);
      const item = (await state.takeCompletion())!;
      await state.finish({ ...item, completed_at: date(daysAgo) }, "group", owner, [ticket]);
    },
    async erase(session: string) {
      await db.query(`INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id)
        VALUES ($1, $2, 'claude', $3)`, [identity.orgId, workspaceId, session]);
    },
    async tick(live: boolean, optedOut: string[] = []) {
      await db.query("UPDATE sessions.linear_plugin_budget SET next_attempt_at=now() WHERE org_id=$1 AND workspace_id=$2", [identity.orgId, workspaceId]);
      await db.query("UPDATE sessions.linear_plugin_comments SET next_attempt_at=now() WHERE org_id=$1 AND workspace_id=$2", [identity.orgId, workspaceId]);
      const comment = await state.takeComment(live, optedOut);
      if (!comment) return;
      await state.settle(comment, await reconcile(control, comment));
    },
    body() { return [...remote.values()][0]; },
    expected(sessions: number, daysAgo: number) {
      return renderComment({ sessions, lastCompletedOn: date(daysAgo).toISOString().slice(0, 10) });
    },
    async receipts() {
      return (await db.query(`SELECT session_id, result FROM sessions.linear_plugin_erase_receipts
        WHERE org_id=$1 AND workspace_id=$2 ORDER BY revision`, [identity.orgId, workspaceId])).rows;
    },
  };
}

test("B2 pending completion remains eligible for a live update after a shared rewrite", async () => {
  const w = erasureWorld("pending");
  await w.complete("a", "x", 3);
  await w.complete("b", "x", 2);
  await w.tick(true);
  expect(w.body()).toBe(w.expected(2, 2));
  await w.complete("c", "x", 1);
  await w.erase("a");
  await w.tick(false);
  expect(w.body()).toBe(w.expected(1, 2));
  await w.tick(true);
  expect(w.body()).toBe(w.expected(2, 1));
  await w.erase("b");
  await w.tick(false);
  expect(w.body()).toBe(w.expected(1, 1));
  expect(await w.receipts()).toEqual([{ session_id: "a", result: "rewritten" }, { session_id: "b", result: "rewritten" }]);
});

test("B2 a published owner returning from opt-out can keep the count and move the date", async () => {
  const w = erasureWorld("returning-owner");
  await w.complete("a", "x", 1);
  await w.tick(true);
  await w.complete("b", "y", 2);
  await w.tick(true, ["x"]);
  expect(w.body()).toBe(w.expected(1, 2));
  await w.erase("b");
  await w.tick(false);
  expect(w.body()).toBe(w.expected(1, 1));
  expect(await w.receipts()).toEqual([{ session_id: "b", result: "rewritten" }]);
});

test("B2 cleanup retires rather than growing a comment while live writes are disabled", async () => {
  const w = erasureWorld("growth");
  await w.complete("a", "x", 1);
  await w.complete("b", "x", 2);
  await w.tick(true);
  await w.complete("c", "y", 3);
  await w.tick(true, ["x"]);
  await w.erase("c");
  await w.tick(false);
  expect(w.body()).toBeUndefined();
  expect(await w.receipts()).toEqual([{ session_id: "c", result: "absent" }]);
  await w.tick(true);
  expect(w.body()).toBe(w.expected(2, 1));
});
