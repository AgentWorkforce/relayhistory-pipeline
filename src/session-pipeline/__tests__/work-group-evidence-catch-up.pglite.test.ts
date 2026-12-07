import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { catchUpWorkGroupEvidence, catchUpTick, searchWorkKey } from "../search-jobs.ts";
import { publishedHead, type PublishedHead } from "./search-jobs-publication.ts";

const RPC = "sessions.work_group_evidence_catch_up_v1(integer)";
const RUNTIME = "work_group_evidence_runtime";

async function codeOf(work: () => Promise<unknown>): Promise<string> {
  try { await work(); return "ok"; }
  catch (error) { return String((error as { code?: string }).code ?? error); }
}

describe("hosted work-group evidence catch-up runtime boundary", () => {
  let head: PublishedHead;
  let db: PGlite;

  beforeAll(async () => {
    head = await publishedHead();
    db = head.db;
    await db.exec(`CREATE ROLE ${RUNTIME} NOLOGIN NOSUPERUSER NOINHERIT NOCREATEDB NOCREATEROLE NOBYPASSRLS;
      GRANT USAGE ON SCHEMA sessions TO ${RUNTIME};
      GRANT EXECUTE ON FUNCTION ${RPC} TO ${RUNTIME};`);
  }, 180_000);
  afterAll(async () => { await head?.close(); });

  async function resetMarked(): Promise<{ run: string; epoch: string }> {
    await db.exec("DELETE FROM sessions.pipeline_jobs WHERE stage='search-index'; TRUNCATE sessions.work_group_evidence_bootstrap_members");
    const run = crypto.randomUUID();
    const epoch = (await db.query<{ epoch: string }>(
      `UPDATE sessions.session_directory
          SET event_projection_ready=false,event_projection_epoch=event_projection_epoch+1
        WHERE (org_id,workspace_id,harness,session_id)=($1,$2,$3,$4)
        RETURNING event_projection_epoch::text AS epoch`,
      [head.scope.orgId, head.scope.workspaceId, head.scope.harness, head.scope.canonicalSessionId],
    )).rows[0]!.epoch;
    await db.query(
      `INSERT INTO sessions.work_group_evidence_bootstrap_members
         (run_id,member_no,org_id,workspace_id,harness,session_id)
       VALUES($1::uuid,1,$2,$3,$4,$5)`,
      [run, head.scope.orgId, head.scope.workspaceId, head.scope.harness, head.scope.canonicalSessionId],
    );
    return { run, epoch };
  }

  async function asRuntime<T>(work: () => Promise<T>): Promise<T> {
    await db.exec(`SET ROLE ${RUNTIME}`);
    try { return await work(); }
    finally { await db.exec("RESET ROLE"); }
  }

  test("the runtime can enqueue one normal managed wake within the cap but direct queue DML and the owner catch-up remain 42501", async () => {
    const { epoch } = await resetMarked();
    const denied = await asRuntime(async () => ({
      insert: await codeOf(() => db.query(
        `INSERT INTO sessions.pipeline_jobs(stage,work_key,trace_id,org_id,workspace_id,message)
         VALUES('search-index','forged',gen_random_uuid(),'o','w','{}'::jsonb)`,
      )),
      update: await codeOf(() => db.query("UPDATE sessions.pipeline_jobs SET attempts=0 WHERE stage='search-index'")),
      membership: await codeOf(() => db.query("UPDATE sessions.work_group_evidence_bootstrap_members SET erased=false")),
      ownerCatchUp: await codeOf(() => catchUpTick({ sql: db, pageSize: 1 })),
    }));
    expect(denied).toEqual({ insert: "42501", update: "42501", membership: "42501", ownerCatchUp: "42501" });

    const summary = await asRuntime(() => catchUpWorkGroupEvidence(db, 1));
    expect(summary).toEqual({ visited: 1, enqueued: 1, skipped: 0 });
    const jobs = (await db.query<{ stage: string; work_key: string; epoch: string; source: string; at: string }>(
      `SELECT stage,work_key,message->'payload'->>'epoch' AS epoch,
              message->'payload'->'clock'->>'source' AS source,
              message->'payload'->'clock'->>'at' AS at
         FROM sessions.pipeline_jobs WHERE stage='search-index'`,
    )).rows;
    expect(jobs).toEqual([{ stage: "search-index", work_key: searchWorkKey({
      orgId: head.scope.orgId, workspaceId: head.scope.workspaceId,
      harness: head.scope.harness, sessionId: head.scope.canonicalSessionId,
    }), epoch, source: "publish", at: expect.any(String) }]);
    expect(Number.isFinite(Date.parse(jobs[0]!.at))).toBe(true);
  }, 180_000);

  test("two concurrent calls coalesce to one same-epoch job, and both client and server enforce the hard cap", async () => {
    await resetMarked();
    await asRuntime(async () => {
      const [a, b] = await Promise.all([
        catchUpWorkGroupEvidence(db, 1),
        catchUpWorkGroupEvidence(db, 1),
      ]);
      expect(a).toEqual({ visited: 1, enqueued: 1, skipped: 0 });
      expect(b).toEqual({ visited: 1, enqueued: 1, skipped: 0 });
    });
    expect((await db.query<{ count: number }>(
      "SELECT count(*)::int AS count FROM sessions.pipeline_jobs WHERE stage='search-index'",
    )).rows).toEqual([{ count: 1 }]);
    await expect(catchUpWorkGroupEvidence(db, 0)).rejects.toThrow(/limit must be an integer from 1 to 500/);
    await expect(catchUpWorkGroupEvidence(db, 501)).rejects.toThrow(/limit must be an integer from 1 to 500/);
    expect(await asRuntime(() => codeOf(() => db.query(
      "SELECT * FROM sessions.work_group_evidence_catch_up_v1(501)",
    )))).toBe("22023");
  }, 180_000);

  test("catalog pins the owner, SECURITY DEFINER boundary, search path, timeout and runtime-only grant", async () => {
    const row = (await db.query<{
      owner: string; table_owner: string; secdef: boolean; config: string[];
      public_exec: boolean; grantees: string[];
    }>(
      `SELECT pg_get_userbyid(p.proowner) AS owner,
              (SELECT tableowner FROM pg_tables WHERE schemaname='sessions' AND tablename='work_group_evidence_bootstrap_members') AS table_owner,
              p.prosecdef AS secdef,p.proconfig AS config,
              EXISTS(SELECT 1 FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
                      WHERE a.grantee=0 AND a.privilege_type='EXECUTE') AS public_exec,
              coalesce((SELECT array_agg(DISTINCT pg_get_userbyid(a.grantee) ORDER BY pg_get_userbyid(a.grantee))
                          FROM aclexplode(p.proacl) a
                         WHERE a.grantee<>0 AND a.grantee<>p.proowner AND a.privilege_type='EXECUTE'),'{}') AS grantees
         FROM pg_proc p WHERE p.oid=$1::regprocedure`,
      [RPC],
    )).rows[0]!;
    expect(row).toEqual({
      owner: row.table_owner,
      table_owner: row.table_owner,
      secdef: true,
      config: ["search_path=pg_catalog, pg_temp", "lock_timeout=250ms"],
      public_exec: false,
      grantees: [RUNTIME],
    });
  });
});
