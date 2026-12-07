import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { catchUpWorkGroupEvidence, catchUpTick, claimSearchJobs, searchWorkKey, settleSearchJob, SEARCH_JOB_MAX_ATTEMPTS } from "../search-jobs.ts";
import { publishedHead, siblingHead, type PublishedHead } from "./search-jobs-publication.ts";

const RPC = "sessions.work_group_evidence_catch_up_run_v1(integer)";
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
    await db.exec(`DELETE FROM sessions.pipeline_jobs WHERE stage='search-index';
      DELETE FROM sessions.pipeline_dead_letters WHERE stage='search-index';
      TRUNCATE sessions.work_group_evidence_bootstrap_members;
      UPDATE sessions.work_group_evidence_catch_up_cursor
         SET created_at=NULL,run_id=NULL,member_no=NULL`);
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

  async function addTrustedMarked(sessionId: string): Promise<{ epoch: string; workKey: string }> {
    const run = crypto.randomUUID();
    await db.transaction(async (tx) => {
      await tx.exec("SET LOCAL session_replication_role=replica");
      await tx.query(
        `INSERT INTO sessions.session_index
         SELECT (jsonb_populate_record(NULL::sessions.session_index,
                  to_jsonb(p) || jsonb_build_object(
                    'session_id',$1::text,'canonical_session_id',$1::text,
                    'machine_id','trusted-machine','canonical_machine_id','trusted-machine',
                    'manifest_key','trusted/import/' || $1::text || '/manifest.json',
                    'trace_id',$2::uuid,'indexed_at','2026-11-02T00:00:00Z'))).*
           FROM sessions.session_index AS p
          WHERE p.manifest_key=$3::text LIMIT 1`,
        [sessionId, crypto.randomUUID(), head.key],
      );
      await tx.query(
        `INSERT INTO sessions.session_directory
         SELECT (jsonb_populate_record(NULL::sessions.session_directory,
                  to_jsonb(d) || jsonb_build_object(
                    'session_id',$1::text,'event_projection_ready',false,
                    'event_projection_epoch',7))).*
           FROM sessions.session_directory AS d
          WHERE (d.org_id,d.workspace_id,d.harness,d.session_id)=
                ($2::text,$3::text,$4::text,$5::text)`,
        [sessionId, head.scope.orgId, head.scope.workspaceId, head.scope.harness, head.scope.canonicalSessionId],
      );
      await tx.query(
        `INSERT INTO sessions.work_group_evidence_bootstrap_members
           (run_id,member_no,org_id,workspace_id,harness,session_id)
         VALUES($1::uuid,1,$2,$3,$4,$5)`,
        [run, head.scope.orgId, head.scope.workspaceId, head.scope.harness, sessionId],
      );
    });
    return { epoch: "7", workKey: searchWorkKey({
      orgId: head.scope.orgId, workspaceId: head.scope.workspaceId,
      harness: head.scope.harness, sessionId,
    }) };
  }

  async function addAuthorityRefusedManaged(sessionId: string, ordinal: number): Promise<void> {
    await addTrustedMarked(sessionId);
    const generation = crypto.randomUUID();
    const attempt = crypto.randomUUID();
    const origin = `catchup-refused-${ordinal}`;
    const key = `trusted/import/${sessionId}/manifest.json`;
    await db.transaction(async (tx) => {
      await tx.exec("SET LOCAL session_replication_role=replica");
      const clone = (table: string, where: string, patch: Record<string, unknown>, args: unknown[] = []) => tx.query(
        `INSERT INTO sessions.${table}
         SELECT (jsonb_populate_record(NULL::sessions.${table},to_jsonb(t) || $1::jsonb)).*
           FROM sessions.${table} AS t WHERE ${where}`,
        [JSON.stringify(patch), ...args],
      );
      await clone("ingest_publication_generations",
        "generation=(SELECT generation FROM sessions.ingest_publication_heads WHERE current_key=$2)", {
          generation, prefix: `catchup-refused-${ordinal}-${generation}`,
          origin_id: origin, state: "live",
        }, [head.key]);
      await clone("ingest_publication_attempts",
        "attempt_token=(SELECT attempt_token FROM sessions.ingest_publication_images WHERE manifest_key=$2)", {
          attempt_token: attempt, origin_id: origin,
        }, [head.key]);
      await clone("ingest_publication_images", "manifest_key=$2", {
        attempt_token: attempt, generation, manifest_key: key,
      }, [head.key]);
      // reset_epoch is deliberately stale. Discovery can prove the live image
      // and clock, but the fresh authority lock must refuse it.
      await clone("ingest_publication_heads", "current_key=$2", {
        origin_id: origin, source: `catchup-refused-source-${ordinal}`,
        session_id: sessionId, physical_source: head.scope.harness,
        physical_session: sessionId, machine_id: "trusted-machine",
        generation, current_key: key, state: "live", reset_epoch: 99_000 + ordinal,
      }, [head.key]);
      await tx.query(
        `UPDATE sessions.work_group_evidence_bootstrap_members
            SET created_at='2026-01-01T00:00:00Z'::timestamptz
                           + ($1::int * interval '1 second')
          WHERE session_id=$2`,
        [ordinal, sessionId],
      );
    });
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
      cursorRead: await codeOf(() => db.query("SELECT * FROM sessions.work_group_evidence_catch_up_cursor")),
      cursor: await codeOf(() => db.query("UPDATE sessions.work_group_evidence_catch_up_cursor SET member_no=1")),
      health: await codeOf(() => db.query("UPDATE sessions.work_group_evidence_catch_up_health SET visited=0")),
      ownerCatchUp: await codeOf(() => catchUpTick({ sql: db, pageSize: 1 })),
    }));
    expect(denied).toEqual({ insert: "42501", update: "42501", membership: "42501",
      cursorRead: "42501", cursor: "42501", health: "42501", ownerCatchUp: "42501" });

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
    expect((await db.query<{ healthy: boolean }>(
      "SELECT last_success_at >= clock_timestamp()-interval '5 minutes' AS healthy FROM sessions.work_group_evidence_catch_up_health",
    )).rows).toEqual([{ healthy: true }]);
  }, 180_000);

  test("two concurrent calls coalesce to one same-epoch job, and both client and server enforce the hard enqueue cap", async () => {
    await resetMarked();
    await addTrustedMarked("cursor-race-successor");
    await asRuntime(async () => {
      const [a, b] = await Promise.all([
        catchUpWorkGroupEvidence(db, 1),
        catchUpWorkGroupEvidence(db, 1),
      ]);
      expect(a.enqueued + b.enqueued).toBe(2);
      expect(a.visited + b.visited).toBe(a.enqueued + b.enqueued);
      expect(a.skipped + b.skipped).toBe(0);
    });
    expect((await db.query<{ count: number }>(
      "SELECT count(*)::int AS count FROM sessions.pipeline_jobs WHERE stage='search-index'",
    )).rows).toEqual([{ count: 2 }]);
    await expect(catchUpWorkGroupEvidence(db, 0)).rejects.toThrow(/limit must be an integer from 1 to 500/);
    await expect(catchUpWorkGroupEvidence(db, 501)).rejects.toThrow(/limit must be an integer from 1 to 500/);
    expect(await asRuntime(() => codeOf(() => db.query(
      "SELECT * FROM sessions.work_group_evidence_catch_up_run_v1(501)",
    )))).toBe("22023");
  }, 180_000);

  test("a pending managed scope does not consume the cap ahead of a trusted import", async () => {
    await resetMarked();
    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 1, enqueued: 1, skipped: 0 });
    const trusted = await addTrustedMarked("trusted-canonical");

    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 1, enqueued: 1, skipped: 0 });
    expect((await db.query<{ work_key: string; epoch: string; source: string }>(
      `SELECT work_key,message->'payload'->>'epoch' AS epoch,
              message->'payload'->'clock'->>'source' AS source
         FROM sessions.pipeline_jobs WHERE work_key=$1`, [trusted.workKey],
    )).rows).toEqual([{ work_key: trusted.workKey, epoch: trusted.epoch, source: "pointer" }]);
  }, 180_000);

  test("a pointer ever claimed by a publication head stays managed and fails closed without a live head", async () => {
    const trusted = await addTrustedMarked("retired-managed");
    await db.transaction(async (tx) => {
      await tx.exec("SET LOCAL session_replication_role=replica");
      await tx.query(
        `INSERT INTO sessions.ingest_publication_heads
         SELECT (jsonb_populate_record(NULL::sessions.ingest_publication_heads,
                  to_jsonb(h) || $1::jsonb)).*
           FROM sessions.ingest_publication_heads AS h
          WHERE h.current_key=$2 LIMIT 1`,
        [JSON.stringify({
          origin_id: "retired-origin", source: "retired-source", session_id: "retired-session",
          physical_source: "retired-source", physical_session: "retired-physical", machine_id: "retired-machine",
          generation: crypto.randomUUID(), current_key: "trusted/import/retired-managed/manifest.json", state: "retired",
        }), head.key],
      );
    });

    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 0, enqueued: 0, skipped: 0 });
    expect((await db.query<{ count: number }>(
      "SELECT count(*)::int AS count FROM sessions.pipeline_jobs WHERE work_key=$1", [trusted.workKey],
    )).rows).toEqual([{ count: 0 }]);
  }, 180_000);

  test("a current PASS generation can authorize a still-live publication while its historical provenance stays unchanged", async () => {
    const { epoch } = await resetMarked();
    const original = (await db.query<{ generation: string }>(
      "SELECT generation FROM sessions.__96bulls_role_validation WHERE name='session_directory_search_worker' AND status='pass'",
    )).rows[0]!.generation;
    const successor = "b".repeat(64);
    expect(original).not.toBe(successor);
    await db.query(
      "UPDATE sessions.__96bulls_role_validation SET generation=$1 WHERE name='session_directory_search_worker'",
      [successor],
    );
    try {
      expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
        .toEqual({ visited: 1, enqueued: 1, skipped: 0 });
      expect((await db.query<{ epoch: string; provenance: string; live_generation: string }>(
        `SELECT message->'payload'->>'epoch' AS epoch,
                message->'payload'->>'schema_generation' AS provenance,
                message->'payload'->>'generation' AS live_generation
           FROM sessions.pipeline_jobs WHERE stage='search-index'`,
      )).rows).toEqual([{
        epoch,
        provenance: original,
        live_generation: expect.stringMatching(/^[0-9a-f-]{36}$/),
      }]);
    } finally {
      await db.query(
        "UPDATE sessions.__96bulls_role_validation SET generation=$1 WHERE name='session_directory_search_worker'",
        [original],
      );
    }
  }, 180_000);

  test("an exhausted same-epoch letter stays parked instead of being silently restarted", async () => {
    await resetMarked();
    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 1, enqueued: 1, skipped: 0 });
    for (let attempt = 1; attempt <= SEARCH_JOB_MAX_ATTEMPTS; attempt++) {
      const [claimed] = await claimSearchJobs(db, 1);
      expect(claimed?.attempts).toBe(attempt);
      const settled = await settleSearchJob(db, claimed!, "exhausted");
      expect(settled.applied).toBe(true);
      if (attempt < SEARCH_JOB_MAX_ATTEMPTS)
        await db.exec("UPDATE sessions.pipeline_jobs SET visible_at='2000-01-01' WHERE stage='search-index'");
    }
    expect((await db.query<{ state: string }>(
      "SELECT state FROM sessions.pipeline_dead_letters WHERE stage='search-index'",
    )).rows).toEqual([{ state: "dead" }]);
    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 0, enqueued: 0, skipped: 0 });
    expect((await db.query<{ jobs: number; letters: number }>(
      `SELECT (SELECT count(*)::int FROM sessions.pipeline_jobs WHERE stage='search-index') AS jobs,
              (SELECT count(*)::int FROM sessions.pipeline_dead_letters
                WHERE stage='search-index' AND state='dead') AS letters`,
    )).rows).toEqual([{ jobs: 0, letters: 1 }]);
  }, 180_000);

  test("known-invalid rows stay outside the cap despite interleaved write transactions", async () => {
    await resetMarked();
    await db.query(
      `DELETE FROM sessions.work_group_evidence_bootstrap_members
        WHERE (org_id,workspace_id,harness,session_id)=($1,$2,$3,$4)`,
      [head.scope.orgId, head.scope.workspaceId, head.scope.harness, head.scope.canonicalSessionId],
    );
    const invalid = await addTrustedMarked("invalid-epoch");
    await db.query(
      `UPDATE sessions.session_directory
          SET event_projection_epoch=9007199254740992
        WHERE (org_id,workspace_id,harness,session_id)=($1,$2,$3,$4)`,
      [head.scope.orgId, head.scope.workspaceId, head.scope.harness, "invalid-epoch"],
    );
    const healthy = await addTrustedMarked("healthy-after-skip");
    await db.exec("CREATE TEMP TABLE IF NOT EXISTS catch_up_xid_noise(n bigint)");

    const calls = [];
    for (let n = 0; n < 4; n++) {
      calls.push(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)));
      await db.query("INSERT INTO catch_up_xid_noise VALUES($1)", [n]);
    }
    expect(calls).toEqual([
      { visited: 1, enqueued: 1, skipped: 0 },
      { visited: 0, enqueued: 0, skipped: 0 },
      { visited: 0, enqueued: 0, skipped: 0 },
      { visited: 0, enqueued: 0, skipped: 0 },
    ]);
    expect((await db.query<{ work_key: string }>(
      "SELECT work_key FROM sessions.pipeline_jobs WHERE stage='search-index'",
    )).rows).toEqual([{ work_key: healthy.workKey }]);
    expect((await db.query<{ count: number }>(
      "SELECT count(*)::int AS count FROM sessions.pipeline_jobs WHERE work_key=$1",
      [invalid.workKey],
    )).rows).toEqual([{ count: 0 }]);
  }, 180_000);

  test("a retired managed generation is known stale and stays outside the cap", async () => {
    await resetMarked();
    const trusted = await addTrustedMarked("trusted-after-authority-loss");
    await db.query(
      `UPDATE sessions.work_group_evidence_bootstrap_members
          SET created_at=CASE WHEN session_id=$1 THEN '2026-01-01T00:00:00Z'::timestamptz
                              ELSE '2026-01-02T00:00:00Z'::timestamptz END`,
      [head.scope.canonicalSessionId],
    );
    const generation = (await db.query<{ generation: string }>(
      "SELECT generation::text FROM sessions.ingest_publication_heads WHERE current_key=$1",
      [head.key],
    )).rows[0]!.generation;
    await db.query(
      "UPDATE sessions.ingest_publication_generations SET state='retired' WHERE generation=$1::uuid",
      [generation],
    );
    try {
      expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
        .toEqual({ visited: 1, enqueued: 1, skipped: 0 });
      expect((await db.query<{ work_key: string }>(
        "SELECT work_key FROM sessions.pipeline_jobs WHERE stage='search-index'",
      )).rows).toEqual([{ work_key: trusted.workKey }]);
    } finally {
      await db.query(
        "UPDATE sessions.ingest_publication_generations SET state='live' WHERE generation=$1::uuid",
        [generation],
      );
    }
  }, 180_000);

  test("the opaque cursor reaches a healthy eighteenth member after a fully refused window", async () => {
    await resetMarked();
    await db.exec("CREATE TEMP TABLE IF NOT EXISTS catch_up_xid_noise(n bigint)");
    await db.query(
      `DELETE FROM sessions.work_group_evidence_bootstrap_members
        WHERE (org_id,workspace_id,harness,session_id)=($1,$2,$3,$4)`,
      [head.scope.orgId, head.scope.workspaceId, head.scope.harness, head.scope.canonicalSessionId],
    );
    for (let n = 1; n <= 17; n++)
      await addAuthorityRefusedManaged(`authority-refused-${n}`, n);
    const healthy = await addTrustedMarked("healthy-eighteenth");
    await db.query(
      "UPDATE sessions.work_group_evidence_bootstrap_members SET created_at='2026-01-02T00:00:00Z' WHERE session_id=$1",
      ["healthy-eighteenth"],
    );

    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 17, enqueued: 0, skipped: 17 });
    await db.query("INSERT INTO catch_up_xid_noise VALUES(1000)");
    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 1, enqueued: 1, skipped: 0 });
    expect((await db.query<{ work_key: string }>(
      "SELECT work_key FROM sessions.pipeline_jobs WHERE stage='search-index'",
    )).rows).toEqual([{ work_key: healthy.workKey }]);
    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 0, enqueued: 0, skipped: 0 });
    expect((await db.query<{ created_at: string | null; run_id: string | null; member_no: number | null }>(
      `SELECT created_at::text,run_id::text,member_no
         FROM sessions.work_group_evidence_catch_up_cursor`,
    )).rows).toEqual([{ created_at: null, run_id: null, member_no: null }]);
  }, 180_000);

  test("a persistently unclocked managed scope does not consume the cap ahead of a healthy trusted import", async () => {
    await resetMarked();
    await siblingHead(db, head.key, "unclocked-catch-up", {
      publishedAt: head.publishedAt,
      attemptOrigin: "mismatched-origin",
    });
    const trusted = await addTrustedMarked("trusted-after-unclocked");

    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 1, enqueued: 1, skipped: 0 });
    expect(await asRuntime(() => catchUpWorkGroupEvidence(db, 1)))
      .toEqual({ visited: 0, enqueued: 0, skipped: 0 });
    expect((await db.query<{ work_key: string; epoch: string; source: string }>(
      `SELECT work_key,message->'payload'->>'epoch' AS epoch,
              message->'payload'->'clock'->>'source' AS source
         FROM sessions.pipeline_jobs WHERE stage='search-index'`,
    )).rows).toEqual([{ work_key: trusted.workKey, epoch: trusted.epoch, source: "pointer" }]);
  }, 180_000);

  test("catalog pins the owner, SECURITY DEFINER boundary, search path, timeout and runtime-only grant", async () => {
    const row = (await db.query<{
      owner: string; table_owner: string; secdef: boolean; config: string[];
      public_exec: boolean; grantees: string[];
    }>(
      `SELECT pg_get_userbyid(p.proowner) AS owner,
              (SELECT tableowner FROM pg_tables WHERE schemaname='sessions' AND tablename='work_group_evidence_catch_up_health') AS table_owner,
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
      config: ["search_path=pg_catalog, pg_temp", "lock_timeout=250ms", "statement_timeout=20s"],
      public_exec: false,
      grantees: [RUNTIME],
    });
    const cursor = (await db.query<{
      owner: string; rls: boolean; columns: string[]; ambient_grants: number;
    }>(
      `SELECT pg_get_userbyid(c.relowner) AS owner,c.relrowsecurity AS rls,
              ARRAY(SELECT a.attname FROM pg_attribute AS a
                     WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
                     ORDER BY a.attnum) AS columns,
              count(x.*) FILTER (WHERE x.grantee<>c.relowner)::int AS ambient_grants
         FROM pg_class AS c
         LEFT JOIN LATERAL aclexplode(c.relacl) AS x ON true
        WHERE c.oid='sessions.work_group_evidence_catch_up_cursor'::regclass
        GROUP BY c.oid,c.relowner,c.relrowsecurity`,
    )).rows[0]!;
    expect(cursor).toEqual({
      owner: row.table_owner,
      rls: true,
      columns: ["singleton", "created_at", "run_id", "member_no"],
      ambient_grants: 0,
    });
  });
});
