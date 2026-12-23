/** 20261206213000: source-backed claim evidence coverage, bounded live revision reads and rollback. */
import { afterAll, beforeAll, beforeEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite, type Transaction } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { RUNTIME_APPLICATION_FUNCTIONS } from "../migrate-guards.ts";
import { runMigrations, type MigrationClient, type MigrationProfile } from "../migrate.ts";

setDefaultTimeout(300_000);
const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const sqlFile = (path: string) => read(path).split("\n").filter((line) => !line.startsWith("\\")).join("\n");
const UP = read("supabase/migrations/20261206213000_session_claim_analysis_coverage.sql");
const DOWN = sqlFile("supabase/rollbacks/20261206213000_session_claim_analysis_coverage.down.sql");
const LOCAL: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
const REV1 = "a".repeat(64), REV2 = "b".repeat(64), STAMP = "source-complete-prefix-7";
const covered = () => new Date(Date.now() - 60_000).toISOString();

function client(db: PGlite): MigrationClient {
  return { async query<R>(text: string, params?: unknown[]) {
    if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
    const results = await db.exec(text);
    return { rows: (results.at(-1)?.rows ?? []) as R[] };
  } };
}
async function migrated() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await runMigrations(client(db), { profile: LOCAL });
  return db;
}
const code = async (p: Promise<unknown>) =>
  ((await p.then(() => null, (e: unknown) => e)) as { code?: string } | null)?.code ?? null;

describe("20261206213000 session claim analysis coverage", () => {
  let db: PGlite;
  const as = <R,>(role: string, run: (tx: Transaction) => Promise<R>) => db.transaction(async (tx) => {
    await tx.exec(`SET LOCAL ROLE ${role}`);
    return run(tx);
  });
  const write = (fn: "relayfacts_insert_v1" | "relayfacts_claims_insert_v1", rows: unknown) =>
    as("service_role", async (tx) => (await tx.query<{ inserted: number; merged: number; evidence_added: number }>(
      `SELECT * FROM sessions.${fn}('org-a','ws-a',$1::jsonb)`, [JSON.stringify(rows)])).rows[0]!);
  const evidence = (sessionId: string, revision = REV1, cursor = covered()) => ({
    source: "claude", session_id: sessionId, turn_start: 0, turn_end: 1, claim: "The bounded claim.",
    covered_through: cursor, coverage_source_stamp: STAMP, coverage_source_revision: revision,
  });
  const decision = (revision = REV1, cursor = covered()) => ({
    topic: "src-advisor", title: "Use the bounded path", statement: "Use the bounded path.",
    evidence: [evidence("decision-session", revision, cursor)],
  });
  const claim = (revision = REV1, cursor = covered()) => ({
    kind: "constraint", scope: "project", observed_at: cursor, topic: "src-advisor",
    title: "Keep the bounded path", statement: "Keep the bounded path.",
    evidence: [evidence("claim-session", revision, cursor)],
  });

  beforeAll(async () => { db = await migrated(); });
  afterAll(async () => { await db?.close(); });
  beforeEach(async () => { await db.exec("DELETE FROM sessions.relayfacts_claims_v1; DELETE FROM sessions.relayfacts_v1; DELETE FROM sessions.session_index;"); });

  test("the prepared DDL fails fast and defers existing-row scans", async () => {
    expect(UP).toContain("SET LOCAL lock_timeout='5s';");
    expect(DOWN).toMatch(/^--[\s\S]*\nBEGIN ISOLATION LEVEL READ COMMITTED;/);
    expect(UP.match(/\) NOT VALID;/g)).toHaveLength(2);
    const constraints = (await db.query<{ conrelid: string; convalidated: boolean }>(`
      SELECT conrelid::regclass::text, convalidated
      FROM pg_constraint
      WHERE conrelid IN ('sessions.relayfacts_evidence_v1'::regclass,
                         'sessions.relayfacts_claim_evidence_v1'::regclass)
        AND pg_get_constraintdef(oid) LIKE '%covered_through%'
      ORDER BY conrelid::regclass::text`)).rows;
    expect(constraints).toEqual([
      { conrelid: "sessions.relayfacts_claim_evidence_v1", convalidated: false },
      { conrelid: "sessions.relayfacts_evidence_v1", convalidated: false },
    ]);
  });

  test("the unchanged writers persist and refresh exact-range coverage without adding evidence", async () => {
    const firstCursor = new Date(Date.now() - 120_000).toISOString();
    expect(await write("relayfacts_insert_v1", [decision(REV1, firstCursor)])).toEqual({ inserted: 1, merged: 0, evidence_added: 1 });
    expect(await write("relayfacts_claims_insert_v1", [claim(REV1, firstCursor)])).toEqual({ inserted: 1, merged: 0, evidence_added: 1 });
    await db.exec("UPDATE sessions.relayfacts_v1 SET updated_at=now()-interval '1 hour'; UPDATE sessions.relayfacts_claims_v1 SET updated_at=now()-interval '1 hour'");
    const nextCursor = new Date(Date.now() - 60_000).toISOString();
    expect(await write("relayfacts_insert_v1", [decision(REV2, nextCursor)])).toEqual({ inserted: 0, merged: 1, evidence_added: 0 });
    expect(await write("relayfacts_claims_insert_v1", [claim(REV2, nextCursor)])).toEqual({ inserted: 0, merged: 1, evidence_added: 0 });
    const rows = await as("service_role", async (tx) => (await tx.query<{ kind: string; updated_at: string; evidence: Array<Record<string, unknown>> }>(
      "SELECT kind, updated_at, evidence FROM sessions.relayfacts_claims_v1('org-a','ws-a',NULL,NULL,NULL,10) ORDER BY kind")).rows);
    expect(rows.map((r) => [r.kind, new Date(String(r.evidence[0]!.covered_through)).toISOString(),
      r.evidence[0]!.coverage_source_stamp, r.evidence[0]!.coverage_source_revision]))
      .toEqual([["constraint", nextCursor, STAMP, REV2], ["decision", nextCursor, STAMP, REV2]]);
    expect(rows.every((r) => Date.parse(r.updated_at) > Date.now() - 10_000)).toBe(true);
  });

  test("partial or malformed coverage triples are rejected atomically", async () => {
    const partial = decision();
    delete (partial.evidence[0] as Partial<ReturnType<typeof evidence>>).coverage_source_stamp;
    expect(await code(write("relayfacts_insert_v1", [partial]))).toBe("22023");
    const badRevision = claim("not-a-revision");
    expect(await code(write("relayfacts_claims_insert_v1", [badRevision]))).toBe("22023");
    expect((await db.query<{ n: number }>("SELECT count(*)::int n FROM sessions.relayfacts_v1")).rows[0]!.n).toBe(0);
    expect((await db.query<{ n: number }>("SELECT count(*)::int n FROM sessions.relayfacts_claims_v1")).rows[0]!.n).toBe(0);
  });

  test("the table checks reject a partial triple even outside the writers", async () => {
    await write("relayfacts_insert_v1", [decision()]);
    expect(await code(db.exec(`UPDATE sessions.relayfacts_evidence_v1
      SET coverage_source_stamp = NULL, coverage_source_revision = NULL`))).toBe("23514");
    const row = (await db.query<{ stamp: string; revision: string }>(`
      SELECT coverage_source_stamp stamp, coverage_source_revision revision
      FROM sessions.relayfacts_evidence_v1`)).rows[0]!;
    expect(row).toEqual({ stamp: STAMP, revision: REV1 });
  });

  test("the bounded reader returns the current pointer-set revision and observes a late pointer change", async () => {
    await db.query(`INSERT INTO sessions.session_index(
      org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,
      manifest_key,content_sha256,raw_format,trace_id,revision)
      VALUES('org-a','ws-a','claude','root','machine','user',now(),now(),'s3','bucket',
      '96bulls/org-a/v1/ws=ws-a/m=machine/h=claude/d=2026/12/06/s=root/manifest.json',
      decode(repeat('ab',32),'hex'),'jsonl','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1)`);
    const revisions = () => as("service_role", async (tx) => (await tx.query<{ source: string; session_id: string; source_revision: string | null }>(
      "SELECT * FROM sessions.coordination_advisor_analysis_revisions_v1('org-a','ws-a',$1::jsonb)",
      [JSON.stringify([{ source: "claude", session_id: "root" }, { source: "codex", session_id: "missing" }])])).rows);
    const first = await revisions();
    expect(first.map((r) => [r.source, r.session_id, r.source_revision?.length ?? null])).toEqual([
      ["claude", "root", 64], ["codex", "missing", null],
    ]);
    await db.exec("UPDATE sessions.session_index SET revision=2 WHERE session_id='root'");
    const second = await revisions();
    expect(second[0]!.source_revision).not.toBe(first[0]!.source_revision);
    expect(await code(as("authenticated", (tx) => tx.query(
      "SELECT * FROM sessions.coordination_advisor_analysis_revisions_v1('org-a','ws-a','[]'::jsonb)")))).toBe("42501");
    expect(RUNTIME_APPLICATION_FUNCTIONS).toContain("sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)");
  });

  test("the matching rollback restores the old writers and removes only the coverage surface", async () => {
    const rollbackDb = await migrated();
    try {
      // Full-tree sequence: bootstrap activation, evidence catch-up and hosted evidence are newest, then GC defer.
      // 20261223120000 (session.created.v1) is the tip: its down comes off first, then 20261222010000 (operator erase transition reclassify).
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261223120000_session_created_v1.down.sql"));
      // 20261222010000 (operator erase transition reclassify) comes off next, then 20261216060000 (share check).
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261222010000_operator_erase_transition_reclassify.down.sql"));
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261216060000_session_share_check.down.sql"));
      // 20261211001000 (owner session erase) comes off next.
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261211001000_owner_session_erase.down.sql"));
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261208030000_operator_erase_unverified_receipts.down.sql"));
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261208012000_work_group_evidence_bootstrap_activation.down.sql"));
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261208011000_work_group_evidence_catch_up.down.sql"));
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261208010000_work_group_hosted_evidence.down.sql"));
      await rollbackDb.exec(sqlFile("supabase/rollbacks/20261208000000_buffered_gc_defer_over_budget.down.sql"));
      await rollbackDb.exec(DOWN);
      const columns = (await rollbackDb.query<{ column_name: string }>(
        "SELECT column_name FROM information_schema.columns WHERE table_schema='sessions' AND table_name='relayfacts_evidence_v1' ORDER BY ordinal_position")).rows;
      expect(columns.map((r) => r.column_name)).not.toContain("covered_through");
      expect((await rollbackDb.query<{ r: string | null }>(
        "SELECT to_regprocedure('sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)')::text r")).rows[0]!.r).toBeNull();
      await rollbackDb.transaction(async (tx) => {
        await tx.exec("SET LOCAL ROLE service_role");
        const result = (await tx.query<{ evidence_added: number }>(
          "SELECT * FROM sessions.relayfacts_insert_v1('org-r','ws-r',$1::jsonb)", [JSON.stringify([decision()])])).rows[0]!;
        expect(result.evidence_added).toBe(1);
      });
    } finally {
      await rollbackDb.close();
    }
  });
});
