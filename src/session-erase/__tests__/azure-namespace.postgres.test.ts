/** Real SQL/roles/leases on an owned disposable local PostgreSQL fixture only.
 * No cloud bytes are erased and no native qualification is claimed here.
 */
import { describe, expect, test } from "bun:test";
import pg from "pg";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { createPostgresSearchIndex } from "../../../packages/pipeline/src/search-index/postgres.ts";
import { postgresSearchState } from "../../session-pipeline/postgres-search-state.ts";
import { ensureServiceTables } from "../../session-pipeline/consumer-bootstrap.ts";
import { runtimeApplicationAclCatalog } from "../../hoopdb/migrate-guards.ts";
import { createHash } from "node:crypto";
import { sqlEraseLedger, sqlDecisionRecordsErase } from "../runtime.ts";
import { MIGRATION_SENTINELS } from "../../hoopdb/migration-sentinels.ts";
const url = process.env.SESSION_INGEST_TEST_PG_URL;
if (url) {
  const u = new URL(url);
  if (!["postgres:", "postgresql:"].includes(u.protocol) || !["127.0.0.1", "localhost", "[::1]"].includes(u.hostname)
    || u.username !== "postgres" || u.password || u.pathname !== "/postgres" || u.search || u.hash) throw Error("owned_loopback_fixture_required");
}
const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8").split("\n").filter(l => !l.startsWith("\\")).join("\n");
const ns = "d5e70790ab8d4a8507cca3265b5353496408202436bf803d77b5e426ec446d85", other = "b".repeat(64), ref = "a".repeat(64);
const row = (session: string, revision = 1, machine = "m", provider = "azure", bucket = "fx-container") => ({
  org_id: "fx-org", workspace_id: "ws", harness: "claude", session_id: session, machine_id: machine,
  user_id: "fx-user", created_at: "2026-11-01T00:00:00Z", last_activity_at: "2026-11-01T00:00:00Z",
  storage_provider: provider, bucket, manifest_key: `96bulls/fx-org/v1/ws=ws/m=${machine}/h=claude/d=2026/11/01/s=${session}/manifest.json`,
  revision, trace_id: crypto.randomUUID(),
});
const params = (session: string) => ["fx-org", "ws", "claude", session];

describe.skipIf(!url)("Azure namespace private SQL lifecycle on real PostgreSQL", () => {
  test("provenance, zero-mutation refusals, legacy isolation and namespace-bound leases", async () => {
    const admin = new pg.Client({ connectionString: url }); await admin.connect();
    const name = `azure_namespace_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!); target.pathname = `/${name}`;
    const pool = new pg.Pool({ connectionString: target.href, max: 5 });
    const notices: string[] = [];
    pool.on("connect", c => c.on("notice", n => { if (n.message === "verify search_consumer_runtime: PASS") notices.push(n.message); }));
    const held: pg.PoolClient[] = [];
    const role = async <T>(who: string, work: (c: pg.PoolClient) => Promise<T>) => {
      const c = await pool.connect();
      try { await c.query(`BEGIN;SET LOCAL ROLE ${who};SET LOCAL statement_timeout='10s'`); const r = await work(c); await c.query("COMMIT"); return r; }
      catch (e) { await c.query("ROLLBACK"); throw e; } finally { c.release(); }
    };
    const rpc = (fn: string, args: unknown[]) => role("bulls96_session_ingest", async c =>
      (await c.query(`SELECT sessions.${fn}(${args.map((_, i) => `$${i + 1}`).join(",")}) r`, args)).rows[0]!.r);
    const write = (r: ReturnType<typeof row>, digest = ns, canonical = r.session_id) => role("search_consumer_runtime", async c =>
      (await c.query("SELECT * FROM sessions.ingest_operator_runtime_upsert_azure($1::jsonb,$2,$3,$4)", [JSON.stringify([r]), canonical, r.machine_id, digest])).rows[0]!);
    const generic = (r: Record<string, unknown>) => role("service_role", c => c.query("SELECT * FROM sessions.upsert_session_index($1::jsonb)", [JSON.stringify([r])]));
    const beginArgs = (session: string, digest = ns, storeRef = ref) => [...params(session), crypto.randomUUID(), "user", "fx-operator", "fx-container", "96bulls", storeRef, digest];
    const begin = (session: string, digest = ns, storeRef = ref) => rpc("ingest_operator_runtime_begin_azure", beginArgs(session, digest, storeRef));
    const fingerprint = async () => (await pool.query(`SELECT jsonb_build_array(
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.session_erasure_fences t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.session_erasure_receipts t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.session_erasure_scopes t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.session_erasure_runs t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.session_index t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.ingest_org_erasure_history t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.relayfacts_v1 t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.relayfacts_evidence_v1 t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.relayfacts_claims_v1 t),
      (SELECT coalesce(jsonb_agg(to_jsonb(t)ORDER BY to_jsonb(t)::text),'[]')FROM sessions.relayfacts_claim_evidence_v1 t))::text f`)).rows[0]!.f;
    const refusedWithoutMutation = async (work: () => Promise<unknown>, code = "RH013") => {
      const before = await fingerprint(); await expect(work()).rejects.toMatchObject({ code }); expect(await fingerprint()).toBe(before);
    };
    try {
      await pool.query(read("supabase/tests/supabase_shim.sql"));
      await pool.query("CREATE EXTENSION btree_gin;CREATE EXTENSION pg_trgm");
      for (const f of SESSION_BOOTSTRAP_FILES) await pool.query(read(f));
      for (const f of readdirSync(join(root, "supabase/migrations")).sort()) await pool.query(read(`supabase/migrations/${f}`));
      for (const f of readdirSync(join(root, "src/hoopdb/migrations")).sort()) await pool.query(read(`src/hoopdb/migrations/${f}`));
      // Exact migrate.ts hardenAndCheck operation before any runtime role runs.
      await pool.query("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC");
      // Actual consumer bootstrap surfaces; ledger/marker DDL matches migrate.ts.
      // They remain empty: no fabricated migration/qualification PASS is inserted.
      await pool.query(`CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now());
        CREATE TABLE sessions.__96bulls_role_validation(name text PRIMARY KEY,generation text NOT NULL,status text NOT NULL CHECK(status IN('pending','pass')),updated_at timestamptz NOT NULL DEFAULT now())`);
      await createPostgresSearchIndex({ client: pool }).ensureSchema();
      await postgresSearchState({ backendId: "postgres", fromMs: 0 }).ensureSchema(pool);
      await ensureServiceTables(pool);
      await pool.query(read("supabase/bootstrap/session_consumer_role.sql"));
      await pool.query(read("supabase/bootstrap/session_consumer_role_verify.sql"));
      await pool.query(read("supabase/bootstrap/session_ingest_verify.sql"));
      expect(notices).toContain("verify search_consumer_runtime: PASS");

      await generic(row("legacy-nil"));
      await refusedWithoutMutation(() => begin("legacy-nil"));
      await refusedWithoutMutation(() => write(row("legacy-nil", 2)));
      await refusedWithoutMutation(() => generic({ ...row("external"), storage_namespace_sha256: ns }), "22023");
      await refusedWithoutMutation(() => write({ ...row("external"), storage_namespace_sha256: ns } as ReturnType<typeof row>), "22023");
      // A separately qualified first publication may have no canonical aliases
      // yet. Its trusted equal-revision consumer handoff must retain the stamp.
      const handoff = row("canonical-handoff");
      await role("service_role", c => c.query("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([handoff]), ns]));
      await refusedWithoutMutation(() => generic(handoff));
      expect((await write(handoff)).applied).toBe(false);
      expect((await pool.query("SELECT canonical_session_id s,canonical_machine_id m,storage_namespace_sha256 n FROM sessions.session_index WHERE session_id='canonical-handoff'")).rows[0])
        .toEqual({ s: "canonical-handoff", m: "m", n: ns });
      expect((await write(row("qualified"))).applied).toBe(true);
      expect((await pool.query("SELECT storage_namespace_sha256 n FROM sessions.session_index WHERE session_id='qualified'")).rows[0]!.n).toBe(ns);
      await refusedWithoutMutation(() => generic(row("qualified", 2)));
      expect((await write(row("qualified", 2))).applied).toBe(true);
      await refusedWithoutMutation(() => write(row("qualified", 2), other));
      await write(row("stamped-tombstone"));
      await pool.query("UPDATE sessions.session_index SET deleted_at=now() WHERE session_id='stamped-tombstone'");
      await refusedWithoutMutation(() => write(row("stamped-tombstone", 2), other));
      await refusedWithoutMutation(() => generic(row("qualified", 2, "m", "s3")));
      await refusedWithoutMutation(() => begin("qualified", other));
      await refusedWithoutMutation(() => rpc("ingest_operator_runtime_begin", beginArgs("qualified").slice(0, 10)));
      await write(row("alias-physical"), other, "alias");
      await write(row("alias"));
      await refusedWithoutMutation(() => begin("alias"));
      await write(row("mixed")); await generic(row("mixed", 1, "m2", "s3"));
      await refusedWithoutMutation(() => begin("mixed"));
      await write(row("neighbor"));
      for (const claims of [false, true]) for (const [session, shared] of [["qualified", true], ["neighbor", true], ["qualified", false]] as const) {
        const record = { topic: "fx-namespace", title: shared ? "Synthetic shared record" : "Synthetic erased record", statement: "Synthetic decision evidence", status: "decided",
          ...(claims ? { kind: "constraint", scope: "project", observed_at: "2026-11-01T00:00:00Z" } : {}),
          evidence: [{ source: "claude", session_id: session, turn_start: 0, turn_end: 0, claim: "Synthetic cited claim", ref: null }] };
        const fn = claims ? "relayfacts_claims_insert_v1" : "relayfacts_insert_v1";
        expect((await role("service_role", c => c.query(`SELECT * FROM sessions.${fn}($1,$2,$3::jsonb)`, ["fx-org", "ws", JSON.stringify([record])]))).rows[0]!.evidence_added).toBe(1);
      }
      // A generic move cannot discard the old locator, then restamp another target.
      await write(row("generic-change"));
      await refusedWithoutMutation(() => pool.query("UPDATE sessions.session_index SET manifest_key=replace(manifest_key,'2026/11/01','2026/11/02') WHERE session_id='generic-change'"));
      await refusedWithoutMutation(() => pool.query("DELETE FROM sessions.session_index WHERE session_id='generic-change'"));
      await refusedWithoutMutation(() => write(row("generic-change", 2), other));
      expect((await pool.query("SELECT storage_namespace_sha256 n FROM sessions.session_index WHERE session_id='generic-change'")).rows[0]!.n).toBe(ns);
      // Actual TypeScript operator ports against real SQL, not a routing mock.
      for (const azure of [true, false]) {
        const session = azure ? "typed-azure" : "typed-s3";
        if (azure) await write(row(session)); else await generic(row(session, 1, "m", "s3"));
        const identity = { bucket: "fx-container", keyRoot: "96bulls", storeRef: ref, ...(azure ? { storageNamespaceSha256: ns } : {}) };
        const run = (text: string, values?: unknown[]) => role("bulls96_session_ingest", c => c.query(text, values));
        const api = sqlEraseLedger(run, identity);
        const key = { orgId: "fx-org", workspaceId: "ws", source: "claude", sessionId: session };
        // Runtime ports retain the startup target, rather than accepting a
        // mutable setting or a returned work field as destination authority.
        identity.storeRef = other;
        expect((await api.erase(key, { requestId: crypto.randomUUID(), actor: { kind: "user", id: "fx-operator" } })).uploadsFenced).toBe(true);
        const lease = crypto.randomUUID(), work = await api.next(lease);
        expect(work!.sessionId).toBe(session); expect(work!.storageNamespaceSha256).toBe(azure ? ns : undefined);
        expect(await api.authorize(work!, lease)).toBe(true);
        await api.step(work!, lease, "transcriptObjects", "pending", 0);
        await sqlDecisionRecordsErase(run, { ...identity, storeRef: ref }).erase(work!, lease);
        await api.purge(work!, lease);
        expect((await api.receipt(key))!.bytesErased).toBe(false);
      }
      const receipt = await begin("qualified"); expect(receipt.uploadsFenced).toBe(true); expect(receipt.bytesErased).toBe(false);
      await refusedWithoutMutation(() => rpc("ingest_operator_runtime_begin", beginArgs("qualified").slice(0, 10)));
      await refusedWithoutMutation(() => begin("qualified", ns, "c".repeat(64)));
      const lease = crypto.randomUUID();
      expect(await rpc("ingest_operator_runtime_next", [lease])).toBeNull();
      const beforeWrongClaim = await fingerprint();
      expect(await rpc("ingest_operator_runtime_next_azure", [lease, other, "fx-container", "96bulls", ref])).toBeNull();
      expect(await fingerprint()).toBe(beforeWrongClaim);
      const work = await rpc("ingest_operator_runtime_next_azure", [lease, ns, "fx-container", "96bulls", ref]);
      expect(work.storageNamespaceSha256).toBe(ns); expect(work.storeRef).toBe(ref);
      expect(await rpc("ingest_operator_runtime_authorize", [...params("qualified"), lease])).toBe(false);
      await refusedWithoutMutation(() => rpc("ingest_operator_runtime_purge", [...params("qualified"), lease]), "RH014");
      await refusedWithoutMutation(() => rpc("ingest_operator_runtime_step", [...params("qualified"), lease, "transcriptObjects", "pending", 0, null]), "RH014");
      await refusedWithoutMutation(() => rpc("ingest_operator_runtime_step_azure", [...params("qualified"), lease, "transcriptObjects", "pending", 0, null, other, ref]), "RH014");
      expect((await rpc("ingest_operator_runtime_step_azure", [...params("qualified"), lease, "transcriptObjects", "pending", 0, null, ns, ref])).bytesErased).toBe(false);
      const beforeWrongRelease = await fingerprint();
      await rpc("ingest_operator_runtime_release", [...params("qualified"), lease]);
      await rpc("ingest_operator_runtime_release_azure", [...params("qualified"), lease, other, ref]);
      expect(await fingerprint()).toBe(beforeWrongRelease);
      expect(await rpc("ingest_operator_runtime_authorize_azure", [...params("qualified"), lease, ns, ref])).toBe(true);
      // Real lease expiry: neither authorization nor release can touch it.
      await pool.query("UPDATE sessions.session_erasure_runs SET lease_until=clock_timestamp()-interval '1 second' WHERE session_id='qualified'");
      expect(await rpc("ingest_operator_runtime_authorize_azure", [...params("qualified"), lease, ns, ref])).toBe(false);
      const expired = await fingerprint();
      await rpc("ingest_operator_runtime_release_azure", [...params("qualified"), lease, ns, ref]); expect(await fingerprint()).toBe(expired);
      let retry = crypto.randomUUID(); expect((await rpc("ingest_operator_runtime_next_azure", [retry, ns, "fx-container", "96bulls", ref])).sessionId).toBe("qualified");
      expect(await rpc("ingest_operator_runtime_authorize_azure", [...params("qualified"), lease, ns, ref])).toBe(false);
      expect(await rpc("ingest_operator_runtime_authorize_azure", [...params("qualified"), retry, ns, ref])).toBe(true);
      await rpc("ingest_operator_runtime_release_azure", [...params("qualified"), retry, ns, ref]);
      expect((await pool.query("SELECT lease_id IS NULL released,available_at>clock_timestamp() deferred FROM sessions.session_erasure_runs WHERE session_id='qualified'")).rows[0])
        .toEqual({ released: true, deferred: true });
      expect(await rpc("ingest_operator_runtime_authorize_azure", [...params("qualified"), retry, ns, ref])).toBe(false);
      await pool.query("UPDATE sessions.session_erasure_runs SET available_at=clock_timestamp() WHERE session_id='qualified'");
      retry = crypto.randomUUID(); expect((await rpc("ingest_operator_runtime_next_azure", [retry, ns, "fx-container", "96bulls", ref])).sessionId).toBe("qualified");
      await refusedWithoutMutation(() => rpc("relayfacts_evidence_erase_session_v1", [...params("qualified"), retry]), "RH014");
      await refusedWithoutMutation(() => rpc("relayfacts_evidence_erase_session_azure_v1", [...params("qualified"), retry, other, ref]), "RH014");
      expect(await rpc("relayfacts_evidence_erase_session_azure_v1", [...params("qualified"), retry, ns, ref]))
        .toEqual({ evidenceRows: 4, recordsDeleted: 2, recordsRewritten: 2 });
      expect((await pool.query("SELECT scope,observed_at FROM sessions.relayfacts_claims_v1")).rows).toEqual([{ scope: "session", observed_at: null }]);
      expect((await pool.query("SELECT count(*)::int n FROM sessions.relayfacts_evidence_v1 WHERE session_id='neighbor'")).rows[0]!.n).toBe(1);
      expect((await pool.query("SELECT count(*)::int n FROM sessions.relayfacts_claim_evidence_v1 WHERE session_id='neighbor'")).rows[0]!.n).toBe(1);
      await rpc("ingest_operator_runtime_purge_azure", [...params("qualified"), retry, ns, ref]);
      expect((await pool.query("SELECT count(*)::int n FROM sessions.session_index WHERE session_id='qualified'")).rows[0]!.n).toBe(0);
      // Resume after metadata removal is bound to both durable hashes.
      await refusedWithoutMutation(() => begin("qualified", other));
      await refusedWithoutMutation(() => begin("qualified", ns, "c".repeat(64)));
      expect((await begin("qualified")).uploadsFenced).toBe(true);
      expect((await pool.query("SELECT storage_namespace_sha256 n FROM sessions.session_index WHERE session_id='neighbor'")).rows[0]!.n).toBe(ns);
      // Existing S3/R2 admission and old claim path remain independent.
      for (const provider of ["s3", "r2"]) {
        await generic(row(`old-${provider}`, 1, "m", provider));
        expect((await rpc("ingest_operator_runtime_begin", beginArgs(`old-${provider}`).slice(0, 10))).uploadsFenced).toBe(true);
      }
      expect((await rpc("ingest_operator_runtime_next", [crypto.randomUUID()])).storageNamespaceSha256).toBeUndefined();
      // Actual two-connection waits: no sleeps standing in for lock evidence.
      const transaction = async (who: string) => {
        const c = await pool.connect(); held.push(c); await c.query(`BEGIN;SET LOCAL ROLE ${who};SET LOCAL statement_timeout='10s'`); return c;
      };
      const waiting = async (waiter: pg.PoolClient, blocker: pg.PoolClient) => {
        const waiterPid = (await waiter.query("SELECT pg_backend_pid() p")).rows[0]!.p;
        const blockerPid = (await blocker.query("SELECT pg_backend_pid() p")).rows[0]!.p;
        return async () => {
          const until = Date.now() + 5000;
          while (Date.now() < until) {
            if ((await pool.query("SELECT pg_blocking_pids($1) p", [waiterPid])).rows[0]!.p.includes(blockerPid)) return;
            await Bun.sleep(10);
          }
          throw Error("fixture_expected_lock_not_observed");
        };
      };
      const sqlWrite = (c: pg.PoolClient, session: string, digest: string, revision = 1) =>
        c.query("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([row(session, revision)]), digest]);
      const sqlBegin = (c: pg.PoolClient, session: string) => c.query(`SELECT sessions.ingest_operator_runtime_begin_azure(${beginArgs(session).map((_, i) => `$${i + 1}`).join(",")}) r`, beginArgs(session));
      const first = await transaction("search_consumer_runtime"), second = await transaction("search_consumer_runtime");
      const observeInsertWait = await waiting(second, first);
      await sqlWrite(first, "raced-insert", ns);
      const conflictingInsert = sqlWrite(second, "raced-insert", other, 2).then(r => r, e => e);
      await observeInsertWait(); await first.query("COMMIT");
      expect(await conflictingInsert).toMatchObject({ code: "RH013" }); await second.query("ROLLBACK");
      expect((await pool.query("SELECT revision::text r,storage_namespace_sha256 n FROM sessions.session_index WHERE session_id='raced-insert'")).rows)
        .toEqual([{ r: "1", n: ns }]);
      first.release(); second.release(); held.splice(held.indexOf(first), 1); held.splice(held.indexOf(second), 1);

      await write(row("writer-first"));
      const writer = await transaction("search_consumer_runtime"), eraser = await transaction("bulls96_session_ingest");
      const observeEraseWait = await waiting(eraser, writer);
      expect((await sqlWrite(writer, "writer-first", ns, 2)).rows[0]!.applied).toBe(true);
      expect((await writer.query("SELECT revision::text r FROM sessions.session_index WHERE session_id='writer-first'")).rows[0]!.r).toBe("2");
      const pendingErase = sqlBegin(eraser, "writer-first");
      await observeEraseWait(); await writer.query("COMMIT");
      expect((await pendingErase).rows[0]!.r.uploadsFenced).toBe(true); await eraser.query("COMMIT");
      expect((await pool.query("SELECT deleted_at IS NOT NULL tombstoned,storage_namespace_sha256 n FROM sessions.session_index WHERE session_id='writer-first'")).rows[0])
        .toEqual({ tombstoned: true, n: ns });
      writer.release(); eraser.release(); held.splice(held.indexOf(writer), 1); held.splice(held.indexOf(eraser), 1);

      await write(row("erase-first"));
      const fenced = await transaction("bulls96_session_ingest"), delayed = await transaction("search_consumer_runtime");
      const observeWriteWait = await waiting(delayed, fenced);
      await sqlBegin(fenced, "erase-first");
      const delayedWrite = delayed.query("SELECT * FROM sessions.ingest_operator_runtime_upsert_azure($1::jsonb,$2,$3,$4)", [JSON.stringify([row("erase-first", 2)]), "erase-first", "m", ns]);
      await observeWriteWait(); await fenced.query("COMMIT");
      expect((await delayedWrite).rows[0]!.fenced).toBe(true); await delayed.query("COMMIT");
      expect((await pool.query("SELECT deleted_at IS NOT NULL tombstoned,storage_namespace_sha256 n FROM sessions.session_index WHERE session_id='erase-first'")).rows[0])
        .toEqual({ tombstoned: true, n: ns });
      fenced.release(); delayed.release(); held.splice(held.indexOf(fenced), 1); held.splice(held.indexOf(delayed), 1);
      const acl = (await pool.query("SELECT has_function_privilege('authenticated','sessions.upsert_session_index_azure(jsonb,text)','EXECUTE') public,has_function_privilege('bulls96_session_ingest','sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)','EXECUTE') writer")).rows[0]!;
      expect(acl).toEqual({ public: false, writer: true });
      // Apply the exact shared application function catalog to a fixture role:
      // operatorOnly must keep stamping out, including through an inherited member.
      await pool.query("CREATE ROLE fx_shared_runtime NOLOGIN NOINHERIT;CREATE ROLE fx_shared_member NOLOGIN INHERIT;GRANT USAGE ON SCHEMA sessions TO fx_shared_runtime;GRANT fx_shared_runtime TO fx_shared_member");
      const catalog = runtimeApplicationAclCatalog();
      expect(catalog.functions).not.toContain("sessions.upsert_session_index_azure(jsonb,text)");
      for (const fn of catalog.functions) if ((await pool.query("SELECT to_regprocedure($1) p", [fn])).rows[0]!.p)
        await pool.query(`GRANT EXECUTE ON FUNCTION ${fn} TO fx_shared_runtime`);
      for (const who of ["fx_shared_runtime", "fx_shared_member", "authenticated", "bulls96_read_api"]) {
        expect((await pool.query("SELECT has_function_privilege($1,'sessions.upsert_session_index_azure(jsonb,text)','EXECUTE') x", [who])).rows[0]!.x).toBe(false);
        await expect(role(who, c => c.query("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([row("untrusted")]), ns])))
          .rejects.toMatchObject({ code: "42501" });
      }
      // Exact writer-role verifiers refuse a borrowed/inherited credential edge.
      await pool.query("GRANT search_consumer_runtime TO fx_shared_runtime");
      await expect(pool.query(read("supabase/bootstrap/session_consumer_role_verify.sql"))).rejects.toMatchObject({ code: "55000" });
      await pool.query("REVOKE search_consumer_runtime FROM fx_shared_runtime");
      await pool.query(read("supabase/bootstrap/session_consumer_role_verify.sql"));
    } finally {
      for (const c of held) { await c.query("ROLLBACK").catch(() => {}); c.release(); }
      await pool.end(); await admin.query(`DROP DATABASE ${name}`); await admin.end();
    }
  }, 120_000);

  test("guarded unused-only rollback restores exact prior definitions and ACLs", async () => {
    const admin = new pg.Client({ connectionString: url }); await admin.connect();
    const name = `azure_namespace_down_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!); target.pathname = `/${name}`;
    const c = new pg.Client({ connectionString: target.href }); await c.connect();
    const migration = "20261105062550_operator_azure_namespace.sql";
    const ledger = `upstream:${migration}`;
    const down = read("supabase/rollbacks/20261105062550_operator_azure_namespace.down.sql");
    const sha = createHash("sha256").update(read(`supabase/migrations/${migration}`)).digest("hex");
    const signatures = ["sessions.session_index_batch(jsonb)", "sessions.upsert_session_index(jsonb)", "sessions.ingest_operator_runtime_begin(text,text,text,text,text,text,text,text,text,text)",
      "sessions.ingest_operator_runtime_next(uuid)", "sessions.ingest_operator_runtime_authorize(text,text,text,text,uuid)", "sessions.ingest_operator_runtime_release(text,text,text,text,uuid)"];
    const definitions = async () => (await c.query("SELECT p.oid::regprocedure::text signature,pg_get_functiondef(p.oid) body,p.proacl::text acl FROM pg_proc p WHERE p.oid=ANY($1::regprocedure[]) ORDER BY 1", [signatures])).rows;
    const candidateState = async () => JSON.stringify({ definitions: await definitions(),
      columns: (await c.query("SELECT attrelid::regclass::text t,attname FROM pg_attribute WHERE attname='storage_namespace_sha256' AND NOT attisdropped ORDER BY 1")).rows,
      marker: (await c.query("SELECT * FROM sessions.__96bulls_role_validation ORDER BY name")).rows,
      ledger: (await c.query("SELECT * FROM sessions.__96bulls_migrations ORDER BY name")).rows });
    const refuseDown = async () => {
      const before = await candidateState();
      await expect(c.query(down)).rejects.toMatchObject({ code: "55000" }); await c.query("ROLLBACK");
      expect(await candidateState()).toBe(before);
    };
    try {
      await c.query(read("supabase/tests/supabase_shim.sql"));
      await c.query("CREATE EXTENSION btree_gin;CREATE EXTENSION pg_trgm");
      for (const f of SESSION_BOOTSTRAP_FILES) await c.query(read(f));
      for (const f of readdirSync(join(root, "supabase/migrations")).sort()) if (f !== migration) await c.query(read(`supabase/migrations/${f}`));
      for (const f of readdirSync(join(root, "src/hoopdb/migrations")).sort()) await c.query(read(`src/hoopdb/migrations/${f}`));
      await c.query("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC");
      const original = await definitions();
      const sentinel = MIGRATION_SENTINELS[ledger]!.sql;
      expect((await c.query(sentinel)).rows[0]!.applied).toBe(false);
      expect(original.find(x => x.signature.startsWith("sessions.ingest_operator_runtime_begin("))!.body).toContain("ingest_org_admission_hold_check");
      await c.query(read(`supabase/migrations/${migration}`));
      expect((await c.query(sentinel)).rows[0]!.applied).toBe(true);
      // Synthetic rollback ledger fixture, deliberately pending; no readiness PASS.
      await c.query("CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now());CREATE TABLE sessions.__96bulls_role_validation(name text PRIMARY KEY,generation text NOT NULL,status text NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());INSERT INTO sessions.__96bulls_role_validation VALUES('fixture','synthetic','pending',now())");
      await c.query("INSERT INTO sessions.__96bulls_migrations(name,sha256)VALUES($1,$2)", [ledger, "0".repeat(64)]);
      await refuseDown();
      await c.query("UPDATE sessions.__96bulls_migrations SET sha256=$1", [sha]);
      await c.query("INSERT INTO sessions.__96bulls_migrations(name,sha256)VALUES('upstream:20261105099999_synthetic_later.sql',$1)", [sha]);
      await refuseDown();
      await c.query("DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261105099999_synthetic_later.sql'");
      await c.query(down);
      expect((await c.query(sentinel)).rows[0]!.applied).toBe(false);
      expect(await definitions()).toEqual(original);
      expect((await c.query("SELECT to_regprocedure('sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)') p")).rows[0]!.p).toBeNull();
      expect((await c.query("SELECT count(*)::int n FROM pg_attribute WHERE attname='storage_namespace_sha256' AND NOT attisdropped")).rows[0]!.n).toBe(0);
      expect((await c.query("SELECT count(*)::int n FROM sessions.__96bulls_migrations WHERE name=$1", [ledger])).rows[0]!.n).toBe(0);
      // Reapply, create a genuine qualified run through approved RPCs, purge its
      // pointer, then prove run history ALONE prohibits the old claim API rollback.
      await c.query(read(`supabase/migrations/${migration}`));
      await c.query("INSERT INTO sessions.__96bulls_migrations(name,sha256)VALUES($1,$2)", [ledger, sha]);
      await c.query("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([row("used-down")]), ns]);
      await refuseDown(); // stamped pointer, no run yet
      await c.query("SET ROLE bulls96_session_ingest");
      await c.query("SELECT sessions.ingest_operator_runtime_begin_azure($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)", [...params("used-down"), crypto.randomUUID(), "user", "fx-operator", "fx-container", "96bulls", ref, ns]);
      const lease = crypto.randomUUID();
      await c.query("SELECT sessions.ingest_operator_runtime_next_azure($1,$2,$3,$4,$5)", [lease, ns, "fx-container", "96bulls", ref]);
      await c.query("SELECT sessions.ingest_operator_runtime_purge_azure($1,$2,$3,$4,$5,$6,$7)", [...params("used-down"), lease, ns, ref]);
      await c.query("RESET ROLE");
      expect((await c.query("SELECT count(*)::int n FROM sessions.session_index WHERE storage_namespace_sha256 IS NOT NULL")).rows[0]!.n).toBe(0);
      await refuseDown(); // retained namespace-bearing run, index is gone
      expect((await c.query("SELECT storage_namespace_sha256 n FROM sessions.session_erasure_runs WHERE session_id='used-down'")).rows[0]!.n).toBe(ns);
    } finally {
      await c.query("ROLLBACK;RESET ROLE").catch(() => {}); await c.end(); await admin.query(`DROP DATABASE ${name}`); await admin.end();
    }
  }, 120_000);
});
