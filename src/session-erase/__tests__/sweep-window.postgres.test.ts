/**
 * Review R3 on real PostgreSQL (owned disposable loopback fixture only): the sweep window is enforced on the DATABASE
 * clock, after every wait. (a) A settle that started before the hard stop but waited on the locked sweep row until
 * after it is refused (it used to succeed with a backdated done_at). (b) The pass authority is the server lease:
 * sweep_authorize is false once the lease has under a minute left, whatever the caller's local clock believes.
 */
import { describe, expect, test } from "bun:test";
import pg from "pg";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

const url = process.env.SESSION_INGEST_TEST_PG_URL;
if (url) {
  const u = new URL(url);
  if (!["postgres:", "postgresql:"].includes(u.protocol) || !["127.0.0.1", "localhost", "[::1]"].includes(u.hostname)
    || u.username !== "postgres" || u.password || u.pathname !== "/postgres" || u.search || u.hash) throw Error("owned_loopback_fixture_required");
}
const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8").split("\n").filter(l => !l.startsWith("\\")).join("\n");
const ORG = "org", WS = "ws", SRC = "claude", STORE = "a".repeat(64);
const TRACE = "01a188e1-ef86-7b16-938a-e91b6b78643b";

describe.skipIf(!url)("sweep window on the database clock (review R3)", () => {
  test("a settle that waited on the row lock past the hard stop is refused; authority follows the server lease", async () => {
    const admin = new pg.Client({ connectionString: url }); await admin.connect();
    const name = `erase_sweep_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!); target.pathname = `/${name}`;
    const pool = new pg.Pool({ connectionString: target.href, max: 4 });
    const held: pg.PoolClient[] = [];
    try {
      await pool.query(read("supabase/tests/supabase_shim.sql"));
      await pool.query("CREATE EXTENSION btree_gin;CREATE EXTENSION pg_trgm");
      for (const f of SESSION_BOOTSTRAP_FILES) await pool.query(read(f));
      for (const f of readdirSync(join(root, "supabase/migrations")).sort()) await pool.query(read(`supabase/migrations/${f}`));
      for (const f of readdirSync(join(root, "src/hoopdb/migrations")).sort()) await pool.query(read(`src/hoopdb/migrations/${f}`));
      const ingest = async () => { const c = await pool.connect(); held.push(c); await c.query("SET ROLE bulls96_session_ingest"); return c; };
      const rpc = async (c: pg.PoolClient, fn: string, params: unknown[]) =>
        (await c.query(`SELECT sessions.${fn}(${params.map((_, i) => `$${i + 1}`).join(",")}) r`, params)).rows[0].r;
      await pool.query("SELECT sessions.operator_erase_select_worker_transition_v1(true, repeat('b',64), repeat('d',64))");
      await pool.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
        storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id) VALUES($1,$2,$3,'s-1','machine','user',now(),now(),'s3','bucket',$4,
        decode(repeat('ab',32),'hex'),'jsonl',$5)`, [ORG, WS, SRC, `96bulls/${ORG}/v1/ws=${WS}/m=machine/h=${SRC}/d=2026/11/11/s=s-1/manifest.json`, TRACE]);
      const w = await ingest();
      await rpc(w, "ingest_operator_runtime_begin", [ORG, WS, SRC, "s-1", crypto.randomUUID(), "user", "operator", "bucket", "96bulls", STORE]);
      const l = crypto.randomUUID();
      await rpc(w, "ingest_operator_runtime_next", [l]);
      await rpc(w, "ingest_operator_runtime_step", [ORG, WS, SRC, "s-1", l, "transcriptObjects", "done", 1, null]);
      await rpc(w, "ingest_operator_runtime_purge", [ORG, WS, SRC, "s-1", l]);
      for (const a of ["stagedObjects", "bufferedBatches", "bufferedRows", "historyDerivedObjects"])
        await rpc(w, "ingest_operator_runtime_step", [ORG, WS, SRC, "s-1", l, a, "not_applicable", 0, null]);
      await rpc(w, "ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", l, true]);

      // Make pass 1 due now, with the hard stop 4 s away (owner, guard trigger disabled for the fixture only).
      await pool.query("ALTER TABLE sessions.session_erasure_sweeps DISABLE TRIGGER session_erasure_sweeps_fixed");
      await pool.query(`UPDATE sessions.session_erasure_sweeps SET due_at=now()-interval '1 second',
        hard_stop_at=clock_timestamp()+interval '4 seconds' WHERE session_id='s-1'`);
      await pool.query("ALTER TABLE sessions.session_erasure_sweeps ENABLE TRIGGER session_erasure_sweeps_fixed");
      const lease = crypto.randomUUID();
      const pass = await rpc(w, "ingest_operator_sweep_claim", [lease, STORE, null]);
      expect(pass).toMatchObject({ passNo: 1, leaseToken: lease });
      // (b) The claim returns the SERVER lease expiry, capped at the hard stop.
      expect(Date.parse(pass.leaseUntil)).toBeLessThanOrEqual(Date.parse(pass.hardStopAt));
      // (b) Authority is false once under a minute is left on the lease/window (here: 4 s), whatever local clocks say.
      expect(await rpc(w, "ingest_operator_sweep_authorize", [ORG, WS, SRC, "s-1", 1, lease])).toBe(false);
      expect(await rpc(w, "ingest_operator_sweep_authorize", [ORG, WS, SRC, "s-1", 1, crypto.randomUUID()])).toBe(false);

      // (a) A blocker holds the sweep row; the settle starts BEFORE the hard stop and waits on it.
      const blocker = await pool.connect(); held.push(blocker);
      await blocker.query("BEGIN");
      await blocker.query("SELECT 1 FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=1 FOR UPDATE");
      const settler = await ingest();
      const settling = rpc(settler, "ingest_operator_sweep_settle", [ORG, WS, SRC, "s-1", 1, lease, "done", 0, null]).then(() => "ok", (e: any) => e);
      await Bun.sleep(5_000); // the hard stop passes while the settle waits
      await blocker.query("COMMIT");
      const outcome = await settling;
      expect(outcome).toMatchObject({ code: "RH014" });
      expect(String(outcome.message)).toMatch(/sweep window has closed|stale or foreign sweep lease/);
      const row = (await pool.query("SELECT done_at FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=1")).rows[0];
      expect(row.done_at).toBeNull();
    } finally {
      for (const c of held) { await c.query("ROLLBACK").catch(() => {}); c.release(); }
      await pool.end(); await admin.query(`DROP DATABASE ${name}`); await admin.end();
    }
  }, 120_000);
});
