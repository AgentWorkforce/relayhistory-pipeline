/**
 * 96bulls 0007 statement gates on real PostgreSQL (owned disposable loopback fixture only), design rev 6:
 * a summary or verdict write that started before an operator erase holds GLOBAL (961996,50000) SHARED until
 * it commits, so erase admission (EXCLUSIVE) waits for it; a write after the fence is suppressed by the row
 * guard. This closes the INSERT-straddles-fence-and-purge window for every Bob/Referee image.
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
const ORG = "org", WS = "ws", SRC = "claude";
const TRACE = "01a188e1-ef86-7b16-938a-e91b6b78643b";

describe.skipIf(!url)("0007 summary/verdict statement gates on real PostgreSQL", () => {
  test("writer-first holds erase admission; erase-first suppresses the late write (summaries and verdicts)", async () => {
    const admin = new pg.Client({ connectionString: url }); await admin.connect();
    const name = `erase_gate_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!); target.pathname = `/${name}`;
    const pool = new pg.Pool({ connectionString: target.href, max: 6 });
    const held: pg.PoolClient[] = [];
    try {
      await pool.query(read("supabase/tests/supabase_shim.sql"));
      await pool.query("CREATE EXTENSION btree_gin;CREATE EXTENSION pg_trgm");
      for (const f of SESSION_BOOTSTRAP_FILES) await pool.query(read(f));
      for (const f of readdirSync(join(root, "supabase/migrations")).sort()) await pool.query(read(`supabase/migrations/${f}`));
      for (const f of readdirSync(join(root, "src/hoopdb/migrations")).sort()) await pool.query(read(`src/hoopdb/migrations/${f}`));
      const triggers = (await pool.query<{ tgname: string }>(
        "SELECT tgname FROM pg_trigger WHERE tgname IN ('ingest_erase_fence_summary_lock','ingest_erase_fence_verdict_lock') ORDER BY 1")).rows.map(r => r.tgname);
      expect(triggers).toEqual(["ingest_erase_fence_summary_lock", "ingest_erase_fence_verdict_lock"]);

      // The pilot worker transition (owner op), before any receipt: erase with worker history is refused otherwise.
      await pool.query("SELECT sessions.operator_erase_select_worker_transition_v1(true, repeat('a',64), repeat('b',64))");
      const client = async () => { const c = await pool.connect(); held.push(c); return c; };
      const pid = async (c: pg.PoolClient) => (await c.query<{ p: number }>("SELECT pg_backend_pid() p")).rows[0]!.p;
      const waitForLock = async (waiter: number, blocker: number) => {
        const until = Date.now() + 5_000;
        while (Date.now() < until) {
          const row = (await pool.query<{ p: number[] }>("SELECT pg_blocking_pids($1) p", [waiter])).rows[0]!;
          if (row.p.includes(blocker)) return;
          await Bun.sleep(10);
        }
        throw Error("fixture_expected_lock_not_observed");
      };
      const pointer = (session: string) => pool.query(`INSERT INTO sessions.session_index(
        org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id)
        VALUES($1,$2,$3,$4,'machine','user',now(),now(),'s3','bucket',$5,decode(repeat('ab',32),'hex'),'jsonl',$6)`,
        [ORG, WS, SRC, session, `96bulls/${ORG}/v1/ws=${WS}/m=machine/h=${SRC}/d=2026/11/11/s=${session}/manifest.json`, TRACE]);
      const erase = (c: pg.PoolClient, session: string) => c.query(
        "SELECT sessions.ingest_operator_runtime_begin($1,$2,$3,$4,$5,'user','operator','bucket','96bulls',$6) r",
        [ORG, WS, SRC, session, crypto.randomUUID(), "a".repeat(64)]);
      const summary = (c: pg.PoolClient | pg.Pool, session: string) => c.query(`INSERT INTO sessions.session_summaries
        (org_id,workspace_id,harness,session_id,machine_id,kind,trace_id,revision,content_sha256,status)
        VALUES($1,$2,$3,$4,'machine','short',$5,2,repeat('c',64),'disabled')
        ON CONFLICT (org_id,workspace_id,harness,session_id,machine_id,kind) DO UPDATE SET revision=excluded.revision`,
        [ORG, WS, SRC, session, TRACE]);
      const verdict = (c: pg.PoolClient | pg.Pool, session: string) => c.query(`INSERT INTO sessions.session_verdicts
        (org_id,workspace_id,harness,session_id,machine_id,trace_id,revision,state,rule)
        VALUES($1,$2,$3,$4,'machine',$5,2,'done','raw_closed') ON CONFLICT DO NOTHING`, [ORG, WS, SRC, session, TRACE]);
      const rows = async (session: string) => ({
        summaries: Number((await pool.query("SELECT count(*) n FROM sessions.session_summaries WHERE session_id=$1", [session])).rows[0].n),
        verdicts: Number((await pool.query("SELECT count(*) n FROM sessions.session_verdicts WHERE session_id=$1", [session])).rows[0].n),
      });

      for (const [label, write] of [["summary", summary], ["verdict", verdict]] as const) {
        // Writer first: the open write holds GLOBAL SHARED; erase begin (as the ingest role) waits for it.
        const s1 = `${label}-writer-first`;
        await pointer(s1);
        const writer = await client(), eraser = await client();
        const writerPid = await pid(writer), eraserPid = await pid(eraser);
        await writer.query("BEGIN ISOLATION LEVEL READ COMMITTED");
        await write(writer, s1);
        await eraser.query("BEGIN;SET LOCAL ROLE bulls96_session_ingest;SET LOCAL statement_timeout='10s'");
        const pendingErase = erase(eraser, s1);
        await waitForLock(eraserPid, writerPid);
        await writer.query("COMMIT");
        await pendingErase;
        await eraser.query("COMMIT");
        // The row committed before the fence: purge's metadata catalog deletes it (purge itself is covered by
        // the runtime suites); here, a later write for the fenced session is suppressed.
        const before = await rows(s1);
        await write(pool, s1);
        expect(await rows(s1)).toEqual(before);

        // Erase first: the fence commits, then a write that waited for the gate sees it and is suppressed.
        const s2 = `${label}-erase-first`;
        await pointer(s2);
        await eraser.query("BEGIN;SET LOCAL ROLE bulls96_session_ingest;SET LOCAL statement_timeout='10s'");
        await erase(eraser, s2);
        await writer.query("BEGIN ISOLATION LEVEL READ COMMITTED");
        const pendingWrite = write(writer, s2);
        await waitForLock(writerPid, eraserPid);
        await eraser.query("COMMIT");
        await pendingWrite;
        await writer.query("COMMIT");
        expect(await rows(s2)).toEqual({ summaries: 0, verdicts: 0 });
      }

      // A repeatable-read writer whose snapshot predates an erase must retry (40001), never write past it.
      const rr = await client();
      await rr.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
      await rr.query("SELECT 1");
      await expect(summary(rr, "rr-session")).rejects.toMatchObject({ code: "40001" });
      await rr.query("ROLLBACK");
    } finally {
      for (const c of held) { await c.query("ROLLBACK").catch(() => {}); c.release(); }
      await pool.end(); await admin.query(`DROP DATABASE ${name}`); await admin.end();
    }
  }, 120_000);
});
