/**
 * Owner erase against concurrent writers, on actual PostgreSQL (two connections; PGlite has one).
 * Opt-in: runs only when SESSION_INGEST_TEST_PG_URL names a local disposable server whose role can create a database.
 * It creates and drops its own database; no deployed database is involved. Synthetic ids only.
 *
 * What is shown: the proof and the fence are one critical section under the erase gate.
 *  - a writer already inside (holding the gate shared, its row uncommitted): the owner erase WAITS, and when the
 *    writer commits the proof sees its row and refuses, writing nothing;
 *  - an owner erase already inside (authorized, uncommitted): a writer WAITS, and when the erase commits the writer
 *    is refused by the fence. Neither order lets a write land between the proof and the fence;
 *  - a request that will be REFUSED never waits on the gate (and so never queues ahead of ingest): with a writer
 *    holding it, absent, foreign and mixed requests, a stranger's retry, the owner GET and the capability all answer
 *    at once; so does a bound owner's retry of an erase that is not failed.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import pg from "pg";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

const url = process.env.SESSION_INGEST_TEST_PG_URL;
const root = join(import.meta.dir, "../../..");
const sql = (path: string) => readFileSync(join(root, path), "utf8");
const ORG = "org-a", WS = "ws-a", SOURCE = "claude", OWNER = "user-owner", OTHER = "user-other";
const STORE = ["bucket", "96bulls", "a".repeat(64)];
const GATE = "locktype='advisory' AND classid=961996 AND objid=50000";

describe.skipIf(!url)("owner erase and concurrent writers on actual PostgreSQL", () => {
  let admin: pg.Client;
  let name = "";
  let targetUrl = "";
  const clients: pg.Client[] = [];
  /** A connection with its backend pid; no statement of a test may run longer than 20 s (a hang fails, never stalls). */
  const connect = async () => {
    const c = new pg.Client({ connectionString: targetUrl });
    await c.connect();
    clients.push(c);
    await c.query("SET statement_timeout = '20s'");
    const pid = (await c.query<{ pid: number }>("SELECT pg_backend_pid() pid")).rows[0]!.pid;
    return Object.assign(c, { pid });
  };
  /** Each test's connections are rolled back and closed whatever happened, so one failure never blocks the next. */
  const scene = async <T>(work: (c: { observer: Awaited<ReturnType<typeof connect>>; writer: Awaited<ReturnType<typeof connect>>; owner: Awaited<ReturnType<typeof connect>> }) => Promise<T>) => {
    const c = { observer: await connect(), writer: await connect(), owner: await connect() };
    try { return await work(c); }
    finally { for (const x of [c.writer, c.owner, c.observer]) { await x.query("ROLLBACK").catch(() => {}); await x.end().catch(() => {}); } }
  };

  beforeAll(async () => {
    const configured = new URL(url!);
    if (!new Set(["127.0.0.1", "localhost", "::1", "postgres"]).has(configured.hostname))
      throw new Error("owner erase concurrency proof refuses a non-local database host");
    admin = new pg.Client({ connectionString: url });
    await admin.connect();
    name = `owner_erase_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!);
    target.pathname = `/${name}`;
    targetUrl = target.toString();
    const db = new pg.Client({ connectionString: targetUrl });
    await db.connect();
    clients.push(db);
    await db.query("SET TIME ZONE 'UTC'; CREATE SCHEMA sessions; CREATE EXTENSION IF NOT EXISTS pg_trgm; CREATE EXTENSION IF NOT EXISTS btree_gin");
    await db.query(sql("supabase/tests/supabase_shim.sql"));
    for (const file of SESSION_BOOTSTRAP_FILES) await db.query(sql(file));
    for (const file of readdirSync(join(root, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort())
      await db.query(sql(`supabase/migrations/${file}`));
  }, 600_000);

  afterAll(async () => {
    await Promise.all(clients.map((c) => c.end().catch(() => {})));
    if (admin && name) await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
    if (admin) await admin.end();
  }, 60_000);

  const pointer = (db: pg.Client, session: string, user = OWNER) => db.query(`INSERT INTO sessions.session_index(
      org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id)
    VALUES($1,$2,$3,$4,'m-1',$5,now(),now(),'s3','bucket',$6,decode(repeat('ab',32),'hex'),'jsonl','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18')`,
    [ORG, WS, SOURCE, session, user, `96bulls/${ORG}/v1/ws=${WS}/m=m-1/h=${SOURCE}/d=2026/11/11/s=${session}/manifest.json`]);
  const ownerBegin = (db: pg.Client, session: string) =>
    db.query<{ r: any }>("SELECT sessions.ingest_owner_erase_begin($1,$2,$3,$4,$5,$6,$7,$8,$9) r", [ORG, WS, SOURCE, session, OWNER, `req-${session}`, ...STORE]).then((x) => x.rows[0]!.r);
  const writeBegin = (db: pg.Client, session: string, writer: string) =>
    db.query<{ r: boolean }>("SELECT sessions.ingest_operator_runtime_write_begin($1) r",
      [JSON.stringify({ orgId: ORG, workspaceId: WS, writerId: writer, sessions: [[SOURCE, session]], physicalSessions: [[SOURCE, session]] })]).then((x) => x.rows[0]!.r);
  /** Until `pid` is waiting for the erase gate in `mode` (it must be: the other side holds it). */
  async function waitsForGate(db: pg.Client, pid: number, mode: "ExclusiveLock" | "ShareLock") {
    for (let i = 0; i < 200; i++) {
      const { rows } = await db.query(`SELECT 1 FROM pg_locks WHERE ${GATE} AND pid=$1 AND mode=$2 AND NOT granted`, [pid, mode]);
      if (rows.length) return true;
      await new Promise((r) => setTimeout(r, 25));
    }
    return false;
  }
  const written = async (db: pg.Client, session: string) => (await db.query<{ n: number }>(`SELECT
      (SELECT count(*) FROM sessions.session_erasure_receipts WHERE session_id=$1)
    + (SELECT count(*) FROM sessions.session_erasure_fences WHERE session_id=$1)
    + (SELECT count(*) FROM sessions.session_erasure_events WHERE session_id=$1)
    + (SELECT count(*) FROM sessions.session_erasure_owner_bindings WHERE session_id=$1) AS n`, [session])).rows[0]!.n;

  test("a writer inside the gate first: the owner erase waits; the committed write obligation then refuses it (unknown), and nothing is written", async () => {
    const session = "s-writer-first";
    await scene(async ({ observer, writer, owner }) => {
    await pointer(observer, session);
    await writer.query("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
    expect(await writeBegin(writer, session, crypto.randomUUID())).toBe(true); // holds the gate shared, row uncommitted
    await owner.query("SET ROLE bulls96_session_ingest");
    const pending = ownerBegin(owner, session);
    expect(await waitsForGate(observer, owner.pid, "ExclusiveLock")).toBe(true);
    await writer.query("COMMIT");
    expect(await pending).toEqual({ authorized: false, reason: "unknown" });
    expect(Number(await written(observer, session))).toBe(0);
    });
  }, 60_000);

  test("another user's ownership row committed by a writer inside the gate: the waiting owner erase sees it and refuses (mixed)", async () => {
    const session = "s-foreign-first";
    await scene(async ({ observer, writer, owner }) => {
    await pointer(observer, session);
    await writer.query("BEGIN");
    await writer.query("SELECT pg_advisory_xact_lock_shared(961996,50000)"); // as every claim and commit takes it
    await writer.query("INSERT INTO sessions.ingest_session_ownership(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,$3,'origin-1',$4,$5)", [ORG, WS, OTHER, SOURCE, session]);
    await owner.query("SET ROLE bulls96_session_ingest");
    const pending = ownerBegin(owner, session);
    expect(await waitsForGate(observer, owner.pid, "ExclusiveLock")).toBe(true);
    await writer.query("COMMIT");
    expect(await pending).toEqual({ authorized: false, reason: "mixed" });
    expect(Number(await written(observer, session))).toBe(0);
    expect((await observer.query("SELECT 1 FROM sessions.session_index WHERE session_id=$1 AND deleted_at IS NULL", [session])).rows).toHaveLength(1);
    });
  }, 60_000);

  test("the owner erase inside the gate first (authorized, uncommitted): a writer waits, and is refused by the fence once the erase commits", async () => {
    const session = "s-owner-first";
    await scene(async ({ observer, writer, owner }) => {
    await pointer(observer, session);
    await owner.query("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
    expect(await ownerBegin(owner, session)).toMatchObject({ authorized: true, receipt: { status: "in_progress", uploadsFenced: true } });
    await writer.query("SET ROLE bulls96_session_ingest");
    const pending = writeBegin(writer, session, crypto.randomUUID());
    expect(await waitsForGate(observer, writer.pid, "ShareLock")).toBe(true);
    // Uncommitted: no other session sees the receipt or the fence yet.
    expect(Number(await written(observer, session))).toBe(0);
    await owner.query("COMMIT");
    expect(await pending).toBe(false); // fenced: the write never starts
    expect((await observer.query("SELECT 1 FROM sessions.session_erasure_writes WHERE session_id=$1", [session])).rows).toHaveLength(0);
    expect((await observer.query("SELECT owner_user_id FROM sessions.session_erasure_owner_bindings WHERE session_id=$1", [session])).rows).toEqual([{ owner_user_id: OWNER }]);
    });
  }, 60_000);

  test("an owner erase that rolls back releases the gate and leaves nothing: the waiting writer proceeds", async () => {
    const session = "s-rolled-back";
    await scene(async ({ observer, writer, owner }) => {
    await pointer(observer, session);
    await owner.query("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
    expect(await ownerBegin(owner, session)).toMatchObject({ authorized: true });
    await writer.query("SET ROLE bulls96_session_ingest");
    const pending = writeBegin(writer, session, crypto.randomUUID());
    expect(await waitsForGate(observer, writer.pid, "ShareLock")).toBe(true);
    await owner.query("ROLLBACK");
    expect(await pending).toBe(true);
    expect(Number(await written(observer, session))).toBe(0);
    });
  }, 60_000);

  test("refused requests, the bound owner's retry and the read-only entries never wait on the gate while a writer holds it", async () => {
    await scene(async ({ observer, writer, owner }) => {
      const sessions = { absent: "s-gate-absent", foreign: "s-gate-foreign", mixed: "s-gate-mixed", bound: "s-gate-bound" };
      await pointer(observer, sessions.foreign, OTHER);
      await pointer(observer, sessions.mixed, OWNER);
      await observer.query("INSERT INTO sessions.ingest_session_ownership(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,$3,'origin-1',$4,$5)", [ORG, WS, OTHER, SOURCE, sessions.mixed]);
      await pointer(observer, sessions.bound, OWNER);
      await owner.query("SET ROLE bulls96_session_ingest");
      expect(await ownerBegin(owner, sessions.bound)).toMatchObject({ authorized: true }); // erased and bound, before the writer arrives
      // A writer inside the gate (shared), its transaction open for the whole of what follows.
      await writer.query("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
      expect(await writeBegin(writer, "s-gate-unrelated", crypto.randomUUID())).toBe(true);
      // A statement that had to wait for the gate would hit this timeout: every call below must return well inside it.
      await owner.query("SET statement_timeout = '1500ms'");
      const started = Date.now();
      expect(await ownerBegin(owner, sessions.absent)).toEqual({ authorized: false, reason: "absent" });
      expect(await ownerBegin(owner, sessions.foreign)).toEqual({ authorized: false, reason: "foreign" });
      expect(await ownerBegin(owner, sessions.mixed)).toEqual({ authorized: false, reason: "mixed" });
      expect(await ownerBegin(owner, sessions.bound)).toMatchObject({ authorized: true, receipt: { status: "in_progress" } }); // the bound owner's retry
      expect((await owner.query<{ r: any }>("SELECT sessions.ingest_owner_erase_begin($1,$2,$3,$4,$5,$6,$7,$8,$9) r", [ORG, WS, SOURCE, sessions.bound, OTHER, "req-stranger", ...STORE])).rows[0]!.r)
        .toEqual({ authorized: false, reason: "foreign" });
      expect((await owner.query<{ r: any }>("SELECT sessions.ingest_owner_erase_receipt($1,$2,$3,$4,$5) r", [ORG, WS, SOURCE, sessions.bound, OWNER])).rows[0]!.r).toMatchObject({ authorized: true });
      expect((await owner.query<{ r: any }>("SELECT sessions.ingest_owner_erase_capability(false) r")).rows[0]!.r).toEqual({ sessionDeleteOwn: true });
      expect(Date.now() - started).toBeLessThan(1_500);
      // None of them is, or ever was, queued on the gate; the writer still holds it.
      expect((await observer.query(`SELECT 1 FROM pg_locks WHERE ${GATE} AND pid=$1`, [owner.pid])).rows).toHaveLength(0);
      expect((await observer.query(`SELECT 1 FROM pg_locks WHERE ${GATE} AND pid=$1 AND granted`, [writer.pid])).rows).toHaveLength(1);
      // The control: a request that WOULD be authorized does wait (and is cut off by the same timeout here).
      await pointer(observer, "s-gate-owner", OWNER);
      await expect(ownerBegin(owner, "s-gate-owner")).rejects.toMatchObject({ code: "57014" });
      await writer.query("COMMIT");
    });
  }, 60_000);
});
