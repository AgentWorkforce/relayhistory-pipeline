/**
 * T126 durable leg-3 cursor, OFFLINE PROTOTYPE (fixtures/t126-projection-cursor.prototype.sql; not a migration) on REAL
 * PostgreSQL: a scratch database migrated with every migration (SESSION_INGEST_TEST_PG_URL, hold-harness), two independent
 * backends (distinct pids) plus an observer; every interleaving is a pg_locks-observed block (expectBlocks), never timing.
 *
 *   C1 concurrent first-row creation: two first reads of one namespace -> one row (generation 0); the second waits.
 *   C2 CAS loser: two links advance from the same generation; the second blocks on the row, then gets NULL (stop).
 *   C3 backward seek within a lap is rejected (22023); a wrap resets the tuple.
 *   C4 cross-namespace denial: a login not mapped to a namespace gets 42501 on read and advance.
 *   C5 no table grant: the runtime login reaches the cursor only through the SECURITY DEFINER functions.
 */
import { afterAll, afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fixturePgUrl, migrateAsOwner, scratchDatabase, type ScratchDatabase } from "../../session-ingest/__tests__/hold-harness/pg.ts";
import { expectBlocks, openPair, type Conn, type Pair } from "../../session-ingest/__tests__/hold-harness/two-conn.ts";

setDefaultTimeout(300_000);
const url = fixturePgUrl();
const SQL = readFileSync(join(import.meta.dir, "fixtures/t126-projection-cursor.prototype.sql"), "utf8");
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); }, 120_000);
afterAll(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); });

interface Rig { db: ScratchDatabase; o: pg.Client; pair: Pair; owner: string }
async function rig(): Promise<Rig> {
  const db = await scratchDatabase(url!, { bootstrap: true, prefix: "t126c" });
  cleanups.push(() => db.drop());
  await migrateAsOwner(db.ownerUrl);
  const o = new pg.Client({ connectionString: db.ownerUrl }); await o.connect();
  cleanups.push(() => o.end());
  await o.query(SQL);
  const owner = (await o.query("SELECT session_user u")).rows[0].u as string;
  await o.query("INSERT INTO sessions.t126_projection_cursor_namespaces VALUES ('96bulls', $1)", [owner]);
  const pair = await openPair({ url: db.ownerUrl, observerUrl: db.fixtureUrl });
  cleanups.push(() => pair.close());
  expect(pair.a.pid).not.toBe(pair.b.pid);
  return { db, o, pair, owner };
}
const read = (c: Conn | pg.Client, ns = "96bulls") => c.query("SELECT sessions.t126_projection_cursor_read($1) c", [ns]).then((r) => r.rows[0].c as Record<string, unknown>);
const advance = (c: Conn | pg.Client, gen: number, tuple: string[], lapDone = false, ns = "96bulls") =>
  c.query("SELECT sessions.t126_projection_cursor_advance($1,$2,$3::text[],$4,NULL,false) r", [ns, gen, tuple, lapDone]).then((r) => r.rows[0].r as Record<string, unknown> | null);
const rows = async (o: pg.Client) => (await o.query("SELECT namespace, session_id, lap::int, generation::int FROM sessions.t126_projection_cursor ORDER BY 1")).rows;
const advisoryOrTuple = (receipt: { waiting: { locktype?: string }[] }) => expect(["transactionid", "tuple", "advisory"]).toContain(receipt.waiting[0]?.locktype);
const T = (s: string) => ["org_1", "ws_1", "claude", s];

describe.skipIf(!url)("T126 durable projection cursor prototype (real PostgreSQL, two backends)", () => {
  test("C1 concurrent first-row creation: the second first read waits on the first's insert, then reads the SAME row; exactly one row, generation 0", async () => {
    const { o, pair } = await rig();
    const r = await expectBlocks(pair, { holder: pair.a, waiter: pair.b, hold: (c) => read(c), wait: (c) => read(c) });
    advisoryOrTuple(r.receipt);
    expect(r.held).toMatchObject({ namespace: "96bulls", generation: 0 });
    expect(r.waited).toMatchObject({ ok: true, value: { namespace: "96bulls", generation: 0 } });
    expect(await rows(o)).toEqual([{ namespace: "96bulls", session_id: "", lap: 0, generation: 0 }]);
  });

  test("C2 CAS loser: links A and B both hold generation 0; A advances (row locked); B's advance waits, then returns NULL (stop); the row is A's", async () => {
    const { o, pair } = await rig();
    await read(o);
    const r = await expectBlocks(pair, { holder: pair.a, waiter: pair.b, hold: (c) => advance(c, 0, T("sess_a")), wait: (c) => advance(c, 0, T("sess_b")) });
    advisoryOrTuple(r.receipt);
    expect(r.held).toMatchObject({ generation: 1 });
    expect(r.waited).toMatchObject({ ok: true, value: null });
    expect(await rows(o)).toEqual([{ namespace: "96bulls", session_id: "sess_a", lap: 0, generation: 1 }]);
  });

  test("C3 a backward seek within a lap is rejected (22023) and changes nothing; a wrap resets the tuple and bumps the lap", async () => {
    const { o } = await rig();
    await read(o);
    expect(await advance(o, 0, T("sess_m"))).toMatchObject({ generation: 1 });
    await expect(advance(o, 1, T("sess_c"))).rejects.toMatchObject({ code: "22023" });
    expect(await rows(o)).toEqual([{ namespace: "96bulls", session_id: "sess_m", lap: 0, generation: 1 }]);
    expect(await advance(o, 1, T("sess_m"), true)).toMatchObject({ generation: 2, lap: 1 });
    expect(await rows(o)).toEqual([{ namespace: "96bulls", session_id: "", lap: 1, generation: 2 }]);
  });

  test("C4 cross-namespace denial: a namespace mapped to ANOTHER login gives 42501 on read and advance; an unmapped namespace too", async () => {
    const { o } = await rig();
    await o.query("INSERT INTO sessions.t126_projection_cursor_namespaces VALUES ('other-prefix', 'pg_monitor')");
    await expect(read(o, "other-prefix")).rejects.toMatchObject({ code: "42501" });
    await expect(advance(o, 0, T("x"), false, "other-prefix")).rejects.toMatchObject({ code: "42501" });
    await expect(read(o, "never-mapped")).rejects.toMatchObject({ code: "42501" });
    expect(await rows(o)).toEqual([]);
  });

  test("C5 the cursor table itself is not granted to PUBLIC: a login without ownership cannot read or write it directly", async () => {
    const { db } = await rig();
    const su = new pg.Client({ connectionString: url }); await su.connect();
    cleanups.push(() => su.end());
    const role = `t126_probe_${Date.now()}`;
    const dbName = new URL(db.ownerUrl).pathname.slice(1);
    await su.query(`CREATE ROLE ${role} LOGIN PASSWORD 'x'`);
    cleanups.push(() => su.query(`DROP ROLE IF EXISTS ${role}`));
    await su.query(`GRANT CONNECT ON DATABASE "${dbName}" TO ${role}`);
    cleanups.push(() => su.query(`REVOKE ALL ON DATABASE "${dbName}" FROM ${role}`));
    const u = new URL(url!); u.username = role; u.password = "x"; u.pathname = `/${dbName}`;
    const probe = new pg.Client({ connectionString: u.href }); await probe.connect();
    cleanups.push(() => probe.end());
    await expect(probe.query("SELECT * FROM sessions.t126_projection_cursor")).rejects.toMatchObject({ code: "42501" });
    await expect(probe.query("SELECT sessions.t126_projection_cursor_read('96bulls')")).rejects.toMatchObject({ code: "42501" });
  });

  test("C6 distinct-attempt counting is a SET: failures on one tuple by attempts A, B, A count 2 (no deferral threshold reached); a third DISTINCT id C makes 3; another tuple restarts at 1", async () => {
    const { o } = await rig();
    await read(o);
    const fail = async (gen: number, attempt: string, failing = "sess_b") =>
      (await o.query("SELECT sessions.t126_projection_cursor_advance('96bulls',$1,$2::text[],false,$3::jsonb,false) r",
        [gen, T("sess_a"), JSON.stringify({ tuple: T(failing), attempt })])).rows[0].r as { generation: number; stuck_count: number };
    let r = await fail(0, "A"); expect(r.stuck_count).toBe(1);
    r = await fail(r.generation, "B"); expect(r.stuck_count).toBe(2);
    r = await fail(r.generation, "A"); expect(r.stuck_count).toBe(2);
    r = await fail(r.generation, "B"); expect(r.stuck_count).toBe(2);
    r = await fail(r.generation, "C"); expect(r.stuck_count).toBe(3);
    r = await fail(r.generation, "D", "sess_z"); expect(r.stuck_count).toBe(1);
  });
});
