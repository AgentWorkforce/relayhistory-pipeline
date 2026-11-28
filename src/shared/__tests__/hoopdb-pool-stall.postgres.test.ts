/**
 * Real-PostgreSQL proof for the HoopDb pool bounds (review HOLD 073beb72): an ESTABLISHED connection that
 * stalls during a query. Opt in with the owned synthetic SESSION_INGEST_TEST_PG_URL (REQUIRED=1 makes a
 * missing URL a failure). A TCP proxy sits between the pool and PostgreSQL and can black-hole the server's
 * replies on demand, so a query is sent on a live, authenticated connection and its answer never arrives.
 * Worker settings under test: HOOPDB_QUERY_TIMEOUT_MS=2000 (server statement_timeout = 1000 ms).
 */
import { afterAll, beforeAll, expect, setDefaultTimeout, test } from "bun:test";
import { createServer, connect as tcpConnect, type Server, type Socket } from "node:net";
import pg from "pg";
import { guardPoolClients, hoopDbPoolOptions, inTransaction } from "../db.ts";

setDefaultTimeout(60_000);
const url = process.env.SESSION_INGEST_TEST_PG_URL;
if (process.env.SESSION_INGEST_TEST_PG_REQUIRED === "1" && !url) throw new Error("SESSION_INGEST_TEST_PG_URL is required");
let admin: pg.Client; let name = ""; let proxy: Server; let proxyPort = 0; let dbUrl = "";
let blackhole = false; const live: Socket[] = [];

beforeAll(async () => {
  if (!url) return;
  admin = new pg.Client({ connectionString: url }); await admin.connect();
  name = "pool_stall_" + crypto.randomUUID().replaceAll("-", "");
  await admin.query("CREATE DATABASE " + name);
  const target = new URL(url); target.pathname = "/" + name;
  const setup = new pg.Client({ connectionString: target.href }); await setup.connect();
  await setup.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
  // COMMIT that the server finishes but whose reply we can drop: a deferred constraint trigger sleeps at commit.
  await setup.query(`CREATE FUNCTION slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $$`);
  await setup.query(`CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON t DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION slow_commit()`);
  await setup.end();
  const pgHost = target.hostname, pgPort = Number(target.port || 5432);
  proxy = createServer((client) => {
    const server = tcpConnect(pgPort, pgHost);
    live.push(client, server);
    client.on("data", (d) => server.write(d));
    server.on("data", (d) => { if (!blackhole) client.write(d); }); // replies dropped while blackholed
    const end = () => { client.destroy(); server.destroy(); };
    client.on("error", end); server.on("error", end); client.on("close", end); server.on("close", end);
  });
  await new Promise<void>((r) => proxy.listen(0, "127.0.0.1", () => r()));
  proxyPort = (proxy.address() as { port: number }).port;
  const via = new URL(target.href); via.hostname = "127.0.0.1"; via.port = String(proxyPort);
  dbUrl = via.href;
});
afterAll(async () => {
  if (!url) return;
  for (const s of live) s.destroy();
  await new Promise<void>((r) => proxy.close(() => r()));
  await admin.query("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)");
  await admin.end();
});

const WORKER = { HOOPDB_QUERY_TIMEOUT_MS: "2000", HOOPDB_CONNECT_TIMEOUT_MS: "5000", HOOPDB_POOL_MAX: "2" };
const pool = () => guardPoolClients(new pg.Pool(hoopDbPoolOptions(dbUrl, WORKER)));
const pidOf = async (c: pg.PoolClient) => Number((await c.query<{ p: number }>("SELECT pg_backend_pid() AS p")).rows[0]!.p);

test.skipIf(!url)("server-side: a statement past the deadline is CANCELLED by the server (57014) and the same connection keeps working", async () => {
  const p = pool();
  const c = await p.connect();
  const pid = await pidOf(c);
  const t0 = performance.now();
  await expect(c.query("SELECT pg_sleep(5)")).rejects.toMatchObject({ code: "57014" });
  expect(performance.now() - t0).toBeLessThan(1_900); // the SERVER cancelled, before the 2 s client deadline
  expect(await pidOf(c)).toBe(pid); // aligned: next query on the same connection answers correctly
  c.release();
  await p.end();
});

test.skipIf(!url)("established connection, replies black-holed mid-query: bounded exit, the client is DESTROYED (never handed out again), next work succeeds", async () => {
  const p = pool();
  const c = await p.connect();
  const stalledPid = await pidOf(c);
  blackhole = true;
  const t0 = performance.now();
  await expect(c.query("SELECT 1")).rejects.toThrow(/timeout/i);
  expect(performance.now() - t0).toBeLessThan(4_000);
  blackhole = false;
  c.release(); // plain release: the guard destroys it
  await new Promise((r) => setTimeout(r, 50));
  for (let i = 0; i < 3; i++) {
    const n = await p.connect();
    expect(await pidOf(n)).not.toBe(stalledPid);
    n.release();
  }
  expect(Number((await p.query<{ one: number }>("SELECT 1 AS one")).rows[0]!.one)).toBe(1);
  await p.end();
});

test.skipIf(!url)("CALLBACK form, replies black-holed: the client is marked suspect BEFORE the callback runs, so a release() inside it destroys the client", async () => {
  const p = pool();
  const c = await p.connect();
  const stalledPid = await pidOf(c);
  blackhole = true;
  const t0 = performance.now();
  const err = await new Promise<Error | undefined>((resolve) => {
    (c.query as unknown as (t: string, cb: (e?: Error) => void) => void)("SELECT 1", (e) => { c.release(); resolve(e); });
  });
  expect(String(err)).toMatch(/timeout/i);
  expect(performance.now() - t0).toBeLessThan(4_000);
  blackhole = false;
  await new Promise((r) => setTimeout(r, 50));
  for (let i = 0; i < 3; i++) { const n = await p.connect(); expect(await pidOf(n)).not.toBe(stalledPid); n.release(); }
  await p.end();
});

test.skipIf(!url)("CALLBACK form control: a SERVER SQL error (22012) in a callback leaves the client aligned and it IS reused", async () => {
  const p = guardPoolClients(new pg.Pool(hoopDbPoolOptions(dbUrl, { ...WORKER, HOOPDB_POOL_MAX: "1" })));
  const c = await p.connect();
  const pid = await pidOf(c);
  const err = await new Promise<{ code?: string } | undefined>((resolve) => {
    (c.query as unknown as (t: string, cb: (e?: Error) => void) => void)("SELECT 1/0", (e) => { c.release(); resolve(e as never); });
  });
  expect(err).toMatchObject({ code: "22012" });
  const n = await p.connect();
  expect(await pidOf(n)).toBe(pid); // max 1: the same backend came back, not a replacement
  n.release();
  await p.end();
});

test.skipIf(!url)("SUBMITTABLE form (pg.Query, no callback), replies black-holed: the read timeout (seen only by handleError) marks the client and release destroys it", async () => {
  const p = pool();
  const c = await p.connect();
  const stalledPid = await pidOf(c);
  blackhole = true;
  // pg installs its own no-op callback around a callback-less submittable when query_timeout is set, so the read
  // timeout reaches only handleError (no 'error' event for the caller). The guard wraps handleError, so it still marks.
  const q = new pg.Query("SELECT 1");
  let seen: unknown;
  const he = (q as unknown as { handleError: (e: unknown, c: unknown) => void }).handleError;
  (q as unknown as { handleError: unknown }).handleError = function (this: unknown, e: unknown, con: unknown) { seen = e; return he.call(this, e, con); };
  c.query(q as never);
  await new Promise((r) => setTimeout(r, 3_000)); // past the 2 s client deadline
  expect(String(seen)).toMatch(/timeout/i);
  blackhole = false;
  c.release();
  await new Promise((r) => setTimeout(r, 50));
  for (let i = 0; i < 3; i++) { const n = await p.connect(); expect(await pidOf(n)).not.toBe(stalledPid); n.release(); }
  await p.end();
});

test.skipIf(!url)("SUBMITTABLE WITH CALLBACK (pg.Query + cb), replies black-holed: the callback runs before handleError, and a release() inside it still destroys the client (review HOLD f96d4ec1)", async () => {
  const p = guardPoolClients(new pg.Pool(hoopDbPoolOptions(dbUrl, { ...WORKER, HOOPDB_POOL_MAX: "1" })));
  const c = await p.connect();
  const stalledPid = await pidOf(c);
  blackhole = true;
  const err = await new Promise<unknown>((resolve) => {
    const q = new pg.Query("SELECT 1", [], (e: unknown) => { c.release(); resolve(e); });
    c.query(q as never);
  });
  expect(String(err)).toMatch(/timeout/i);
  blackhole = false;
  await new Promise((r) => setTimeout(r, 50));
  const n = await p.connect(); // max 1: the only slot must be a NEW backend
  expect(await pidOf(n)).not.toBe(stalledPid);
  n.release();
  await p.end();
});

test.skipIf(!url)("callback connect: a STALE done() from an earlier checkout never frees the current borrower (review HOLD f96d4ec1)", async () => {
  const p = guardPoolClients(new pg.Pool(hoopDbPoolOptions(dbUrl, { ...WORKER, HOOPDB_POOL_MAX: "1" })));
  type Done = (e?: unknown) => void;
  const take = () => new Promise<{ c: pg.PoolClient; done: Done }>((resolve, reject) =>
    (p.connect as unknown as (cb: (e: Error | undefined, c: pg.PoolClient, d: Done) => void) => void)((e, c, d) => e ? reject(e) : resolve({ c, done: d })));
  const first = await take();
  first.done();
  const second = await take();
  expect(second.c).toBe(first.c); // max 1: the same client object is the current borrower
  let threw = false;
  try { first.done(); } catch { threw = true; }
  expect(threw).toBe(true); // pg-pool's own "already released" refusal, as with stock pg
  expect(p.idleCount).toBe(0); // the current borrower's checkout is intact
  expect(Number((await second.c.query<{ one: number }>("SELECT 1 AS one")).rows[0]!.one)).toBe(1);
  second.done();
  await p.end();
});

test.skipIf(!url)("inTransaction with a stalled statement: bounded exit, ROLLBACK attempted, client destroyed, a later transaction commits", async () => {
  const p = pool(); const db = { pool: p };
  blackhole = false;
  let stalledPid = 0;
  const t0 = performance.now();
  await expect(inTransaction(db as never, async (tx) => {
    stalledPid = Number((await tx.query<{ p: number }>("SELECT pg_backend_pid() AS p")).rows[0]!.p);
    await tx.query("INSERT INTO t VALUES (1, 'a')");
    blackhole = true;
    await tx.query("SELECT 1");
  })).rejects.toThrow(/timeout/i);
  expect(performance.now() - t0).toBeLessThan(8_000);
  blackhole = false;
  await new Promise((r) => setTimeout(r, 50));
  // The stalled transaction never committed (row 1 absent) and its client is not reused.
  await inTransaction(db as never, async (tx) => {
    expect(Number((await tx.query<{ p: number }>("SELECT pg_backend_pid() AS p")).rows[0]!.p)).not.toBe(stalledPid);
    expect((await tx.query("SELECT 1 FROM t WHERE id = 1")).rows).toEqual([]);
    await tx.query("INSERT INTO t VALUES (2, 'b')");
  });
  expect((await p.query("SELECT id FROM t WHERE id = 2")).rows).toEqual([{ id: 2 }]);
  await p.end();
});

test.skipIf(!url)("UNCERTAIN COMMIT: the server commits but the reply is lost; the caller sees a timeout, the row IS durable, so a retry must be idempotent", async () => {
  const p = pool(); const db = { pool: p };
  blackhole = false;
  const orig = p.connect.bind(p) as () => Promise<pg.PoolClient>;
  // Black-hole only the COMMIT reply (the deferred trigger makes COMMIT take 300 ms server-side).
  (p as unknown as { connect: unknown }).connect = async () => {
    const c = await orig();
    const q = c.query.bind(c) as (...a: unknown[]) => Promise<unknown>;
    (c as unknown as { query: unknown }).query = (text: unknown, ...rest: unknown[]) => {
      if (text === "COMMIT") blackhole = true;
      return q(text, ...rest);
    };
    return c;
  };
  await expect(inTransaction(db as never, async (tx) => { await tx.query("INSERT INTO t VALUES (3, 'c')"); })).rejects.toThrow(/timeout/i);
  blackhole = false;
  (p as unknown as { connect: unknown }).connect = orig;
  await new Promise((r) => setTimeout(r, 500));
  // The outcome the caller could not observe: committed. A naive "it failed, insert again" would conflict.
  expect((await p.query("SELECT id FROM t WHERE id = 3")).rows).toEqual([{ id: 3 }]);
  await expect(p.query("INSERT INTO t VALUES (3, 'c')")).rejects.toMatchObject({ code: "23505" });
  await p.end();
});
