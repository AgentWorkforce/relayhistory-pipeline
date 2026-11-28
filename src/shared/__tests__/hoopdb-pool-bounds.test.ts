/**
 * HoopDb pool bounds (summary-worker incident 2026-11-28: containers wedged about 60 min after start with a
 * stage in flight and then silence). pg defaults are unbounded; these pin the bounds every pool now gets,
 * and prove a peer that never answers can no longer hold a query forever.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { createServer, type Server, type Socket } from "node:net";
import pg from "pg";
import { guardPoolClients, hoopDbPoolBounds, hoopDbPoolOptions, isSqlError } from "../db.ts";

describe("hoopDbPoolBounds / hoopDbPoolOptions", () => {
  test("defaults: 1800 s max lifetime and keepalive on (30 s); connect/acquire and query timeouts OFF (opt-in per service)", () => {
    expect(hoopDbPoolBounds({})).toEqual({ maxLifetimeSeconds: 1_800 });
    const o = hoopDbPoolOptions("postgres://x@h/db", {});
    expect(o).toMatchObject({ keepAlive: true, keepAliveInitialDelayMillis: 30_000, maxLifetimeSeconds: 1_800, max: 8 });
    for (const k of ["query_timeout", "statement_timeout", "connectionTimeoutMillis"]) expect(k in o).toBe(false);
  });
  test("a query timeout also sets the SERVER statement_timeout with at least 1 s (or 10%) headroom", () => {
    expect(hoopDbPoolOptions("postgres://x@h/db", { HOOPDB_QUERY_TIMEOUT_MS: "2000" })).toMatchObject({ query_timeout: 2_000, statement_timeout: 1_000 });
    expect(hoopDbPoolOptions("postgres://x@h/db", { HOOPDB_QUERY_TIMEOUT_MS: "120000" })).toMatchObject({ query_timeout: 120_000, statement_timeout: 108_000 });
    expect(hoopDbPoolOptions("postgres://x@h/db", { HOOPDB_QUERY_TIMEOUT_MS: "1000" })).toMatchObject({ statement_timeout: 250 });
  });
  test("env: values in range are used; blank is unset; 0 lifetime means never; a worker can opt into a query timeout", () => {
    expect(hoopDbPoolBounds({ HOOPDB_POOL_MAX_LIFETIME_SECONDS: "600", HOOPDB_CONNECT_TIMEOUT_MS: "5000", HOOPDB_QUERY_TIMEOUT_MS: "120000" }))
      .toEqual({ maxLifetimeSeconds: 600, connectionTimeoutMillis: 5_000, queryTimeoutMillis: 120_000 });
    expect(hoopDbPoolBounds({ HOOPDB_POOL_MAX_LIFETIME_SECONDS: " ", HOOPDB_CONNECT_TIMEOUT_MS: "" })).toEqual({ maxLifetimeSeconds: 1_800 });
    expect(hoopDbPoolBounds({ HOOPDB_POOL_MAX_LIFETIME_SECONDS: "0" }).maxLifetimeSeconds).toBe(0);
    expect(hoopDbPoolOptions("postgres://x@h/db", { HOOPDB_QUERY_TIMEOUT_MS: "120000" }).query_timeout).toBe(120_000);
  });
  test("malformed or out-of-range values refuse startup (never clamped, never echoed)", () => {
    for (const [k, v] of [["HOOPDB_POOL_MAX_LIFETIME_SECONDS", "30"], ["HOOPDB_POOL_MAX_LIFETIME_SECONDS", "1e3"], ["HOOPDB_CONNECT_TIMEOUT_MS", "10"], ["HOOPDB_QUERY_TIMEOUT_MS", "-5"], ["HOOPDB_QUERY_TIMEOUT_MS", "soon"]] as const) {
      let msg = "";
      try { hoopDbPoolBounds({ [k]: v }); } catch (e) { msg = String(e); }
      expect(msg).toContain(k);
      expect(msg).not.toContain(`=${v}`);
    }
  });
});

describe("a peer that accepts the connection and then never answers", () => {
  let server: Server | undefined; const sockets: Socket[] = [];
  afterEach(async () => { for (const s of sockets.splice(0)) s.destroy(); await new Promise<void>((r) => server ? server.close(() => r()) : r()); server = undefined; });
  const silentServer = async () => {
    server = createServer((s) => { sockets.push(s); /* swallow everything, never reply */ });
    await new Promise<void>((r) => server!.listen(0, "127.0.0.1", () => r()));
    return (server!.address() as { port: number }).port;
  };
  test("with the bounds, a query rejects within the connect timeout instead of hanging", async () => {
    const port = await silentServer();
    const pool = new pg.Pool(hoopDbPoolOptions(`postgres://u:p@127.0.0.1:${port}/db`, { HOOPDB_CONNECT_TIMEOUT_MS: "1000" }));
    const t0 = performance.now();
    await expect(pool.query("SELECT 1")).rejects.toThrow();
    expect(performance.now() - t0).toBeLessThan(5_000);
    await pool.end().catch(() => undefined);
  });
  test("control: pg's unbounded default is still pending after 2 s against the same silent peer", async () => {
    const port = await silentServer();
    const pool = new pg.Pool({ connectionString: `postgres://u:p@127.0.0.1:${port}/db` });
    let settled = false;
    const q = pool.query("SELECT 1").then(() => (settled = true), () => (settled = true));
    await new Promise((r) => setTimeout(r, 2_000));
    expect(settled).toBe(false);
    for (const s of sockets.splice(0)) s.destroy();
    await q;
    await pool.end().catch(() => undefined);
  });
});

describe("isSqlError / guard error classification (review: EPIPE is five letters too)", () => {
  const sock = (code: string) => Object.assign(new Error("write " + code), { code });
  test("Node socket codes that look like a SQLSTATE are NOT SQL errors; a server DatabaseError is", () => {
    for (const code of ["EPIPE", "EBADF", "ENXIO"]) expect(isSqlError(sock(code))).toBe(false);
    expect(isSqlError({ code: "57014" })).toBe(false); // a plain object with a code is not a server error
    expect(isSqlError(Object.assign(new pg.DatabaseError("canceling statement", 1, "error"), { code: "57014" }))).toBe(true);
  });
  const fakePool = (fail: unknown) => {
    const released: unknown[] = [];
    const client = {
      query: (_t: unknown, a?: unknown, b?: unknown) => {
        const cb = typeof a === "function" ? a : typeof b === "function" ? b : undefined;
        if (cb) { queueMicrotask(() => (cb as (e: unknown) => void)(fail)); return undefined; }
        return Promise.reject(fail);
      },
      release: (e?: unknown) => { released.push(e); },
    };
    const pool = { connect: async () => { client.release = (e?: unknown) => { released.push(e); }; return client; } };
    return { pool: guardPoolClients(pool as never), released };
  };
  for (const form of ["promise", "callback"] as const) {
    test(`${form}: EPIPE marks the client suspect, so release destroys it; a DatabaseError does not`, async () => {
      for (const [fail, destroyed] of [[sock("EPIPE"), true], [Object.assign(new pg.DatabaseError("x", 1, "error"), { code: "22012" }), false]] as const) {
        const f = fakePool(fail);
        const c = await f.pool.connect();
        if (form === "promise") await c.query("SELECT 1").catch(() => undefined);
        else await new Promise<void>((r) => (c.query as unknown as (t: string, cb: () => void) => void)("SELECT 1", () => { c.release(); r(); }));
        if (form === "promise") c.release();
        expect(f.released.length).toBe(1);
        expect(f.released[0] instanceof Error).toBe(destroyed);
      }
    });
  }
});
