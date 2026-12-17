/**
 * The brief worker against the real operator erase on actual PostgreSQL: separate connections, both race
 * orders, each forced with a barrier and proved by pg_blocking_pids. The worker runs as service_role, a
 * non-owner that reads the fences only through the cutover function. Opt in with an owned, synthetic
 * loopback SESSION_INGEST_TEST_PG_URL; never a deployed database. One database is created and dropped.
 */
import { afterAll, afterEach, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import type { HoopDb } from "../../shared/db.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { SessionAnalysisProviderError } from "../engine/transport.ts";
import { armWakeup } from "../store.ts";
import { NOTHING, SUMMARY_FENCE_READER, WINDOW, eraseBegin, erasePurge, keyOf, residue, worker, type Key } from "./erase-fence-support.ts";

setDefaultTimeout(180_000);
const url = process.env.SESSION_INGEST_TEST_PG_URL;
if (url) {
  const u = new URL(url);
  if (!["127.0.0.1", "localhost", "[::1]"].includes(u.hostname) || u.username !== "postgres" || u.password || u.pathname !== "/postgres" || u.search || u.hash)
    throw Error("owned_loopback_fixture_required");
}
const root = join(import.meta.dir, "../../..");
const sql = (p: string) => readFileSync(join(root, p), "utf8").split("\n").filter((l) => !l.startsWith("\\")).join("\n");
const BOUNDS = "SET lock_timeout='20s'; SET statement_timeout='60s'";

function gate() {
  let open!: () => void;
  const opened = new Promise<void>((r) => (open = r));
  return { open, opened };
}
/** Fails instead of hanging when a barrier is never reached. */
const within = <T>(p: Promise<T>, what: string) =>
  Promise.race([p, Bun.sleep(20_000).then((): never => { throw new Error(`barrier_not_reached: ${what}`); })]);

describe.skipIf(!url)("session brief and operator erase on actual PostgreSQL", () => {
  let admin: pg.Client, owner: pg.Pool, workers: pg.Pool, name: string;
  /** Awaited before a worker statement runs, with its text and backend pid. */
  let before: ((text: string, pid: number) => Promise<unknown> | void) | null = null;
  const held: pg.PoolClient[] = [];

  beforeAll(async () => {
    admin = new pg.Client({ connectionString: url });
    await admin.connect();
    name = `brief_erase_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!);
    target.pathname = `/${name}`;
    owner = new pg.Pool({ connectionString: target.href, max: 8 });
    await owner.query(sql("supabase/tests/supabase_shim.sql"));
    await owner.query("CREATE EXTENSION IF NOT EXISTS btree_gin; CREATE EXTENSION IF NOT EXISTS pg_trgm");
    for (const f of SESSION_BOOTSTRAP_FILES) await owner.query(sql(f));
    for (const dir of ["supabase/migrations", "src/hoopdb/migrations"])
      for (const f of readdirSync(join(root, dir)).filter((f) => f.endsWith(".sql")).sort()) await owner.query(sql(`${dir}/${f}`));
    await owner.query(SUMMARY_FENCE_READER);
    workers = new pg.Pool({ connectionString: target.href, max: 4, options: "-c role=service_role -c lock_timeout=20s -c statement_timeout=60s" });
  });
  afterEach(async () => {
    before = null;
    for (const c of held.splice(0)) {
      await c.query("ROLLBACK").catch(() => undefined);
      c.release(true);
    }
  });
  afterAll(async () => {
    await workers?.end();
    await owner?.end();
    await admin?.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
    await admin?.end();
  });

  const pidOf = (c: pg.ClientBase) => (c as unknown as { processID: number }).processID;
  const observed = (c: pg.PoolClient) => ({
    query: async (text: string, params?: unknown[]) => {
      await before?.(text, pidOf(c));
      return c.query(text, params as unknown[]);
    },
    release: () => c.release(),
  });
  const db = {
    query: async (text: string, params?: unknown[]) => {
      const c = await workers.connect();
      try {
        return await observed(c).query(text, params);
      } finally {
        c.release();
      }
    },
    pool: { connect: async () => observed(await workers.connect()) },
    end: async () => {},
  } as unknown as HoopDb;
  const setup = () => worker(owner as never, db);

  /** The eraser's connection, in an open READ COMMITTED transaction. */
  const eraser = async () => {
    const c = await owner.connect();
    held.push(c);
    await c.query(`${BOUNDS}; SET ROLE bulls96_session_ingest`);
    await c.query("BEGIN");
    return c;
  };
  const purge = async (c: pg.PoolClient, k: Key) => {
    await c.query("BEGIN");
    await erasePurge(c, k);
    await c.query("COMMIT");
  };
  const blockedBy = async (waiter: number, blocker: number) => {
    for (let i = 0; i < 400; i++) {
      const r = await owner.query<{ p: number[] }>("SELECT pg_blocking_pids($1) AS p", [waiter]);
      if (r.rows[0]!.p.includes(blocker)) return;
      await Bun.sleep(25);
    }
    throw new Error("expected_lock_wait_not_observed");
  };
  /** Holds the first worker statement that matches, once. */
  const holdAt = (match: (text: string) => boolean) => {
    const reached = gate(), release = gate();
    let pid = 0;
    before = async (text, p) => {
      if (!match(text)) return;
      before = null;
      pid = p;
      reached.open();
      await release.opened;
    };
    return { reached: reached.opened, release: release.open, pid: () => pid };
  };
  /** Holds the COMMIT of the first transaction that ran a matching statement. */
  const holdCommitAfter = (match: (text: string) => boolean) => {
    let seen = 0;
    const reached = gate(), release = gate();
    before = async (text, p) => {
      if (match(text)) seen = p;
      if (text !== "COMMIT" || p !== seen) return;
      before = null;
      reached.open();
      await release.opened;
    };
    return { reached: reached.opened, release: release.open, pid: () => seen };
  };
  const writesBrief = (t: string) => t.includes("INSERT INTO sessions.session_briefs") || t.includes("UPDATE sessions.session_briefs");

  /** Publish first: the erase waits for the held commit, then removes what it committed. */
  async function publishFirst(id: string, prepare: (s: ReturnType<typeof setup>, k: Key) => Promise<void>, outcome: string) {
    const s = setup(), k = keyOf(id);
    await prepare(s, k);
    const at = holdCommitAfter(writesBrief);
    const tick = s.tick();
    await within(at.reached, "publish commit");
    const c = await eraser();
    const begin = eraseBegin(c, k);
    await blockedBy(pidOf(c), at.pid());
    at.release();
    expect(await tick).toEqual({ [outcome]: 1 });
    await begin;
    await c.query("COMMIT");
    await purge(c, k);
    expect(await residue(owner as never, k)).toEqual(NOTHING);
  }
  /** Erase first: the publication waits for the uncommitted erase, then sees its fence. */
  async function eraseFirst(id: string, prepare: (s: ReturnType<typeof setup>, k: Key) => Promise<void>, at: (t: string) => boolean, outcome: string) {
    const s = setup(), k = keyOf(id);
    await prepare(s, k);
    const c = await eraser();
    const point = holdAt(at);
    const tick = s.tick();
    await within(point.reached, "publish begin");
    await eraseBegin(c, k);
    point.release();
    await blockedBy(point.pid(), pidOf(c));
    await c.query("COMMIT");
    expect(await tick).toEqual({ [outcome]: 1 });
    await purge(c, k);
    expect(await residue(owner as never, k)).toEqual(NOTHING);
    return s;
  }
  const fresh = async (s: ReturnType<typeof setup>, k: Key) => s.upload(k);
  const failing = async (s: ReturnType<typeof setup>, k: Key) => {
    await s.upload(k);
    s.model.next.push(new SessionAnalysisProviderError("model_auth_failed", false));
  };
  const briefed = async (s: ReturnType<typeof setup>, k: Key) => {
    await s.upload(k);
    expect(await s.tick()).toEqual({ generated: 1 });
    await s.upload(k, { revision: 2 });
  };
  /** The global gate of the nth fenced transaction from now: 1 the claim, 2 admission or (reused) publication, 3 publication. */
  const gateNumber = (n: number) => {
    let seen = 0;
    return (t: string) => t.includes("pg_advisory_xact_lock_shared(961996, 50000)") && ++seen === n;
  };

  test("a generated brief: both orders", async () => {
    await publishFirst("ready-publish", fresh, "generated");
    await eraseFirst("ready-erase", fresh, gateNumber(3), "erased");
  });
  test("a final failure: both orders", async () => {
    await publishFirst("failed-publish", failing, "failed");
    await eraseFirst("failed-erase", failing, gateNumber(3), "erased");
  });
  test("a reused brief: both orders", async () => {
    await publishFirst("reused-publish", briefed, "reused");
    await eraseFirst("reused-erase", briefed, gateNumber(2), "erased");
  });
  test("admission, erase first: the model is never called", async () => {
    const s = await eraseFirst("admit-erase", fresh, gateNumber(2), "erased");
    expect(s.model.requests).toEqual([]);
  });
  test("admission, admission first: the erase waits for it, and the later answer is dropped", async () => {
    const s = setup(), k = keyOf("admit-first");
    await s.upload(k);
    const at = holdCommitAfter((t) => t.includes("INSERT INTO sessions.session_brief_attempts"));
    const answer = gate();
    s.model.during = () => answer.opened;
    const tick = s.tick();
    await within(at.reached, "admission commit");
    const c = await eraser();
    const begin = eraseBegin(c, k);
    await blockedBy(pidOf(c), at.pid());
    at.release();
    await begin;
    await c.query("COMMIT");
    answer.open();
    expect(await tick).toEqual({ erased: 1 });
    await purge(c, k);
    expect(await residue(owner as never, k)).toEqual(NOTHING);
  });

  test("no lock or transaction is held during the model call: a whole erase completes inside it", async () => {
    const s = setup(), k = keyOf("model-io");
    await s.upload(k);
    const workerPids = async () => (await owner.query<{ state: string; locks: number }>(
      `SELECT a.state, (SELECT count(*)::int FROM pg_locks l WHERE l.pid = a.pid AND l.locktype = 'advisory') AS locks
         FROM pg_stat_activity a WHERE a.datname = current_database() AND a.pid = ANY($1::int[])`, [[...seen]])).rows;
    const seen = new Set<number>();
    before = (_t, pid) => void seen.add(pid);
    let during: Awaited<ReturnType<typeof workerPids>> = [];
    s.model.during = async () => {
      during = await workerPids();
      const c = await eraser();
      await c.query("SET LOCAL lock_timeout='1s'");
      await eraseBegin(c, k);
      await c.query("COMMIT");
      await purge(c, k);
    };
    expect(await s.tick()).toEqual({ erased: 1 });
    expect(during.length).toBeGreaterThan(0);
    for (const w of during) expect(w).toEqual({ state: "idle", locks: 0 });
    expect(await residue(owner as never, k)).toEqual(NOTHING);
  });

  test("the sweep's wakeup insert: both orders", async () => {
    const inserts = (t: string) => t.includes("INSERT INTO sessions.session_brief_wakeups");
    const config = { eraseFenceEnforced: true as const, sweepSeconds: 60, batch: 1 };
    const s = setup(), first = keyOf("sweep-first");
    await s.upload(first, { arm: false });
    const at = holdCommitAfter(inserts);
    const tick = s.tick(config);
    await within(at.reached, "sweep commit");
    const c = await eraser();
    const begin = eraseBegin(c, first);
    await blockedBy(pidOf(c), at.pid());
    at.release();
    await begin;
    await c.query("COMMIT");
    await tick;
    await purge(c, first);
    expect(await residue(owner as never, first)).toEqual(NOTHING);

    const second = keyOf("sweep-second");
    await s.upload(second, { arm: false });
    await c.query("BEGIN");
    await eraseBegin(c, second);
    const point = holdAt(gateNumber(1));
    const late = s.tick(config);
    await within(point.reached, "sweep begin");
    point.release();
    await blockedBy(point.pid(), pidOf(c));
    await c.query("COMMIT");
    await late;
    await purge(c, second);
    expect(await residue(owner as never, second)).toEqual(NOTHING);
  });

  test("the indexer's arm: both orders, and without the gate the same row survives the purge", async () => {
    const s = setup();
    const arm = async (k: Key, fenced: boolean) => {
      const c = await workers.connect();
      await c.query("BEGIN");
      await armWakeup(c as never, k, { ...WINDOW, ...(fenced ? { eraseFenceEnforced: true as const } : {}) });
      return c;
    };
    const first = keyOf("arm-first");
    await s.upload(first, { arm: false });
    const a = await arm(first, true);
    const c = await eraser();
    const begin = eraseBegin(c, first);
    await blockedBy(pidOf(c), pidOf(a));
    await a.query("COMMIT");
    a.release();
    await begin;
    await c.query("COMMIT");
    await purge(c, first);
    expect(await residue(owner as never, first)).toEqual(NOTHING);

    const second = keyOf("arm-second");
    await s.upload(second, { arm: false });
    await c.query("BEGIN");
    await eraseBegin(c, second);
    const b = await workers.connect();
    const late = armWakeup(b as never, second, { ...WINDOW, eraseFenceEnforced: true });
    await blockedBy(pidOf(b), pidOf(c));
    await c.query("COMMIT");
    await late;
    b.release();
    await purge(c, second);
    expect(await residue(owner as never, second)).toEqual(NOTHING);

    const control = keyOf("arm-ungated");
    await s.upload(control, { arm: false });
    const u = await arm(control, false);
    await c.query("BEGIN");
    await eraseBegin(c, control);
    await c.query("COMMIT");
    await purge(c, control);
    await u.query("COMMIT");
    u.release();
    expect(await residue(owner as never, control)).toEqual({ ...NOTHING, wakeups: 1 });
    await owner.query("DELETE FROM sessions.session_brief_wakeups WHERE session_id='arm-ungated'");
  });

  test("a claim waits for an erase and then claims nothing", async () => {
    const s = setup(), k = keyOf("claim");
    await s.upload(k);
    const c = await eraser();
    await eraseBegin(c, k);
    const point = holdAt(gateNumber(1));
    const tick = s.tick();
    await within(point.reached, "claim begin");
    point.release();
    await blockedBy(point.pid(), pidOf(c));
    await c.query("COMMIT");
    expect(await tick).toEqual({});
    await purge(c, k);
    expect(await residue(owner as never, k)).toEqual(NOTHING);
  });

  test("a deletion and re-upload at the same revision, committed during the model call, makes the result stale", async () => {
    const s = setup(), k = keyOf("again");
    await s.upload(k);
    s.model.during = async () => {
      await owner.query("UPDATE sessions.session_index SET deleted_at=now() WHERE session_id=$1", [k.sessionId]);
      await s.upload(k);
    };
    expect(await s.tick()).toEqual({ stale: 1 });
    expect(await residue(owner as never, k)).toMatchObject({ briefs: 0, wakeups: 1, summaries: 0 });
    expect(await s.tick()).toEqual({ generated: 1 });
  });
});
