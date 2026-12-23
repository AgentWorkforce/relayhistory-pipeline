/**
 * Opt-in OWNED PostgreSQL (SESSION_INGEST_TEST_PG_URL, loopback fixture only): the session.created.v1 minting entry
 * (20261223120000) under real concurrency, through the real self-host runtime on a connection pool. Each upload is
 * its own autocommit claim and commit on a pooled connection, so these are real lock races, never serialized.
 *   R1  one person, many origins, one new session, all at once: one key, one intent.
 *   R2  two people upload one new id at once: never a verified event (whoever mints, the other marks it ambiguous).
 *   R3  minting and plain (producer off) commits of one person's overlapping sessions, in opposite orders: no
 *       deadlock (both lock the person's fence first, then the seen fences in id order).
 *   R4  two people, the same two ids, opposite orders: no deadlock on the global seen fences.
 *   R5  the lock order itself, held step by step: a plain writer holding the person's fence and then storing a
 *       revision, against a minting commit that arrives in between. The minting entry waits on the fence before
 *       it claims any seen fence, so the writer's trigger never waits on it (no 40P01), and the session the
 *       writer stored first is not new to the minting commit.
 *   R6  erasure racing a sender that still holds a lease (with a persisted envelope), both orders forced with held
 *       transactions. Settle first: the claim skips the locked row without waiting, and the next claim sweeps it
 *       (or it was delivered). Claim first: the stale settle waits on the sweep, then settles nothing. Either way
 *       the intent is never resurrected and no raw id or envelope survives. R6b: a leased, not-due row (which only
 *       the sweep can reach) that is locked is skipped, then suppressed. The witness mode follows the server's
 *       track_commit_timestamp; the sweep runs before the witness check either way. R6c: the sweep locks only
 *       erased rows, so a settle of a live, leased row is never held up by a claim in flight.
 *   R7  concurrent claimers: a claim held open blocks the next on the state row, and claims eight at a time never
 *       lease one intent twice (witness on); witness off, nothing is leased and no claim fails.
 *   R8  one origin's concurrent batches of one new session race on its pointer and manifest, each a read and then
 *       a conditional PUT (forced: every writer reads before any PUT, and at least one PUT must lose): every batch
 *       lands, after retries, and the session has exactly one intent and is not ambiguous.
 * Each run creates and drops its own database.
 */
import { afterAll, afterEach, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { runMigrations, type MigrationProfile } from "../../hoopdb/migrate.ts";
import type { ObjectStore } from "../../shared/vendor.ts";
import { SYNC_SCOPE, type IngestIdentity } from "../app.ts";
import type { SqlRun } from "../ledger-sql.ts";
import { selfhostIngestRuntime } from "../selfhost-server.ts";
import { deliveryAccount } from "../vendor/delivery/prepare.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";

setDefaultTimeout(300_000);
const url = process.env.SESSION_INGEST_TEST_PG_URL;
// Refuse credentials, remote endpoints and nonfixture database identities before connecting.
if (url) {
  const u = new URL(url);
  if (!["postgresql:", "postgres:"].includes(u.protocol) || !["127.0.0.1", "localhost", "[::1]"].includes(u.hostname) || u.username !== "postgres" ||
      u.password || u.pathname !== "/postgres" || u.search || u.hash) throw Error("owned_loopback_fixture_required");
}
const profile: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: true, runtimeRole: "postgres" };
const ENABLED = { SESSION_CREATED_V1_ENABLED: "true", SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test", SESSION_CREATED_V1_CONTROL_SECRET: "staging-session-created-secret-0001" };
const quiet = { info: () => {}, warn: () => {}, error: () => {} };

describe.skipIf(!url)("20261223120000 session.created.v1 minting under concurrency (owned PostgreSQL)", () => {
  let admin: pg.Client, pool: pg.Pool, name: string, scratch: ReturnType<typeof scratchStore>;
  const errors: string[] = [];
  let capture: ((params: unknown[]) => void) | undefined;
  const run: SqlRun = async (text, params) => {
    if (capture && text.includes("ingest_commit_batch_session_created_v1")) {
      capture(params as unknown[]); capture = undefined;
      throw Object.assign(new Error("captured"), { code: "08006" });
    }
    const c = await pool.connect();
    try {
      await c.query("SET ROLE bulls96_session_ingest");
      try { return (await c.query(text, params as never)) as never; }
      catch (e) { errors.push(String((e as { code?: string }).code)); throw e; }
      finally { await c.query("RESET ROLE"); }
    } finally { c.release(); }
  };
  const runtimes: { close: () => Promise<void> }[] = [];
  function edge(env: NodeJS.ProcessEnv | undefined, store: ObjectStore) {
    const runtime = selfhostIngestRuntime(
      { keyRoot: "96bulls", maxPerUser: 64, maxPerOrg: 256 },
      { run, store, verify: async () => { throw new Error("unused"); }, ready: async () => true, close: async () => {} },
      { startConsumer: false, log: quiet, sessionCreatedV1: { env: env ?? {}, start: false, fetch: async () => new Response("{}") } },
    );
    runtimes.push(runtime);
    return async (records: { record_id: string; session_id: string }[], origin: string, batchId: string, who: Partial<typeof TENANT> = {}) => {
      const b = await batch(records.map((r) => record({ ...r, origin_id: origin })), { batch_id: batchId, origin_id: origin, account_id: await deliveryAccount({ ...TENANT, ...who }) });
      const identity: IngestIdentity = { ...TENANT, ...who, scopes: [SYNC_SCOPE] };
      // Announced first, as Desktop's live watcher does (the real live start; the first start of a key wins).
      if (runtime.liveStart)
        await runtime.liveStart({ orgId: identity.orgId, workspaceId: identity.workspaceId, userId: identity.userId },
          { originId: origin, sessions: [...new Set(records.map((r) => r.session_id))].map((id) => ["claude", id] as [string, string]) });
      const request = new Request("https://history.selfhost.test/v1/delivery/batches", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ protocolVersion: 1, batch: b }) });
      runtime.bind(request, identity);
      const res = await runtime.app.fetch(request);
      const text = await res.text();
      if (res.status !== 200 && process.env.DEBUG_SC) console.log("STATUS", res.status, text);
      return res.status;
    };
  }
  const intents = async (session: string) => (await pool.query("SELECT state, reason, creator_user_id FROM sessions.session_created_v1_intents WHERE id_digest = sessions.session_created_v1_id_digest($1)", [session])).rows;
  const seen = async (session: string) => (await pool.query("SELECT ambiguous FROM sessions.session_created_v1_seen WHERE id_digest = sessions.session_created_v1_id_digest($1)", [session])).rows;

  beforeAll(async () => {
    admin = new pg.Client({ connectionString: url }); await admin.connect();
    name = "session_created_" + crypto.randomUUID().replaceAll("-", "");
    await admin.query("CREATE DATABASE " + name);
    const target = new URL(url!); target.pathname = "/" + name;
    pool = new pg.Pool({ connectionString: target.href, max: 24 });
    scratch = scratchStore();
    await pool.query("CREATE EXTENSION pg_trgm;CREATE EXTENSION btree_gin");
    const c = await pool.connect(); try { await runMigrations(c, { profile }); } finally { c.release(); }
    for (let i = 0; i < 20 && !(await pool.query("SELECT sessions.session_created_v1_cutover(10000) AS r")).rows[0].r.complete; i++);
    expect((await pool.query("SELECT history_complete_at IS NOT NULL AS done FROM sessions.session_created_v1_state")).rows[0].done).toBe(true);
    // The run must be in the witness mode CI asked for (pg-proof runs this file once with track_commit_timestamp on, once off).
    const mode = (await pool.query("SELECT current_setting('track_commit_timestamp') AS m")).rows[0].m as string;
    if (process.env.SESSION_CREATED_EXPECT_WITNESS) expect(mode).toBe(process.env.SESSION_CREATED_EXPECT_WITNESS);
  });
  /** An erasure written with the erase trigger off (in one transaction, so nobody else sees it off): only the sweep can reach it. */
  const eraseBehindTrigger = async (session: string) => {
    const c = await pool.connect();
    try {
      await c.query("BEGIN; ALTER TABLE sessions.session_erasure_fences DISABLE TRIGGER session_created_v1_erase_fence_insert");
      await c.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', $3)", [TENANT.orgId, TENANT.workspaceId, session]);
      await c.query("ALTER TABLE sessions.session_erasure_fences ENABLE TRIGGER session_created_v1_erase_fence_insert; COMMIT");
    } finally { c.release(); }
  };
  const heldOpen = new Set<(verb: "ROLLBACK") => Promise<void>>();
  afterEach(async () => {
    for (const end of [...heldOpen]) { heldOpen.delete(end); await end("ROLLBACK").catch(() => {}); }
  });
  async function held(sql: string, params: unknown[], role: boolean) {
    const client = await pool.connect();
    const pid = (await client.query("SELECT pg_backend_pid() AS pid")).rows[0].pid as number;
    await client.query(`BEGIN;SET LOCAL statement_timeout=20000;SET LOCAL deadlock_timeout='100ms'${role ? ";SET LOCAL ROLE bulls96_session_ingest" : ""}`);
    const done = client.query(sql, params as never).then(() => ({ ok: true as const }), (e: { code?: string }) => ({ ok: false as const, code: String(e.code) }));
    let open = true;
    const end = async (verb: "COMMIT" | "ROLLBACK") => { if (!open) return; open = false; try { await client.query(verb); } finally { client.release(); } };
    heldOpen.add(end);
    return { client, pid, done, end };
  }
  async function waitBlockedBy(waiter: number, blocker: number) {
    const end = Date.now() + 10_000;
    while (Date.now() < end) {
      if ((await pool.query("SELECT $2::int = ANY(pg_blocking_pids($1::int)) AS ok", [waiter, blocker])).rows[0].ok) return;
      await Bun.sleep(10);
    }
    throw Error("expected_fixture_wait_missing");
  }

  afterAll(async () => {
    for (const r of runtimes.splice(0)) await r.close();
    await pool?.end();
    scratch?.done();
    if (admin) { await admin.query("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)"); await admin.end(); }
  });

  test("R1: one person, many origins, one new session at once: one key, one intent", async () => {
    const up = edge(ENABLED, scratch.store);
    for (let round = 0; round < 3; round++) {
      const session = `r1-${round}`;
      const statuses = await Promise.all(Array.from({ length: 8 }, (_, i) => up([{ record_id: `${session}-${i}`, session_id: session }], `r1-o${round}-${i}`, `r1-b${round}-${i}`)));
      expect(statuses).toEqual(Array(8).fill(200));
      expect(await intents(session)).toEqual([{ state: "pending", reason: null, creator_user_id: TENANT.userId }]);
      expect(await seen(session)).toEqual([{ ambiguous: false }]);
    }
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });

  test("R2: two people upload one new id at once: it never stays a verified event", async () => {
    const up = edge(ENABLED, scratch.store);
    for (let round = 0; round < 40; round++) {
      const session = `r2-${round}`;
      const statuses = await Promise.all([
        up([{ record_id: `${session}-a`, session_id: session }], `r2-a${round}`, `r2-a${round}`),
        up([{ record_id: `${session}-b`, session_id: session }], `r2-b${round}`, `r2-b${round}`, { userId: "user-r2" }),
      ]);
      expect(statuses).toEqual([200, 200]);
      expect(await seen(session)).toEqual([{ ambiguous: true }]);
      expect((await intents(session)).filter((i) => i.state === "pending")).toEqual([]);
    }
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });

  test("R3: minting and plain commits of one person's overlapping sessions, in opposite orders: no deadlock", async () => {
    const on = edge(ENABLED, scratch.store);
    const off = edge(undefined, scratch.store);
    for (let round = 0; round < 40; round++) {
      const [x, y] = [`r3-${round}-x`, `r3-${round}-y`];
      const uploads = [
        () => on([{ record_id: `${x}-1`, session_id: x }, { record_id: `${y}-1`, session_id: y }], `r3-a-${round}`, `r3-a-${round}`),
        () => off([{ record_id: `${y}-2`, session_id: y }, { record_id: `${x}-2`, session_id: x }], `r3-b-${round}`, `r3-b-${round}`),
        () => on([{ record_id: `${y}-3`, session_id: y }, { record_id: `${x}-3`, session_id: x }], `r3-c-${round}`, `r3-c-${round}`),
      ];
      const statuses = await Promise.all(uploads.map((u) => u()));
      // One person's overlapping in-flight claims of a session may be refused (409, the ingest's own claim rule, a
      // client retries); never a 503 (a deadlock or any other database failure).
      expect(statuses.every((s) => s === 200 || s === 409)).toBe(true);
      for (const [i, s] of statuses.entries()) if (s === 409) expect(await uploads[i]!()).toBe(200);
      // Whichever committed first claimed the fence: one intent at most per session, and never a second.
      for (const s of [x, y]) expect((await intents(s)).length).toBeLessThanOrEqual(1);
    }
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });

  test("R4: two people, the same two ids in opposite orders: no deadlock on the global seen fences", async () => {
    const up = edge(ENABLED, scratch.store);
    for (let round = 0; round < 40; round++) {
      const [x, y] = [`r4-${round}-x`, `r4-${round}-y`];
      const uploads = [
        () => up([{ record_id: `${x}-a`, session_id: x }, { record_id: `${y}-a`, session_id: y }], `r4-a${round}`, `r4-a${round}`),
        () => up([{ record_id: `${y}-b`, session_id: y }, { record_id: `${x}-b`, session_id: x }], `r4-b${round}`, `r4-b${round}`, { userId: "user-r4" }),
      ];
      const statuses = await Promise.all(uploads.map((u) => u()));
      expect(statuses.every((s) => s === 200 || s === 409)).toBe(true);
      for (const [i, s] of statuses.entries()) if (s === 409) expect(await uploads[i]!()).toBe(200);
      for (const s of [x, y]) {
        expect(await seen(s)).toEqual([{ ambiguous: true }]);
        expect((await intents(s)).filter((i) => i.state === "pending")).toEqual([]);
      }
    }
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });

  test("R5: a plain writer holding the fence, then storing, against a minting commit in between: no deadlock", async () => {
    const up = edge(ENABLED, scratch.store);
    const who = { userId: "user-r5" };
    // The real minting payload of batch r5 (sessions x and y, both new), after its claim committed.
    let payload: unknown;
    capture = (params) => { payload = params[0]; };
    expect(await up([{ record_id: "r5-x", session_id: "r5-x" }, { record_id: "r5-y", session_id: "r5-y" }], "r5-origin", "r5-batch", who)).toBe(503);
    expect(typeof payload).toBe("string");
    // The plain writer: the person's fence first (ingest_commit_batch's first lock), held.
    const writer = await held("SELECT sessions.ingest_lock_fences($1,$2,$3)", [TENANT.orgId, TENANT.workspaceId, who.userId], false);
    expect(await writer.done).toEqual({ ok: true });
    // The minting commit arrives and waits on that fence, before claiming any seen fence.
    const mint = await held("SELECT sessions.ingest_commit_batch_session_created_v1($1::jsonb)", [payload], true);
    await waitBlockedBy(mint.pid, writer.pid);
    // The writer now stores a revision of x: its seen trigger must not wait on the minting commit.
    const stored = await writer.client.query(`INSERT INTO sessions.ingest_record_revisions (org_id, workspace_id, origin_id, record_id, revision, revision_id, digest, user_id, source, session_id)
      VALUES ($1, $2, 'r5-other', 'r5-w', 1, 'r5-w:r1', repeat('c', 64), $3, 'claude', 'r5-x')`, [TENANT.orgId, TENANT.workspaceId, who.userId])
      .then(() => "ok", (e: { code?: string }) => String(e.code));
    expect(stored).toBe("ok");
    await writer.end("COMMIT");
    // Without the fence-first order the minting commit is the deadlock victim here (40P01).
    expect(await mint.done).toEqual({ ok: true });
    await mint.end("COMMIT");
    // x was the writer's first: not new to the minting commit. y was new: one intent.
    expect(await intents("r5-x")).toEqual([]);
    expect(await intents("r5-y")).toEqual([{ state: "pending", reason: null, creator_user_id: who.userId }]);
  });

  test("R6: erasure racing a stale lease's settle, both orders forced: suppressed or settled, never resurrected", async () => {
    const up = edge(ENABLED, scratch.store);
    const who = { userId: "user-r6" };
    // Few enough intents hold ids here that one 200-row page (limit 50) covers them all: every claim sweeps all.
    expect(Number((await pool.query("SELECT count(*) AS n FROM sessions.session_created_v1_intents WHERE org_id IS NOT NULL")).rows[0].n)).toBeLessThan(150);
    const CLAIM = ["SELECT sessions.session_created_v1_claim($1::jsonb)", [JSON.stringify({ limit: 50, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 })]] as const;
    const claim = () => run(CLAIM[0], [...CLAIM[1]]);
    const settleArgs = (eventId: string, leaseToken: string, outcome: string) => [JSON.stringify({ eventId, leaseToken, outcome,
      status: outcome === "retry" ? 503 : 200, code: null, retryAfterSeconds: outcome === "retry" ? 30 : null, refund: false })];
    const SETTLE = "SELECT sessions.session_created_v1_settle($1::jsonb)";
    const settle = (eventId: string, leaseToken: string, outcome: string) => run(SETTLE + " AS r", settleArgs(eventId, leaseToken, outcome))
      .then((x) => (x.rows[0] as { r: { settled: boolean } }).r.settled);
    const row = async (session: string) => (await pool.query(`SELECT event_id::text, state, reason, body, accepted_at, org_id, workspace_id, harness, canonical_session_id, creator_user_id, origin_id, lease_token
      FROM sessions.session_created_v1_intents WHERE id_digest = sessions.session_created_v1_id_digest($1)`, [session])).rows[0];
    const ids = { body: null, org_id: null, workspace_id: null, harness: null, canonical_session_id: null, creator_user_id: null, origin_id: null, lease_token: null };
    const cleared = { state: "suppressed", reason: "erased", accepted_at: null, ...ids };
    /** A minted, leased and built intent whose session is then erased: the sender still holds `stale`. */
    async function leasedThenErased(session: string, round: number) {
      expect(await up([{ record_id: `${session}-1`, session_id: session }], `${session}-o`, `${session}-b`, who)).toBe(200);
      const minted = await row(session);
      expect(minted).toMatchObject({ state: "pending" });
      const stale = crypto.randomUUID();
      await pool.query(`UPDATE sessions.session_created_v1_intents SET accepted_at = clock_timestamp(), body = '{"prior":"envelope"}',
        lease_token = $2, lease_until = clock_timestamp() + interval '10 minutes', attempts = 1 WHERE event_id = $1::uuid`, [minted.event_id, stale]);
      // The sweep's race: the erasure lands without its trigger (R9 races the trigger itself).
      await eraseBehindTrigger(session);
      return { eventId: minted.event_id as string, stale, outcome: round % 2 ? "retry" : "delivered" };
    }
    for (let round = 0; round < 10; round++) {
      // Settle first: the stale settle holds the row; a claim meanwhile skips it without waiting.
      {
        const session = `r6-s-${round}`;
        const { eventId, stale, outcome } = await leasedThenErased(session, round);
        const s1 = await held(SETTLE, settleArgs(eventId, stale, outcome), true);
        expect(await s1.done).toEqual({ ok: true });
        const t0 = Date.now();
        await claim();
        expect(Date.now() - t0).toBeLessThan(5000);
        expect(await row(session)).toMatchObject({ state: "pending", lease_token: stale });
        await s1.end("COMMIT");
        await claim();
        // A delivered settle that won already cleared the ids (Control fences the rest); a retry is then swept.
        expect(await row(session)).toMatchObject(outcome === "delivered" ? { state: "delivered", ...ids } : cleared);
        const after = await row(session);
        expect(await settle(eventId, stale, "delivered")).toBe(false);
        expect(await row(session)).toEqual(after);
      }
      // Claim first: the sweep suppresses and holds the row; the stale settle waits on it, then settles nothing.
      {
        const session = `r6-c-${round}`;
        const { eventId, stale, outcome } = await leasedThenErased(session, round);
        const c1 = await held(CLAIM[0], [...CLAIM[1]], true);
        expect(await c1.done).toEqual({ ok: true });
        const s1 = await held(SETTLE, settleArgs(eventId, stale, outcome), true);
        await waitBlockedBy(s1.pid, c1.pid);
        await c1.end("COMMIT");
        expect(await s1.done).toEqual({ ok: true });
        await s1.end("COMMIT");
        expect(await row(session)).toMatchObject(cleared);
        expect(await settle(eventId, stale, "delivered")).toBe(false);
        expect(await row(session)).toMatchObject(cleared);
      }
    }
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });

  test("R6b: a locked row is skipped without waiting, then suppressed by the next claim; only the sweep can reach it", async () => {
    const up = edge(ENABLED, scratch.store);
    const who = { userId: "user-r6b" };
    expect(await up([{ record_id: "r6b-1", session_id: "r6b" }], "r6b-o", "r6b-b", who)).toBe(200);
    // Leased and not due: the send loop never looks at it (witness on or off), so only the erase sweep can.
    await pool.query(`UPDATE sessions.session_created_v1_intents SET lease_token = gen_random_uuid(), lease_until = clock_timestamp() + interval '10 minutes',
      next_attempt_at = clock_timestamp() + interval '10 minutes' WHERE id_digest = sessions.session_created_v1_id_digest('r6b')`);
    await eraseBehindTrigger("r6b");
    const lock = await held("SELECT 1 FROM sessions.session_created_v1_intents WHERE id_digest = sessions.session_created_v1_id_digest('r6b') FOR UPDATE", [], false);
    expect(await lock.done).toEqual({ ok: true });
    const claim = () => run("SELECT sessions.session_created_v1_claim($1::jsonb) AS r", [JSON.stringify({ limit: 50, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 })]);
    const t0 = Date.now();
    await claim();
    expect(Date.now() - t0).toBeLessThan(5000);
    expect(await intents("r6b")).toEqual([{ state: "pending", reason: null, creator_user_id: who.userId }]);
    await lock.end("ROLLBACK");
    await claim();
    expect(await intents("r6b")).toEqual([{ state: "suppressed", reason: "erased", creator_user_id: null }]);
  });

  test("R6c: a claim in flight never holds up the settle of a live (not erased) intent it swept past", async () => {
    const up = edge(ENABLED, scratch.store);
    const who = { userId: "user-r6c" };
    expect(await up([{ record_id: "r6c-1", session_id: "r6c" }], "r6c-o", "r6c-b", who)).toBe(200);
    // Leased by a sender and not due: in the sweep's page, but neither erased nor claimable by the send loop.
    const lease = crypto.randomUUID();
    const [{ event_id: eventId }] = (await pool.query(`UPDATE sessions.session_created_v1_intents SET lease_token = $1, lease_until = clock_timestamp() + interval '10 minutes',
      next_attempt_at = clock_timestamp() + interval '10 minutes' WHERE id_digest = sessions.session_created_v1_id_digest('r6c') RETURNING event_id::text`, [lease])).rows;
    // A claim, held open after it ran (its sweep's locks, if any, are still held).
    const c1 = await held("SELECT sessions.session_created_v1_claim($1::jsonb)", [JSON.stringify({ limit: 50, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 })], true);
    expect(await c1.done).toEqual({ ok: true });
    // The sender settles its intent meanwhile: it must not wait on the claim.
    const t0 = Date.now();
    const settled = await Promise.race([
      run("SELECT sessions.session_created_v1_settle($1::jsonb) AS r", [JSON.stringify({ eventId, leaseToken: lease, outcome: "delivered", status: 200, code: null, retryAfterSeconds: null, refund: false })])
        .then((x) => (x.rows[0] as { r: unknown }).r),
      Bun.sleep(3000).then(() => "blocked"),
    ]);
    expect(settled).toEqual({ settled: true });
    expect(Date.now() - t0).toBeLessThan(3000);
    await c1.end("COMMIT");
    expect(await intents("r6c")).toEqual([{ state: "delivered", reason: null, creator_user_id: null }]);
  });

  test("R9: the erase trigger racing a stale lease's settle, both orders forced: erasure wins or the settle cleared first", async () => {
    const up = edge(ENABLED, scratch.store);
    const who = { userId: "user-r9" };
    const SETTLE = "SELECT sessions.session_created_v1_settle($1::jsonb)";
    const settleArgs = (eventId: string, leaseToken: string, outcome: string) => [JSON.stringify({ eventId, leaseToken, outcome,
      status: outcome === "retry" ? 503 : 200, code: null, retryAfterSeconds: outcome === "retry" ? 30 : null, refund: false })];
    const ERASE = "INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', $3)";
    const row = async (session: string) => (await pool.query(`SELECT state, reason, org_id, body FROM sessions.session_created_v1_intents
      WHERE id_digest = sessions.session_created_v1_id_digest($1)`, [session])).rows[0];
    async function leased(session: string) {
      expect(await up([{ record_id: `${session}-1`, session_id: session }], `${session}-o`, `${session}-b`, who)).toBe(200);
      const stale = crypto.randomUUID();
      const { event_id } = (await pool.query(`UPDATE sessions.session_created_v1_intents SET accepted_at = clock_timestamp(), body = '{"prior":"envelope"}',
        lease_token = $2, lease_until = clock_timestamp() + interval '10 minutes', attempts = 1 WHERE id_digest = sessions.session_created_v1_id_digest($1) RETURNING event_id::text`, [session, stale])).rows[0];
      return { eventId: event_id as string, stale };
    }
    for (let round = 0; round < 6; round++) {
      const outcome = round % 2 ? "retry" : "delivered";
      // The settle first holds the row: the eraser waits on it, then clears what the settle left.
      {
        const session = `r9-s-${round}`;
        const { eventId, stale } = await leased(session);
        const s1 = await held(SETTLE, settleArgs(eventId, stale, outcome), true);
        expect(await s1.done).toEqual({ ok: true });
        const e1 = await held(ERASE, [TENANT.orgId, TENANT.workspaceId, session], false);
        await waitBlockedBy(e1.pid, s1.pid);
        await s1.end("COMMIT");
        expect(await e1.done).toEqual({ ok: true });
        await e1.end("COMMIT");
        expect(await row(session)).toMatchObject(outcome === "delivered" ? { state: "delivered", org_id: null, body: null } : { state: "suppressed", reason: "erased", org_id: null, body: null });
      }
      // The eraser first holds the row: the stale settle waits on it, then settles nothing.
      {
        const session = `r9-e-${round}`;
        const { eventId, stale } = await leased(session);
        const e1 = await held(ERASE, [TENANT.orgId, TENANT.workspaceId, session], false);
        expect(await e1.done).toEqual({ ok: true });
        const s1 = await held(SETTLE + " AS r", settleArgs(eventId, stale, outcome), true);
        await waitBlockedBy(s1.pid, e1.pid);
        await e1.end("COMMIT");
        expect(await s1.done).toEqual({ ok: true });
        await s1.end("COMMIT");
        expect(await row(session)).toMatchObject({ state: "suppressed", reason: "erased", org_id: null, body: null });
      }
    }
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });

  test("W: the commit witness: on, accepted_at is the minting commit's timestamp; off, no SQL-minted intent is leased or built", async () => {
    const up = edge(ENABLED, scratch.store);
    const who = { userId: "user-w" };
    expect(await up([{ record_id: "w-1", session_id: "w-sess" }], "w-o", "w-b", who)).toBe(200);
    const claimed = (await run("SELECT sessions.session_created_v1_claim($1::jsonb) AS r", [JSON.stringify({ limit: 50, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 })])).rows[0] as { r: { witness: string; intents: { eventId: string; body: string }[] } };
    const on = (await pool.query("SELECT current_setting('track_commit_timestamp') = 'on' AS on")).rows[0].on as boolean;
    const mine = (await pool.query("SELECT event_id::text, commit_xid::text, body FROM sessions.session_created_v1_intents WHERE id_digest = sessions.session_created_v1_id_digest('w-sess')")).rows[0];
    expect(claimed.r.witness).toBe(on ? "on" : "unavailable");
    const leasedMine = claimed.r.intents.find((i) => i.eventId === mine.event_id);
    if (!on) {
      expect(leasedMine).toBeUndefined();
      expect(mine.body).toBeNull();
      return;
    }
    const t = (await pool.query(`SELECT to_char(pg_xact_commit_timestamp(($1::numeric % 4294967296)::text::xid) AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS t`, [mine.commit_xid])).rows[0].t;
    expect(JSON.parse(leasedMine!.body).accepted_at).toBe(t);
  });

  // Last in this file: they leave leased intents behind, which R6's "one page covers them all" must not count.
  test("R7: concurrent claimers serialize on the state row: a held claim blocks the next, and no intent is leased twice", async () => {
    const up = edge(ENABLED, scratch.store);
    const who = { userId: "user-r7" };
    const sessions = Array.from({ length: 24 }, (_, i) => `r7-${i}`);
    for (const session of sessions) expect(await up([{ record_id: `${session}-1`, session_id: session }], `${session}-o`, `${session}-b`, who)).toBe(200);
    const mine = new Set((await pool.query(`SELECT event_id::text FROM sessions.session_created_v1_intents
      WHERE id_digest = ANY(SELECT sessions.session_created_v1_id_digest(x) FROM unnest($1::text[]) AS x)`, [sessions])).rows.map((r) => r.event_id as string));
    expect(mine.size).toBe(sessions.length);
    const input = JSON.stringify({ limit: 10, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 });
    const leased = (result: unknown) => {
      const r = (typeof result === "string" ? JSON.parse(result) : result) as { witness: string; intents: { eventId: string }[] };
      return { witness: r.witness, ids: r.intents.map((x) => x.eventId) };
    };
    // A claim in its own transaction, held open after it ran: its leases, and the end of its transaction.
    async function heldClaim() {
      const client = await pool.connect();
      const pid = (await client.query("SELECT pg_backend_pid() AS pid")).rows[0].pid as number;
      await client.query("BEGIN;SET LOCAL statement_timeout=20000;SET LOCAL ROLE bulls96_session_ingest");
      const result = client.query("SELECT sessions.session_created_v1_claim($1::jsonb) AS r", [input]).then((x) => leased(x.rows[0].r));
      let open = true;
      const end = async () => { if (!open) return; open = false; try { await client.query("COMMIT"); } finally { client.release(); } };
      heldOpen.add(async () => { if (!open) return; open = false; try { await client.query("ROLLBACK"); } finally { client.release(); } });
      return { pid, result, end };
    }
    const seenIds: string[] = [];
    // Held open, a claim keeps the state row; a second claim waits on it (never runs beside it), then leases none of
    // the first's intents.
    const c1 = await heldClaim();
    const first = await c1.result;
    const c2 = await heldClaim();
    await waitBlockedBy(c2.pid, c1.pid);
    await c1.end();
    const second = await c2.result;
    await c2.end();
    seenIds.push(...first.ids, ...second.ids);
    let witness = first.witness;
    expect(second.witness).toBe(witness);
    // Then many senders at once, each its own autocommit claim on the pool, until every one of mine is leased.
    for (let round = 0; round < 10 && witness === "on"; round++) {
      if ([...mine].every((id) => seenIds.includes(id))) break;
      const results = await Promise.all(Array.from({ length: 8 }, () => run("SELECT sessions.session_created_v1_claim($1::jsonb) AS r", [input])));
      for (const x of results) { const l = leased((x.rows[0] as { r: unknown }).r); witness = l.witness; seenIds.push(...l.ids); }
    }
    // No intent leased twice by concurrent claims (each lease lasts 600 s, longer than this test).
    expect(new Set(seenIds).size).toBe(seenIds.length);
    if (witness === "on") {
      for (const id of mine) expect(seenIds.filter((x) => x === id)).toHaveLength(1);
      expect((await pool.query("SELECT DISTINCT attempts FROM sessions.session_created_v1_intents WHERE event_id = ANY($1::uuid[])", [[...mine]])).rows)
        .toEqual([{ attempts: 1 }]);
    } else {
      // Without the witness nothing is leased by anyone; the claims still serialize and never fail.
      expect(seenIds).toEqual([]);
    }
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });

  test("R8: one origin's concurrent batches of one new session race on its pointer and manifest (read, then a conditional PUT): one intent", async () => {
    // Every reader of this session's pointer or manifest waits until all K have read (or 3 s), so all K see the
    // same version and race their conditional PUTs (ifNoneMatch, then ifMatch). Lost PUTs are counted.
    const K = 4;
    const session = "r8-shared";
    const waiting = new Map<string, { n: number; release: () => void; gate: Promise<void> }>();
    let lostPuts = 0;
    const raced = (key: string) => key.includes(`/s=${session}`) && (key.includes("/live-sessions/v1/") || key.endsWith("manifest.json"));
    const barrier = (key: string) => {
      let b = waiting.get(key);
      if (!b) {
        let release!: () => void;
        const gate = new Promise<void>((r) => { release = r; });
        b = { n: 0, release, gate };
        waiting.set(key, b);
        setTimeout(release, 3000).unref?.();
      }
      if (++b.n >= K) b.release();
      return b.gate;
    };
    const keyOf = (k: unknown) => typeof k === "string" ? k : String((k as { key?: string })?.key ?? k);
    const base = scratch.store;
    const store = new Proxy(base, {
      get(target, prop, receiver) {
        const v = Reflect.get(target, prop, receiver);
        if (typeof v !== "function") return v;
        if (prop === "getObject") return async (k: unknown, ...rest: unknown[]) => {
          const key = keyOf(k);
          if (raced(key) && (waiting.get(key)?.n ?? 0) < K) {
            try { return await (v as (...a: unknown[]) => Promise<unknown>).call(target, k, ...rest); } finally { await barrier(key); }
          }
          return (v as (...a: unknown[]) => Promise<unknown>).call(target, k, ...rest);
        };
        if (prop === "put") return async (k: unknown, ...rest: unknown[]) => {
          try { return await (v as (...a: unknown[]) => Promise<unknown>).call(target, k, ...rest); }
          catch (e) {
            const code = (e as { code?: string }).code;
            if (raced(keyOf(k)) && (code === "already_exists" || code === "precondition_failed")) lostPuts++;
            throw e;
          }
        };
        return v.bind(target);
      },
    }) as ObjectStore;
    const up = edge(ENABLED, store);
    const who = { userId: "user-r8" };
    const uploads = Array.from({ length: K }, (_, i) => () => up([{ record_id: `${session}-${i}`, session_id: session }], "r8-origin", `r8-b${i}`, who));
    const statuses = await Promise.all(uploads.map((u) => u()));
    // The ingest's own rules may refuse an overlapping claim (409) or a contended manifest; a client retries. Never a
    // database failure, and every retry lands.
    for (const [i, s] of statuses.entries()) {
      expect([200, 409, 429, 503]).toContain(s);
      if (s !== 200) {
        let again = s;
        for (let t = 0; t < 5 && again !== 200; t++) again = await uploads[i]!();
        expect(again).toBe(200);
      }
    }
    // The race happened: at least one conditional PUT on this session's pointer or manifest lost.
    expect(lostPuts).toBeGreaterThan(0);
    // Whatever the interleaving: one key, one intent, never ambiguous (one person, one origin).
    expect(await intents(session)).toEqual([{ state: "pending", reason: null, creator_user_id: who.userId }]);
    expect(await seen(session)).toEqual([{ ambiguous: false }]);
    expect(errors.filter((e) => e === "40P01" || e === "55P03")).toEqual([]);
  });
});
