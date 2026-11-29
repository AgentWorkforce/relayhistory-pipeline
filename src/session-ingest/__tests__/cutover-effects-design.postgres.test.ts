/**
 * Slot 20261105062560 DESIGN (docs/design/062560-cutover-effect-visibility.sql) on real PostgreSQL: the
 * two-connection orderings the PGlite proof cannot show. SESSION_INGEST_TEST_PG_URL; the hold harness (run.ts) gives
 * a disposable 15/16/17. Each test makes its own scratch database (every migration as the owner, then the design,
 * applied in that database only) and drops it. Every block is proven from pg_locks / pg_blocking_pids (hold-harness),
 * never from timing. The publish, activate and prepare run as the actual ingest role (bulls96_session_ingest); the
 * erasure is a direct owner write whose 062340 recorder takes the org key SHARED until it commits.
 *
 *   1 erase first, drain publish waits: an erasure holding the key SHARED blocks the EXCLUSIVE publish; the bound,
 *     taken while the erasure was in flight, excludes it, so after its commit the publish refuses (refused_erased)
 *   2 publish first, erase waits: the erasure resumes after the publish committed (pending row) and the verdict says
 *     revoked; the commit then refuses (refused_erased)
 *   3 erase first, direct activate waits (post-bridge hold): after the erasure commits, refused_erased
 *   4 activate first, erase waits: the effect committed visible; after the erasure, revoked, and a retried
 *     activation refuses
 *   5 a G+1 install first, direct prepare waits: after the install commits, the claim's hold is stale
 *     (refused_hold_changed)
 *   6a/6b erase progress (lander e9840e7f5daa, dc3841c92115): with cutover_erasure_scopes locked SHARE and HELD by
 *     another connection, a 50-row erase commits under DEFERRED and under SET CONSTRAINTS ALL IMMEDIATE; an
 *     independent connection sees every source and history row durable and unbound BEFORE the lock is released; then
 *     the verdict revokes (org-wide rule). The witness is the commit returning while the lock is held, not sampling.
 *   6c the mutation without NOWAIT (in the disposable DB): the commit is blocked by the holder's pid; pg_cancel_backend
 *     still aborts it (57014, not swallowed) and the erase is not committed
 *
 * Run (claim-ci, disposable PostgreSQL 17 only):
 *   RH_HOLD_CONTAINER_PREFIX=<prefix> bun src/session-ingest/__tests__/hold-harness/run.ts --pg 17 -- \
 *     src/session-ingest/__tests__/cutover-effects-design.postgres.test.ts
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import pg from "pg";
import { fixturePgUrl, migrateAsOwner, scratchDatabase, type ScratchDatabase } from "./hold-harness/pg.ts";
import { expectBlocks, openPair, start, waitUntilBlocked, type Conn, type Pair } from "./hold-harness/two-conn.ts";

setDefaultTimeout(300_000);
const url = fixturePgUrl();
const DESIGN = readFileSync("docs/design/062560-cutover-effect-visibility.sql", "utf8");
const ORG = "org-cutover";
const SEAL = "b".repeat(64), DIGEST = "d".repeat(64), SK = "a".repeat(32), CSHA = "c".repeat(64), FENCE = "fence-instance-1";
const S = { ws: "ws-d", user: "user-d", origin: "origin-d", source: "claude", session: "s-d" };
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); }, 120_000);

async function database(): Promise<ScratchDatabase> {
  const db = await scratchDatabase(url!, { bootstrap: true, prefix: "cutfx" });
  cleanups.push(() => db.drop());
  await migrateAsOwner(db.ownerUrl);
  const o = new pg.Client({ connectionString: db.ownerUrl });
  await o.connect();
  try { await o.query(DESIGN); await o.query("SELECT sessions.cutover_drain_lease_register($1, 1)", [ORG]); } finally { await o.end(); }
  return db;
}
async function pair(db: ScratchDatabase): Promise<Pair> {
  const p = await openPair({ url: db.ownerUrl, observerUrl: db.fixtureUrl });
  cleanups.push(() => p.close());
  return p;
}
async function owner(db: ScratchDatabase) {
  const c = new pg.Client({ connectionString: db.ownerUrl });
  await c.connect();
  cleanups.push(() => c.end());
  return c;
}
type Q = Pick<pg.Client, "query">;
const reqSha = (requestId: string) => createHash("sha256").update(`96bulls:org-enrollment-request-v1:${requestId}`).digest("hex");
/** install, seal, bind (the hold the drain runs under); returns the epoch and its enrollment request hash. */
async function installBound(o: Q): Promise<{ epoch: string; req: string }> {
  const request = randomUUID();
  const epoch = (await o.query("SELECT sessions.ingest_org_admission_hold_install($1, $2::uuid)::text AS e", [ORG, request])).rows[0].e as string;
  await o.query("SELECT pg_sleep(0.003)");
  await o.query(`SELECT sessions.ingest_org_admission_hold_seal($1,$2::uuid,'${SEAL}')`, [ORG, epoch]);
  await o.query(`SELECT sessions.ingest_org_erasure_history_bind($1,$2::uuid,'full-run-1',
    (SELECT floor(extract(epoch FROM installed_at) * 1000)::bigint + 1 FROM sessions.ingest_org_admission_holds WHERE epoch=$2::uuid),'${SEAL}')`, [ORG, epoch]);
  return { epoch, req: reqSha(request) };
}
/** marker attempt and release bridge_complete (the window's exact erasure count): direct writes may begin. */
async function bridge(o: Q, epoch: string) {
  await o.query(`SELECT sessions.ingest_org_admission_hold_marker_attempt($1,$2::uuid,'${"c".repeat(64)}')`, [ORG, epoch]);
  const n = Number((await o.query(`SELECT count(*) AS n FROM sessions.ingest_org_erasure_history h, sessions.ingest_org_erasure_history_bindings b
    WHERE b.epoch = $2::uuid AND h.erased_org = $1 AND h.at >= b.fence_at`, [ORG, epoch])).rows[0].n);
  await o.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'bridge_complete',$3,NULL,$4)", [ORG, epoch, "e".repeat(64), n]);
}
const erase = (session: string) => (c: Conn) => c.query(
  "INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,$3,$4,$5,$6)", [ORG, S.ws, S.user, S.origin, S.source, session]);
const asIngest = (c: Conn) => c.query("SET LOCAL ROLE bulls96_session_ingest");
const snapshot = async (o: Q) => (await o.query("SELECT pg_current_snapshot()::text AS s")).rows[0].s as string;
const publishSql = "SELECT sessions.cutover_effect_publish($1,$2,'drain',$3,$4,$5,$6,$7,$8,$9,$10::pg_snapshot,$11::bigint) AS r";
const publishArgs = (chunk: string, bound: string, lease = 1) => [ORG, chunk, DIGEST, S.ws, S.user, S.origin, S.source, S.session, SK, bound, lease];
const prepareSql = "SELECT sessions.cutover_direct_prepare($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::uuid,0,0,$13,$14::uuid,$15,$16::uuid[],$17::pg_snapshot) AS r";
const prepareArgs = (chunk: string, seq: number, token: string, h: { epoch: string; req: string }, bound: string, applied: string[] = []) =>
  [ORG, chunk, DIGEST, CSHA, S.ws, S.user, S.origin, S.source, S.session, SK, seq, token, FENCE, h.epoch, h.req, applied, bound];
const activateSql = "SELECT sessions.cutover_direct_activate($1,$2,$3,$4,$5,$6,$7::uuid,0,0,$8,$9::uuid,$10,true) AS r";
const activateArgs = (chunk: string, seq: number, token: string, h: { epoch: string; req: string }) => [ORG, chunk, DIGEST, CSHA, SK, seq, token, FENCE, h.epoch, h.req];
/** The verdict for a reader whose active enrollment is the org's latest hold. */
const verdict = async (o: Q, key: string) => (await o.query(
  "SELECT state FROM sessions.cutover_effect_verdict($1, (SELECT request_sha256 FROM sessions.cutover_latest_hold($1)), ARRAY[$2]::text[])", [ORG, key])).rows[0].state as string;
const answer = (w: { ok: boolean; value?: pg.QueryResult; error?: unknown }) => (w.ok ? w.value!.rows[0].r : w);

describe.skipIf(!url)("062560 design two-connection orderings (real PostgreSQL)", () => {
  test("1. erase first: an in-flight erasure blocks the EXCLUSIVE drain publish; its bound excludes it, so the publish refuses", async () => {
    const db = await database();
    const o = await owner(db);
    await installBound(o);
    const bound = await snapshot(o); // the export's bound, before the erasure
    const p = await pair(db);
    const r = await expectBlocks(p, {
      holder: p.a, waiter: p.b, hold: erase("in-flight"),
      wait: async (c) => { await asIngest(c); return c.query(publishSql, publishArgs("k1", bound)); },
    });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.receipt.blockingPids).toContain(p.a.pid); // pg_blocking_pids names the holder
    expect(r.holderEnded.ok).toBe(true);
    expect(answer(r.waited)).toBe("refused_erased");
    expect(await verdict(o, "k1")).toBe("absent");
  });

  test("1b. the bound taken DURING the in-flight erasure (its xid in progress) also refuses after the erasure commits", async () => {
    const db = await database();
    const o = await owner(db);
    await installBound(o);
    const p = await pair(db);
    await p.a.query("BEGIN");
    await erase("in-flight")(p.a);
    const bound = await snapshot(o); // the erasure's xid is in progress in this snapshot
    const r = await expectBlocks(p, {
      holder: p.a, waiter: p.b, hold: { begin: "SELECT 1", op: async () => null }, // the erasure transaction already open
      wait: async (c) => { await asIngest(c); return c.query(publishSql, publishArgs("k1", bound)); },
    });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.receipt.blockingPids).toContain(p.a.pid); // pg_blocking_pids names the holder
    expect(r.holderEnded.ok).toBe(true);
    expect(answer(r.waited)).toBe("refused_erased");
  });

  test("2. publish first: the erasure waits for the publish, commits after it, and the verdict says revoked; the commit refuses", async () => {
    const db = await database();
    const o = await owner(db);
    await installBound(o);
    const bound = await snapshot(o);
    const p = await pair(db);
    const r = await expectBlocks(p, {
      holder: p.a, waiter: p.b,
      hold: async (c) => { await asIngest(c); return c.query(publishSql, publishArgs("k1", bound)); },
      wait: erase("after-publish"),
    });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.receipt.blockingPids).toContain(p.a.pid); // pg_blocking_pids names the holder
    expect(answer({ ok: true, value: r.held })).toBe("visible");
    expect(r.waited.ok).toBe(true);
    expect(await verdict(o, "k1")).toBe("revoked");
    expect((await o.query("SELECT sessions.cutover_effect_commit($1,'k1',$2,true,1) AS r", [ORG, DIGEST])).rows[0].r).toBe("refused_erased");
  });

  test("3. erase first: an in-flight post-release erasure blocks the direct activation, which then refuses", async () => {
    const db = await database();
    const o = await owner(db);
    const h = await installBound(o);
    await bridge(o, h.epoch);
    const T1 = randomUUID();
    expect((await o.query("SELECT sessions.cutover_attempt_register($1,$2,1,$3::uuid,NULL) AS r", [ORG, DIGEST, T1])).rows[0].r).toBe("current");
    expect((await o.query(prepareSql, prepareArgs("k", 1, T1, h, await snapshot(o)))).rows[0].r).toBe("prepared");
    const p = await pair(db);
    const r = await expectBlocks(p, {
      holder: p.a, waiter: p.b, hold: erase("in-flight"),
      wait: async (c) => { await asIngest(c); return c.query(activateSql, activateArgs("k", 1, T1, h)); },
    });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.receipt.blockingPids).toContain(p.a.pid); // pg_blocking_pids names the holder
    expect(answer(r.waited)).toBe("refused_erased");
    expect(await verdict(o, "k")).toBe("revoked");
  });

  test("4. activate first: the erasure waits; the effect committed visible, then revoked; a retried activation refuses", async () => {
    const db = await database();
    const o = await owner(db);
    const h = await installBound(o);
    await bridge(o, h.epoch);
    const T1 = randomUUID();
    await o.query("SELECT sessions.cutover_attempt_register($1,$2,1,$3::uuid,NULL)", [ORG, DIGEST, T1]);
    await o.query(prepareSql, prepareArgs("k", 1, T1, h, await snapshot(o)));
    const p = await pair(db);
    const r = await expectBlocks(p, {
      holder: p.a, waiter: p.b,
      hold: async (c) => { await asIngest(c); return c.query(activateSql, activateArgs("k", 1, T1, h)); },
      wait: erase("after-activate"),
    });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.receipt.blockingPids).toContain(p.a.pid); // pg_blocking_pids names the holder
    expect(answer({ ok: true, value: r.held })).toBe("committed");
    expect(r.waited.ok).toBe(true);
    expect(await verdict(o, "k")).toBe("revoked");
    expect((await o.query(activateSql, activateArgs("k", 1, T1, h))).rows[0].r).toBe("refused_erased");
  });

  test("5. a G+1 install first: the direct prepare waits for it, then finds its hold stale (refused_hold_changed)", async () => {
    const db = await database();
    const o = await owner(db);
    const h = await installBound(o);
    await bridge(o, h.epoch);
    const T1 = randomUUID();
    await o.query("SELECT sessions.cutover_attempt_register($1,$2,1,$3::uuid,NULL)", [ORG, DIGEST, T1]);
    const bound = await snapshot(o);
    const p = await pair(db);
    const r = await expectBlocks(p, {
      holder: p.a, waiter: p.b,
      hold: (c) => c.query("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())", [ORG]),
      wait: async (c) => { await asIngest(c); return c.query(prepareSql, prepareArgs("k", 1, T1, h, bound)); },
    });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.receipt.blockingPids).toContain(p.a.pid); // pg_blocking_pids names the holder
    expect(answer(r.waited)).toBe("refused_hold_changed");
    expect(await verdict(o, "k")).toBe("absent");
  });
  /** A 50-row erase of other sessions in ONE transaction on `c` (DEFERRED, or SET CONSTRAINTS ALL IMMEDIATE). */
  async function multiErase(c: Conn, tag: string, immediate: boolean) {
    await c.query(immediate ? "BEGIN; SET CONSTRAINTS ALL IMMEDIATE" : "BEGIN");
    await c.query(`INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id)
      SELECT $1,$2,$3,$4,$5,'${tag}-' || g FROM generate_series(1,50) g`, [ORG, S.ws, S.user, S.origin, S.source]);
    await c.query("COMMIT");
  }
  const durable = async (o: Q, tag: string) => (await o.query(`SELECT
      (SELECT count(*)::int FROM sessions.upload_deletions WHERE org_id = $1 AND session_id LIKE $2) AS rows,
      (SELECT count(*)::int FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = $1 AND h.source = 'upload_deletions'
         AND h.xid = (SELECT xmin::text::xid8 FROM sessions.upload_deletions WHERE org_id = $1 AND session_id = $3)) AS hist,
      (SELECT count(*)::int FROM sessions.ingest_org_erasure_history h JOIN sessions.cutover_erasure_scopes s USING (row_id)
        WHERE h.erased_org = $1 AND h.xid = (SELECT xmin::text::xid8 FROM sessions.upload_deletions WHERE org_id = $1 AND session_id = $3)) AS bound`,
    [ORG, `${tag}-%`, `${tag}-1`])).rows[0] as { rows: number; hist: number; bound: number };

  for (const immediate of [false, true]) {
    test(`6${immediate ? "b" : "a"}. erase progress under scope-table contention (${immediate ? "SET CONSTRAINTS ALL IMMEDIATE" : "DEFERRED"}): a 50-row erase commits while SHARE is HELD; durable and unbound before release; then revoked`, async () => {
      const db = await database();
      const o = await owner(db);
      await installBound(o);
      expect((await o.query(publishSql, publishArgs("k1", await snapshot(o)))).rows[0].r).toBe("visible");
      expect((await o.query("SELECT sessions.cutover_effect_commit($1,'k1',$2,true,1) AS r", [ORG, DIGEST])).rows[0].r).toBe("committed");
      const p = await pair(db);
      await p.a.query("BEGIN");
      await p.a.query("LOCK TABLE sessions.cutover_erasure_scopes IN SHARE MODE"); // held throughout
      // The deterministic witness: B's commit RETURNS while A still holds the conflicting lock.
      await multiErase(p.b, "multi", immediate);
      const seen = await durable(o, "multi"); // an independent connection, while A still holds SHARE
      expect(seen).toEqual({ rows: 50, hist: 50, bound: 0 });
      expect((await o.query("SELECT sessions.cutover_scope_unbound($1) AS n", [ORG])).rows[0].n).toBe("50");
      await p.a.query("ROLLBACK");
      expect(await verdict(o, "k1")).toBe("revoked"); // unbound: the org-wide rule
    });
  }

  test("6c. MUTATION and cancellation: without NOWAIT the commit is blocked by the holder's pid; cancelling it still aborts the erase", async () => {
    const db = await database();
    const o = await owner(db);
    await installBound(o);
    // The mutation, in this disposable database only: the same function without NOWAIT.
    const def = String((await o.query("SELECT pg_get_functiondef('sessions.cutover_erasure_scope_record()'::regprocedure) AS d")).rows[0].d);
    expect(def).toContain("IN ROW EXCLUSIVE MODE NOWAIT");
    await o.query(def.replace("IN ROW EXCLUSIVE MODE NOWAIT", "IN ROW EXCLUSIVE MODE"));
    const p = await pair(db);
    await p.a.query("BEGIN");
    await p.a.query("LOCK TABLE sessions.cutover_erasure_scopes IN SHARE MODE");
    await p.b.query("BEGIN");
    await p.b.query("INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,$3,$4,$5,'cancel-me')",
      [ORG, S.ws, S.user, S.origin, S.source]);
    const pending = start(p.b, (c) => c.query("COMMIT"));
    const receipt = await waitUntilBlocked(p.observer, p.b, p.a, pending, { timeoutMs: 20_000 });
    expect(receipt.blockingPids).toContain(p.a.pid); // the wait NOWAIT removes
    await p.observer.query("SELECT pg_cancel_backend($1)", [p.b.pid]);
    const out = await pending.promise;
    expect(out.ok).toBe(false);
    expect((out as { error: { code?: string } }).error.code).toBe("57014"); // query_canceled: not swallowed
    await p.b.query("ROLLBACK").catch(() => {});
    await p.a.query("ROLLBACK");
    expect((await o.query("SELECT count(*)::int AS n FROM sessions.upload_deletions WHERE org_id = $1 AND session_id = 'cancel-me'", [ORG])).rows[0].n).toBe(0);
  });
});

describe.skipIf(!url)("062560 cutover_restore_watermark two-session interleaving (real PostgreSQL; T192)", () => {
  const W = "SELECT state, watermark_sha256, count::int AS count, covered, in_flight FROM sessions.cutover_restore_watermark($1, (SELECT request_sha256 FROM sessions.cutover_latest_hold($1)))";
  test("7. control, in-flight refusal, commit advances, rollback leaves it, coverage gap closes it", async () => {
    const db = await database();
    const o = await owner(db);
    await installBound(o);
    const p = await pair(db);
    const ask = async () => (await o.query(W, [ORG])).rows[0] as { state: string; watermark_sha256: string; count: number; covered: boolean; in_flight: boolean };
    const w0 = await ask(); // the passing control
    expect(w0).toMatchObject({ state: "current", count: 0, covered: true, in_flight: false });
    // A (session a) erases and stays uncommitted: invisible by MVCC, but its recorder holds the org key SHARED.
    await p.a.query("BEGIN");
    await erase("in-flight")(p.a);
    const during = await ask();
    expect(during).toMatchObject({ in_flight: true, watermark_sha256: w0.watermark_sha256, count: 0 });
    await p.a.query("COMMIT");
    const after = await ask();
    expect(after).toMatchObject({ in_flight: false, count: 1, covered: true });
    expect(after.watermark_sha256).not.toBe(w0.watermark_sha256);
    // A rolled-back erase leaves the watermark as it was and nothing in flight once it ends.
    await p.b.query("BEGIN");
    await erase("rolled-back")(p.b);
    expect((await ask()).in_flight).toBe(true);
    await p.b.query("ROLLBACK");
    expect(await ask()).toMatchObject({ in_flight: false, count: 1, watermark_sha256: after.watermark_sha256 });
    // A coverage gap (a new coverage period) closes it.
    await o.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('truncated')");
    expect((await ask()).covered).toBe(false);
  });
});
