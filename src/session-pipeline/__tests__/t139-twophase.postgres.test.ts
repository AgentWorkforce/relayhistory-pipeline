/**
 * T139 TWO-PHASE OFFLINE PROTOTYPE, checkpoint 1: lock evidence on REAL PostgreSQL (SESSION_INGEST_TEST_PG_URL; a scratch
 * database per test). Two independent backends plus an observer; every interleaving is a pg_locks-observed block
 * (expectBlocks), never timing. Fixture: fixtures/t139-twophase.prototype.sql (NOT a migration).
 *
 *   P1 a fence install (k EXCLUSIVE) waits for an in-progress per-key completion (k SHARED + kk); the completion lands, then the fence deletes the pointer.
 *   P2 a per-key completion waits for an open fence install; it then sees the fence: denied_fenced, the intent stays non-terminal until drained.
 *   P3 two completions on one key: the older waits on kk behind the newer, then is refused (superseded).
 *   P4 activation waits on kk behind an UNCOMMITTED newer allocation; after commit it is retryable (the fresh read after the grant); after rollback it activates.
 *   P5 activation waits behind an open tombstone completion; it is then displaced and the pointer is deleted.
 *   P6 an unpinned, never-issued write cannot complete or activate (Pipeline HOLD at b02006b1); a valid write control activates.
 */
import { afterAll, afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { fixturePgUrl, scratchDatabase } from "../../session-ingest/__tests__/hold-harness/pg.ts";
import { expectBlocks, openPair, type Conn, type Pair } from "../../session-ingest/__tests__/hold-harness/two-conn.ts";
import { FakeStore, activate, allocateWrite, intentState, pointer, sha256, write, type Allocated, type Exec } from "./t139-twophase-harness.ts";

setDefaultTimeout(300_000);
const url = fixturePgUrl();
const SQL = readFileSync(join(import.meta.dir, "fixtures/t139-twophase.prototype.sql"), "utf8");
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); }, 120_000);
afterAll(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); });

const S = "org_1/ws_1/claude/sess_1", K = `${S}/events`;
interface Rig { db: Exec; pair: Pair; store: FakeStore }
async function rig(): Promise<Rig> {
  const sdb = await scratchDatabase(url!, { prefix: "t139tp" });
  cleanups.push(() => sdb.drop());
  const o = new pg.Client({ connectionString: sdb.ownerUrl }); await o.connect();
  cleanups.push(() => o.end());
  await o.query(SQL);
  const q = async (s: string, p?: unknown[]) => (await o.query(s, p as unknown[])).rows;
  const db: Exec = {
    q,
    async tx(fn) { await o.query("BEGIN"); try { const r = await fn(q); await o.query("COMMIT"); return r; } catch (e) { await o.query("ROLLBACK"); throw e; } },
  };
  const pair = await openPair({ url: sdb.ownerUrl, observerUrl: sdb.fixtureUrl });
  cleanups.push(() => pair.close());
  expect(pair.a.pid).not.toBe(pair.b.pid);
  return { db, pair, store: new FakeStore() };
}
const one = async (c: Conn, sql: string, p: unknown[]) => (await c.query(sql, p)).rows[0].r as string;
const complete = (c: Conn, a: Allocated) => one(c, "SELECT sessions.t139tp_complete($1,$2,$3,$4,$5::jsonb) r",
  [a.intentId, a.keySeq, a.incarnation, a.key, JSON.stringify({ length: a.body.length, sha256: sha256(a.body), intent_id: a.intentId, key_seq: a.keySeq })]);
const advisory = (r: { waiting: { locktype?: string }[] }) => expect(r.waiting[0]?.locktype).toBe("advisory");

describe.skipIf(!url)("T139 two-phase logical pointer (real PostgreSQL, two backends)", () => {
  test("P1 a fence install waits for an in-progress per-key completion; the completion lands first, then the fence deletes the pointer and activation is fenced", async () => {
    const { db, pair, store } = await rig();
    const a2 = await allocateWrite(db, { session: S, key: K });
    await store.putCreateOnly(a2.objectKey, a2.body);
    const r = await expectBlocks(pair, { holder: pair.a, waiter: pair.b,
      hold: (c) => complete(c, a2), wait: (c) => c.query("SELECT sessions.t139tp_install_fence($1)", [S]) });
    advisory(r.receipt);
    expect(r.held).toBe("done");
    expect(r.waited.ok).toBe(true);
    expect(await intentState(db, a2.intentId)).toMatchObject({ state: "done" });
    expect(await activate(db, a2.intentId)).toBe("fenced");
    expect(await pointer(db, K)).toBeNull();
  });

  test("P2 a per-key completion waits for an open fence install; it then sees the fence (denied_fenced); drain makes the intent 'fenced'", async () => {
    const { db, pair, store } = await rig();
    const w1 = await write(db, store, { session: S, key: K, payload: "one" });
    expect(await activate(db, w1.intentId)).toBe("activated");
    const a2 = await allocateWrite(db, { session: S, key: K, payload: "two" });
    await store.putCreateOnly(a2.objectKey, a2.body);
    const r = await expectBlocks(pair, { holder: pair.a, waiter: pair.b,
      hold: (c) => c.query("SELECT sessions.t139tp_install_fence($1)", [S]), wait: (c) => complete(c, a2) });
    advisory(r.receipt);
    expect(r.waited).toMatchObject({ ok: true, value: "denied_fenced" });
    expect(await intentState(db, a2.intentId)).toMatchObject({ state: "in_flight" });
    expect((await db.q("SELECT sessions.t139tp_drain_intents($1) n", [S]))[0].n).toBe(1);
    expect(await intentState(db, a2.intentId)).toEqual({ state: "fenced", reason: "erasure_drain" });
    expect(await pointer(db, K)).toMatchObject({ intent_id: w1.intentId, deleted: true });
  });

  test("P3 two completions on one key: the older waits on kk behind the newer, then is refused (superseded); the pointer can only name the newer", async () => {
    const { db, pair, store } = await rig();
    const a1 = await allocateWrite(db, { session: S, key: K, payload: "old" });
    const a2 = await allocateWrite(db, { session: S, key: K, payload: "new" });
    for (const a of [a1, a2]) await store.putCreateOnly(a.objectKey, a.body);
    const r = await expectBlocks(pair, { holder: pair.a, waiter: pair.b, hold: (c) => complete(c, a2), wait: (c) => complete(c, a1) });
    advisory(r.receipt);
    expect(r.held).toBe("done");
    expect(r.waited).toMatchObject({ ok: true, value: "superseded" });
    expect(await activate(db, a1.intentId)).toBe("dropped:superseded");
    expect(await activate(db, a2.intentId)).toBe("activated");
    expect(await pointer(db, K)).toMatchObject({ intent_id: a2.intentId, key_seq: 2 });
  });

  for (const end of ["commit", "rollback"] as const) {
    test(`P4 activation waits on kk behind an UNCOMMITTED newer allocation; after ${end} it is ${end === "commit" ? "retryable (the fresh read sees the newer intent)" : "activated (nothing newer exists)"}`, async () => {
      const { db, pair, store } = await rig();
      const w1 = await write(db, store, { session: S, key: K, payload: "one" });
      const r = await expectBlocks(pair, { holder: pair.a, waiter: pair.b, holderEnd: end,
        hold: (c) => c.query("SELECT sessions.t139tp_allocate($1,$2,$3,'write',1,'60 seconds'::interval)", [randomUUID(), S, K]),
        wait: (c) => one(c, "SELECT sessions.t139tp_activate($1) r", [w1.intentId]) });
      advisory(r.receipt);
      expect(r.waited).toMatchObject({ ok: true, value: end === "commit" ? "retry_newer_pending" : "activated" });
      expect(await pointer(db, K)).toEqual(end === "commit" ? null : { intent_id: w1.intentId, key_seq: 1, deleted: false });
    });
  }

  test("P5 activation waits behind an open tombstone completion; it is then displaced and the pointer is deleted (never a live pointer over a done tombstone)", async () => {
    const { db, pair, store } = await rig();
    const w1 = await write(db, store, { session: S, key: K, payload: "one" });
    const t = randomUUID();
    const r = await expectBlocks(pair, { holder: pair.a, waiter: pair.b,
      hold: async (c) => {
        await c.query("SELECT sessions.t139tp_allocate($1,$2,$3,'delete',1,'60 seconds'::interval)", [t, S, K]);
        return one(c, "SELECT sessions.t139tp_complete($1,2,1,$2,NULL) r", [t, K]);
      },
      wait: (c) => one(c, "SELECT sessions.t139tp_activate($1) r", [w1.intentId]) });
    advisory(r.receipt);
    expect(r.held).toBe("done");
    expect(r.waited).toMatchObject({ ok: true, value: "displaced" });
    expect(await pointer(db, K)).toEqual({ intent_id: t, key_seq: 2, deleted: true });
  });
  test("P6 (Pipeline HOLD at b02006b1) on real PostgreSQL: an unpinned, never-issued write with a matching intent_id and key_seq but no length or hash is REFUSED (denied_unpinned), stays non-terminal, never activates and leaves no pointer; a valid write control activates", async () => {
    const { db, pair, store } = await rig();
    const id = randomUUID();
    const seq = Number((await pair.a.query("SELECT sessions.t139tp_allocate($1,$2,$3,'write',1,'60 seconds'::interval) r", [id, S, K])).rows[0].r.key_seq);
    expect(await one(pair.a, "SELECT sessions.t139tp_complete($1,$2,1,$3,$4::jsonb) r", [id, seq, K, JSON.stringify({ intent_id: id, key_seq: seq })])).toBe("denied_unpinned");
    expect(await one(pair.b, "SELECT sessions.t139tp_activate($1) r", [id])).toBe("retry_not_done");
    expect(await intentState(db, id)).toMatchObject({ state: "in_flight" });
    expect(await pointer(db, K)).toBeNull();
    expect((await db.q("SELECT count(*)::int n FROM sessions.t139tp_issued_ops")).at(0)).toEqual({ n: 0 });
    const w = await write(db, store, { session: S, key: K, payload: "valid" });
    expect(w.result).toBe("done");
    expect(await one(pair.b, "SELECT sessions.t139tp_activate($1) r", [w.intentId])).toBe("activated");
    expect(await pointer(db, K)).toEqual({ intent_id: w.intentId, key_seq: 2, deleted: false });
  });
});
