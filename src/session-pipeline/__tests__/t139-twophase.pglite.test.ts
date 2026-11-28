/**
 * T139 TWO-PHASE OFFLINE PROTOTYPE, checkpoint 1: the LOGICAL pointer on PGlite (one connection; interleavings are
 * sequenced by the test, so lock-blocking is NOT shown here; that evidence is in t139-twophase.postgres.test.ts).
 * Design: docs/handoffs/t139-incarnation-binding.md revision 5 (5.1-5.5, 5.12, 5.14). Fixture:
 * fixtures/t139-twophase.prototype.sql (NOT a migration). Harness: t139-twophase-harness.ts (frame, create-only fake
 * store, writer, STANDARD and FIFO delivery models).
 * Out of scope: runtime namespace enforcement, physical and crypto erasure, the real consumer and pointer stage wiring.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { PGlite } from "@electric-sql/pglite";
import {
  FakeStore, activate, allocateWrite, deliverFifo, deliverStandard, drainStatus, frame, intentState, pointer, putAndComplete,
  sha256, tombstone, verifyAndComplete, write, type Exec,
} from "./t139-twophase-harness.ts";

const SQL = readFileSync(join(import.meta.dir, "fixtures/t139-twophase.prototype.sql"), "utf8");
const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanup.splice(0).reverse()) await c(); });

async function rig(): Promise<{ db: Exec; pg: PGlite; store: FakeStore }> {
  const pg = new PGlite();
  cleanup.push(() => pg.close());
  await pg.exec(SQL);
  const db: Exec = {
    q: async (s, p) => (await pg.query(s, p as any[])).rows as any[],
    tx: (fn) => pg.transaction((tx) => fn(async (s, p) => (await tx.query(s, p as any[])).rows as any[])),
  };
  return { db, pg, store: new FakeStore() };
}
const S = "org_1/ws_1/claude/sess_1", K = `${S}/events`;
type Path = "standard" | "fifo";
const PATHS: Path[] = ["standard", "fifo"];
const deliver = async (db: Exec, path: Path, ids: string[]) =>
  path === "standard" ? deliverStandard(db, ids) : (await deliverFifo(db, ids)).log;

describe("T139 two-phase logical pointer (PGlite, offline prototype)", () => {
  test.each(PATHS)("TP1 [%s] displaced pointer: w1 and w2 done; a late or duplicate delivery of w1 never moves the pointer back from w2", async (path) => {
    const { db, store } = await rig();
    const w1 = await write(db, store, { session: S, key: K, payload: "one" });
    const w2 = await write(db, store, { session: S, key: K, payload: "two" });
    expect([w1.result, w2.result]).toEqual(["done", "done"]);
    const order = path === "standard" ? [w2.intentId, w1.intentId, w2.intentId, w1.intentId] : [w1.intentId, w2.intentId, w1.intentId];
    const log = await deliver(db, path, order);
    expect(log.map((l) => l.result)).toEqual(path === "standard"
      ? ["activated", "displaced", "current", "displaced"]
      : ["displaced", "activated", "displaced"]);
    expect(await pointer(db, K)).toEqual({ intent_id: w2.intentId, key_seq: 2, deleted: false });
  });

  test.each(PATHS)("TP2 [%s] stale completion after a newer write: w1's CAS is refused (superseded); its delivery is dropped; the pointer names w2", async (path) => {
    const { db, store } = await rig();
    const a1 = await allocateWrite(db, { session: S, key: K, payload: "old" });
    const w2 = await write(db, store, { session: S, key: K, payload: "new" });
    const w1 = await putAndComplete(db, store, a1);
    expect([w2.result, w1.result]).toEqual(["done", "superseded"]);
    expect(await intentState(db, a1.intentId)).toEqual({ state: "superseded", reason: "newer_done" });
    const log = await deliver(db, path, [a1.intentId, w2.intentId]);
    expect(log.map((l) => l.result)).toEqual(["dropped:superseded", "activated"]);
    expect(await pointer(db, K)).toMatchObject({ intent_id: w2.intentId, deleted: false });
  });

  test.each(PATHS)("TP3 [%s] stale completion after a tombstone: the tombstone moves the pointer to deleted IN its completion; w1 is superseded and can never resurrect the key; a later w4 can", async (path) => {
    const { db, store } = await rig();
    const w0 = await write(db, store, { session: S, key: K, payload: "zero" });
    expect(await activate(db, w0.intentId)).toBe("activated");
    const a1 = await allocateWrite(db, { session: S, key: K, payload: "stale" });
    const t = await tombstone(db, S, K);
    expect(t.result).toBe("done");
    expect(await pointer(db, K)).toEqual({ intent_id: t.intentId, key_seq: t.keySeq, deleted: true });
    expect((await putAndComplete(db, store, a1)).result).toBe("superseded");
    const log = await deliver(db, path, [w0.intentId, a1.intentId, t.intentId]);
    expect(log.map((l) => l.result)).toEqual(["displaced", "dropped:superseded", "current"]);
    expect(await pointer(db, K)).toMatchObject({ intent_id: t.intentId, deleted: true });
    const w4 = await write(db, store, { session: S, key: K, payload: "after" });
    expect(await activate(db, w4.intentId)).toBe("activated");
    expect(await pointer(db, K)).toEqual({ intent_id: w4.intentId, key_seq: 4, deleted: false });
  });

  test("TP4 [standard] newer write in flight: w1's activation is retryable (never published), then displaced once w2 completes", async () => {
    const { db, store } = await rig();
    const w1 = await write(db, store, { session: S, key: K, payload: "one" });
    const a2 = await allocateWrite(db, { session: S, key: K, payload: "two" });
    expect(await activate(db, w1.intentId)).toBe("retry_newer_pending");
    expect(await pointer(db, K)).toBeNull();
    expect((await putAndComplete(db, store, a2)).result).toBe("done");
    const log = await deliverStandard(db, [w1.intentId, a2.intentId]);
    expect(log.map((l) => l.result)).toEqual(["displaced", "activated"]);
    expect(await pointer(db, K)).toMatchObject({ intent_id: a2.intentId });
  });

  test("TP4 [fifo] newer write in flight: the head w1 blocks the group (retryable) and is never published; w2 completes between retries; then w1 displaced and w2 activated", async () => {
    const { db, store } = await rig();
    const w1 = await write(db, store, { session: S, key: K, payload: "one" });
    const a2 = await allocateWrite(db, { session: S, key: K, payload: "two" });
    const seen: unknown[] = [];
    const r = await deliverFifo(db, [w1.intentId, a2.intentId], 3, async () => {
      seen.push(await pointer(db, K));
      expect((await putAndComplete(db, store, a2)).result).toBe("done");
    });
    expect(r.stuck).toBeNull();
    expect(r.log.map((l) => l.result)).toEqual(["retry_newer_pending", "displaced", "activated"]);
    expect(seen).toEqual([null]);
    expect(await pointer(db, K)).toMatchObject({ intent_id: a2.intentId });
  });

  test.each(PATHS)("TP5 [%s] missing GET after an ambiguous PUT: w2 is UNRESOLVED (not aborted) and blocks w1; the resolver may abort only after lease + horizon with the object absent; a late landing is an orphan never adopted; its op id stays unresolved", async (path) => {
    const { db, store } = await rig();
    const w1 = await write(db, store, { session: S, key: K, payload: "one" });
    const w2 = await write(db, store, { session: S, key: K, payload: "two", mode: "ambiguous_lost", lease: "0 seconds" });
    expect(w2.result).toBe("unresolved");
    if (path === "fifo") {
      const r = await deliverFifo(db, [w1.intentId], 2);
      expect(r).toMatchObject({ stuck: w1.intentId, log: [{ result: "retry_newer_pending" }, { result: "retry_newer_pending" }] });
    } else {
      expect((await deliverStandard(db, [w1.intentId], 2)).map((l) => l.result)).toEqual(["retry_newer_pending", "retry_newer_pending"]);
    }
    expect(await pointer(db, K)).toBeNull();
    // not eligible: object absent but the horizon has not passed
    expect((await db.q("SELECT sessions.t139tp_abort($1,'resolver',true,'1 hour'::interval,'lost') r", [w2.intentId]))[0].r).toBe("denied_not_eligible");
    // not eligible: horizon passed but the object is present (the resolver's fresh GET)
    expect((await db.q("SELECT sessions.t139tp_abort($1,'resolver',false,'0'::interval,'lost') r", [w2.intentId]))[0].r).toBe("denied_not_eligible");
    expect((await db.q("SELECT sessions.t139tp_abort($1,'resolver',true,'0'::interval,'lost') r", [w2.intentId]))[0].r).toBe("aborted");
    expect((await deliver(db, path, [w1.intentId])).map((l) => l.result)).toEqual(["activated"]);
    // the accepted-earlier PUT commits late: bytes verify, but the intent is terminal; never adopted
    expect(store.land(w2.objectKey)).toBe(true);
    expect((await verifyAndComplete(db, store, w2, true)).result).toBe("denied_terminal:aborted");
    expect((await deliver(db, path, [w2.intentId])).map((l) => l.result)).toEqual(["dropped:aborted"]);
    expect(await pointer(db, K)).toMatchObject({ intent_id: w1.intentId, deleted: false });
    const [op] = await db.q("SELECT outcome, observed_present_at IS NOT NULL AS seen FROM sessions.t139tp_issued_ops WHERE op_id=$1", [w2.opId]);
    expect(op).toEqual({ outcome: null, seen: true });
    expect((await drainStatus(db, S)).unresolved_ops).toEqual([w2.opId]);
  });

  test("TP6 frame verification on success, collision and retry: altered bytes, a foreign intent at the key (created:false), a wrong key_seq or a wrong identity are refused; an ambiguous-but-committed PUT verifies and completes while its op stays unresolved", async () => {
    const { db, store } = await rig();
    // (a) PUT ok, then the stored bytes differ from the pinned frame (same length, other payload)
    const a = await allocateWrite(db, { session: S, key: K, payload: "AAAA" });
    await store.putCreateOnly(a.objectKey, a.body);
    store.objects.set(a.objectKey, frame(a.intentId, a.keySeq, Buffer.from("BBBB")));
    expect((await verifyAndComplete(db, store, a, false)).result).toBe("aborted_mismatch");
    expect(await intentState(db, a.intentId)).toEqual({ state: "aborted", reason: "frame_mismatch" });
    // (b) created:false: the key already holds ANOTHER intent's frame (reuse or corruption): abort and alert, never adopt
    const b = await allocateWrite(db, { session: S, key: K, payload: "mine" });
    const foreign = randomUUID();
    store.objects.set(b.objectKey, frame(foreign, b.keySeq, Buffer.from("mine")));
    expect(await store.putCreateOnly(b.objectKey, b.body)).toEqual({ created: false });
    expect((await verifyAndComplete(db, store, b, false)).result).toBe("aborted_mismatch");
    expect(await db.q("SELECT intent_id::text, kind, detail->>'found' AS found FROM sessions.t139tp_alerts")).toEqual([{ intent_id: b.intentId, kind: "foreign_intent_at_key", found: foreign }]);
    // (c) a frame naming the right intent but the wrong key_seq
    const c = await allocateWrite(db, { session: S, key: K, payload: "seq" });
    store.objects.set(c.objectKey, frame(c.intentId, c.keySeq + 7, Buffer.from("seq")));
    expect((await verifyAndComplete(db, store, c, false)).result).toBe("aborted_mismatch");
    // (d) the CAS names a wrong incarnation: identity denied, the row stays non-terminal
    const d = await allocateWrite(db, { session: S, key: K, payload: "inc" });
    await store.putCreateOnly(d.objectKey, d.body);
    expect((await verifyAndComplete(db, store, { ...d, incarnation: 2 }, false)).result).toBe("denied_identity");
    expect((await intentState(db, d.intentId)).state).toBe("in_flight");
    // (e) ambiguous but committed: the GET verifies identical bytes, so the intent completes; the op is NOT resolved by the GET
    const e = await allocateWrite(db, { session: S, key: K, payload: "amb" });
    expect((await putAndComplete(db, store, e, { mode: "ambiguous_committed" })).result).toBe("done");
    const [op] = await db.q("SELECT outcome, observed_present_at IS NOT NULL AS seen FROM sessions.t139tp_issued_ops WHERE op_id=$1", [e.opId]);
    expect(op).toEqual({ outcome: null, seen: true });
    // (d) then completes with its true identity, but e (higher key_seq) is done: superseded
    expect((await verifyAndComplete(db, store, d, false)).result).toBe("superseded");
    expect(await activate(db, e.intentId)).toBe("activated");
    for (const x of [a, b, c]) expect(await activate(db, x.intentId)).toBe("dropped:aborted");
  });

  test.each(PATHS)("TP7 [%s] fence: allocate refused; an in-flight intent's CAS denied; drain moves non-terminal intents to 'fenced' (bytes present or not); nothing activates; unresolved op ids are listed and the physical claim is excluded", async (path) => {
    const { db, store } = await rig();
    const w1 = await write(db, store, { session: S, key: K, payload: "one" });
    expect(await activate(db, w1.intentId)).toBe("activated");
    const a2 = await allocateWrite(db, { session: S, key: K, payload: "two" });
    await store.putCreateOnly(a2.objectKey, a2.body);
    await db.q("SELECT sessions.t139tp_record_receipt($1,'committed','{}'::jsonb)", [a2.opId]);
    const w3 = await write(db, store, { session: S, key: `${S}/summary`, payload: "lost", mode: "ambiguous_lost" });
    expect(w3.result).toBe("unresolved");
    await db.q("SELECT sessions.t139tp_install_fence($1)", [S]);
    expect(await pointer(db, K)).toMatchObject({ intent_id: w1.intentId, deleted: true });
    await expect(allocateWrite(db, { session: S, key: K })).rejects.toMatchObject({ message: "fenced" });
    expect((await verifyAndComplete(db, store, a2, false)).result).toBe("denied_fenced");
    expect((await db.q("SELECT sessions.t139tp_drain_intents($1) n", [S]))[0].n).toBe(2);
    expect(await intentState(db, a2.intentId)).toEqual({ state: "fenced", reason: "erasure_drain" });
    expect((await verifyAndComplete(db, store, a2, false)).result).toBe("denied_terminal:fenced");
    expect((await deliver(db, path, [w1.intentId, a2.intentId, w3.intentId])).map((l) => l.result)).toEqual(["fenced", "fenced", "fenced"]);
    expect(await pointer(db, K)).toMatchObject({ deleted: true });
    expect(await drainStatus(db, S)).toEqual({ fenced: true, nonterminal: 0, unresolved_ops: [w3.opId], physical_claim: "excluded" });
  });

  test("TP8 absorbing states: a done intent's CAS again, an aborted intent marked unresolved, a second receipt: none changes anything", async () => {
    const { db, store } = await rig();
    const w = await write(db, store, { session: S, key: K });
    expect((await verifyAndComplete(db, store, w, false)).result).toBe("denied_terminal:done");
    const r = await write(db, store, { session: S, key: K, mode: "reject" });
    expect(r.result).toBe("aborted");
    expect((await db.q("SELECT sessions.t139tp_mark_unresolved($1) s", [r.intentId]))[0].s).toBe("aborted");
    expect((await db.q("SELECT sessions.t139tp_abort($1,'writer',false,'0'::interval,'again') s", [r.intentId]))[0].s).toBe("denied_terminal:aborted");
    expect((await db.q("SELECT sessions.t139tp_record_receipt($1,'rejected','{}'::jsonb) s", [w.opId]))[0].s).toBe("already_committed");
    expect((await db.q("SELECT outcome FROM sessions.t139tp_issued_ops WHERE op_id=$1", [w.opId]))[0].outcome).toBe("committed");
    await expect(db.q("SELECT sessions.t139tp_issue_op($1,$2,'put','1 second'::interval)", [randomUUID(), r.intentId])).rejects.toMatchObject({ message: "terminal_intent" });
  });
  test("TP9 completion requires a persisted pin AND an issued PUT (Pipeline HOLD at b02006b1): unpinned -> denied_unpinned; pinned but never issued -> denied_unissued; null observed fields -> aborted_mismatch; no pointer in any; a valid write control activates", async () => {
    const { db, store } = await rig();
    const cas = async (id: string, seq: number, observed: unknown) =>
      (await db.q("SELECT sessions.t139tp_complete($1,$2,1,$3,$4::jsonb) r", [id, seq, K, JSON.stringify(observed)]))[0].r as string;
    const alloc = async () => { const id = randomUUID(); const [{ r }] = await db.q("SELECT sessions.t139tp_allocate($1,$2,$3,'write',1,'60 seconds'::interval) r", [id, S, K]); return { id, seq: Number(r.key_seq) }; };
    // (a) Pipeline's control: unpinned, no issued op, observed with matching identity but no length or hash
    const u = await alloc();
    expect(await cas(u.id, u.seq, { intent_id: u.id, key_seq: u.seq })).toBe("denied_unpinned");
    expect(await cas(u.id, u.seq, { intent_id: u.id, key_seq: u.seq, length: null, sha256: null })).toBe("denied_unpinned");
    expect((await intentState(db, u.id)).state).toBe("in_flight");
    expect(await activate(db, u.id)).toBe("retry_not_done");
    // (b) pinned, but no PUT was ever issued: refused even with a fully matching observation
    const p = await alloc();
    const body = frame(p.id, p.seq, Buffer.from("x"));
    await db.q("SELECT sessions.t139tp_pin($1,$2,$3)", [p.id, body.length, sha256(body)]);
    expect(await cas(p.id, p.seq, { intent_id: p.id, key_seq: p.seq, length: body.length, sha256: sha256(body) })).toBe("denied_unissued");
    expect((await intentState(db, p.id)).state).toBe("in_flight");
    // (c) pinned and issued, but the observation omits fields: a mismatch (terminal), never done
    await db.q("SELECT sessions.t139tp_issue_op($1,$2,'put','30 seconds'::interval)", [randomUUID(), p.id]);
    expect(await cas(p.id, p.seq, { intent_id: p.id, key_seq: p.seq })).toBe("aborted_mismatch");
    expect(await pointer(db, K)).toBeNull();
    expect(await db.q("SELECT count(*)::int n FROM sessions.t139tp_intents WHERE state='done'")).toEqual([{ n: 0 }]);
    // valid-write control: the normal writer path completes and activates
    const w = await write(db, store, { session: S, key: K, payload: "valid" });
    expect(w.result).toBe("done");
    expect(await activate(db, u.id)).toBe("retry_not_done");
    expect(await activate(db, p.id)).toBe("dropped:aborted");
    expect(await activate(db, w.intentId)).toBe("activated");
    expect(await pointer(db, K)).toMatchObject({ intent_id: w.intentId, deleted: false });
  });
});
