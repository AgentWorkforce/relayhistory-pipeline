/**
 * T139 two-phase OFFLINE PROTOTYPE harness (design revision 5: 5.1-5.5, 5.12, 5.14; fixture fixtures/t139-twophase.prototype.sql).
 * The LOGICAL pointer only. Synthetic data, no network, no production. Contents:
 *   - the frame (5.12 item 3): "T139" | u8 version=1 | intent_id (16 bytes) | key_seq u64be | payload_length u64be | payload,
 *     with sha256 over header and payload; identity lives in the bytes, not in object metadata;
 *   - a create-only fake object store with injectable outcomes: ok, ambiguous-but-committed, ambiguous-and-lost (the request
 *     can be landed later by the test), and a definite rejection;
 *   - the writer (allocate+pin in one transaction, issued op committed before the PUT, GET-verify, complete);
 *   - two delivery models for activation: STANDARD (any order, duplicates, at-least-once) and FIFO (per-session group,
 *     the head is retried until it is acked).
 */
import { createHash, randomUUID } from "node:crypto";

export type Q = (sql: string, params?: unknown[]) => Promise<any[]>;
export interface Exec { q: Q; tx<T>(fn: (q: Q) => Promise<T>): Promise<T> }

// ---- frame ----
export const HEADER_LEN = 37;
const uuidBytes = (id: string) => Buffer.from(id.replace(/-/g, ""), "hex");
const bytesUuid = (b: Buffer) => { const h = b.toString("hex"); return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`; };
export const sha256 = (b: Uint8Array) => createHash("sha256").update(b).digest("hex");

export function frame(intentId: string, keySeq: number, payload: Uint8Array): Buffer {
  const h = Buffer.alloc(HEADER_LEN);
  h.write("T139", 0, "ascii"); h.writeUInt8(1, 4); uuidBytes(intentId).copy(h, 5);
  h.writeBigUInt64BE(BigInt(keySeq), 21); h.writeBigUInt64BE(BigInt(payload.length), 29);
  return Buffer.concat([h, Buffer.from(payload)]);
}
export interface Observed { length: number; sha256: string; intent_id: string; key_seq: number }
/** Parse a GET body; null when the header is not a known frame (the authority then treats it as a mismatch). */
export function parseFrame(b: Uint8Array | undefined): Observed | null {
  if (!b || b.length < HEADER_LEN) return null;
  const buf = Buffer.from(b);
  if (buf.toString("ascii", 0, 4) !== "T139" || buf.readUInt8(4) !== 1) return null;
  const payloadLength = Number(buf.readBigUInt64BE(29));
  if (buf.length !== HEADER_LEN + payloadLength) return null;
  return { length: buf.length, sha256: sha256(buf), intent_id: bytesUuid(buf.subarray(5, 21)), key_seq: Number(buf.readBigUInt64BE(21)) };
}

// ---- create-only store ----
export type PutMode = "ok" | "ambiguous_committed" | "ambiguous_lost" | "reject";
export class Ambiguous extends Error { constructor() { super("ambiguous: connection reset after send"); } }
export class Rejected extends Error { constructor() { super("rejected: 403"); } }
export class FakeStore {
  readonly objects = new Map<string, Buffer>();
  readonly inFlight = new Map<string, Buffer>();
  readonly log: string[] = [];
  async putCreateOnly(key: string, body: Buffer, mode: PutMode = "ok"): Promise<{ created: boolean }> {
    this.log.push(`put ${key} ${mode}`);
    if (mode === "reject") throw new Rejected();
    if (mode === "ambiguous_lost") { this.inFlight.set(key, body); throw new Ambiguous(); }
    const created = !this.objects.has(key);
    if (created) this.objects.set(key, body);
    if (mode === "ambiguous_committed") throw new Ambiguous();
    return { created };
  }
  /** A delayed request that was accepted earlier commits now (create-only: it never overwrites). */
  land(key: string): boolean {
    const b = this.inFlight.get(key); this.inFlight.delete(key);
    if (!b || this.objects.has(key)) return false;
    this.objects.set(key, b); return true;
  }
  async get(key: string): Promise<Buffer | undefined> { this.log.push(`get ${key}`); return this.objects.get(key); }
}

// ---- writer ----
export interface WriteOpts { session: string; key: string; payload?: string; incarnation?: number; mode?: PutMode; lease?: string; intentId?: string;
  /** called after allocate+pin committed and before the PUT (a pause point for interleavings) */
  beforePut?: (w: Allocated) => Promise<void>;
  /** called after the PUT and GET-verify, before the completion CAS */
  beforeComplete?: (w: Allocated) => Promise<void> }
export interface Allocated { intentId: string; keySeq: number; objectKey: string; opId: string; body: Buffer; incarnation: number; key: string; session: string }
export interface WriteResult extends Allocated { result: string; observed: Observed | null }

export async function allocateWrite(db: Exec, o: WriteOpts): Promise<Allocated> {
  const intentId = o.intentId ?? randomUUID(), incarnation = o.incarnation ?? 1;
  const opId = randomUUID();
  return db.tx(async (q) => {
    const [{ r }] = await q("SELECT sessions.t139tp_allocate($1,$2,$3,'write',$4,$5::interval) r", [intentId, o.session, o.key, incarnation, o.lease ?? "60 seconds"]);
    const body = frame(intentId, Number(r.key_seq), Buffer.from(o.payload ?? `payload of ${o.key}`));
    await q("SELECT sessions.t139tp_pin($1,$2,$3)", [intentId, body.length, sha256(body)]);
    await q("SELECT sessions.t139tp_issue_op($1,$2,'put','30 seconds'::interval)", [opId, intentId]);
    return { intentId, keySeq: Number(r.key_seq), objectKey: r.object_key as string, opId, body, incarnation, key: o.key, session: o.session };
  });
}

/** PUT, then verify by GET (5.3), then the completion CAS (5.2). An ambiguous outcome whose GET finds nothing is unresolved (5.4). */
export async function putAndComplete(db: Exec, store: FakeStore, a: Allocated, o: Pick<WriteOpts, "mode" | "beforeComplete"> = {}): Promise<WriteResult> {
  let receipt: "committed" | "rejected" | null = null;
  try { await store.putCreateOnly(a.objectKey, a.body, o.mode ?? "ok"); receipt = "committed"; }
  catch (e) {
    if (e instanceof Rejected) receipt = "rejected";
    else if (!(e instanceof Ambiguous)) throw e;
  }
  if (receipt) await db.q("SELECT sessions.t139tp_record_receipt($1,$2,$3::jsonb)", [a.opId, receipt, JSON.stringify({ via: "response" })]);
  if (receipt === "rejected") {
    const [{ r }] = await db.q("SELECT sessions.t139tp_abort($1,'writer',false,'0'::interval,'put_rejected') r", [a.intentId]);
    return { ...a, result: r, observed: null };
  }
  return verifyAndComplete(db, store, a, receipt === null, o.beforeComplete);
}

export async function verifyAndComplete(db: Exec, store: FakeStore, a: Allocated, ambiguous: boolean, beforeComplete?: (w: Allocated) => Promise<void>): Promise<WriteResult> {
  const got = await store.get(a.objectKey);
  if (got === undefined) {
    const [{ r }] = await db.q("SELECT sessions.t139tp_mark_unresolved($1) r", [a.intentId]);
    return { ...a, result: r, observed: null };
  }
  if (ambiguous) await db.q("SELECT sessions.t139tp_observe_present($1)", [a.opId]);
  const observed = parseFrame(got);
  if (observed && observed.intent_id !== a.intentId)
    await db.q("SELECT sessions.t139tp_alert($1,'foreign_intent_at_key',$2::jsonb)", [a.intentId, JSON.stringify({ found: observed.intent_id, key: a.objectKey })]);
  await beforeComplete?.(a);
  const [{ r }] = await db.q("SELECT sessions.t139tp_complete($1,$2,$3,$4,$5::jsonb) r",
    [a.intentId, a.keySeq, a.incarnation, a.key, observed ? JSON.stringify(observed) : JSON.stringify({ length: -1 })]);
  return { ...a, result: r, observed };
}

export async function write(db: Exec, store: FakeStore, o: WriteOpts): Promise<WriteResult> {
  const a = await allocateWrite(db, o);
  await o.beforePut?.(a);
  return putAndComplete(db, store, a, o);
}

export async function tombstone(db: Exec, session: string, key: string, incarnation = 1): Promise<{ intentId: string; keySeq: number; result: string }> {
  const intentId = randomUUID();
  const [{ r }] = await db.q("SELECT sessions.t139tp_allocate($1,$2,$3,'delete',$4,'60 seconds'::interval) r", [intentId, session, key, incarnation]);
  const [{ c }] = await db.q("SELECT sessions.t139tp_complete($1,$2,$3,$4,NULL) c", [intentId, Number(r.key_seq), incarnation, key]);
  return { intentId, keySeq: Number(r.key_seq), result: c };
}

// ---- delivery models ----
export const ACK = new Set(["activated", "current", "displaced", "fenced"]);
export const isAck = (r: string) => ACK.has(r) || r.startsWith("dropped:");
export const activate = async (db: Exec, intentId: string) => (await db.q("SELECT sessions.t139tp_activate($1) r", [intentId]))[0].r as string;

/** STANDARD: deliveries in the given order (duplicates allowed); a retryable result is redelivered at the END. */
export async function deliverStandard(db: Exec, deliveries: string[], maxRounds = 4): Promise<Array<{ intent: string; result: string }>> {
  const log: Array<{ intent: string; result: string }> = [];
  let queue = [...deliveries];
  for (let round = 0; round < maxRounds && queue.length; round++) {
    const retry: string[] = [];
    for (const id of queue) { const r = await activate(db, id); log.push({ intent: id, result: r }); if (!isAck(r)) retry.push(id); }
    queue = retry;
  }
  return log;
}

/** FIFO: one message group per session; the head is retried (the group blocks) until it is acked. Stops after maxTries on a stuck head. */
export async function deliverFifo(db: Exec, group: string[], maxTries = 3, between?: (tries: number, head: string) => Promise<void>): Promise<{ log: Array<{ intent: string; result: string }>; stuck: string | null }> {
  const log: Array<{ intent: string; result: string }> = [];
  const q = [...group];
  while (q.length) {
    let tries = 0, r = "";
    for (;;) {
      r = await activate(db, q[0]); log.push({ intent: q[0], result: r }); tries++;
      if (isAck(r)) break;
      if (tries >= maxTries) return { log, stuck: q[0] };
      await between?.(tries, q[0]);
    }
    q.shift();
  }
  return { log, stuck: null };
}

export const pointer = async (db: Exec, key: string) =>
  (await db.q("SELECT intent_id::text, key_seq::int, deleted FROM sessions.t139tp_pointer WHERE logical_key=$1", [key]))[0] ?? null;
export const intentState = async (db: Exec, id: string) =>
  (await db.q("SELECT state, reason FROM sessions.t139tp_intents WHERE intent_id=$1", [id]))[0] as { state: string; reason: string | null };
export const drainStatus = async (db: Exec, session: string) =>
  (await db.q("SELECT sessions.t139tp_drain_status($1) s", [session]))[0].s as { fenced: boolean; nonterminal: number; unresolved_ops: string[]; physical_claim: string };
