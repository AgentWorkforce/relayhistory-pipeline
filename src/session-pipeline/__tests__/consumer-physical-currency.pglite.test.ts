/**
 * Skip-current PHYSICAL CURRENCY, reconciled with the deployed d97284b2 rule (Pipeline request 252657019347927040, SF
 * verification 252656963924508672). Proof requires that EVERY live session_index row of the scope, whether by session_id
 * or by canonical_session_id, names a key this batch's pointer stage read and stores exactly that read's ETag; conflicting
 * reads of one key refuse. Both queues call the same predicate: the standard queue (processBatch with skip-current on) and
 * FIFO (dispatchSqsBatch), including the ordered superseded-only skip.
 *
 * Real code: the consumer, the pointer stage, indexSearchScope (the legacy ClickHouse binding over
 * search-index-hosted-harness.ts) and pointerRowsAreLive. Synthetic, secret-free data only.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { computeContentSha256, objectKey, readAll, type ManifestV1 } from "../../shared/vendor.ts";
import { indexSearchScope } from "../search-index.ts";
import { pointerRowsAreLive, processBatch } from "../consumer.ts";
import { dispatchSqsBatch, type RevisionWiring, type SqsRecord } from "../revision-dispatch.ts";
import { revisionMessage, type RevisionEvent } from "../revision-events.ts";
import { SCOPE, exportStreamScope, generate, type ExportedScope } from "../../session-read-api/__tests__/stream-fixture.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { hostedRig } from "./search-index-hosted-harness.ts";

const ARN = "arn:aws:sqs:us-east-1:000000000000:synthetic-revisions.fifo";
const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanup.splice(0).reverse()) await c(); });
beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

let x: ExportedScope;
beforeAll(async () => { x = await exportStreamScope(generate(31), 1200); }, 120_000);
afterAll(() => x?.dispose());

const wiring: RevisionWiring = {
  config: { queueUrl: "https://sqs.us-east-1.amazonaws.com/000000000000/synthetic-revisions.fifo", mode: "direct", busyRetrySeconds: 5 },
  sender: async () => ({ failed: [] }), changeVisibility: async () => {}, now: () => Date.now(),
};
const enc = new TextEncoder(), dec = new TextDecoder();
const etagOf = async (key: string) => (await x.store.head(objectKey(key as never)))!.version.eTag!.replace(/^"|"$/g, "");
const readManifest = async (key: string) => JSON.parse(dec.decode(await readAll(await x.store.get(objectKey(key as never))))) as ManifestV1;
let n = 0;
function record(event: RevisionEvent): SqsRecord {
  const m = revisionMessage(event)!;
  n += 1;
  return { messageId: `p${n}`, receiptHandle: `rh${n}`, body: m.MessageBody, eventSourceARN: ARN,
    attributes: { MessageGroupId: m.MessageGroupId, MessageDeduplicationId: m.MessageDeduplicationId, SentTimestamp: String(Date.now()), ApproximateReceiveCount: "1" } };
}
const fifoEvent = async (key: string, etag?: string): Promise<RevisionEvent> =>
  ({ key, etag: etag ?? await etagOf(key), revision: (await readManifest(key)).revision, committedAt: new Date().toISOString(), source: "writer" });

/** B replaces A at `key` (same revision, last chunk dropped, new ETag); A is restored after the test. */
async function replaceSameRevision(key: string): Promise<void> {
  const original = await readAll(await x.store.get(objectKey(key as never)));
  cleanup.push(() => x.store.put(objectKey(key as never), original, { contentType: "application/json" }));
  const a = JSON.parse(dec.decode(original)) as ManifestV1;
  const chunks = a.raw.chunks.slice(0, -1);
  const last = chunks[chunks.length - 1]!;
  const b = { ...a, raw: { ...a.raw, chunks, chunk_count: chunks.length, raw_bytes: chunks.reduce((s, c) => s + c.bytes, 0),
    stored_bytes: chunks.reduce((s, c) => s + c.stored_bytes, 0), content_sha256: await computeContentSha256(chunks), next_offset: last.start_offset + last.bytes } } as ManifestV1;
  await x.store.put(objectKey(key as never), enc.encode(JSON.stringify(b)), { contentType: "application/json" });
}

/** A complete pass indexed A everywhere; then the SIBLING key[1] is replaced by B (its notification lost); and B's from-scratch index. */
async function lostSiblingB() {
  const r = await hostedRig(x, cleanup);
  await r.tick({});
  expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
  const indexedA = r.fake.dump();
  await replaceSameRevision(x.keys[1]!);
  const fresh = await hostedRig(x, cleanup);
  await fresh.tick({});
  expect((await indexSearchScope(SCOPE, fresh.search())).complete).toBe(true);
  const indexedB = fresh.fake.dump();
  expect(indexedB).not.toEqual(indexedA);
  return { r, indexedA, indexedB };
}

type Rig = Awaited<ReturnType<typeof hostedRig>>;
const db = (r: Rig) => ({ query: (sql: string, params?: unknown[]) => r.db.pg.query(sql, params) }) as never;
const liveRows = async (r: Rig) => (await r.db.pg.query<{ manifest_key: string; manifest_etag: string }>(
  "SELECT manifest_key, manifest_etag FROM sessions.session_index WHERE deleted_at IS NULL ORDER BY manifest_key")).rows;
/** A canonical-linked live row (another session_id whose canonical_session_id is the scope's) naming key[1] at `etag`. */
async function addCanonicalLinked(r: Rig, etag: string) {
  await r.db.pg.query(
    `INSERT INTO sessions.session_index SELECT * FROM jsonb_populate_record(NULL::sessions.session_index,
       (SELECT to_jsonb(s) || jsonb_build_object('session_id', 'sess_linked_t126', 'canonical_session_id', $1::text, 'manifest_etag', $3::text)
          FROM sessions.session_index s WHERE s.manifest_key = $2 AND s.deleted_at IS NULL))`,
    [SCOPE.sessionId, x.keys[1]!, etag]);
  const linked = (await r.db.pg.query("SELECT 1 FROM sessions.session_index WHERE session_id='sess_linked_t126' AND canonical_session_id=$1 AND deleted_at IS NULL", [SCOPE.sessionId])).rows;
  expect(linked).toHaveLength(1);
}

describe("pointerRowsAreLive (the predicate both queues call)", () => {
  test("positive control: every live row read with its own stored ETag is proof", async () => {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    const got = await liveRows(r);
    expect(got.length).toBeGreaterThan(1);
    expect(await pointerRowsAreLive(db(r), SCOPE, got.map((g) => ({ key: g.manifest_key, etag: g.manifest_etag, deleted: false })))).toBe(true);
  }, 120_000);

  test("an UNREAD live sibling row, an unread CANONICAL-LINKED row, CONFLICTING ETags for one key, or a read key with no live row: no proof", async () => {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    const got = await liveRows(r);
    const all = got.map((g) => ({ key: g.manifest_key, etag: g.manifest_etag, deleted: false }));
    expect(await pointerRowsAreLive(db(r), SCOPE, all.slice(1))).toBe(false);
    expect(await pointerRowsAreLive(db(r), SCOPE, [...all, { ...all[0]!, etag: "0123456789abcdef" }])).toBe(false);
    expect(await pointerRowsAreLive(db(r), SCOPE, [{ ...all[0]!, etag: "0123456789abcdef" }, ...all])).toBe(false);
    expect(await pointerRowsAreLive(db(r), SCOPE, [...all, { key: "96bulls/never/read.json", etag: "abc", deleted: false }])).toBe(false);
    await addCanonicalLinked(r, "0123456789abcdef");
    expect(await pointerRowsAreLive(db(r), SCOPE, all)).toBe(false);
  }, 120_000);

  test("a canonical-linked row that names a key read in the batch with THAT read's ETag is proof (positive control)", async () => {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    const got = await liveRows(r);
    const all = got.map((g) => ({ key: g.manifest_key, etag: g.manifest_etag, deleted: false }));
    await addCanonicalLinked(r, got.find((g) => g.manifest_key === x.keys[1])!.manifest_etag);
    expect(await pointerRowsAreLive(db(r), SCOPE, all)).toBe(true);
  }, 120_000);
});

describe("end to end, skip-current on: an unread sibling whose replacement B was lost", () => {
  test("STANDARD (processBatch): only key[0]'s event arrives; the unread sibling key[1] forbids skip-current, so the pass runs and indexes B", async () => {
    const { r, indexedB } = await lostSiblingB();
    const res = await processBatch([r.messages[0]!], r.consumer({ skipCurrent: true }));
    expect(res.batchItemFailures).toEqual([]);
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("FIFO (dispatchSqsBatch): only key[0]'s live revision event arrives; the pass runs with skip-current off and indexes B", async () => {
    const { r, indexedB } = await lostSiblingB();
    const res = await dispatchSqsBatch([record(await fifoEvent(x.keys[0]!))], r.consumer({ skipCurrent: true }), wiring);
    expect(res).toEqual({ batchItemFailures: [] });
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("FIFO ORDERED SUPERSEDED-ONLY: key[0]'s event is a superseded revision (its write is not live, the pointer unchanged); the unread sibling forbids the outer skip, so the pass runs and indexes B", async () => {
    const { r, indexedB } = await lostSiblingB();
    const res = await dispatchSqsBatch([record(await fifoEvent(x.keys[0]!, "00000000000000000000000000000000"))], r.consumer({ skipCurrent: true }), wiring);
    expect(res).toEqual({ batchItemFailures: [] });
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("FIFO ORDERED SUPERSEDED-ONLY, positive control: nothing replaced and every key's superseded event in the batch; physically current, so the outer skip holds (no ClickHouse call)", async () => {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
    const before = r.fake.dump();
    r.fake.calls.length = 0;
    const records = await Promise.all(x.keys.map(async (k) => record(await fifoEvent(k, "00000000000000000000000000000000"))));
    const res = await dispatchSqsBatch(records, r.consumer({ skipCurrent: true }), wiring);
    expect(res).toEqual({ batchItemFailures: [] });
    expect(r.fake.calls.length).toBe(0);
    expect(r.fake.dump()).toEqual(before);
  }, 120_000);
});

describe("end to end, skip-current on: an unread canonical-linked row", () => {
  for (const path of ["standard", "fifo"] as const) {
    test(`${path.toUpperCase()}: every scope key read and current, but a canonical-linked row names another object: the pass RUNS (skip-current refused)`, async () => {
      const r = await hostedRig(x, cleanup);
      await r.tick({});
      expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
      await addCanonicalLinked(r, "0123456789abcdef");
      r.fake.calls.length = 0;
      const res = path === "standard" ? await r.tick({ skipCurrent: true })
        : await dispatchSqsBatch(await Promise.all(x.keys.map(async (k) => record(await fifoEvent(k)))), r.consumer({ skipCurrent: true }), wiring);
      expect(res).toEqual({ batchItemFailures: [] });
      expect(r.fake.calls.length).toBeGreaterThan(0);
    }, 120_000);

    test(`${path.toUpperCase()} positive control: the canonical-linked row names the object read: skip-current holds (no ClickHouse call)`, async () => {
      const r = await hostedRig(x, cleanup);
      await r.tick({});
      expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
      await addCanonicalLinked(r, await etagOf(x.keys[1]!));
      r.fake.calls.length = 0;
      const res = path === "standard" ? await r.tick({ skipCurrent: true })
        : await dispatchSqsBatch(await Promise.all(x.keys.map(async (k) => record(await fifoEvent(k)))), r.consumer({ skipCurrent: true }), wiring);
      expect(res).toEqual({ batchItemFailures: [] });
      expect(r.fake.calls.length).toBe(0);
    }, 120_000);
  }
});
