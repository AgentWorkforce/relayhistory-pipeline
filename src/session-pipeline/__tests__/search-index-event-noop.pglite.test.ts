/**
 * Event-scoped no-op detection on the hosted queue. A redelivery whose pointer reads are all unchanged and
 * physically match every live canonical sibling may use alreadyCurrent before any raw/index read. The ETag
 * proof prevents the revision fence from hiding a same-key/same-revision object replacement.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { computeContentSha256, objectKey, readAll, type ManifestV1 } from "../../shared/vendor.ts";
import { pointerReadsAreCurrent, processBatch } from "../consumer.ts";
import { SCOPE, exportStreamScope, generate, type ExportedScope } from "../../session-read-api/__tests__/stream-fixture.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { hostedRig } from "./search-index-hosted-harness.ts";

const cleanup: Array<() => Promise<unknown>> = [];
const TINY = { maxScopeBytes: 1, maxScopeEvents: 1 };
const UNLIMITED = { maxReadBytes: 1 << 30, maxReadEvents: 1 << 24 };
afterEach(async () => {
  for (const dispose of cleanup.splice(0).reverse()) await dispose();
});
beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

let x: ExportedScope;
beforeAll(async () => {
  x = await exportStreamScope(generate(31), 1200);
}, 120_000);
afterAll(() => x?.dispose());

const enc = new TextEncoder();
const dec = new TextDecoder();
const readBytes = async (key: string) => readAll(await x.store.get(objectKey(key as never)));
const etagOf = async (key: string) => (await x.store.head(objectKey(key as never)))!.version.eTag!.replace(/^"|"$/g, "");

/** Replace A with B at the same key and revision, but with one raw chunk removed. */
async function replaceSameRevision(key: string): Promise<void> {
  const original = await readBytes(key);
  cleanup.push(() => x.store.put(objectKey(key as never), original, { contentType: "application/json" }));
  const a = JSON.parse(dec.decode(original)) as ManifestV1;
  expect(a.raw.chunks.length).toBeGreaterThan(1);
  const chunks = a.raw.chunks.slice(0, -1);
  const last = chunks.at(-1)!;
  const b = {
    ...a,
    raw: {
      ...a.raw,
      chunks,
      chunk_count: chunks.length,
      raw_bytes: chunks.reduce((sum, chunk) => sum + chunk.bytes, 0),
      stored_bytes: chunks.reduce((sum, chunk) => sum + chunk.stored_bytes, 0),
      content_sha256: await computeContentSha256(chunks),
      next_offset: last.start_offset + last.bytes,
    },
  } as ManifestV1;
  await x.store.put(objectKey(key as never), enc.encode(JSON.stringify(b)), { contentType: "application/json" });
}

describe("event-scoped no-op detection", () => {
  test("an unchanged current scope skips every raw and ClickHouse read without the deployment flag", async () => {
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    const before = r.fake.dump();
    r.fake.calls.length = 0;
    const rawReads = r.reads.count;

    expect((await r.tick({})).batchItemFailures).toEqual([]);
    expect(r.fake.calls).toEqual([]);
    expect(r.reads.count).toBe(rawReads);
    expect(r.fake.dump()).toEqual(before);
  }, 120_000);

  test("an unchanged large scope skips before an already-spent stream deadline", async () => {
    const r = await hostedRig(x, cleanup);
    const streamed = { limits: TINY, stream: UNLIMITED };
    expect((await r.tick(streamed)).batchItemFailures).toEqual([]);
    r.fake.calls.length = 0;
    const rawReads = r.reads.count;

    expect((await r.tick({ ...streamed, streamDeadline: { at: 0 } })).batchItemFailures).toEqual([]);
    expect(r.fake.calls).toEqual([]);
    expect(r.reads.count).toBe(rawReads);
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("a same-key/same-revision replacement is not skipped and is fully indexed before ACK", async () => {
    const key = x.keys[1]!;
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    const indexedA = r.fake.dump();
    const aEtag = await etagOf(key);

    await replaceSameRevision(key);
    expect(await etagOf(key)).not.toBe(aEtag);
    const fresh = await hostedRig(x, cleanup);
    expect((await fresh.tick({})).batchItemFailures).toEqual([]);
    const indexedB = fresh.fake.dump();
    expect(indexedB).not.toEqual(indexedA);

    // The revision fence leaves the pointer row at A. Physical proof sees the fresh B ETag and forces a pass.
    const stored = (await r.db.pg.query<{ manifest_etag: string | null }>(
      "SELECT manifest_etag FROM sessions.session_index WHERE manifest_key=$1", [key],
    )).rows[0];
    expect(stored?.manifest_etag?.replace(/^"|"$/g, "")).toBe(aEtag);
    r.fake.calls.length = 0;
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBeGreaterThan(0);
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("the explicit skip flag is also disarmed when the physical proof fails", async () => {
    const key = x.keys[1]!;
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    await replaceSameRevision(key);
    r.fake.calls.length = 0;

    expect((await r.tick({ skipCurrent: true })).batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBeGreaterThan(0);
  }, 120_000);
});

describe("pointerReadsAreCurrent", () => {
  async function rows() {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    const got = (await r.db.pg.query<{ manifest_key: string; manifest_etag: string }>(
      "SELECT manifest_key,manifest_etag FROM sessions.session_index WHERE deleted_at IS NULL ORDER BY manifest_key",
    )).rows;
    const db = { query: (sql: string, params?: unknown[]) => r.db.pg.query(sql, params) } as never;
    return { r, got, db };
  }

  test("requires an unchanged fresh ETag for every live canonical sibling", async () => {
    const { r, got, db } = await rows();
    const current = got.map((row) => ({ key: row.manifest_key, etag: row.manifest_etag, unchanged: true }));
    expect(got.length).toBeGreaterThan(1);
    expect(await pointerReadsAreCurrent(db, SCOPE, current)).toBe(true);
    expect(await pointerReadsAreCurrent(db, SCOPE, current.slice(1))).toBe(false);
    expect(await pointerReadsAreCurrent(db, SCOPE, current.map((read, i) => i ? read : { ...read, unchanged: false }))).toBe(false);
    expect(await pointerReadsAreCurrent(db, SCOPE, current.map((read, i) => i ? read : { ...read, etag: "different" }))).toBe(false);
    await r.db.pg.query("UPDATE sessions.session_index SET canonical_session_id='ambiguous' WHERE manifest_key=$1", [got[0]!.manifest_key]);
    expect(await pointerReadsAreCurrent(db, SCOPE, current)).toBe(false);
  }, 120_000);

  test("a single-sibling event cannot prove a multi-sibling scope and therefore runs search", async () => {
    const { r } = await rows();
    r.fake.calls.length = 0;
    expect((await processBatch(r.messages.slice(0, 1), r.consumer({ skipCurrent: true }))).batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBeGreaterThan(0);
  }, 120_000);
});
