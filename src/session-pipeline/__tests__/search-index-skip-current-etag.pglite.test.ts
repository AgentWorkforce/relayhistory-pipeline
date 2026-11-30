/**
 * SEARCH_INDEX_SKIP_CURRENT_ENABLED on the STANDARD queue (processBatch via search-index-hosted-harness.ts, the legacy
 * ClickHouse binding): alreadyCurrent compares manifest keys and revision numbers only. After manifest A is replaced
 * by B at the same key and the SAME revision (B's notification lost; the revision fence keeps the pointer row at A),
 * a delayed A must not earn skip-current credit. The consumer keeps skip-current only when every live pointer row
 * stores the ETag of the object the pointer stage itself just read in this batch (the locked physical proof);
 * otherwise the pass indexes B before the ACK. Synthetic, secret-free data only.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { computeContentSha256, objectKey, readAll, type ManifestV1 } from "../../shared/vendor.ts";
import { alreadyCurrent, indexSearchScope, skipCurrentPhysicallyEligible, skipCurrentProbe } from "../search-index.ts";
import { processBatch } from "../consumer.ts";
import { SCOPE, exportStreamScope, generate, type ExportedScope } from "../../session-read-api/__tests__/stream-fixture.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { hostedRig } from "./search-index-hosted-harness.ts";

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const c of cleanup.splice(0).reverse()) await c();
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

/** Replace the manifest at `key` with B: the SAME revision, its last chunk dropped (different content, new ETag). A is restored after the test. */
async function replaceSameRevision(key: string): Promise<void> {
  const original = await readBytes(key);
  cleanup.push(() => x.store.put(objectKey(key as never), original, { contentType: "application/json" }));
  const a = JSON.parse(dec.decode(original)) as ManifestV1;
  expect(a.raw.chunks.length).toBeGreaterThan(1);
  const chunks = a.raw.chunks.slice(0, -1);
  const last = chunks[chunks.length - 1]!;
  const b = {
    ...a,
    raw: { ...a.raw, chunks, chunk_count: chunks.length, raw_bytes: chunks.reduce((s, c) => s + c.bytes, 0),
      stored_bytes: chunks.reduce((s, c) => s + c.stored_bytes, 0), content_sha256: await computeContentSha256(chunks),
      next_offset: last.start_offset + last.bytes },
  } as ManifestV1;
  await x.store.put(objectKey(key as never), enc.encode(JSON.stringify(b)), { contentType: "application/json" });
}

/** A rig whose scope a complete pass (flag off) indexed, then B replaces A at `key` (same revision), and what B alone indexes from scratch. */
async function lostB(key: string) {
  const r = await hostedRig(x, cleanup);
  await r.tick({});
  expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
  const indexedA = r.fake.dump();
  const aEtag = await etagOf(key);
  await replaceSameRevision(key);
  expect(await etagOf(key)).not.toBe(aEtag);
  const fresh = await hostedRig(x, cleanup);
  await fresh.tick({});
  expect((await indexSearchScope(SCOPE, fresh.search())).complete).toBe(true);
  const indexedB = fresh.fake.dump();
  expect(indexedB).not.toEqual(indexedA);
  return { r, indexedA, indexedB, aEtag };
}

describe("skip-current physical currency on the standard queue (same-key, same-revision replacement)", () => {
  test("lost B, delayed A, skip-current ON: the pass runs and the index holds EXACTLY B's projection when processBatch acks", async () => {
    const key = x.keys[1]!;
    const { r, indexedB, aEtag } = await lostB(key);
    // The revision fence kept the pointer row at A (same revision): the stored ETag still names A.
    const stored = (await r.db.pg.query<{ manifest_etag: string | null }>("SELECT manifest_etag FROM sessions.session_index WHERE manifest_key = $1", [key])).rows[0];
    expect(stored?.manifest_etag?.replace(/^"|"$/g, "")).toBe(aEtag);
    // The delayed A notification, through processBatch (standard queue), skip-current ON.
    const res = await r.tick({ skipCurrent: true });
    expect(res.batchItemFailures).toEqual([]);
    // Right after the ack: the search output is exactly what B alone indexes (no later pass needed).
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("the delayed A is a real S3 notification CARRYING A's ETag: the proof uses the pointer stage's fresh read (B), not the event (A), so B is indexed", async () => {
    // Every key's ObjectCreated notification with its live ETag, except key[1]: its delayed notification is A's own,
    // carrying A's ETag, which equals the stale pointer row. An event-sourced ETag would "prove" A current and skip.
    const key = x.keys[1]!;
    const etags = new Map<string, string>();
    for (const k of x.keys) etags.set(k, await etagOf(k));
    const { r, indexedB, aEtag } = await lostB(key);
    etags.set(key, aEtag);
    const records = x.keys.map((k, n) => ({
      messageId: `s3-${n}`,
      body: JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", eventTime: "2026-11-28T00:00:00.000Z",
        s3: { object: { key: encodeURIComponent(k), size: 1, eTag: `"${etags.get(k)}"`, sequencer: `0A${n}` } } }] }),
    }));
    const res = await processBatch(records, r.consumer({ skipCurrent: true }));
    expect(res.batchItemFailures).toEqual([]);
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("control, flag OFF: the same delayed A also indexes B (skip-current on is now no worse than off)", async () => {
    const { r, indexedB } = await lostB(x.keys[1]!);
    const res = await r.tick({});
    expect(res.batchItemFailures).toEqual([]);
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("control, physically current (A still live): a delayed A is still skipped by skip-current, no ClickHouse call", async () => {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
    const before = r.fake.dump();
    r.fake.calls.length = 0;
    const res = await r.tick({ skipCurrent: true });
    expect(res.batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBe(0);
    expect(r.fake.dump()).toEqual(before);
  }, 120_000);

  test("the physical ETag proof and logical skip decision run after both locks in the same transaction", async () => {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
    const from = r.sql.length;
    expect((await r.tick({ skipCurrent: true })).batchItemFailures).toEqual([]);
    const sql = r.sql.slice(from).map((call) => String(call.sql));
    const locks = sql.flatMap((text, index) => text.includes("pg_try_advisory_xact_lock") ? [index] : []);
    const physical = sql.findIndex((text) => text.includes("SELECT manifest_key,manifest_etag FROM sessions.session_index"));
    const logical = sql.findIndex((text) => text.includes("event_projection_ready") && text.includes("AS sources_equal"));
    expect(locks.length).toBeGreaterThanOrEqual(2);
    expect(physical).toBeGreaterThan(locks.at(-1)!);
    expect(logical).toBeGreaterThan(physical);
  }, 120_000);

  test("the locked would-skip probe equals the direct skip predicate across current and miss states", async () => {
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    const answers = () => r.transact(async (tx) => ({
      current: await alreadyCurrent(tx, SCOPE, { canonicalId: x.canonicalId }, x.keys.length),
      probe: await skipCurrentProbe(tx, SCOPE, { canonicalId: x.canonicalId }, x.keys.length),
    }));
    expect(await answers()).toEqual({ current: true, probe: { current: true } });

    await r.db.pg.query(
      "UPDATE sessions.session_directory SET event_projection_ready=false WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4",
      [SCOPE.orgId, SCOPE.workspaceId, SCOPE.harness, x.canonicalId],
    );
    expect(await answers()).toEqual({ current: false, probe: { current: false, miss: "not_ready" } });

    await r.db.pg.query(
      "UPDATE sessions.session_directory SET event_projection_ready=false,event_projection_sources='{}'::jsonb WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4",
      [SCOPE.orgId, SCOPE.workspaceId, SCOPE.harness, x.canonicalId],
    );
    expect(await answers()).toEqual({ current: false, probe: { current: false, miss: "sources_changed" } });

    await r.db.pg.query(
      "UPDATE sessions.session_directory SET event_projection_version=0 WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4",
      [SCOPE.orgId, SCOPE.workspaceId, SCOPE.harness, x.canonicalId],
    );
    expect(await answers()).toEqual({ current: false, probe: { current: false, miss: "projection_version" } });
  }, 120_000);
});

describe("skipCurrentPhysicallyEligible: only a fresh read of every live pointer row is proof", () => {
  async function rows() {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    const got = (await r.db.pg.query<{ manifest_key: string; manifest_etag: string }>(
      "SELECT manifest_key, manifest_etag FROM sessions.session_index WHERE deleted_at IS NULL ORDER BY manifest_key")).rows;
    return { r, got };
  }

  test("every live row read with its own stored ETag: proof", async () => {
    const { got } = await rows();
    expect(await skipCurrentPhysicallyEligible(got, got.map((g) => ({ key: g.manifest_key, etag: g.manifest_etag, deleted: false })))).toBe(true);
  }, 120_000);

  test("a key read WITHOUT an ETag (no fresh read evidence): no proof, the pass runs", async () => {
    const { got } = await rows();
    const live = got.map((g, i) => ({ key: g.manifest_key, ...(i === 0 ? {} : { etag: g.manifest_etag }), deleted: false }));
    expect(await skipCurrentPhysicallyEligible(got, live)).toBe(false);
  }, 120_000);

  test("a live sibling row this batch did NOT read: no proof", async () => {
    const { got } = await rows();
    expect(got.length).toBeGreaterThan(1);
    expect(await skipCurrentPhysicallyEligible(got, got.slice(1).map((g) => ({ key: g.manifest_key, etag: g.manifest_etag, deleted: false })))).toBe(false);
  }, 120_000);

  test("a delete in the batch, a different ETag, or nothing read: no proof", async () => {
    const { got } = await rows();
    const ok = got.map((g) => ({ key: g.manifest_key, etag: g.manifest_etag, deleted: false }));
    expect(await skipCurrentPhysicallyEligible(got, [...ok, { key: ok[0]!.key, deleted: true }])).toBe(false);
    expect(await skipCurrentPhysicallyEligible(got, ok.map((k, i) => (i === 0 ? { ...k, etag: "0123456789abcdef" } : k)))).toBe(false);
    expect(await skipCurrentPhysicallyEligible(got, [])).toBe(false);
  }, 120_000);
});
