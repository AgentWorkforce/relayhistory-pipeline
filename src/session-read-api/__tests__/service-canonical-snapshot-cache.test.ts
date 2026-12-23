/**
 * READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES / READ_API_CANONICAL_CHUNK_CACHE_BYTES / READ_API_CANONICAL_BUILD_DEADLINE_MS
 * (service-canonical.ts, canonical-snapshot-cache.ts): one canonical read per (identity, generation), shared by every
 * route, served only after the request's own pointer read, and a new generation fetching only its new chunks.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { sha256Hex } from "../../../packages/object-store/src/crypto.ts";
import { computeContentSha256, manifestKey, objectKey, rawChunkKey, type ChunkEntry, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { CANONICAL_BUILD_DEADLINE_MS_DEFAULT, canonicalCaches, serviceCanonicalDeps } from "../service-canonical.ts";
import { CanonicalReadError } from "../canonical.ts";

const BYTES = "must be a whole number of bytes (optional MiB or GiB suffix) in 1MiB..8GiB";

describe("canonicalCaches", () => {
  test("unset or empty: both caches off, the build deadline at its default", () => {
    expect(canonicalCaches({})).toEqual({ buildDeadlineMs: CANONICAL_BUILD_DEADLINE_MS_DEFAULT });
    expect(canonicalCaches({ READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES: "", READ_API_CANONICAL_CHUNK_CACHE_BYTES: "", READ_API_CANONICAL_BUILD_DEADLINE_MS: "" }))
      .toEqual({ buildDeadlineMs: 120_000 });
  });

  test("valid values", () => {
    expect(canonicalCaches({ READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES: "256MiB", READ_API_CANONICAL_CHUNK_CACHE_BYTES: "1GiB", READ_API_CANONICAL_BUILD_DEADLINE_MS: "3000" }))
      .toEqual({ snapshotBytes: 256 * 1024 * 1024, chunkBytes: 1024 * 1024 * 1024, buildDeadlineMs: 3000 });
    expect(canonicalCaches({ READ_API_CANONICAL_CHUNK_CACHE_BYTES: "1048576", READ_API_CANONICAL_BUILD_DEADLINE_MS: "300000" }))
      .toEqual({ chunkBytes: 1048576, buildDeadlineMs: 300_000 });
  });

  test.each(["0", "1048575", "9GiB", "8193MiB", "1e6", " 64MiB", "64MB", "abc", "-1"])("byte budget %j refuses startup without echoing it", (raw) => {
    for (const name of ["READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES", "READ_API_CANONICAL_CHUNK_CACHE_BYTES"])
      expect(() => canonicalCaches({ [name]: raw })).toThrow(`session read api: ${name} ${BYTES}`);
  });

  test.each(["2999", "300001", "1.5", "abc", " 3000"])("build deadline %j refuses startup", (raw) => {
    expect(() => canonicalCaches({ READ_API_CANONICAL_BUILD_DEADLINE_MS: raw }))
      .toThrow("session read api: READ_API_CANONICAL_BUILD_DEADLINE_MS must be a whole number of milliseconds in 3000..300000");
  });
});

const AT = "2026-11-01T10:00:00.000Z";
const location = { prefix: "96bulls/org_1", workspaceId: "ws_1", machineId: "srv_bb", harness: "claude", sessionId: "sess_1", startDate: "2026-11-01" };
const env = {
  LOCKER_BUCKET: "bucket",
  LOCKER_ENDPOINT: "http://127.0.0.1:9",
  LOCKER_REGION: "us-east-1",
  LOCKER_ACCESS_KEY_ID: "synthetic-access-key",
  LOCKER_SECRET_ACCESS_KEY: "synthetic-secret-key",
  PIPELINE_KEY_PREFIX: "96bulls",
  PIPELINE_ORG_FROM_PREFIX: "true",
};
const caches = { ...env, READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES: "64MiB", READ_API_CANONICAL_CHUNK_CACHE_BYTES: "64MiB" };
// Each route builds the identity in its own key order; the cache must treat them as one.
const events = { orgId: "org_1", workspaceId: "ws_1", sessionId: "sess_1", source: "claude" };
const turns = { orgId: "org_1", workspaceId: "ws_1", source: "claude", sessionId: "sess_1" };

describe("serviceCanonicalDeps with the shared snapshot and chunk caches", () => {
  let root: string, store: ObjectStore;
  let chunks: ChunkEntry[], offset: number, manifest: Record<string, any>, pointerRow: Record<string, unknown>;
  const CHUNKS = 12;

  async function addChunk(seq: number) {
    const record = { kind: "session_event", origin_id: "origin", record_id: `r${seq}`, revision: "1", operation: "upsert", received_at: AT,
      payload: { ts_ms: Date.parse(AT) + seq, text: `turn ${seq}`, role: "assistant", message_id: `msg-${seq}` } };
    const raw = new TextEncoder().encode(JSON.stringify(record) + "\n"), stored = new Uint8Array(zstdCompressSync(raw)), sha = await sha256Hex(raw);
    chunks.push({ seq, epoch: 0, start_offset: offset, bytes: raw.byteLength, stored_bytes: stored.byteLength, sha256: sha, sha256_8: sha.slice(0, 8),
      stored_sha256: await sha256Hex(stored), stored_raw_bytes: raw.byteLength, raw_sha256: sha, compression: "zstd", records: 1 });
    await store.put(rawChunkKey(location, seq, offset, sha, "ndjson"), stored, {});
    offset += raw.byteLength;
  }
  async function publish(revision: number) {
    manifest = {
      schema_v: 1, layout: "v1", trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18", revision, created_at: AT, updated_at: AT,
      session: { workspace_id: "ws_1", machine_id: "srv_bb", harness: "claude", session_id: "sess_1", started_at: AT },
      writer: { delivery_instance_id: "srv_bb", plugin_version: "test" },
      raw: { owner: "srv_bb", state: "open", updated_at: AT, format: "ndjson", compression: "zstd", chunk_count: chunks.length, raw_bytes: offset,
        stored_bytes: chunks.reduce((n, c) => n + c.stored_bytes, 0), content_sha256: await computeContentSha256(chunks), epoch: 0,
        epochs: [{ epoch: 0, opened_at: AT, reason: "initial", first_seq: 0, opened_by: "srv_bb" }], next_offset: offset, chunks: [...chunks],
        scrub: { ruleset: "relayhistory-scrub", version: 1 } },
      extensions: { "96bulls": { user_id: "user_1" } },
    };
    await store.put(objectKey(manifestKey(location)), new TextEncoder().encode(JSON.stringify(manifest)), {});
    pointerRow = { org_id: "org_1", workspace_id: "ws_1", harness: "claude", session_id: "sess_1", machine_id: "srv_bb", user_id: "user_1",
      storage_provider: "s3", bucket: "bucket", manifest_key: manifestKey(location), content_sha256: manifest.raw.content_sha256, raw_format: "ndjson", revision };
  }
  beforeAll(async () => { root = await mkdtemp(join(tmpdir(), "canonical-snapshot-cache-")); store = createFsStore({ root }); });
  beforeEach(async () => {
    await rm(join(root, "96bulls"), { recursive: true, force: true });
    chunks = []; offset = 0;
    for (let seq = 0; seq < CHUNKS; seq++) await addChunk(seq);
    await publish(1);
  });
  afterAll(async () => { await rm(root, { recursive: true, force: true }); });

  /** A path-style S3 endpoint over the fs store; chunk GETs are counted and take `delayMs`. */
  function endpoint(delayMs = 1) {
    const state = { chunks: 0 };
    const fetcher: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(input instanceof Request ? input.url : String(input));
      const key = url.pathname.split("/").slice(2).map(decodeURIComponent).join("/");
      if (key.endsWith(".zst")) { state.chunks++; await new Promise((r) => setTimeout(r, delayMs)); }
      init?.signal?.throwIfAborted();
      const object = await store.getObject(key as never).catch(() => undefined);
      if (!object) return new Response("<Error><Code>NoSuchKey</Code></Error>", { status: 404 });
      const body = new Uint8Array(await new Response(object.body).arrayBuffer());
      return new Response(body, { headers: { "content-length": String(body.byteLength), etag: '"e"', "last-modified": new Date(0).toUTCString() } });
    }) as typeof fetch;
    return { state, fetcher };
  }
  /** Pointer lookups as the tenant-bound read role answers them, per org; counted. */
  const lookups = { n: 0 };
  let rowsFor: (org: string) => Array<Record<string, unknown>> = () => [pointerRow];
  const run = (async (org: string, _ws: string, work: (q: unknown) => Promise<unknown>) => {
    lookups.n++;
    return work({ query: async () => ({ rows: rowsFor(org) }) });
  }) as never;
  beforeEach(() => { lookups.n = 0; rowsFor = () => [pointerRow]; });
  const signal = () => new AbortController().signal;
  const eventRows = (s: { rows: Array<{ table: string }> }) => s.rows.filter((r) => r.table === "convergence_events");

  test("unset: every route reads on its own, as before", async () => {
    const { state, fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps(env, run, fetcher))!;
    await Promise.all([deps.events.source(events, signal()), deps.turns.source(turns, signal()), deps.timing.source(turns, signal())]);
    expect(state.chunks).toBe(3 * CHUNKS);
  });

  test("set: concurrent routes share one read and later requests are served from it; rows and generation match an unshared read", async () => {
    const { state, fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps(caches, run, fetcher))!;
    const [a, b, c] = await Promise.all([deps.events.source(events, signal()), deps.turns.source(turns, signal()), deps.timing.source(turns, signal())]);
    expect(state.chunks).toBe(CHUNKS);
    expect(b).toBe(a);
    expect(c).toBe(a);
    expect(await deps.catalog.source(events, signal())).toBe(a);
    expect(state.chunks).toBe(CHUNKS);
    const plain = await (await serviceCanonicalDeps(env, run, endpoint().fetcher))!.events.source(events, signal());
    expect(a.rows).toEqual(plain.rows);
    expect(a.generation).toBe(plain.generation); // events cursors keep their generation
    expect(eventRows(a)).toHaveLength(CHUNKS);
  });

  test("every request still reads its own pointers first: a foreign or refused pointer set never reaches the cache", async () => {
    const { fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps(caches, run, fetcher))!;
    await deps.events.source(events, signal());
    const before = lookups.n;
    await deps.events.source(events, signal());
    expect(lookups.n).toBe(before + 1);
    // org_2's read role returns org_1's pointer row: refused as tenant_mismatch, never served org_1's snapshot.
    await expect(deps.events.source({ ...events, orgId: "org_2" }, signal())).rejects.toMatchObject({ reason: "tenant_mismatch" });
    // The pointer is gone (erasure, delete): no cached content, the read answers absent.
    rowsFor = () => [];
    expect((await deps.events.source(events, signal())).exists).toBe(false);
    // A pointer whose digest no longer matches the cached generation: a new read, which refuses.
    rowsFor = () => [{ ...pointerRow, content_sha256: "0".repeat(64) }];
    await expect(deps.events.source(events, signal())).rejects.toBeInstanceOf(CanonicalReadError);
  });

  test("a shared read that finds a newer generation than the request's pointers named refuses it (retry), then serves the retry", async () => {
    const { state, fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps(caches, run, fetcher))!;
    const older = { ...pointerRow };
    await addChunk(CHUNKS);
    await publish(2);
    // The request's own pointer read still sees revision 1; the read it starts sees revision 2.
    let calls = 0;
    rowsFor = () => (++calls === 1 ? [older] : [pointerRow]);
    await expect(deps.events.source(events, signal())).rejects.toMatchObject({ reason: "source_generation_changed" });
    state.chunks = 0;
    const retry = await deps.events.source(events, signal());
    expect(eventRows(retry)).toHaveLength(CHUNKS + 1);
    expect(state.chunks).toBe(0);
  });

  test("share-transcript never reads through the chunk cache: a warmed body does not stand in for a deleted object", async () => {
    const { fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps({ ...env, READ_API_CANONICAL_CHUNK_CACHE_BYTES: "64MiB" }, run, fetcher))!;
    await deps.events.source(events, signal());
    await store.delete(rawChunkKey(location, 5, chunks[5]!.start_offset, chunks[5]!.sha256, "ndjson"));
    // An ordinary read is served the kept bodies...
    expect(eventRows(await deps.events.source(events, signal()))).toHaveLength(CHUNKS);
    // ...share-transcript reads every object itself, and refuses.
    const proof = { pointers: () => {}, parts: () => {} };
    await expect(deps.share.source(events, proof as never, signal())).rejects.toMatchObject({ code: "chunk_missing" });
  });

  test("with READER_MAX_RULESET set every chunk object is fetched and its metadata checked on every read (no chunk cache)", async () => {
    const { state, fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps({ ...env, READER_MAX_RULESET: "10", READ_API_CANONICAL_CHUNK_CACHE_BYTES: "64MiB" }, run, fetcher))!;
    await deps.events.source(events, signal());
    await deps.events.source(events, signal());
    expect(state.chunks).toBe(2 * CHUNKS);
  });

  test("a request that gives up at its deadline does not stop the shared read: the retry is served from it", async () => {
    const { state, fetcher } = endpoint(5);
    const deps = (await serviceCanonicalDeps(caches, run, fetcher))!;
    const first = new AbortController();
    const pending = deps.events.source(events, first.signal);
    setTimeout(() => first.abort(new Error("request deadline")), 15);
    await expect(pending).rejects.toThrow("request deadline");
    const retry = await deps.events.source(events, signal());
    expect(eventRows(retry)).toHaveLength(CHUNKS);
    expect(state.chunks).toBe(CHUNKS);
  });

  test("the shared read ends at READ_API_CANONICAL_BUILD_DEADLINE_MS, and a failed read is not kept", async () => {
    const { fetcher } = endpoint(400);
    const deps = (await serviceCanonicalDeps({ ...caches, READ_API_CANONICAL_BUILD_DEADLINE_MS: "3000", READ_API_CANONICAL_FETCH_CONCURRENCY: "1" }, run, fetcher))!;
    const started = Date.now();
    await expect(deps.events.source(events, signal())).rejects.toBeDefined();
    expect(Date.now() - started).toBeLessThan(4500);
  }, 10_000);

  test("a live session's next upload fetches only its new chunk; the older generation is dropped", async () => {
    const { state, fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps(caches, run, fetcher))!;
    const first = await deps.events.source(events, signal());
    await addChunk(CHUNKS);
    await publish(2);
    const second = await deps.turns.source(turns, signal());
    expect(second.generation).not.toBe(first.generation);
    expect(eventRows(second)).toHaveLength(CHUNKS + 1);
    expect(state.chunks).toBe(CHUNKS + 1);
  });

  test("a chunk body that fails its digest is never kept: once the object is right again it is fetched and read", async () => {
    const { state, fetcher } = endpoint();
    const deps = (await serviceCanonicalDeps({ ...env, READ_API_CANONICAL_CHUNK_CACHE_BYTES: "64MiB" }, run, fetcher))!;
    const victim = rawChunkKey(location, 3, chunks[3]!.start_offset, chunks[3]!.sha256, "ndjson");
    const good = new Uint8Array(await new Response((await store.getObject(victim)).body).arrayBuffer());
    const bad = good.slice(); bad[bad.length - 1] ^= 0xff;
    await store.put(victim, bad, {});
    await expect(deps.events.source(events, signal())).rejects.toBeInstanceOf(CanonicalReadError);
    await store.put(victim, good, {});
    state.chunks = 0;
    expect(eventRows(await deps.events.source(events, signal()))).toHaveLength(CHUNKS);
    // Chunks 0..2 were kept by the refused read (they passed their digest); 3 and later are fetched.
    expect(state.chunks).toBe(CHUNKS - 3);
    state.chunks = 0;
    await deps.events.source(events, signal());
    expect(state.chunks).toBe(0);
  });
});
