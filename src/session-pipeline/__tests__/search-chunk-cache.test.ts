/**
 * SEARCH_INDEX_CHUNK_CACHE_BYTES: the search indexer's content-addressed chunk body cache (canonical-snapshot-cache.ts
 * ChunkBodies). Env grammar on the Lambda and the self-host consumer, the Lambda's one cache per execution
 * environment, and the reads: the whole read and every streamed pass give exactly the uncached result while each
 * chunk object is fetched once. Synthetic, secret-free values only.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { cacheBytes, ChunkBodies } from "../../session-read-api/canonical-snapshot-cache.ts";
import { readCanonicalScope } from "../../session-read-api/canonical-projection.ts";
import { STREAM_DEADLINE, STREAM_READ_BYTES_BUDGET, STREAM_READ_EVENTS_BUDGET, streamCanonicalScope } from "../../session-read-api/canonical-stream-projection.ts";
import { SCOPE, decompress, exportStreamScope, generate, prefixFor } from "../../session-read-api/__tests__/stream-fixture.ts";
import type { ObjectStore } from "../../../packages/object-store/src/index.ts";
import { lambdaEnv, runtimeFromSecret } from "../lambda.ts";
import { consumerChunkCacheFromEnv } from "../consumer-config.ts";

const MiB = 1024 * 1024;
const base = {
  AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "b", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
  SESSION_PIPELINE_SECRET_ARN: "synthetic", SESSION_PIPELINE_QUEUE_URL: "https://sqs.invalid/q",
};
const secret = JSON.stringify({ hoopdb_url: "postgresql://synthetic.invalid/fixture", clickhouse: { url: "http://127.0.0.1:1", user: "u", password: "p", database: "d" } });

describe("cacheBytes", () => {
  test("unset or empty is off; whole bytes or MiB/GiB in 1MiB..8GiB", () => {
    expect(cacheBytes({}, "X")).toBeUndefined();
    expect(cacheBytes({ X: "" }, "X")).toBeUndefined();
    expect(cacheBytes({ X: "1048576" }, "X")).toBe(MiB);
    expect(cacheBytes({ X: "256MiB" }, "X")).toBe(256 * MiB);
    expect(cacheBytes({ X: "8GiB" }, "X")).toBe(8 * 1024 * MiB);
  });
  test.each(["0", "1048575", "9GiB", "64MB", " 64MiB", "1e6", "-1", "abc"])("%j refuses, naming the variable only", (raw) => {
    expect(() => cacheBytes({ X: raw }, "X")).toThrow("X must be a whole number of bytes (optional MiB or GiB suffix) in 1MiB..8GiB");
  });
});

describe("SEARCH_INDEX_CHUNK_CACHE_BYTES wiring", () => {
  test("Lambda: unset is off (no chunkBodies on the search deps); set is one cache for the execution environment", async () => {
    const off = runtimeFromSecret(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1" }), secret, "synthetic-generation");
    const a = runtimeFromSecret(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SEARCH_INDEX_CHUNK_CACHE_BYTES: "64MiB" }), secret, "synthetic-generation");
    const b = runtimeFromSecret(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SEARCH_INDEX_CHUNK_CACHE_BYTES: "64MiB" }), secret, "synthetic-generation");
    try {
      expect("searchChunkCacheBytes" in lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1" })).toBe(false);
      expect("chunkBodies" in off.deps.search!).toBe(false);
      expect(a.deps.search!.chunkBodies).toBeInstanceOf(ChunkBodies);
      expect(b.deps.search!.chunkBodies).toBe(a.deps.search!.chunkBodies);
    } finally {
      for (const rt of [off, a, b]) await (rt.deps.pointer.db as unknown as { end(): Promise<void> }).end();
    }
  });
  test("Lambda: a direct override above 1024MiB fails init, whatever set it; 1024MiB is accepted", () => {
    expect(lambdaEnv({ ...base, SEARCH_INDEX_CHUNK_CACHE_BYTES: "1024MiB" }).searchChunkCacheBytes).toBe(1024 * MiB);
    expect(lambdaEnv({ ...base, SEARCH_INDEX_CHUNK_CACHE_BYTES: "1GiB" }).searchChunkCacheBytes).toBe(1024 * MiB);
    for (const raw of ["1025MiB", "2GiB", "8GiB", String(1024 * MiB + 1)])
      expect(() => lambdaEnv({ ...base, SEARCH_INDEX_CHUNK_CACHE_BYTES: raw }))
        .toThrow("session pipeline: SEARCH_INDEX_CHUNK_CACHE_BYTES must be at most 1024MiB on the Lambda");
  });
  test("Lambda: a malformed budget fails init, naming the variable", () => {
    expect(() => lambdaEnv({ ...base, SEARCH_INDEX_CHUNK_CACHE_BYTES: "64MB" }))
      .toThrow("session pipeline: SEARCH_INDEX_CHUNK_CACHE_BYTES must be a whole number of bytes (optional MiB or GiB suffix) in 1MiB..8GiB");
  });
  test("consumer: unset or empty is off; set is the budget; malformed fails startup", () => {
    expect(consumerChunkCacheFromEnv({})).toEqual({});
    expect(consumerChunkCacheFromEnv({ SEARCH_INDEX_CHUNK_CACHE_BYTES: "" })).toEqual({});
    expect(consumerChunkCacheFromEnv({ SEARCH_INDEX_CHUNK_CACHE_BYTES: "128MiB" })).toEqual({ searchChunkCacheBytes: 128 * MiB });
    expect(() => consumerChunkCacheFromEnv({ SEARCH_INDEX_CHUNK_CACHE_BYTES: "0" }))
      .toThrow("pipeline consumer: SEARCH_INDEX_CHUNK_CACHE_BYTES must be a whole number");
  });
});

describe("reads through the cache", () => {
  const cleanup: Array<() => Promise<unknown>> = [];
  afterEach(async () => { for (const c of cleanup.splice(0)) await c(); });
  const BIG = { maxScopeBytes: 1 << 30, maxScopeEvents: 1 << 24, maxRows: 1 << 24, insertBatch: 5000 };
  const TINY = { ...BIG, maxScopeBytes: 1 };
  const UNLIMITED = { maxReadBytes: 1 << 30, maxReadEvents: 1 << 24 };

  /** Counts chunk object fetches through the store. */
  function counting(store: ObjectStore) {
    const state = { chunks: 0 };
    const wrapped = new Proxy(store, {
      get(target, prop, receiver) {
        const value = Reflect.get(target, prop, receiver);
        if (prop !== "getObject" || typeof value !== "function") return typeof value === "function" ? value.bind(target) : value;
        return (key: string, ...rest: unknown[]) => { if (key.endsWith(".zst")) state.chunks++; return value.call(target, key, ...rest); };
      },
    }) as ObjectStore;
    return { state, store: wrapped };
  }

  test("the whole read gives the same result, and a second read fetches no chunk", async () => {
    const x = await exportStreamScope(generate(7), 1500);
    cleanup.push(x.dispose);
    const plain = await readCanonicalScope(SCOPE, x.keys, { reader: x.reader, store: x.store, prefixFor, decompress }, BIG, 1, x.canonicalId);
    const { state, store } = counting(x.store);
    const chunkBodies = new ChunkBodies(64 * MiB);
    const deps = { reader: x.reader, store, prefixFor, decompress, chunkBodies };
    const first = await readCanonicalScope(SCOPE, x.keys, deps, BIG, 1, x.canonicalId);
    const fetched = state.chunks;
    expect(fetched).toBeGreaterThan(1);
    const second = await readCanonicalScope(SCOPE, x.keys, deps, BIG, 1, x.canonicalId);
    expect(state.chunks).toBe(fetched);
    for (const r of [first, second]) {
      expect(r.complete).toBe(true);
      expect(r.rows).toEqual(plain.rows);
      expect(r.projectionRows).toEqual(plain.projectionRows);
    }
  }, 30_000);

  test("a streamed scope reads each chunk object once across all its passes, with the same result", async () => {
    const x = await exportStreamScope(generate(11), 1500);
    cleanup.push(x.dispose);
    const admitted = (await readCanonicalScope(SCOPE, x.keys, { reader: x.reader, store: x.store, prefixFor, decompress }, TINY, 1, x.canonicalId)).admitted!;
    const total = admitted.reduce((n, { manifest }) => n + manifest.raw.chunks.length, 0);
    const plainCount = counting(x.store);
    const plain = await streamCanonicalScope(SCOPE, admitted, { store: plainCount.store, prefixFor, decompress }, UNLIMITED, 1, 0);
    expect(plainCount.state.chunks).toBeGreaterThan(total); // every pass fetches every chunk
    const cached = counting(x.store);
    const s = await streamCanonicalScope(SCOPE, admitted, { store: cached.store, prefixFor, decompress, chunkBodies: new ChunkBodies(64 * MiB) }, UNLIMITED, 1, 0);
    expect(cached.state.chunks).toBe(total);
    expect({ complete: s.complete, reasons: s.reasons, inWindow: s.inWindow, events: s.events, catalog: s.catalog })
      .toEqual({ complete: plain.complete, reasons: plain.reasons, inWindow: plain.inWindow, events: plain.events, catalog: plain.catalog });
    expect([...s.wanted.entries()]).toEqual([...plain.wanted.entries()]);
  }, 30_000);

  test("a warm cache bypasses no budget or deadline: a fully cached stream stops exactly where an uncached one does", async () => {
    const x = await exportStreamScope(generate(9), 1500);
    cleanup.push(x.dispose);
    const admitted = (await readCanonicalScope(SCOPE, x.keys, { reader: x.reader, store: x.store, prefixFor, decompress }, TINY, 1, x.canonicalId)).admitted!;
    const chunkBodies = new ChunkBodies(64 * MiB);
    const warm = counting(x.store);
    const cachedDeps = { store: warm.store, prefixFor, decompress, chunkBodies };
    await streamCanonicalScope(SCOPE, admitted, cachedDeps, UNLIMITED, 1, 0); // every body is now kept
    const fetchedWhenWarm = warm.state.chunks;
    const plainDeps = { store: x.store, prefixFor, decompress };
    const cases: Array<[string, (d: typeof plainDeps) => Promise<Awaited<ReturnType<typeof streamCanonicalScope>>>]> = [
      ["deadline crossed after three chunk checks", (d) => { let n = 0; return streamCanonicalScope(SCOPE, admitted, { ...d, deadline: { at: 3, now: () => n++ } }, UNLIMITED, 1, 0); }],
      ["deadline already passed", (d) => streamCanonicalScope(SCOPE, admitted, { ...d, deadline: { at: 5, now: () => 5 } }, UNLIMITED, 1, 0)],
      ["events budget", (d) => streamCanonicalScope(SCOPE, admitted, d, { maxReadBytes: 1 << 30, maxReadEvents: 3 }, 1, 0)],
      ["bytes budget", (d) => streamCanonicalScope(SCOPE, admitted, d, { maxReadBytes: 2000, maxReadEvents: 1 << 24 }, 1, 0)],
    ];
    for (const [name, run] of cases) {
      const uncached = await run(plainDeps), cached = await run(cachedDeps as typeof plainDeps);
      expect({ name, complete: cached.complete, partial: cached.partial, reasons: cached.reasons, chunks: cached.meter.chunks, events: cached.meter.events })
        .toEqual({ name, complete: uncached.complete, partial: uncached.partial, reasons: uncached.reasons, chunks: uncached.meter.chunks, events: uncached.meter.events });
      expect(cached.partial).toBe(true);
      expect(cached.reasons.some((r) => [STREAM_DEADLINE, STREAM_READ_EVENTS_BUDGET, STREAM_READ_BYTES_BUDGET].includes(r))).toBe(true);
    }
    expect(warm.state.chunks).toBe(fetchedWhenWarm); // the refused runs were served from the cache
  }, 30_000);
});
