/**
 * A large session's canonical read lets the rest of the process run (shared/loop-yield.ts). With every chunk body
 * in the self-host chunk cache (ChunkBodies) the read awaits only settled promises, and its synchronous passes
 * (digests, zstd, JSON, fold, projection, directory metadata) used to run as one uninterrupted macrotask: every
 * other request on the read API waited, and their deadlines fired. The result is unchanged.
 *
 * What this proves, and what it does not: the chunk reads, the directory pass and the gaps between passes are
 * sliced, so no single stall holds most of the read. The fold (normalizeRelayhistoryRecords) and each group's
 * projectEventRows still run whole: their stall grows with the session (the longest one left). Moving the snapshot
 * build off the main thread is the follow-up that removes them. Synthetic fixtures in a temporary fs object store;
 * no database or network.
 */
import { afterAll, beforeAll, expect, test } from "bun:test";
import { readCanonicalScope, type ScopeRead } from "../canonical-projection.ts";
import { ChunkBodies } from "../canonical-snapshot-cache.ts";
import { startLoopLag } from "../../shared/loop-lag.ts";
import { SCOPE, T0, decompress, direct, exportStreamScope, prefixFor, type ExportedScope } from "./stream-fixture.ts";

const LIMITS = { maxScopeBytes: 1 << 30, maxScopeEvents: 1 << 24, maxRows: 1 << 24, insertBatch: 100 };
let x: ExportedScope;
beforeAll(async () => {
  // Thousands of direct convergence_event records on one machine, in many small chunks.
  const lines = Array.from({ length: 6000 }, (_, i) => direct("machine:0", `e-${i}`, T0 + i, { content: `direct event ${i} `.padEnd(400, "lorem ipsum ") }));
  x = await exportStreamScope(lines, 16 * 1024);
}, 120_000);
afterAll(async () => { await x?.dispose(); });

const read = (chunkBodies?: ChunkBodies) =>
  readCanonicalScope(SCOPE, x.keys, { reader: x.reader, store: x.store, prefixFor, decompress, fetchConcurrency: 16, ...(chunkBodies ? { chunkBodies } : {}) }, LIMITS, 7, x.canonicalId);

/** Runs `work` and measures the event loop meanwhile: the longest single stall and the read's own time. */
async function stallsDuring<T>(work: () => Promise<T>): Promise<{ result: T; maxStallMs: number; ms: number }> {
  const lag = startLoopLag({ intervalMs: 5, capacity: 100_000 });
  try {
    const from = lag.now();
    const result = await work();
    const ms = lag.now() - from;
    return { result, maxStallMs: lag.window(from).maxMs, ms };
  } finally { lag.stop(); }
}

test("a fully cached read never holds the loop for most of its run, and reads the same rows as an uncached read", async () => {
  const uncached: ScopeRead = await read();
  expect(uncached.complete).toBe(true);
  expect(uncached.rows.length).toBe(6000);
  const bodies = new ChunkBodies(1 << 30);
  await read(bodies);
  expect(bodies.stats.entries).toBeGreaterThan(50);
  const { result, maxStallMs, ms } = await stallsDuring(() => read(bodies));
  // Held as one macrotask, the longest stall WAS the read (the old code: ~95% of it). Sliced, the longest stall is
  // one unsliced pass (the fold or a projection), well under half of the read.
  expect(maxStallMs).toBeLessThan(ms * 0.5);
  expect(result.rows).toEqual(uncached.rows);
  expect(result.events).toEqual(uncached.events);
  expect(result.projectionRows).toEqual(uncached.projectionRows);
}, 120_000);
