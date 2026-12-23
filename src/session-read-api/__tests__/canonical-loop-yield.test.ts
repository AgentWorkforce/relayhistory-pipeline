/**
 * A large session's canonical read lets the rest of the process run (shared/loop-yield.ts). With every chunk body
 * in the self-host chunk cache (ChunkBodies) the read awaits only settled promises, and its synchronous passes
 * (digests, zstd, JSON, fold, projection, directory metadata) used to run as one uninterrupted macrotask: every
 * other request on the read API waited, and their deadlines fired. The result is unchanged. Synthetic fixtures in a
 * temporary fs object store; no database or network.
 */
import { afterAll, beforeAll, expect, test } from "bun:test";
import { readCanonicalScope, type ScopeRead } from "../canonical-projection.ts";
import { ChunkBodies } from "../canonical-snapshot-cache.ts";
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

/** Runs `work` while a 2 ms interval counts how often the loop got to run timers. */
async function ticksDuring<T>(work: () => Promise<T>): Promise<{ result: T; ticks: number; ms: number }> {
  let ticks = 0;
  const timer = setInterval(() => { ticks++; }, 2);
  const started = performance.now();
  try {
    const result = await work();
    return { result, ticks, ms: performance.now() - started };
  } finally { clearInterval(timer); }
}

test("a fully cached read yields to the loop throughout, and reads the same rows as an uncached read", async () => {
  const uncached: ScopeRead = await read();
  expect(uncached.complete).toBe(true);
  expect(uncached.rows.length).toBe(6000);
  const bodies = new ChunkBodies(1 << 30);
  await read(bodies);
  expect(bodies.stats.entries).toBeGreaterThan(50);
  const { result, ticks, ms } = await ticksDuring(() => read(bodies));
  // Every slice is at most LOOP_YIELD_BUDGET_MS (10 ms) plus one unit of work, so timers run many times. Held as
  // one macrotask they would run at most a couple of times (the manifest read's own I/O).
  expect(ticks).toBeGreaterThanOrEqual(Math.min(10, Math.floor(ms / 40)));
  expect(ticks).toBeGreaterThanOrEqual(4);
  expect(result.rows).toEqual(uncached.rows);
  expect(result.events).toEqual(uncached.events);
  expect(result.projectionRows).toEqual(uncached.projectionRows);
}, 120_000);
