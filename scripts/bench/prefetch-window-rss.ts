/**
 * Offline peak-memory proof for the hosted canonical-reader prefetch window. It runs the production
 * boundedPrefetch -> readChunkBody -> readCapped path with eight distinct bodies just below MAX_CHUNK_BYTES.
 * No service or fixture data is read. Run in a fresh process:
 *
 *   bun scripts/bench/prefetch-window-rss.ts
 *
 * The one JSON line reports sampled RSS and array-buffer growth. RSS remains allocator/runtime dependent;
 * `applicationReservationBytes` accounts for eight bodies times the input+contiguous-copy factor, but is not an
 * RSS ceiling. The observed fields are evidence for this runtime and machine, not a portable assertion.
 */
import { objectKey, type ObjectStore } from "../../packages/object-store/src/index.ts";
import { MAX_CHUNK_BYTES } from "../../src/session-read-api/canonical-projection.ts";
import { boundedPrefetch, readChunkBody, READ_CAPPED_BUFFER_COPY_FACTOR } from "../../src/session-read-api/bounded-prefetch.ts";

const window = 8;
const segmentBytes = 64 * 1024;
const bodyBytes = MAX_CHUNK_BYTES - segmentBytes;
const keys = Array.from({ length: window }, (_, n) => objectKey(`synthetic/chunk-${n}`));
let resolved = 0;
let resolveWindow!: () => void;
const fullWindow = new Promise<void>((resolve) => { resolveWindow = resolve; });

const store = {
  backend: "synthetic",
  async getObject(key: (typeof keys)[number], _range?: unknown, signal?: AbortSignal) {
    let emitted = 0;
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        signal?.throwIfAborted();
        if (emitted === bodyBytes) {
          controller.close();
          return;
        }
        const size = Math.min(segmentBytes, bodyBytes - emitted);
        emitted += size;
        controller.enqueue(new Uint8Array(size));
      },
    });
    return { meta: { key, size: bodyBytes, lastModified: new Date(0), version: {}, metadata: {} }, body };
  },
} as ObjectStore;

Bun.gc(true);
const baseline = process.memoryUsage();
let peakRss = baseline.rss;
let peakArrayBuffers = baseline.arrayBuffers;
const sample = () => {
  const m = process.memoryUsage();
  peakRss = Math.max(peakRss, m.rss);
  peakArrayBuffers = Math.max(peakArrayBuffers, m.arrayBuffers);
};
const sampler = setInterval(sample, 1);
const started = performance.now();
const held: Uint8Array[] = [];
try {
  const bodies = boundedPrefetch(keys, window, async (key, signal) => {
    const bytes = await readChunkBody(store, key, undefined, undefined, bodyBytes, signal);
    if (!bytes) throw new Error("near-limit synthetic body was refused");
    sample();
    resolved++;
    if (resolved === window) resolveWindow();
    return bytes;
  });
  for await (const bytes of bodies) {
    held.push(bytes);
    if (held.length === 1) await fullWindow;
    sample();
  }
  const atFullWindow = process.memoryUsage();
  sample();
  const elapsedMs = performance.now() - started;
  const maxRssBytes = process.resourceUsage().maxRSS * 1024;
  const payloadBytes = held.reduce((n, body) => n + body.byteLength, 0);
  const payloadAndCopiesBytes = payloadBytes * READ_CAPPED_BUFFER_COPY_FACTOR;
  peakRss = Math.max(peakRss, maxRssBytes);
  console.log(JSON.stringify({
    runtime: `Bun ${Bun.version}`,
    platform: `${process.platform}/${process.arch}`,
    window,
    bodies: held.length,
    bodyBytes,
    payloadBytes,
    payloadAndCopiesBytes,
    copyFactor: READ_CAPPED_BUFFER_COPY_FACTOR,
    applicationReservationBytes: window * MAX_CHUNK_BYTES * READ_CAPPED_BUFFER_COPY_FACTOR,
    baselineRssBytes: baseline.rss,
    peakRssBytes: peakRss,
    peakRssGrowthBytes: peakRss - baseline.rss,
    peakRssOverPayloadAndCopiesBytes: peakRss - baseline.rss - payloadAndCopiesBytes,
    baselineArrayBuffersBytes: baseline.arrayBuffers,
    peakArrayBuffersBytes: peakArrayBuffers,
    peakArrayBuffersGrowthBytes: peakArrayBuffers - baseline.arrayBuffers,
    fullWindowRssGrowthBytes: atFullWindow.rss - baseline.rss,
    fullWindowArrayBuffersGrowthBytes: atFullWindow.arrayBuffers - baseline.arrayBuffers,
    elapsedMs,
  }));
} finally {
  clearInterval(sampler);
}
