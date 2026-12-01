/**
 * Ordered, bounded-concurrency prefetch of canonical chunk bodies (self-host
 * READ_API_CANONICAL_FETCH_CONCURRENCY, service-canonical.ts). Yields
 * `fetch(keys[i])` strictly in input order with at most `concurrency` fetches
 * in flight or buffered: fetch i+N starts only after the consumer has taken
 * item i and asked for the next one, so at most N bodies are held at once
 * (the one being consumed plus N-1 prefetched), each still capped by the
 * caller (readCapped(entry.stored_bytes)).
 *
 * concurrency <= 1 is literally sequential: each fetch starts when its item is
 * requested, exactly the pre-prefetch `for (...) await store.getObject(key)`.
 *
 * A rejection surfaces at its own position (items before it are yielded first).
 * Every prefetched promise carries a no-op catch, so a sibling that rejects
 * after the consumer stopped (refusal, abort, break) is never an unhandled
 * rejection. On stop the `signal` passed to `fetch` aborts both the object-header
 * request and a body read through ObjectStore.getObject/readCapped.
 */
import { readCapped } from "../../packages/pipeline/src/lib/pipeline/adapter.ts";
import { readerChunkBody } from "../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts";
import type { ObjectKey, ObjectStore } from "../../packages/object-store/src/index.ts";

/**
 * readCapped temporarily holds its input stream chunks and its contiguous result while copying. This is the
 * application reservation multiplier used by hosted-memory accounting, not a process-RSS ceiling: runtime,
 * allocator, stream-controller, SDK and socket memory remain outside it.
 */
export const READ_CAPPED_BUFFER_COPY_FACTOR = 2;

export async function* boundedPrefetch<K, V>(
  keys: readonly K[],
  concurrency: number,
  fetch: (key: K, signal: AbortSignal, escalate?: AbortSignal) => Promise<V>,
  signal?: AbortSignal,
): AsyncGenerator<V, void, undefined> {
  const stop = new AbortController();
  const externalAbort = () => stop.abort(signal?.reason);
  if (signal) {
    signal.addEventListener("abort", externalAbort, { once: true });
    if (signal.aborted) externalAbort();
  }
  // Kept outside the try so return/throw can abort and then drain every started sibling before this iterator
  // settles. That prevents an immediately-created successor iterator from stacking another full window on top.
  const window: Array<Promise<V>> = [];
  try {
    stop.signal.throwIfAborted();
    if (!(concurrency > 1)) {
      for (const key of keys) yield await fetch(key, stop.signal, signal);
      return;
    }
    // FIFO of started fetches: started and taken in index order, so window[0] is item i.
    let started = 0;
    let terminal = false;
    const start = (i: number): void => {
      // Promise.resolve inside try: a synchronous throw becomes this item's rejection and stops the initial
      // fill at that item. Earlier started positions retain their ordered result; no later fetch is launched.
      let p: Promise<V>;
      try {
        p = Promise.resolve(fetch(keys[i]!, stop.signal, signal));
      } catch (error) {
        p = Promise.reject(error);
        terminal = true;
      }
      p.catch(() => {});
      window.push(p);
    };
    const fill = () => {
      while (!terminal && started < keys.length && window.length < concurrency) start(started++);
    };
    fill();
    if (window.length === 0) stop.signal.throwIfAborted();
    while (window.length > 0) {
      const value = await window.shift()!;
      yield value;
      fill();
    }
  } finally {
    stop.abort();
    // Drain ordinary cleanup before a successor iterator starts. If a non-cooperative request remains, the
    // independent external deadline signal escalates readChunkBody and bounds this wait; its late body is cancelled.
    await Promise.allSettled(window);
    if (signal) signal.removeEventListener("abort", externalAbort);
    window.length = 0;
  }
}

/**
 * One chunk body exactly as the sequential readers read it: getObject, then
 * readerChunkBody (scrub-marker metadata under `maximum`), then
 * readCapped(limit) (null past the cap). A non-conforming store that ignores the
 * signal may return late; that body is cancelled unread rather than buffered.
 */
export async function readChunkBody(
  store: ObjectStore, key: ObjectKey, marker: unknown, maximum: number | undefined, limit: number, stop: AbortSignal,
  escalate?: AbortSignal,
): Promise<Uint8Array | null> {
  escalate?.throwIfAborted();
  stop.throwIfAborted();
  const pending = store.getObject(key, undefined, stop);
  const object = await new Promise<Awaited<typeof pending>>((resolve, reject) => {
    let settled = false;
    const finishAbort = (reason: unknown) => {
      if (settled) return;
      settled = true;
      reject(reason);
    };
    // The ordinary stop asks the transport to cancel and then drains it. A later wall-clock deadline must still
    // be able to detach this wrapper even though AbortController cannot fire the ordinary signal twice.
    const stopped = () => { if (escalate?.aborted) finishAbort(escalate.reason); };
    const escalated = () => finishAbort(escalate?.reason);
    stop.addEventListener("abort", stopped, { once: true });
    escalate?.addEventListener("abort", escalated, { once: true });
    if (escalate?.aborted) escalated();
    pending.then((value) => {
      stop.removeEventListener("abort", stopped);
      escalate?.removeEventListener("abort", escalated);
      if (settled || stop.aborted || escalate?.aborted) {
        // A store that cannot cancel its header request may still return later. Drop that body without
        // retaining it, while the deadline result itself remains prompt.
        void value.body.cancel(escalate?.reason ?? stop.reason).catch(() => {});
        if (!settled) {
          settled = true;
          reject(escalate?.reason ?? stop.reason);
        }
        return;
      }
      settled = true;
      resolve(value);
    }, (error) => {
      stop.removeEventListener("abort", stopped);
      escalate?.removeEventListener("abort", escalated);
      if (settled) return;
      settled = true;
      reject(escalate?.aborted ? escalate.reason : stop.aborted ? stop.reason : error);
    });
  });
  try {
    const bytes = await readCapped(await readerChunkBody(object, marker, maximum, escalate), limit, stop, escalate);
    escalate?.throwIfAborted();
    stop.throwIfAborted();
    return bytes;
  } catch (error) {
    escalate?.throwIfAborted();
    stop.throwIfAborted();
    throw error;
  }
}
