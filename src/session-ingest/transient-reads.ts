/**
 * Object-store read hardening shared by the accepted-stage export (accepted-stage-export.ts) and the buffered drain
 * (buffered-drain.ts): a per-attempt read timeout (timedReads) and a bounded, jittered retry on the store's
 * `transient` (retryTransient). Moved here unchanged from the export so both use one policy; nothing here logs.
 */
import { isObjectStoreError, ObjectStoreError, readAll, storeTransportCause, type ObjectStore } from "../shared/vendor.ts";

/** Default attempts per call on `transient`, the first included (the export's EXPORT_TRANSIENT_ATTEMPTS). */
export const TRANSIENT_ATTEMPTS = 5;
/** Backoff ceiling before retry n (0-based): 250 ms doubling, capped at 4 s (the read retry draws in [0, ceiling]). */
export const transientBackoffMs = (n: number) => Math.min(4000, 250 * 2 ** n);
/** Default per read attempt, milliseconds (the export's EXPORT_REQUEST_TIMEOUT_MS). */
export const REQUEST_TIMEOUT_MS = 30_000;

/** A body already read whole, as a one-chunk stream. */
const bytesStream = (bytes: Uint8Array) => new ReadableStream<Uint8Array>({ start(c) { if (bytes.byteLength) c.enqueue(bytes); c.close(); } });

/** boundedRead's refusal: the body exceeded the caller's limit (typed, so no other error is ever taken for it). */
export class ObjectTooLargeError extends Error {
  readonly code = "object_too_large";
  constructor() {
    super("object_too_large");
    this.name = "ObjectTooLargeError";
  }
}

/**
 * Read `body` whole, refusing past `max` bytes: throws ObjectTooLargeError as soon as it is exceeded (the rest is never
 * read: the stream is cancelled).
 */
export async function boundedRead(body: ReadableStream<Uint8Array>, max: number): Promise<Uint8Array> {
  const reader = body.getReader();
  const parts: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const r = await reader.read();
      if (r.done) break;
      size += r.value.byteLength;
      if (size > max) throw new ObjectTooLargeError();
      parts.push(r.value);
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  const out = new Uint8Array(size);
  let at = 0;
  for (const p of parts) {
    out.set(p, at);
    at += p.byteLength;
  }
  return out;
}

/**
 * `store` with every READ bounded in time: each getObject, head and list attempt gets its own
 * AbortSignal.timeout(timeoutMs), passed to the store, which aborts the request (and a GET's body) with it (the HTTP
 * adapters: S3, GCS, Azure; the fs store ignores it). The attempt is always AWAITED to its settlement, never raced or
 * abandoned: a retry, and the caller's return, only ever follow a request that has ended, so the requests in flight
 * never exceed the callers' own concurrency. (A store that ignores the signal is simply waited for, as before.)
 * getObject reads the body WHOLE inside the attempt, so a stall or a reset mid-body is part of the call (and of the
 * retry around it), never of the caller's later read; with `maxBytes` it reads at most that much and throws
 * ObjectTooLargeError past it (never retried, never taken for a transport failure), so an oversized object is never
 * buffered whole: the caller's own per-read limit, applied inside each attempt.
 * Errors: a store error is thrown as is (S3 already reports an aborted request as `transient`); any other error after
 * this attempt's signal fired, or a non-store failure of the transport (abort, timeout, socket, DNS, TLS:
 * storeTransportCause, structured fields only), is thrown as the store's own `transient`; anything else is thrown as
 * is. `get` and writes (put, delete) pass through untouched: an aborted write leaves unknown whether it landed.
 */
export function timedReads(store: ObjectStore, timeoutMs: number, opts: { maxBytes?: number } = {}): ObjectStore {
  const { maxBytes } = opts;
  const transient = (cause: ReturnType<typeof storeTransportCause>) =>
    new ObjectStoreError("transient", store.backend, cause === "timeout" ? "read timed out" : "read failed", { transportCause: cause });
  const bounded = async <T>(callerSignal: AbortSignal | undefined, work: (signal: AbortSignal) => Promise<T>): Promise<T> => {
    const deadline = AbortSignal.timeout(timeoutMs);
    try {
      return await work(callerSignal ? AbortSignal.any([callerSignal, deadline]) : deadline);
    } catch (error) {
      if (isObjectStoreError(error) || error instanceof ObjectTooLargeError) throw error;
      if (deadline.aborted) throw transient("timeout");
      const cause = storeTransportCause(error);
      if (cause !== "other") throw transient(cause);
      throw error;
    }
  };
  type Signal = { signal?: AbortSignal };
  const reads: Partial<Record<PropertyKey, unknown>> = {
    getObject: (k: Parameters<ObjectStore["getObject"]>[0], r?: Parameters<ObjectStore["getObject"]>[1], op?: Signal) =>
      bounded(op?.signal, async (signal) => {
        const got = await store.getObject(k, r, { ...op, signal });
        return { meta: got.meta, body: bytesStream(maxBytes === undefined ? await readAll(got.body) : await boundedRead(got.body, maxBytes)) };
      }),
    head: (k: Parameters<ObjectStore["head"]>[0], op?: Signal) => bounded(op?.signal, (signal) => store.head(k, { ...op, signal })),
    list: (p: Parameters<ObjectStore["list"]>[0], c?: string, op?: Signal) => bounded(op?.signal, (signal) => store.list(p, c, { ...op, signal })),
  };
  return new Proxy(store, {
    get(target, prop) {
      if (Object.hasOwn(reads, prop)) return reads[prop];
      const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
      return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
    },
  });
}

/**
 * `store` with every object read, list and write (getObject, head, list, put) retried on ObjectStoreError
 * `transient`, at most `attempts` times in all, backing off between tries (full jitter: a random pause in [0,
 * transientBackoffMs(n)], so calls throttled together do not retry together); any other error, and the last
 * transient one, is thrown as is. Never around a lease's acquire, renew or release (its CAS must not be replayed); a
 * caller that must not retry writes wraps a store whose put refuses. Wrapped around timedReads(...), which reads a
 * response body whole inside the call, a read that times out, or whose body fails in transport, is then such a
 * `transient` and spends the same one budget (no second retry layer). How a retried put whose first attempt landed
 * settles (the export):
 * - a create (ifNoneMatch) with identical content: the store answers created:false, an idempotent success (a proof
 *   then counts as proofs_existing; a sidecar create counts as written);
 * - a create with other content: already_exists. The proof reads back and accepts only a record naming this stage's
 *   bytes; the superseded record accepts any (it is there either way, and is then not counted in superseded);
 * - a CAS (ifMatch, the sidecar replacing an earlier verdict): precondition_failed. The sidecar reads back and
 *   accepts only exactly this verdict; anything else is the conflict it was.
 */
export function retryTransient(store: ObjectStore, attempts: number, sleep: (ms: number) => Promise<void>, random: () => number = Math.random): ObjectStore {
  const retried = new Set<PropertyKey>(["getObject", "head", "list", "put"]);
  return new Proxy(store, {
    get(target, prop) {
      const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
      if (typeof value !== "function") return value;
      const fn = (value as (...a: unknown[]) => unknown).bind(target);
      if (!retried.has(prop)) return fn;
      return async (...args: unknown[]) => {
        for (let n = 0; ; n++) {
          try {
            return await fn(...args);
          } catch (error) {
            if (!isObjectStoreError(error, "transient") || n + 1 >= attempts) throw error;
            await sleep(Math.floor(random() * (transientBackoffMs(n) + 1)));
          }
        }
      };
    },
  });
}
