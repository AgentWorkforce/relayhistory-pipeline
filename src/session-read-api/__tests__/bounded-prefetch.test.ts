/** bounded-prefetch.ts: ordered, bounded-concurrency canonical chunk prefetch (READ_API_CANONICAL_FETCH_CONCURRENCY). */
import { afterEach, beforeEach, expect, test } from "bun:test";
import { objectKey, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { readCapped } from "../../../packages/pipeline/src/lib/pipeline/adapter.ts";
import { boundedPrefetch, readChunkBody } from "../bounded-prefetch.ts";

const tick = (ms: number) => new Promise((r) => setTimeout(r, ms));
let unhandled: unknown[] = [];
const onUnhandled = (reason: unknown) => { unhandled.push(reason); };
beforeEach(() => { unhandled = []; process.on("unhandledRejection", onUnhandled); });
afterEach(() => { process.off("unhandledRejection", onUnhandled); });
/** Lets any rejection that nobody handles reach the process listener before asserting. */
const settle = async () => { await tick(30); await new Promise((r) => setImmediate(r)); };

/** A fetch that records the peak number in flight; item i resolves after a jittered delay, out of order. */
function tracked(fail?: (i: number) => boolean) {
  const state = { inFlight: 0, peak: 0, started: [] as number[], settled: 0 };
  const fetch = async (i: number) => {
    state.started.push(i);
    state.peak = Math.max(state.peak, ++state.inFlight);
    try {
      await tick(((i * 7) % 5) + 1);
      if (fail?.(i)) throw new Error(`fetch ${i} failed`);
      return `body-${i}`;
    } finally { state.inFlight--; state.settled++; }
  };
  return { state, fetch };
}
const indices = (n: number) => Array.from({ length: n }, (_, i) => i);

test("50 items at N=8: strictly input order, more than one and at most 8 in flight", async () => {
  const { state, fetch } = tracked();
  const out: string[] = [];
  for await (const v of boundedPrefetch(indices(50), 8, fetch)) out.push(v);
  expect(out).toEqual(indices(50).map((i) => `body-${i}`));
  expect(state.peak).toBeGreaterThan(1);
  expect(state.peak).toBeLessThanOrEqual(8);
  expect(state.started).toEqual(indices(50));
  await settle();
  expect(unhandled).toEqual([]);
});

test("in flight plus held never exceeds N: item i+N starts only after the consumer took item i", async () => {
  const { state, fetch } = tracked();
  const n = 4;
  let taken = 0;
  for await (const _ of boundedPrefetch(indices(20), n, fetch)) {
    taken++;
    // While the consumer holds item `taken-1`, at most items up to taken-1+n-1 were started.
    expect(state.started.length).toBeLessThanOrEqual(taken - 1 + n);
    await tick(2);
  }
  expect(taken).toBe(20);
});

test.each([[1], [0], [-3], [Number.NaN]])("N=%p is sequential: never more than one in flight, each started on demand", async (n) => {
  const { state, fetch } = tracked();
  const out: string[] = [];
  for await (const v of boundedPrefetch(indices(12), n, fetch)) {
    out.push(v);
    // Nothing is fetched ahead of the consumer.
    expect(state.started.length).toBe(out.length);
  }
  expect(out).toEqual(indices(12).map((i) => `body-${i}`));
  expect(state.peak).toBe(1);
});

test.each([[8], [1]])("N=%p: a rejection at index 3 surfaces at index 3 after 0..2, with no unhandled sibling rejection", async (n) => {
  // Every item from 3 on rejects, so in-flight siblings reject after the consumer stopped.
  const { state, fetch } = tracked((i) => i >= 3);
  const out: string[] = [];
  let caught: unknown;
  try { for await (const v of boundedPrefetch(indices(20), n, fetch)) out.push(v); } catch (error) { caught = error; }
  expect(out).toEqual(["body-0", "body-1", "body-2"]);
  expect((caught as Error).message).toBe("fetch 3 failed");
  await settle();
  expect(state.settled).toBe(state.started.length); // every started sibling finished (rejected) ...
  expect(unhandled).toEqual([]); // ... and none was unhandled
  // No fetch is started after the failing position was consumed.
  expect(Math.max(...state.started)).toBeLessThan(3 + Math.max(n, 1));
});

test("a fetch that throws synchronously rejects at its own position", async () => {
  const out: number[] = [];
  const gen = boundedPrefetch(indices(10), 4, (i) => { if (i === 2) throw new Error("sync 2"); return Promise.resolve(i); });
  await expect((async () => { for await (const v of gen) out.push(v); })()).rejects.toThrow("sync 2");
  expect(out).toEqual([0, 1]);
  await settle();
  expect(unhandled).toEqual([]);
});

test("early consumer break: no unhandled rejection, the stop signal aborts, no new fetch starts", async () => {
  const signals: AbortSignal[] = [];
  const { state, fetch } = tracked((i) => i >= 1);
  let started = 0;
  for await (const v of boundedPrefetch(indices(30), 8, (i, signal) => { signals.push(signal); started++; return i === 0 ? Promise.resolve("body-0") : fetch(i); })) {
    expect(v).toBe("body-0");
    break;
  }
  expect(started).toBe(8);
  expect(signals.every((s) => s.aborted)).toBe(true);
  await settle();
  expect(state.inFlight).toBe(0);
  expect(started).toBe(8);
  expect(unhandled).toEqual([]);
});

test("successive aborted iterators drain delayed body reads before the next window starts", async () => {
  let delayedActive = 0;
  let delayedPeak = 0;
  let aborted = 0;
  let started = 0;
  const run = async (base: number) => {
    const gen = boundedPrefetch(indices(20).map((i) => base + i), 4, async (i, signal) => {
      started++;
      if (i === base) return `body-${i}`;
      delayedActive++;
      delayedPeak = Math.max(delayedPeak, delayedActive);
      try {
        // Deliberately ignore abort until the body read returns, like an ObjectStore whose getObject cannot
        // itself take the iterator's signal. readChunkBody observes the signal immediately after this delay.
        await tick(20);
        if (signal.aborted) {
          aborted++;
          throw Object.assign(new Error("aborted"), { name: "AbortError" });
        }
        return `body-${i}`;
      } finally {
        delayedActive--;
      }
    });
    expect(await gen.next()).toEqual({ value: `body-${base}`, done: false });
    await gen.return();
    // return() is the drain boundary: a successor cannot inherit this iterator's delayed reads.
    expect(delayedActive).toBe(0);
  };

  await run(0);
  await run(100);
  expect(started).toBe(8);
  expect(aborted).toBe(6);
  expect(delayedPeak).toBe(3);
  await settle();
  expect(unhandled).toEqual([]);
});

test("early return drains normally, then a later deadline detaches a non-cooperative GET and cancels its late body", async () => {
  const deadline = new AbortController();
  const keys = [objectKey("synthetic/first"), objectKey("synthetic/stalled")];
  let stalledActive = 0;
  let resolveStalled!: () => void;
  let lateBodiesCancelled = 0;
  const one = () => new ReadableStream<Uint8Array>({ start(controller) { controller.enqueue(new Uint8Array([1])); controller.close(); } });
  const store = {
    backend: "synthetic",
    async getObject(key: (typeof keys)[number]) {
      if (key === keys[0]) return { meta: { key, size: 1, lastModified: new Date(0), version: {}, metadata: {} }, body: one() };
      stalledActive++;
      return new Promise((resolve) => {
        resolveStalled = () => {
          stalledActive--;
          resolve({
            meta: { key, size: 1, lastModified: new Date(0), version: {}, metadata: {} },
            body: new ReadableStream<Uint8Array>({ cancel() { lateBodiesCancelled++; } }),
          });
        };
      });
    },
  } as ObjectStore;
  const gen = boundedPrefetch(keys, 2, (key, stop, escalate) =>
    readChunkBody(store, key, undefined, undefined, 1, stop, escalate), deadline.signal);
  expect(await gen.next()).toEqual({ value: new Uint8Array([1]), done: false });

  let returned = false;
  const finishing = gen.return().then((value) => { returned = true; return value; });
  await tick(10);
  expect(returned).toBe(false); // ordinary cleanup is still draining the stalled request
  deadline.abort(new Error("stream deadline"));
  await expect(Promise.race([
    finishing,
    tick(100).then(() => { throw new Error("deadline did not bound iterator cleanup"); }),
  ])).resolves.toEqual({ value: undefined, done: true });
  // The ignored transport work is detached, not falsely reported as drained.
  expect(stalledActive).toBe(1);
  expect(lateBodiesCancelled).toBe(0);

  resolveStalled();
  await tick(0);
  expect(stalledActive).toBe(0);
  expect(lateBodiesCancelled).toBe(1);
  await settle();
  expect(unhandled).toEqual([]);
});

test("early return drains normally, then a later deadline detaches a non-cooperative body cancellation", async () => {
  const deadline = new AbortController();
  const keys = [objectKey("synthetic/first-body"), objectKey("synthetic/stalled-body")];
  let bodyActive = 0;
  let resolveCancel!: () => void;
  let markPulling!: () => void;
  const pulling = new Promise<void>((resolve) => { markPulling = resolve; });
  const one = () => new ReadableStream<Uint8Array>({ start(controller) { controller.enqueue(new Uint8Array([1])); controller.close(); } });
  const store = {
    backend: "synthetic",
    async getObject(key: (typeof keys)[number]) {
      if (key === keys[0]) return { meta: { key, size: 1, lastModified: new Date(0), version: {}, metadata: {} }, body: one() };
      const body = new ReadableStream<Uint8Array>({
        pull() {
          bodyActive = 1;
          markPulling();
          return new Promise<void>(() => {});
        },
        cancel() {
          return new Promise<void>((resolve) => {
            resolveCancel = () => { bodyActive = 0; resolve(); };
          });
        },
      });
      return { meta: { key, size: 1, lastModified: new Date(0), version: {}, metadata: {} }, body };
    },
  } as ObjectStore;
  const gen = boundedPrefetch(keys, 2, (key, stop, escalate) =>
    readChunkBody(store, key, undefined, undefined, 1, stop, escalate), deadline.signal);
  expect(await gen.next()).toEqual({ value: new Uint8Array([1]), done: false });
  await pulling;

  let returned = false;
  const finishing = gen.return().then((value) => { returned = true; return value; });
  await tick(10);
  expect(returned).toBe(false);
  deadline.abort(new Error("stream deadline"));
  await expect(Promise.race([
    finishing,
    tick(100).then(() => { throw new Error("deadline did not bound body cleanup"); }),
  ])).resolves.toEqual({ value: undefined, done: true });
  expect(bodyActive).toBe(1); // detached cancellation is still physically pending

  resolveCancel();
  await tick(0);
  expect(bodyActive).toBe(0);
  await settle();
  expect(unhandled).toEqual([]);
});

test("the deadline bounds an over-limit refusal's non-cooperative cancel; fast cleanup keeps the null refusal", async () => {
  const over = (cancel: () => void | Promise<void>) => new ReadableStream<Uint8Array>({
    start(controller) { controller.enqueue(new Uint8Array([1, 2])); },
    cancel,
  });
  expect(await readCapped(over(() => {}), 1)).toBeNull();

  let cancelActive = 0;
  let releaseCancel!: () => void;
  const deadline = new AbortController();
  const reading = readCapped(over(() => {
    cancelActive = 1;
    return new Promise<void>((resolve) => {
      releaseCancel = () => { cancelActive = 0; resolve(); };
    });
  }), 1, undefined, deadline.signal);
  await tick(10);
  expect(cancelActive).toBe(1);
  deadline.abort(new Error("stream deadline"));
  await expect(Promise.race([
    reading,
    tick(100).then(() => { throw new Error("deadline did not bound over-limit cleanup"); }),
  ])).rejects.toThrow("stream deadline");
  expect(cancelActive).toBe(1); // explicitly detached; the cancel hook has not lied about finishing

  releaseCancel();
  await tick(0);
  expect(cancelActive).toBe(0);
  await settle();
  expect(unhandled).toEqual([]);
});

test("empty input yields nothing and fetches nothing", async () => {
  let calls = 0;
  for await (const _ of boundedPrefetch([], 8, async () => { calls++; })) throw new Error("unreachable");
  expect(calls).toBe(0);
});
