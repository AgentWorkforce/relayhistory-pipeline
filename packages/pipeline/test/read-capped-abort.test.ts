/** readCapped (the manifest body drain): an abort cancels a stalled stream and rejects; no abort reads to the end.
 * Every exit releases the reader lock (pre-abort, late abort, normal completion). */
import { describe, expect, it } from "vitest";
import { readCapped } from "../src/lib/pipeline/adapter.js";

describe("readCapped abort", () => {
  it("cancels a stalled body when the signal aborts, rejects, and leaves the stream unlocked", async () => {
    let cancelled: unknown = "not cancelled";
    const stalled = new ReadableStream<Uint8Array>({
      start(c) { c.enqueue(new Uint8Array([1, 2, 3])); },
      cancel(reason) { cancelled = reason; },
    });
    const ac = new AbortController();
    const reading = readCapped(stalled, 1024, ac.signal);
    setTimeout(() => ac.abort(new Error("summary_read_deadline")), 10);
    await expect(reading).rejects.toThrow("summary_read_deadline");
    expect(cancelled).toBeInstanceOf(Error);
    expect(stalled.locked).toBe(false);
  });

  it("an already-aborted signal cancels once before reading, rejects with its reason, and leaves the stream unlocked", async () => {
    let cancels = 0;
    const s = new ReadableStream<Uint8Array>({ cancel() { cancels += 1; } });
    const ac = new AbortController();
    ac.abort(new Error("late"));
    await expect(readCapped(s, 1024, ac.signal)).rejects.toThrow("late");
    expect(cancels).toBe(1);
    expect(s.locked).toBe(false);
  });

  it("without a signal it still reads every byte and leaves the stream unlocked", async () => {
    const s = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(new Uint8Array([1, 2])); c.enqueue(new Uint8Array([3])); c.close(); } });
    expect(Array.from((await readCapped(s, 1024))!)).toEqual([1, 2, 3]);
    expect(s.locked).toBe(false);
  });

  it("with an unaborted signal it reads every byte and leaves the stream unlocked", async () => {
    const s = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(new Uint8Array([4])); c.close(); } });
    const ac = new AbortController();
    expect(Array.from((await readCapped(s, 1024, ac.signal))!)).toEqual([4]);
    expect(s.locked).toBe(false);
  });
});
