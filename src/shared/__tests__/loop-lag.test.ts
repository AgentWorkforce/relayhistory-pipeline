/**
 * shared/loop-lag.ts: event-loop stalls attributed to a time window. A fake clock and a manual timer drive the
 * sampler, so each "stall" is exact; one real-loop test proves a synchronous block is seen.
 */
import { describe, expect, test } from "bun:test";
import { startLoopLag } from "../loop-lag.ts";

function rig(intervalMs = 50, capacity = 1200) {
  let clock = 1_000;
  let pending: (() => void) | undefined;
  let cleared = 0;
  const lag = startLoopLag({
    intervalMs, capacity, now: () => clock,
    setTimer: (fn) => { pending = fn; return { unref() {} }; },
    clearTimer: () => { cleared++; pending = undefined; },
  });
  /** Advance the clock by `ms` with the loop free: ticks run on time. */
  const run = (ms: number) => { for (let left = ms; left >= intervalMs; left -= intervalMs) { clock += intervalMs; pending?.(); } };
  /** Block the loop for `ms` past the next due tick, then let that tick run late. */
  const stall = (ms: number) => { clock += intervalMs + ms; pending?.(); };
  return { lag, run, stall, at: () => clock, setClock: (v: number) => { clock = v; }, cleared: () => cleared, pending: () => pending };
}

describe("startLoopLag", () => {
  test("a free loop reports no lag; timer jitter under 2 ms is not a stall", () => {
    const r = rig();
    const t0 = r.at();
    r.run(1_000);
    expect(r.lag.window(t0)).toEqual({ maxMs: 0, totalMs: 0 });
  });

  test("a stall inside the window counts in full; max is the longest, total the sum", () => {
    const r = rig();
    const t0 = r.at();
    r.run(200);
    r.stall(300);
    r.run(200);
    r.stall(1_200);
    r.run(100);
    expect(r.lag.window(t0)).toEqual({ maxMs: 1_200, totalMs: 1_500 });
  });

  test("stalls before the window are not the request's; one straddling its start counts only its part inside", () => {
    const r = rig();
    r.stall(5_000);
    r.run(500);
    const afterOld = r.at();
    expect(r.lag.window(afterOld)).toEqual({ maxMs: 0, totalMs: 0 });
    // A request that starts 400 ms into a 1,000 ms stall sees 600 ms of it.
    const before = r.at();
    r.stall(1_000);
    const stallEnd = r.at();
    expect(r.lag.window(stallEnd - 600)).toEqual({ maxMs: 600, totalMs: 600 });
    expect(r.lag.window(before)).toEqual({ maxMs: 1_000, totalMs: 1_000 });
  });

  test("a stall still in progress (its tick not run yet) counts up to now", () => {
    const r = rig();
    const t0 = r.at();
    r.run(100);
    // The loop is blocked: the clock moves, no tick runs.
    r.setClock(r.at() + 50 + 2_500);
    expect(r.lag.window(t0)).toEqual({ maxMs: 2_500, totalMs: 2_500 });
  });

  test("the ring keeps the newest `capacity` stalls", () => {
    const r = rig(50, 4);
    const t0 = r.at();
    for (let i = 0; i < 10; i++) r.stall(100);
    // Only the last four survive.
    expect(r.lag.window(t0)).toEqual({ maxMs: 100, totalMs: 400 });
  });

  test("stop clears the timer and stops sampling", () => {
    const r = rig();
    r.lag.stop();
    expect(r.cleared()).toBe(1);
    expect(r.pending()).toBeUndefined();
  });

  test("real loop: a 120 ms synchronous block is measured", async () => {
    const lag = startLoopLag({ intervalMs: 10 });
    try {
      const t0 = lag.now();
      await new Promise((r) => setTimeout(r, 25));
      const until = performance.now() + 120;
      while (performance.now() < until) { /* block */ }
      await new Promise((r) => setTimeout(r, 25));
      const w = lag.window(t0);
      expect(w.maxMs).toBeGreaterThanOrEqual(90);
      expect(w.totalMs).toBeGreaterThanOrEqual(w.maxMs);
      expect(w.maxMs).toBeLessThan(1_000);
    } finally { lag.stop(); }
  });
});
