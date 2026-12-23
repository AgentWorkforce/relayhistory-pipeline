/**
 * shared/loop-yield.ts: a CPU loop over already-settled promises holds the process until it ends; with the
 * yielder, a timer due in the middle runs in the middle.
 */
import { describe, expect, test } from "bun:test";
import { loopYielder } from "../loop-yield.ts";

describe("loopYielder", () => {
  test("under the budget: no yield (undefined); past it: one yield, then the budget restarts", async () => {
    let clock = 0, yields = 0;
    const y = loopYielder(10, () => clock, async () => { yields++; });
    clock = 9;
    expect(y.maybeYield()).toBeUndefined();
    clock = 10;
    await y.maybeYield();
    expect(yields).toBe(1);
    clock = 15;
    expect(y.maybeYield()).toBeUndefined();
    clock = 21;
    await y.maybeYield();
    expect(yields).toBe(2);
  });

  // ~300 ms of synchronous work in 3 ms slices joined only by awaits on settled promises (the canonical chunk
  // reader over cached bodies). A 20 ms timer is due long before the loop ends.
  async function cpuLoop(yielder?: ReturnType<typeof loopYielder>) {
    const started = performance.now();
    let timerAt: number | undefined;
    setTimeout(() => { timerAt = performance.now() - started; }, 20);
    for (let i = 0; i < 100; i++) {
      const until = performance.now() + 3;
      while (performance.now() < until) { /* one chunk's work */ }
      await Promise.resolve();
      await yielder?.maybeYield();
    }
    const loopMs = performance.now() - started;
    await new Promise((r) => setTimeout(r, 0));
    return { timerAt: timerAt!, loopMs };
  }

  test("without it the timer waits for the whole loop; with it the timer runs within about one budget of due", async () => {
    const held = await cpuLoop();
    expect(held.timerAt).toBeGreaterThanOrEqual(held.loopMs - 1);
    const sliced = await cpuLoop(loopYielder(10));
    expect(sliced.timerAt).toBeLessThan(80);
    expect(sliced.timerAt).toBeLessThan(sliced.loopMs / 2);
  });
});
