/**
 * A time-budgeted yield to the event loop for long CPU-bound loops that only ever await already-settled promises.
 *
 * `await` on a settled promise continues in a microtask, and microtasks run before the loop gets back to timers or
 * sockets. A loop over cached or prefetched data (the canonical chunk reader with its body cache or a deep prefetch
 * window: zstd, SHA-256, UTF-8 decode and JSON.parse per chunk, all synchronous) therefore holds the whole process
 * for its entire run: every other request's reply sits unread in its socket and every deadline timer fires late,
 * often before the reply that already arrived is handled (libuv runs expired timers before it polls).
 *
 * `maybeYield()` returns undefined while the loop has run less than `budgetMs` since it last yielded, so the common
 * path costs one clock read; past the budget it returns a promise that settles on the next macrotask
 * (setImmediate, after pending I/O is polled), so other requests' callbacks run between slices.
 */
export interface LoopYielder {
  maybeYield(): Promise<void> | undefined;
}

export const LOOP_YIELD_BUDGET_MS = 10;

export function loopYielder(
  budgetMs = LOOP_YIELD_BUDGET_MS,
  now: () => number = () => performance.now(),
  yieldOnce: () => Promise<void> = () => new Promise<void>((resolve) => setImmediate(resolve)),
): LoopYielder {
  let last = now();
  return {
    maybeYield() {
      if (now() - last < budgetMs) return undefined;
      return yieldOnce().then(() => { last = now(); });
    },
  };
}
