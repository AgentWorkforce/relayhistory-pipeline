/**
 * Event-loop lag, attributable to a time window: how long this process's loop was blocked (synchronous work,
 * a GC pause, CPU throttling) between two instants, so a failure log can say whether a deadline fired because a
 * backend was slow or because this process could not run its callbacks.
 *
 * A self-rescheduling timer ticks every `intervalMs`; each tick's lateness (now minus when it was due) is one
 * sample, the length of a stall that ended at that instant. This is what perf_hooks.monitorEventLoopDelay
 * measures, but each sample keeps its time, so `window(t0)` reports only the stalls that overlapped
 * [t0, now]. A stall still in progress (or one that just ended before the next tick ran, for example a deadline
 * timer that ran first in the same timers phase) counts as the pending lag up to now.
 *
 * Counts only: milliseconds and a sample count, never an id. The timer is unref'd, so it never holds the
 * process open. Clock and timers are injectable for tests.
 */

export interface LoopLagWindow {
  /** The longest single stall inside the window (only its part inside counts), ms (whole, rounded down). */
  readonly maxMs: number;
  /** The stalled time inside the window, ms (whole, rounded down): the loop could not run callbacks for this long. */
  readonly totalMs: number;
}

export interface LoopLag {
  /** The sampler's clock (ms, monotonic): the same clock `window(since)` takes. */
  now(): number;
  /** The stalls that overlapped [since, now]. */
  window(since: number): LoopLagWindow;
  stop(): void;
}

export interface LoopLagOptions {
  /** Tick period, ms. Default 50: stalls shorter than this are not seen; longer ones are measured to within it. */
  readonly intervalMs?: number;
  /** Samples kept (a ring). Default 1200: one minute at 50 ms. */
  readonly capacity?: number;
  readonly now?: () => number;
  readonly setTimer?: (fn: () => void, ms: number) => { unref?(): unknown };
  readonly clearTimer?: (timer: { unref?(): unknown }) => void;
}

/** Lateness under this is timer jitter, not a stall (ms). */
const JITTER_MS = 2;

export function startLoopLag(options: LoopLagOptions = {}): LoopLag {
  const intervalMs = options.intervalMs ?? 50;
  const capacity = options.capacity ?? 1200;
  const now = options.now ?? (() => performance.now());
  const setTimer = options.setTimer ?? ((fn, ms) => setTimeout(fn, ms));
  const clearTimer = options.clearTimer ?? ((t) => clearTimeout(t as ReturnType<typeof setTimeout>));
  // Ring of [end, lag] pairs: a stall of `lag` ms that ended at `end`.
  const ends = new Float64Array(capacity);
  const lags = new Float64Array(capacity);
  let next = 0, size = 0;
  let due = now() + intervalMs;
  let timer: { unref?(): unknown } | undefined;
  let stopped = false;
  const tick = () => {
    const t = now();
    const lag = t - due;
    if (lag > JITTER_MS) {
      ends[next] = t;
      lags[next] = lag;
      next = (next + 1) % capacity;
      size = Math.min(size + 1, capacity);
    }
    schedule(t);
  };
  const schedule = (t: number) => {
    if (stopped) return;
    due = t + intervalMs;
    timer = setTimer(tick, intervalMs);
    timer.unref?.();
  };
  schedule(now());
  return {
    now,
    window(since: number): LoopLagWindow {
      const t = now();
      let max = 0, total = 0;
      const add = (end: number, lag: number) => {
        // The stall spanned [end - lag, end]; count only its overlap with [since, t].
        const overlap = Math.min(end, t) - Math.max(end - lag, since);
        if (overlap <= 0) return;
        max = Math.max(max, overlap);
        total += overlap;
      };
      for (let i = 0; i < size; i++) {
        const at = (next - 1 - i + capacity) % capacity;
        if (ends[at]! < since) break; // older samples ended earlier still
        add(ends[at]!, lags[at]!);
      }
      // The tick that is overdue right now: a stall that has not been sampled yet.
      if (!stopped && t - due > JITTER_MS) add(t, t - due);
      return { maxMs: Math.floor(max), totalMs: Math.floor(total) };
    },
    stop() {
      stopped = true;
      if (timer) clearTimer(timer);
    },
  };
}

let shared: LoopLag | undefined;

/** The process-wide sampler, started on first use. */
export function processLoopLag(): LoopLag {
  shared ??= startLoopLag();
  return shared;
}
