/**
 * One read request's timing, for its failure log line only (app.ts fail and the session-open retry line): where an
 * index-backed or canonical read spent its deadline. Fixed field names and whole milliseconds or counts; never a
 * query, an id or any content.
 *
 *   step_<step>_ms       each deadline step's elapsed time, summed over its runs (coverage runs twice in a search)
 *                        (page.ts DeadlineStep, plus `canonical` for the session open's object read); a step still
 *                        running is measured up to the snapshot
 *   os_<hop>_ms          the search backend's hops (contracts.ts SearchHopPhase), summed over its requests
 *   os_presend_ms        index step start until its first request was dispatched (credentials, signing, waits)
 *   os_took_ms           the engine's own query time (OpenSearch `took`) of the last search it answered
 *   os_attempts          requests dispatched; os_retries: backoff sleeps between attempts
 *   os_phase             the hop the backend was in at the snapshot: `done` means it had answered and parsed
 *   loop_lag_max_ms      the longest event-loop stall during the request (shared/loop-lag.ts)
 *   loop_lag_total_ms    the time the loop was stalled during the request
 *   pool_total/idle/waiting  the read pool's connections and queued acquisitions at the snapshot
 *   elapsed_ms           since the request entered the service
 *
 * How to read it: a timeout with os_phase=done, or with loop_lag_total_ms close to the overrun, was this process
 * (blocked loop or CPU), not the backend. os_phase=send with low loop lag was the network or the backend.
 * pool_waiting > 0 on a coverage/partials timeout was the read pool.
 */
import { SEARCH_HOP_PHASES, type SearchHopPhase, type SearchTrace } from "@rhc/search-index/contracts.ts";
import type { LoopLag } from "../shared/loop-lag.ts";

export const TIMED_STEPS = ["coverage", "partials", "partials_scan", "index", "canonical"] as const;
export type TimedStep = typeof TIMED_STEPS[number];

/** The read pool's state (pg.Pool totalCount / idleCount / waitingCount). */
export interface PoolStats {
  readonly total: number;
  readonly idle: number;
  readonly waiting: number;
}

/** The log fields ReadTiming.fields() may emit (shared/log.ts allowlists them as bounded counts, os_phase as an enum). */
export const READ_TIMING_COUNT_FIELDS = [
  ...TIMED_STEPS.map((s) => `step_${s}_ms`),
  ...SEARCH_HOP_PHASES.filter((p) => p !== "done").map((p) => `os_${p}_ms`),
  "os_presend_ms", "os_took_ms", "os_attempts", "os_retries",
  "loop_lag_max_ms", "loop_lag_total_ms",
  "pool_total", "pool_idle", "pool_waiting",
  "elapsed_ms",
] as const;

const ms = (v: number) => Math.max(0, Math.floor(v));

export class ReadTiming implements SearchTrace {
  private readonly started: number;
  private readonly now: () => number;
  /** Per step: the finished runs' total, and the start of the run still open. */
  private readonly steps = new Map<TimedStep, { done: number; open?: number }>();
  private readonly hops = new Map<SearchHopPhase, number>();
  private phase: { name: SearchHopPhase; start: number } | undefined;
  private attempts = 0;
  private retries = 0;
  private firstSend: number | undefined;
  private indexStart: number | undefined;
  private tookMs: number | undefined;

  constructor(
    private readonly lag?: LoopLag,
    private readonly pool?: () => PoolStats,
    now?: () => number,
  ) {
    this.now = now ?? lag?.now.bind(lag) ?? (() => performance.now());
    this.started = this.now();
  }

  stepStarted(step: TimedStep): void {
    const s = this.steps.get(step);
    const t = this.now();
    if (step === "index") this.indexStart ??= t;
    if (s) s.open ??= t;
    else this.steps.set(step, { done: 0, open: t });
  }

  stepEnded(step: TimedStep): void {
    const s = this.steps.get(step);
    if (s?.open === undefined) return;
    s.done += this.now() - s.open;
    s.open = undefined;
  }

  /** SearchTrace: the backend starts `phase`; the previous hop ends here. */
  hop(phase: SearchHopPhase): void {
    const t = this.now();
    if (this.phase) this.hops.set(this.phase.name, (this.hops.get(this.phase.name) ?? 0) + (t - this.phase.start));
    if (phase === "send") {
      this.attempts += 1;
      this.firstSend ??= t;
    }
    if (phase === "retry_wait") this.retries += 1;
    this.phase = { name: phase, start: t };
  }

  /** SearchTrace: the engine's own query time of a search it answered. */
  took(ms: number): void {
    this.tookMs = ms;
  }

  /** A step's elapsed time so far (summed over its runs), or undefined if it never ran. */
  stepMs(step: TimedStep): number | undefined {
    const s = this.steps.get(step);
    return s ? ms(s.done + (s.open !== undefined ? this.now() - s.open : 0)) : undefined;
  }

  /** The bounded log fields as of now (a running step or hop counts up to now). */
  fields(): Record<string, number | string> {
    const t = this.now();
    const out: Record<string, number | string> = { elapsed_ms: ms(t - this.started) };
    for (const [step, s] of this.steps) out[`step_${step}_ms`] = ms(s.done + (s.open !== undefined ? t - s.open : 0));
    if (this.phase) {
      out.os_phase = this.phase.name;
      for (const p of SEARCH_HOP_PHASES) {
        if (p === "done") continue;
        const open = this.phase.name === p ? t - this.phase.start : 0;
        const total = (this.hops.get(p) ?? 0) + open;
        if (total > 0 || this.hops.has(p) || this.phase.name === p) out[`os_${p}_ms`] = ms(total);
      }
      out.os_attempts = this.attempts;
      if (this.tookMs !== undefined) out.os_took_ms = ms(this.tookMs);
      if (this.retries > 0) out.os_retries = this.retries;
      if (this.indexStart !== undefined && this.firstSend !== undefined) out.os_presend_ms = ms(this.firstSend - this.indexStart);
    }
    if (this.lag) {
      const w = this.lag.window(this.started);
      out.loop_lag_max_ms = w.maxMs;
      out.loop_lag_total_ms = w.totalMs;
    }
    if (this.pool) {
      try {
        const p = this.pool();
        out.pool_total = p.total;
        out.pool_idle = p.idle;
        out.pool_waiting = p.waiting;
      } catch { /* diagnostics only */ }
    }
    return out;
  }
}
