/**
 * GET /v1/sessions/:sessionId/live: server-sent events over a LiveTail.
 *
 *   ready   {sessionId, source, complete}         the stream is open
 *   events  {events, removed, cursor?, storedAt}  merge by (machineId, source, kind, eventId)
 *   resync  {reason}                              drop the cursor, reload from /events
 *   end     {reason, cursor?}                     reconnect now with `cursor`, or the last one given
 *
 * `cursor` is only on the last frame of an advance, so a client that resumes from
 * the last one it saw can repeat events but never miss one. `complete: true` means
 * the first advance carried the whole session; otherwise older events come from
 * /events, and the client merges the two by the same key.
 *
 * A stream is short (LIVE_MAX_MS, counted from the request's authorization, not the first pull):
 * reconnecting runs the whole bearer, workspace and proxy visibility check again, so no grant
 * outlives it by more than that.
 * Within it, the live pointer of every source, the erasure fences and the operator
 * fence are read again right before each content frame, after its objects were read.
 */
import type { CanonicalIdentity } from "./canonical.ts";
import { CanonicalReadError } from "./canonical.ts";
import { LiveBusy, LiveLoadsBusy, LiveResync, LiveTail, type LiveAdvance } from "./live-tail.ts";

export const LIVE_MAX_MS = 30_000;
/** A client that stopped reading never reaches the end frame: its slot is taken back this long after opening. */
export const LIVE_STALLED_MS = 60_000;
export const LIVE_REFRESH_MS = 5_000;
export const LIVE_HEARTBEAT_MS = 10_000;
const FRAME_CHARS = 256 * 1024;
const READ_MS = 5_000;

/** How soon to look again: fast while the session is moving, slower once it goes quiet. */
export function livePollMs(quietMs: number): number {
  return quietMs < 60_000 ? 150 : quietMs < 600_000 ? 500 : 1_000;
}

export interface LiveStreamOptions {
  tail: LiveTail;
  identity: CanonicalIdentity;
  cursor?: string;
  /** False: the session was erased or fenced since the request was authorized. */
  allowed: () => Promise<boolean>;
  signal: AbortSignal;
  maxMs?: number;
  refreshMs?: number;
  pollMs?: (quietMs: number) => number;
  now?: () => number;
  /**
   * When the request was authorized (the route's clock, taken before any I/O). The stream's time runs from
   * here, not from the client's first pull: a body pulled late, or an open that read slowly, never extends
   * how long content can flow after the bearer and visibility checks. Defaults to the first pull.
   */
  authorizedAt?: number;
}

/** What the request line records: counts and timings only. */
export interface LiveStats { frames: number; events: number; lagMs: number[]; reason: string }

const frame = (event: string, data: unknown) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = () => { clearTimeout(timer); signal.removeEventListener("abort", done); resolve(); };
    const timer = setTimeout(done, ms);
    if (signal.aborted) done(); else signal.addEventListener("abort", done, { once: true });
  });
}

function* frames(advance: LiveAdvance, cursor: string): Generator<string> {
  const storedAt = advance.storedAtMs === null ? null : new Date(advance.storedAtMs).toISOString();
  let batch: unknown[] = [], chars = 0;
  for (const event of advance.events) {
    const length = JSON.stringify(event).length;
    if (batch.length && chars + length > FRAME_CHARS) {
      yield frame("events", { events: batch, removed: [], storedAt });
      batch = []; chars = 0;
    }
    batch.push(event); chars += length;
  }
  yield frame("events", { events: batch, removed: advance.removed, cursor, storedAt });
}

/** `first` is the opening advance: the route reads it before answering, so a refusal is still an HTTP status. */
export async function* liveFrames(options: LiveStreamOptions, first: LiveAdvance, stats: LiveStats): AsyncGenerator<string> {
  const { tail, identity, signal } = options;
  const now = options.now ?? Date.now, pollMs = options.pollMs ?? livePollMs;
  const opened = options.authorizedAt ?? now(), refreshMs = options.refreshMs ?? LIVE_REFRESH_MS;
  // Quiet since the session last moved, not since this stream opened: a stream is shorter than the first slow-down.
  let movedAt = first.storedAtMs === null ? opened : Math.min(opened, first.storedAtMs), refreshedAt = opened, sentAt = opened;
  const deadline = () => AbortSignal.any([signal, AbortSignal.timeout(READ_MS)]);
  const maxMs = options.maxMs ?? LIVE_MAX_MS;
  /** The last position the client was given: an advance cut short is sent again from here. */
  let given = options.cursor;
  const recheck = async () => {
    await tail.verify(deadline());
    if (!(await options.allowed())) throw new LiveResync("not_available");
    refreshedAt = now();
  };
  const emit = async function* (advance: LiveAdvance) {
    stats.frames++; stats.events += advance.events.length;
    if (advance.storedAtMs !== null && stats.lagMs.length < 256) stats.lagMs.push(Math.max(0, now() - advance.storedAtMs));
    const cursor = tail.cursor();
    for (const next of frames(advance, cursor)) {
      // Pulled one at a time, so a slow reader can ask for a frame long after it was read. The age is taken after
      // the check, right before the frame leaves: no content goes out on a stream that has run its time.
      await recheck();
      if (signal.aborted || now() - opened >= maxMs) return false;
      yield next;
    }
    given = cursor;
    tail.delivered();
    return true;
  };
  const renew = () => { stats.reason = "renew"; return frame("end", { reason: "renew", ...(given === undefined ? {} : { cursor: given }) }); };
  try {
    // A body first pulled after its time has run gives nothing but the end frame.
    if (now() - opened >= maxMs) { yield renew(); return; }
    yield frame("ready", { sessionId: identity.sessionId, source: identity.source, complete: tail.complete });
    // The opening snapshot's age says nothing about latency: it is as old as the session's last activity.
    if (!(yield* emit({ ...first, storedAtMs: options.cursor === undefined ? null : first.storedAtMs }))) {
      if (!signal.aborted) yield renew();
      return;
    }
    while (!signal.aborted) {
      if (now() - opened >= maxMs) { yield renew(); return; }
      await sleep(pollMs(now() - movedAt), signal);
      if (signal.aborted) break;
      if (now() - refreshedAt >= refreshMs) await recheck();
      const advance = await tail.poll(deadline());
      if (!advance) {
        if (now() - sentAt >= LIVE_HEARTBEAT_MS) { sentAt = now(); yield ": keep-alive\n\n"; }
        continue;
      }
      movedAt = sentAt = now();
      if (!(yield* emit(advance))) {
        if (!signal.aborted) yield renew();
        return;
      }
    }
    stats.reason = "closed";
  } catch (caught) {
    if (signal.aborted) { stats.reason = "closed"; return; }
    // No manifest load slot for the check before content: nothing was sent past the last cursor, so the client resumes.
    if (caught instanceof LiveLoadsBusy) { yield renew(); return; }
    // Over budget while following: the client reloads, as with any other change it cannot be shown exactly.
    const error = caught instanceof LiveBusy ? new LiveResync("live_busy") : caught;
    stats.reason = error instanceof LiveResync || error instanceof CanonicalReadError ? error.reason : "unavailable";
    // Nothing was sent past the last cursor, so a failed read is resumable; a resync is not.
    if (error instanceof LiveResync || error instanceof CanonicalReadError) yield frame("resync", { reason: stats.reason });
    else yield frame("end", { reason: "unavailable" });
  }
}

/** A live response body that can be ended from outside: `stop` errors it and ends its generator. */
export type LiveBody = ReadableStream<Uint8Array> & { stop(): void };

/**
 * Pulled one frame at a time: a slow reader stops the tail instead of filling memory. A reader that never pulls
 * again is ended with `stop`: the body errors, so the adapter in front (node:http or the Worker runtime) drops the
 * response; `abort` cuts short any read the generator is waiting on; and `close` (which gives the slot back) runs
 * only once the generator has settled, so nothing outlives the slot. `close` runs exactly once on every path.
 */
export function liveBody(generator: AsyncGenerator<string>, close: () => void, abort: () => void = () => {}): LiveBody {
  const encoder = new TextEncoder();
  let control: ReadableStreamDefaultController<Uint8Array> | undefined, ended = false, closed = false;
  const closeOnce = () => { if (!closed) { closed = true; close(); } };
  const settle = () => { abort(); void generator.return(undefined).catch(() => {}).finally(closeOnce); };
  const stream = new ReadableStream<Uint8Array>({
    start(controller) { control = controller; },
    async pull(controller) {
      try {
        const next = await generator.next();
        if (ended) return;
        if (next.done) { ended = true; closeOnce(); controller.close(); } else controller.enqueue(encoder.encode(next.value));
      } catch (error) { if (ended) return; ended = true; closeOnce(); controller.error(error); }
    },
    cancel() { if (ended) return; ended = true; settle(); },
  }, { highWaterMark: 0 });
  return Object.assign(stream, {
    stop() {
      if (ended) return;
      ended = true;
      try { control?.error(new Error("live_stalled")); } catch { /* already closed */ }
      settle();
    },
  });
}

/** A slot: release it once, and charge it what the stream holds once that is known. */
export type LiveLease = (() => void) & { charge(bytes: number): boolean };

/**
 * Bounds open streams by count and by what they hold in memory: each keeps a window of recent records and its
 * parsed manifests (LiveTail.heldBytes). A refused one falls back to polling /events.
 * A slot and its charge are held until its stream releases it (after the generator settles), never reclaimed by
 * age. A request the runtime kills outright (a Worker over a limit) runs no release: its slot stays taken until the
 * isolate is recycled, which fails safe (new streams get live_busy and use /events).
 */
export class LiveSlots {
  private readonly open = new Map<symbol, { user: string; bytes: number }>();
  constructor(private readonly max = 256, private readonly perUser = 32, private readonly now: () => number = Date.now,
    // A quarter of the charts' 512Mi read API limit; streams of one session share its manifest here, so this overcounts.
    private readonly budgetBytes = 128 * 1024 * 1024) {}
  take(user: string): LiveLease | null {
    let held = 0;
    for (const slot of this.open.values()) if (slot.user === user) held++;
    if (this.open.size >= this.max || held >= this.perUser) return null;
    const id = Symbol();
    this.open.set(id, { user, bytes: 0 });
    const release = () => { this.open.delete(id); };
    return Object.assign(release, {
      /** False, and nothing charged: the stream would take the open streams past the budget. */
      charge: (bytes: number) => {
        const slot = this.open.get(id);
        if (!slot) return false;
        let total = 0;
        for (const [other, s] of this.open) if (other !== id) total += s.bytes;
        if (total + bytes > this.budgetBytes) return false;
        slot.bytes = bytes;
        return true;
      },
    });
  }
}
