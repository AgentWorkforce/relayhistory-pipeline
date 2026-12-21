/**
 * "This session's manifest moved": a Postgres NOTIFY from ingest to the self-host indexer, so a
 * session is indexed as it is stored instead of at the next scheduled scan.
 *
 * It is a hint, never the record. The payload is only a sealed manifest key; the indexer re-reads that
 * manifest under its session lock like any other event, so a lost, repeated or forged
 * notification can cost a little work but cannot change what is indexed. The scheduled scan
 * stays the authority and finds whatever a hint missed. No table, grant or migration.
 *
 * Postgres cannot restrict who listens: any role that can log in to this database can. So the keys,
 * which name orgs, machines and sessions, go out sealed (hint-seal.ts), and only a service that can
 * read the install's bucket can open one. Only the self-host services send them.
 *
 * With INGEST_LEDGER=s3 this is the only statement an admission sends to Postgres. It goes out
 * after the commit and nothing waits for it, so uploads are accepted the same with Postgres down.
 */
import pg, { type ClientConfig } from "pg";
import { log, errorFields } from "./log.ts";

export const MANIFEST_ADVANCED_CHANNEL = "sessions_manifest_advanced";
export const MANIFEST_ADVANCED_SQL = "SELECT pg_notify($1, k) FROM unnest($2::text[]) AS k";
/** NOTIFY refuses payloads of 8000 bytes or more, and a sealed key is a third longer. */
const MAX_KEY_BYTES = 5_800;
const MAX_WAITING = 1_000;

/** Longer than the pool's own connect and statement limits, so only a connection that stopped answering meets it. */
const SEND_MS = 8_000;
/** Statements given up on but not settled. At this many, hints are dropped until one settles: never a third connection. */
const MAX_STUCK = 2;

/** hint-seal.ts; `open` answers null for what this install did not seal. */
export interface Seal { seal(key: string): Promise<string>; open(payload: string): Promise<string | null> }
type Run = (text: string, params: unknown[]) => Promise<unknown>;

/**
 * Sends after the commit, off the request path: one statement in flight, keys that repeat meanwhile sent once.
 * A statement that never answers is given up on after `sendMs`, so the hints after it still go out.
 */
export function manifestAdvancedNotifier(run: Run, seal: Pick<Seal, "seal">, sendMs = SEND_MS): (keys: readonly string[]) => void {
  const waiting = new Set<string>();
  let sending = false, stuck = 0;
  const send = (keys: string[]) => new Promise<void>((resolve, reject) => {
    let late = false;
    const timer = setTimeout(() => { late = true; stuck++; reject(new Error("manifest advance hint timed out")); }, sendMs);
    const settle = (done: () => void) => { clearTimeout(timer); if (late) stuck--; else done(); };
    Promise.all(keys.map((key) => seal.seal(key))).then((sealed) => run(MANIFEST_ADVANCED_SQL, [MANIFEST_ADVANCED_CHANNEL, sealed])).then(() => settle(resolve), (error: unknown) => settle(() => reject(error)));
  });
  const drain = async () => {
    sending = true;
    try {
      while (waiting.size > 0) {
        const keys = [...waiting].slice(0, 100);
        for (const key of keys) waiting.delete(key);
        if (stuck >= MAX_STUCK) { log.warn("manifest advance hint not sent", { count: keys.length, reason: "not_answering" }); continue; }
        try { await send(keys); }
        catch (error) { log.warn("manifest advance hint not sent", { count: keys.length, ...errorFields(error) }); }
      }
    } finally { sending = false; }
  };
  return (keys) => {
    for (const key of keys)
      if (waiting.size < MAX_WAITING && Buffer.byteLength(key) <= MAX_KEY_BYTES) waiting.add(key);
    if (!sending && waiting.size > 0) void drain();
  };
}

export interface AdvanceListener { close(): Promise<void> }

/** Holds one connection on the channel and reopens it when it drops. `onKey` must not throw. */
export function listenManifestAdvanced(config: ClientConfig, seal: Pick<Seal, "open">, onKey: (key: string) => void, retryMs = 5_000): AdvanceListener {
  let client: pg.Client | undefined, timer: ReturnType<typeof setTimeout> | undefined, closed = false;
  const again = (failed: pg.Client, error?: unknown) => {
    if (client !== failed) return;
    client = undefined;
    void failed.end().catch(() => {});
    if (closed) return;
    log.warn("manifest advance listener disconnected; the scheduled scan covers the gap", error ? errorFields(error) : {});
    timer = setTimeout(() => void open(), retryMs);
  };
  const open = async () => {
    const next = new pg.Client({ ...config, keepAlive: true, connectionTimeoutMillis: 5_000 });
    client = next;
    next.on("error", (error) => again(next, error));
    next.on("end", () => again(next));
    next.on("notification", (m) => {
      if (m.channel !== MANIFEST_ADVANCED_CHANNEL || !m.payload) return;
      // One that does not open was forged, or sealed with a key not read yet: the scan finds the session.
      seal.open(m.payload).then((key) => { if (key !== null) onKey(key); }, (error: unknown) => log.warn("manifest advance hint not opened", errorFields(error)));
    });
    try {
      await next.connect();
      await next.query(`LISTEN ${MANIFEST_ADVANCED_CHANNEL}`);
      log.info("manifest advance listener ready", {});
    } catch (error) { again(next, error); }
  };
  void open();
  return {
    async close() {
      closed = true;
      clearTimeout(timer);
      const open = client;
      client = undefined;
      await open?.end().catch(() => {});
    },
  };
}

/**
 * Runs `work` for each hinted key, one at a time. A key hinted while it waits runs once; one
 * hinted while it runs, runs again. Each key then rests for `duty` times what its last run
 * took (at least `gapMs`, at most `restMs`), so a large session that keeps moving cannot hold the lane.
 * With `failureRestMs`, a key whose run failed `n` times in a row rests at least `gapMs` x 2^n (at most
 * `failureRestMs`) instead, so a pass that keeps failing backs off; a successful run resets it.
 */
export class AdvanceLane {
  private readonly due = new Map<string, number>();
  private readonly rest = new Map<string, number>();
  private readonly failures = new Map<string, number>();
  private timer: ReturnType<typeof setTimeout> | undefined;
  private running: Promise<void> | undefined;
  private closed = false;

  constructor(private readonly work: (key: string) => Promise<void>,
    private readonly pace: { gapMs: number; duty: number; restMs: number; failureRestMs?: number }, private readonly now: () => number = Date.now) {}

  hint(key: string): void {
    if (this.closed || this.due.has(key) || this.due.size >= MAX_WAITING) return;
    this.due.set(key, Math.max(this.now(), this.rest.get(key) ?? 0));
    this.schedule();
  }

  /** Stops taking work and waits for the run in progress. */
  async close(): Promise<void> {
    this.closed = true;
    clearTimeout(this.timer);
    this.due.clear();
    await this.running;
  }

  private schedule(): void {
    if (this.closed || this.running || this.due.size === 0) return;
    clearTimeout(this.timer);
    let key = "", at = Infinity;
    for (const [k, t] of this.due) if (t < at) { key = k; at = t; }
    this.timer = setTimeout(() => {
      this.due.delete(key);
      this.running = this.run(key).finally(() => { this.running = undefined; this.schedule(); });
    }, Math.max(0, at - this.now()));
  }

  private async run(key: string): Promise<void> {
    const started = this.now();
    let failed = false;
    try { await this.work(key); }
    catch (error) { failed = true; log.warn("manifest advance pass failed; the scheduled scan retries", errorFields(error)); }
    const ended = this.now();
    for (const [k, t] of this.rest) if (t <= ended) this.rest.delete(k);
    let rest = Math.min(this.pace.restMs, Math.max(this.pace.gapMs, (ended - started) * this.pace.duty));
    if (this.pace.failureRestMs !== undefined) {
      const n = failed ? (this.failures.get(key) ?? 0) + 1 : 0;
      this.failures.delete(key);
      if (n > 0) {
        // Bounded like the waiting keys: past the cap the oldest streak is forgotten (it then backs off from 1 again).
        if (this.failures.size >= MAX_WAITING) this.failures.delete(this.failures.keys().next().value!);
        this.failures.set(key, n);
        rest = Math.max(rest, Math.min(this.pace.failureRestMs, this.pace.gapMs * 2 ** Math.min(n, 30)));
      }
    }
    const until = ended + rest;
    this.rest.set(key, until);
    const waiting = this.due.get(key);
    if (waiting !== undefined && waiting < until) this.due.set(key, until);
  }
}
