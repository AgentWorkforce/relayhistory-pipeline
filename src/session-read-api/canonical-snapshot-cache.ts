/**
 * Two process-wide caches that make a large session open fast without dropping any check the canonical read makes.
 * SharedSnapshots is used only by the self-host read API (service-canonical.ts). ChunkBodies is used there and by
 * the search indexer (session-pipeline Lambda and self-host consumer, SEARCH_INDEX_CHUNK_CACHE_BYTES).
 *
 * SharedSnapshots: one canonical read per (identity, source generation), shared by every request that asks for it.
 *   A dashboard open asks for the same snapshot three or more times at once (events page 1, its message ids, turns,
 *   timing), and every later page asks again. Each of those used to read and validate the whole manifest on its own
 *   (2,765 chunk GETs for a 61 MB session, every time). Now the first request starts one read, the others join it,
 *   and the finished snapshot is kept in a byte-bounded LRU. The read is not tied to the request that started it:
 *   it runs under its own build deadline, so a session slower than one request's deadline still finishes, and the
 *   retry the 503 asks for (Retry-After: 1) is served from the cache instead of starting over.
 *
 *   Whole-manifest validation still runs, unchanged, once per generation: the cached value is exactly what
 *   canonicalSnapshot returned after every check passed (pointer/manifest identity, prefix, hash chain, every chunk's
 *   stored and raw digest, scrub markers, record counts, scope bounds, the fold and the directory metadata, and its
 *   own before/after pointer recheck). A request is served a cached snapshot only when its own tenant-bound pointer
 *   read (the authorization boundary) yields the same source generation, which hashes the identity and every live
 *   pointer tuple (manifest key, revision, raw-chain digest, machine, user, bucket, provider, format); a read that
 *   finds a different generation than its waiters asked for is kept under the one it found, and its waiters get
 *   `superseded` (a retry, which reads its own pointers again) instead of a value they did not authorize. A new upload,
 *   an erasure or a pointer move changes the generation, so it is never served stale; per-request checks after the
 *   read (erasure tombstones, operator fences) still run on every request. A failed read is never cached.
 *
 * ChunkBodies: stored chunk bodies by content address. A chunk key names the chunk's raw SHA-256 and its manifest
 *   entry names its stored SHA-256, so the bytes behind (key, stored_sha256) never change. A body is kept only after
 *   its stored digest matched; every read of a kept body still runs the reader's own checks on it (stored size and
 *   digest, bounded zstd, raw digest, UTF-8, record counts). What it saves is the GET: the next generation of a live
 *   session fetches only its new chunks. The scrub marker and reader maximum are part of the cache key, so a kept
 *   body is only returned where the same object-metadata scrub check already passed. With a reader maximum
 *   (READER_MAX_RULESET) set, each chunk object's own scrub metadata is checked on every read, so the cache is not
 *   used at all there (bounded-prefetch.ts readChunkBody).
 *
 * Both are bounded by bytes and evict least recently used first. Neither is used by the hosted read Worker or
 * Lambda, nor by share-transcript (its proof must rest on its own reads of every pointer and object). The search
 * indexer (session-pipeline Lambda and self-host consumer) uses ChunkBodies only, behind
 * SEARCH_INDEX_CHUNK_CACHE_BYTES.
 */

/**
 * A cache byte budget from `env[name]`: undefined when unset or empty (the cache is off); a plain whole number of bytes
 * or one with a MiB / GiB suffix, 1MiB..8GiB. Throws naming the variable and range (never the value); never clamps.
 */
export function cacheBytes(env: Record<string, string | undefined>, name: string): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw === "") return undefined;
  const MiB = 1024 * 1024;
  const m = /^([1-9][0-9]{0,12})(MiB|GiB)?$/u.exec(raw);
  const value = m ? Number(m[1]) * (m[2] === "GiB" ? 1024 * MiB : m[2] === "MiB" ? MiB : 1) : NaN;
  if (!Number.isSafeInteger(value) || value < MiB || value > 8 * 1024 * MiB)
    throw new Error(`${name} must be a whole number of bytes (optional MiB or GiB suffix) in 1MiB..8GiB`);
  return value;
}

/** A finished, cacheable read: its value and what it is charged against the byte budget. */
export interface Built<T> {
  value: T;
  /** Bytes charged; a value costing more than the whole budget is returned but not kept. */
  cost: number;
  /** The key the value really belongs to, when the read observed a newer generation than it was asked for. */
  key?: string;
}

export interface SharedSnapshotsOptions {
  /** Byte budget of finished snapshots (estimated cost, see Built.cost). */
  maxBytes: number;
  /** The longest one shared read may run, whoever is waiting for it. */
  buildDeadlineMs: number;
  /** Reads running at once; past it a request reads on its own, unshared, under its own signal (as before). */
  maxBuilds: number;
  /**
   * The error the waiters of `key` get when the read found a different generation (Built.key): the value is kept under
   * the generation it is, and nobody whose own pointer read authorized only `key` is handed it.
   */
  superseded: () => Error;
}

type Entry<T> = { value: T; cost: number; group: string };
/**
 * The least any kept value is charged, whatever its payload: a session with no or few chunks still costs its map
 * entry, generation and rows, so many small sessions cannot grow the cache past its budget at a charge of zero.
 */
export const SNAPSHOT_MIN_CHARGE = 64 * 1024;
/** Kept snapshots at most, whatever their charge. */
export const SNAPSHOT_MAX_ENTRIES = 1024;
/** The least a kept chunk body is charged (its map entry and key). */
export const CHUNK_MIN_CHARGE = 1024;

/** Rejects when `signal` aborts, without cancelling `work` (other waiters may still want it). */
function until<T>(work: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) return Promise.reject(signal.reason ?? new Error("aborted"));
  return new Promise<T>((resolve, reject) => {
    const stop = () => reject(signal.reason ?? new Error("aborted"));
    signal.addEventListener("abort", stop, { once: true });
    // Both handlers settle this promise; no `.finally` chain, which would re-reject with nobody listening.
    const done = () => signal.removeEventListener("abort", stop);
    work.then((value) => { done(); resolve(value); }, (error) => { done(); reject(error); });
  });
}

export class SharedSnapshots<T> {
  readonly #done = new Map<string, Entry<T>>();
  readonly #running = new Map<string, Promise<T>>();
  #bytes = 0;
  constructor(readonly options: SharedSnapshotsOptions) {}

  /** Finished snapshots held and their charged bytes (tests, logs). */
  get stats(): { entries: number; bytes: number; running: number } {
    return { entries: this.#done.size, bytes: this.#bytes, running: this.#running.size };
  }

  /**
   * The value for `key`: from the cache, by joining the read already running for it, or by starting one. `signal`
   * ends only this caller's wait. `build` receives the shared read's own signal (aborted at the build deadline).
   * `group` names what `key` is a version of (one session): keeping a value drops every other kept value of its
   * group, so a live session holds one snapshot, its newest, not one per upload.
   */
  get(group: string, key: string, build: (signal: AbortSignal) => Promise<Built<T>>, signal: AbortSignal): Promise<T> {
    const hit = this.#done.get(key);
    if (hit) {
      // Most recently used last.
      this.#done.delete(key);
      this.#done.set(key, hit);
      return Promise.resolve(hit.value);
    }
    const running = this.#running.get(key);
    if (running) return until(running, signal);
    if (this.#running.size >= this.options.maxBuilds)
      return build(signal).then((built) => {
        if (built.key !== undefined && built.key !== key) throw this.options.superseded();
        return built.value;
      });
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(new Error("canonical snapshot build deadline")), this.options.buildDeadlineMs);
    timer.unref?.();
    const work = (async () => {
      try {
        const built = await build(controller.signal);
        this.#keep(group, built.key ?? key, built);
        if (built.key !== undefined && built.key !== key) throw this.options.superseded();
        return built.value;
      } finally {
        clearTimeout(timer);
        controller.abort();
        this.#running.delete(key);
      }
    })();
    // Nobody may be waiting any more when it settles: never an unhandled rejection.
    work.catch(() => {});
    this.#running.set(key, work);
    return until(work, signal);
  }

  /** Forget every kept value of `group` (its source has no live pointer any more: erased or deleted). */
  drop(group: string): void {
    for (const [k, e] of this.#done)
      if (e.group === group) { this.#bytes -= e.cost; this.#done.delete(k); }
  }

  #keep(group: string, key: string, built: Built<T>): void {
    if (!(built.cost >= 0)) return;
    const cost = Math.max(built.cost, SNAPSHOT_MIN_CHARGE);
    if (cost > this.options.maxBytes) return;
    for (const [k, e] of this.#done)
      if (k === key || e.group === group) { this.#bytes -= e.cost; this.#done.delete(k); }
    this.#done.set(key, { value: built.value, cost, group });
    this.#bytes += cost;
    for (const [k, e] of this.#done) {
      if (this.#bytes <= this.options.maxBytes && this.#done.size <= SNAPSHOT_MAX_ENTRIES) break;
      this.#done.delete(k);
      this.#bytes -= e.cost;
    }
  }
}

/** Stored chunk bodies by content address (see the header). */
export class ChunkBodies {
  readonly #bodies = new Map<string, Uint8Array>();
  #bytes = 0;
  constructor(readonly maxBytes: number) {}

  get stats(): { entries: number; bytes: number } {
    return { entries: this.#bodies.size, bytes: this.#bytes };
  }

  static key(objectKey: string, storedSha256: string, marker: unknown, maximum: number | undefined): string {
    return JSON.stringify([objectKey, storedSha256, marker ?? null, maximum ?? null]);
  }

  get(key: string): Uint8Array | undefined {
    const body = this.#bodies.get(key);
    if (body) { this.#bodies.delete(key); this.#bodies.set(key, body); }
    return body;
  }

  /** Keep `body` (its stored digest already matched). A body larger than the whole budget is not kept. */
  set(key: string, body: Uint8Array): void {
    const charge = (b: Uint8Array) => Math.max(b.byteLength, CHUNK_MIN_CHARGE);
    if (charge(body) > this.maxBytes || this.#bodies.has(key)) return;
    this.#bodies.set(key, body);
    this.#bytes += charge(body);
    for (const [k, b] of this.#bodies) {
      if (this.#bytes <= this.maxBytes) break;
      this.#bodies.delete(k);
      this.#bytes -= charge(b);
    }
  }
}
