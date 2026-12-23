/**
 * READ_API_CANONICAL_DIAGNOSTICS (self-host service only, service-canonical.ts; default off): one log line per
 * canonical read, so a slow open can be explained from logs alone.
 *
 * The line carries a server-generated request tag (`canonical_request_tag`, 8 random hex per request, also on that
 * request's request line; never the caller's x-correlation-id, which a caller controls), how the read was served
 * (`canonical_cache`), phase durations (only for phases the read entered), the phase it was in (`canonical_phase`) and
 * whether it had finished (`canonical_read_finished`), counts
 * and closed failure codes. Every field is on the log allowlist (src/shared/log.ts) with a closed shape: an enum or a
 * bounded integer. It never carries a session, org or workspace id, a hash
 * of one, a source generation, an object key, or an error's text, and it does not change `error_code` anywhere.
 *
 * A failed read is described only by closed sets (src/shared/log.ts), never by free codes: `canonical_reason` (the
 * CanonicalReadError reason, CANONICAL_REASON_VALUES), `canonical_detail` (its first detail code,
 * CANONICAL_DETAIL_VALUES) with `canonical_detail_count`, or `canonical_store_error` (an ObjectStoreError's code,
 * CANONICAL_STORE_ERROR_VALUES). Anything outside its set is sent as `other`.
 *
 * canonical_cache values:
 *   uncached   the snapshot cache is off (READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES unset): the request read on its own
 *   unserved   the snapshot cache is on, but the request failed before it was served (its pointer lookup failed)
 *   absent     no live pointer: nothing to read
 *   hit        served a kept snapshot of the request's generation
 *   joined     waited for a read another request had already started
 *   built      started the shared read itself (only this line carries the read's phases)
 *   unshared   too many shared reads running: read on its own, unshared
 */
import { AsyncLocalStorage } from "node:async_hooks";
import { randomBytes } from "node:crypto";
import { CANONICAL_CACHE_VALUES, CANONICAL_DETAIL_VALUES, CANONICAL_REASON_VALUES, CANONICAL_STORE_ERROR_VALUES, logLine } from "../shared/log.ts";
import { CanonicalReadError } from "./canonical.ts";

/**
 * The request a canonical read runs for, set by the read API's first middleware (app.ts): a server-generated tag (never
 * caller input) and whether any diagnostic line used it (then the request line carries it too, so the two join).
 */
export interface CanonicalRequestDiagnostics { tag: string; used: boolean }
export const canonicalRequestContext = new AsyncLocalStorage<CanonicalRequestDiagnostics>();
/** A fresh request tag: 8 lowercase hex from the CSPRNG (LOG_TAG_SHAPE). */
export const newCanonicalRequestTag = (): string => randomBytes(4).toString("hex");

export type CanonicalCacheOutcome = "uncached" | "unserved" | "absent" | "hit" | "joined" | "built" | "unshared";
/** The log allowlist's closed set for `canonical_cache` (src/shared/log.ts), re-exported for the tests' parity check. */
export { CANONICAL_CACHE_VALUES };

export type CanonicalReadPhase = "manifests" | "chunks" | "projection" | "done";
/**
 * One read's phases and counts (readCanonicalScope fills it in when given one). A phase's time is undefined until the
 * read enters it, then the time spent in it, including when the read ended there by a throw or an early return.
 * `phase` is the last phase entered: "done" means the read finished.
 */
export interface CanonicalReadTimings {
  phase?: CanonicalReadPhase;
  manifestMs?: number;
  chunkMs?: number;
  projectMs?: number;
  chunks: number;
  rawBytes: number;
  chunkCacheHits: number;
  chunkCacheMisses: number;
}
export const newCanonicalReadTimings = (): CanonicalReadTimings => ({ chunks: 0, rawBytes: 0, chunkCacheHits: 0, chunkCacheMisses: 0 });

/**
 * A phase clock over `timings`: `enter(p)` closes the open phase (adding its elapsed time) and opens `p`; `close()`
 * adds the open phase's elapsed time so far. readCanonicalScope closes it in a finally, so a phase that throws or
 * returns early still reports the time it took.
 */
export function canonicalPhaseClock(timings: CanonicalReadTimings, now: () => number = () => performance.now()) {
  let at = now();
  const close = () => {
    const t = now(), spent = t - at;
    at = t;
    if (timings.phase === "manifests") timings.manifestMs = (timings.manifestMs ?? 0) + spent;
    else if (timings.phase === "chunks") timings.chunkMs = (timings.chunkMs ?? 0) + spent;
    else if (timings.phase === "projection") timings.projectMs = (timings.projectMs ?? 0) + spent;
  };
  return {
    enter(phase: CanonicalReadPhase) {
      close();
      timings.phase = phase;
      if (phase === "manifests") timings.manifestMs ??= 0;
      else if (phase === "chunks") timings.chunkMs ??= 0;
      else if (phase === "projection") timings.projectMs ??= 0;
    },
    close,
  };
}

/** READ_API_CANONICAL_DIAGNOSTICS: exactly "true" is on; unset, "" or "false" is off; anything else fails startup. */
export function canonicalDiagnosticsEnabled(env: NodeJS.ProcessEnv): boolean {
  const raw = env.READ_API_CANONICAL_DIAGNOSTICS;
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  throw new Error("session read api: READ_API_CANONICAL_DIAGNOSTICS must be true or false");
}

/** A chunk body store that counts its hits and misses into `timings` (a per-read view over the shared one). */
export function countingChunkStore<S extends { get(key: string): Uint8Array | undefined; set(key: string, body: Uint8Array): void }>(
  store: S, timings: CanonicalReadTimings,
): { get(key: string): Uint8Array | undefined; set(key: string, body: Uint8Array): void } {
  return {
    get(key) {
      const body = store.get(key);
      if (body) timings.chunkCacheHits++; else timings.chunkCacheMisses++;
      return body;
    },
    set: (key, body) => store.set(key, body),
  };
}

export interface CanonicalReadDiagnostic {
  cache: CanonicalCacheOutcome;
  ok: boolean;
  totalMs: number;
  pointerMs?: number;
  waitMs?: number;
  /** Only on the line of the request that ran the read (built, unshared, uncached). */
  read?: CanonicalReadTimings;
  /** The error a failed read threw (mapped to closed sets by canonicalDiagnosticFields; never its text). */
  error?: unknown;
}

/** A value in `set`, else `other`. */
const closed = (set: ReadonlySet<string>, value: unknown): string => (typeof value === "string" && set.has(value) ? value : "other");

/** A failed read's closed fields (see the header). */
export function canonicalErrorFields(error: unknown): Record<string, unknown> {
  if (error instanceof CanonicalReadError)
    return {
      canonical_reason: closed(CANONICAL_REASON_VALUES, error.reason),
      ...(error.details.length ? { canonical_detail: closed(CANONICAL_DETAIL_VALUES, error.details[0]), canonical_detail_count: Math.min(error.details.length, 64) } : {}),
    };
  const e = error as { name?: unknown; code?: unknown } | null;
  if (e?.name === "ObjectStoreError") return { canonical_reason: "other", canonical_store_error: closed(CANONICAL_STORE_ERROR_VALUES, e.code) };
  return { canonical_reason: "other" };
}

/** The line's fields, exactly as they are handed to the log allowlist (whole milliseconds, as read-timing.ts). */
export function canonicalDiagnosticFields(d: CanonicalReadDiagnostic): Record<string, unknown> {
  const ms = (v: number | undefined) => (v === undefined ? undefined : Math.max(0, Math.floor(v)));
  const request = canonicalRequestContext.getStore();
  if (request) request.used = true;
  return {
    ...(request ? { canonical_request_tag: request.tag } : {}),
    canonical_cache: d.cache,
    outcome: d.ok ? "ok" : "failed",
    duration_ms: ms(d.totalMs),
    ...(d.pointerMs !== undefined ? { canonical_pointer_ms: ms(d.pointerMs) } : {}),
    ...(d.waitMs !== undefined ? { canonical_wait_ms: ms(d.waitMs) } : {}),
    ...(d.read ? {
      // Only the phases the read entered; an absent one never started.
      ...(d.read.manifestMs !== undefined ? { canonical_manifest_ms: ms(d.read.manifestMs) } : {}),
      ...(d.read.chunkMs !== undefined ? { canonical_chunk_ms: ms(d.read.chunkMs) } : {}),
      ...(d.read.projectMs !== undefined ? { canonical_project_ms: ms(d.read.projectMs) } : {}),
      ...(d.read.phase ? { canonical_phase: d.read.phase } : {}),
      canonical_read_finished: d.read.phase === "done",
      chunk_count: d.read.chunks,
      bytes_raw: d.read.rawBytes,
      chunk_cache_hits: d.read.chunkCacheHits,
      chunk_cache_misses: d.read.chunkCacheMisses,
    } : {}),
    ...(d.ok || d.error === undefined ? {} : canonicalErrorFields(d.error)),
  };
}

/**
 * Writes the diagnostic line (allowlist-filtered by logLine) to `sink`, stdout by default. Never throws: a failing
 * sink or field must not turn a served read into an error or replace the read's own error.
 */
export function emitCanonicalDiagnostic(d: CanonicalReadDiagnostic, sink: (line: string) => void = (line) => void process.stdout.write(line + "\n")): void {
  try {
    sink(logLine("info", "canonical read diagnostics", canonicalDiagnosticFields(d)));
  } catch {
    // Diagnostics are best effort.
  }
}
