/**
 * The self-host service's canonical S3 source (SERVICE=session-read-api only;
 * lambda.ts wires it for `entry: "service"`, never for the hosted Lambda). It
 * backs GET /v1/sessions/:id/timing, /turns, /metadata and (with
 * RELAYHISTORY_SELFHOST_READ_API) /catalog, the same way the Worker's
 * timingDeps/turnsDeps do (packages/session-read-worker/src/index.ts):
 * pointers through the read role inside the request's tenant-bound READ ONLY
 * transaction (session-timing-source.ts sqlCanonicalPointers), objects with
 * canonical.ts canonicalSnapshot.
 *
 * The store is the self-host Locker, configured by the names every other
 * self-host service already reads (src/shared/env.ts lockerEnv/vendorBindings):
 *
 *   LOCKER_BUCKET             unset or blank: nothing is wired, and the routes keep their 501
 *                             `*_not_configured` (exactly as before this file)
 *   LOCKER_PROVIDER           s3 (default; MinIO, AWS S3) | gcs (Workload Identity, no HMAC keys)
 *                             | fs | azure (self-host, only when named; locker-selection.ts)
 *   LOCKER_ENDPOINT           s3: e.g. http://minio:9000 (path-style); gcs: the official API or a loopback emulator
 *   LOCKER_REGION             s3: default us-east-1
 *   LOCKER_ACCESS_KEY_ID / LOCKER_SECRET_ACCESS_KEY   s3 static keys (MinIO), from the secret store; unset:
 *                             EKS Pod Identity (AWS_CONTAINER_CREDENTIALS_FULL_URI + _AUTHORIZATION_TOKEN_FILE),
 *                             short-lived credentials refreshed before expiry
 *   LOCKER_GCS_TOKEN_URI      gcs only: the GKE metadata server (default) or a loopback stand-in
 *   PIPELINE_ORG_FROM_PREFIX  must be exactly "true" (startup refuses otherwise): see below
 *   PIPELINE_KEY_PREFIX       the base of the org-derived key layout the ingest writes
 *   READ_API_TIMING_ASSUME_NO_TURNS                   as on the Worker (exactly "true")
 *   READ_API_TURNS_ASSUME_NO_LEGACY                   exactly "true": this deployment never had a Neon source, so a
 *                             scope with no legacy export marker serves its canonical turns instead of 501 turns_unknown
 *   READ_API_CANONICAL_PIN_LAGGING_POINTER            exactly "true" (default off; read only here, so never on the
 *                             hosted Lambda): a manifest that advanced past its sessions.session_index pointer row
 *                             (async admission CAS'd revision N+k after the reconcile poll indexed N) is served
 *                             pinned to the indexed generation N (canonical.ts pinnedToPointer: strict chunk-prefix
 *                             hash-chain match, manifest revision > pointer revision >= 1) instead of 501
 *                             `*_canonical_manifest_mismatch`; the newer chunks appear after the next reconcile.
 *                             Unset: any manifest/pointer difference is refused, exactly as before.
 *   READ_API_CANONICAL_SCOPE_BYTES                    raw-byte budget of one canonical snapshot (sum over the
 *                             session's chunks of max(bytes, stored_raw_bytes)), a plain positive integer or an
 *                             integer with a MiB / GiB suffix; default 32 MiB for this self-host SERVICE (raising it needs a
 *                             matching pod memory limit), accepted 16 MiB..2 GiB; 16 MiB remains the hosted Worker/Lambda
 *                             budget, which this knob never touches. A session past
 *                             the budget is 501 `*_canonical_canonical_projection_incomplete` (reason `scope_too_large`). Read only here,
 *                             so never on the hosted Lambda; artifact and producer reads keep their own budgets.
 *   READ_API_CANONICAL_SCOPE_EVENTS                   record budget of the same snapshot, a plain positive integer;
 *                             default 100000, accepted 100000..4000000. For both: unset or empty is the default
 *                             (byte-identical); malformed, below the default or above the bound fails startup,
 *                             naming the variable (never clamped). The 500000 projected-row bound is unchanged.
 *   READ_API_CANONICAL_DEADLINE_MS                    per-request deadline (ms) of every canonical read above (timing,
 *                             turns and message-id reads, metadata/catalog, events), a plain positive integer; accepted
 *                             3000..60000. Unset or empty: no deadline is passed, so the routes keep their 3000 default
 *                             (byte-identical); malformed or out of range fails startup, naming the variable (never
 *                             clamped). Keep it below the ingress/proxy read timeout (stock ingress-nginx: 60 s). Read
 *                             only here, so never on the hosted Worker/Lambda, which keep 3000.
 *   READ_API_CANONICAL_FETCH_CONCURRENCY              canonical chunk bodies fetched in flight per manifest by the
 *                             reads above (canonical-projection.ts streamManifestRecords, canonical-transcript.ts;
 *                             bounded-prefetch.ts), a plain whole number in 1..64. Unset or empty: 1, the sequential
 *                             read (byte-identical). Every per-chunk check (byte cap, stored/raw digest, scrub marker,
 *                             record counts, scope bounds, abort) still runs in chunk order;
 *                             at most N bodies (each capped at its declared stored_bytes) are held at once. A session
 *                             of ~100 chunks at ~30 ms per object (GCS) needs ~8 to fit the 3000 ms deadline.
 *                             Malformed or out of range fails startup, naming the variable (never clamped). Read only
 *                             here, so never on the hosted Worker/Lambda, which stay sequential. Up to 64: a session
 *                             of 2,765 small chunks at ~25 ms per S3 GET needs ~64 to read in about a second.
 *   READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES           shared snapshots (canonical-snapshot-cache.ts SharedSnapshots): a
 *                             byte budget (plain integer or MiB/GiB suffix, 1MiB..8GiB) charged with each kept
 *                             snapshot's raw scope bytes (sum of its chunks' raw bytes; a kept snapshot's rows take
 *                             about 4 to 6 times that in memory: size the pod limit for it). Set: the
 *                             timing, turns, message-id, metadata/catalog and events reads of one (identity, source
 *                             generation) share one canonical read, which runs under its own
 *                             READ_API_CANONICAL_BUILD_DEADLINE_MS instead of the first request's deadline, and the
 *                             finished snapshot is served to every request whose own pointer read yields the same
 *                             generation. Unset or empty: every request reads on its own (byte-identical).
 *   READ_API_CANONICAL_CHUNK_CACHE_BYTES              stored chunk bodies kept by content address (ChunkBodies), same
 *                             syntax and range. Set: a new generation of a session fetches only its new chunks; every
 *                             per-chunk check still runs on a kept body. Unset or empty: every chunk is fetched. Not
 *                             used with READER_MAX_RULESET set (per-object scrub metadata is checked on every GET),
 *                             nor by share-transcript.
 *   READ_API_CANONICAL_DIAGNOSTICS                    exactly "true" (unset, "" or "false" off; anything else fails startup):
 *                             one allowlisted line per canonical read (canonical-diagnostics.ts): correlation id, how
 *                             it was served (uncached, absent, hit, joined, built, unshared), phase durations, counts
 *                             and closed failure codes. Never an id, key, generation or text. Off: no line, byte-identical.
 *   READ_API_CANONICAL_BUILD_DEADLINE_MS              the longest one shared read may run (with the snapshot cache
 *                             only), a whole number in 3000..300000; default 120000. Malformed or out of range fails
 *                             startup for all three, naming the variable (never clamped).
 *
 * The store is built by src/shared/locker.ts buildLockerStore, the builder
 * every other service uses, so credentials, provider selection and egress rules
 * are the same: static keys or Pod Identity (the credentials token goes only to
 * the trusted agent hosts, loopback or https), GCS Workload Identity with the
 * configured LOCKER_ENDPOINT / LOCKER_GCS_TOKEN_URI (official API or loopback;
 * metadata server or loopback). One credentials provider and one GCS token
 * source serve the whole process (cached, refreshed before expiry); each
 * request gets its own store over a fetch that carries the route's abort
 * signal. LOCKER_BUCKET set but no usable store (no S3 credentials source, an
 * untrusted credentials URI, an unknown provider, GCS behind the S3 client, HMAC
 * keys on GCS): startup fails, naming the variable only. Pointer rows are the authorization boundary: an object is read
 * only through a live pointer the tenant-bound read role returned, and
 * canonicalSnapshot rechecks tenant, bucket, provider, digest and key prefix.
 *
 * Org binding: manifests carry no org, so only the org-derived key layout
 * (`<PIPELINE_KEY_PREFIX>/<org>/...`, checked by prefixAllowed) ties an object to
 * the caller's org. With a static layout prefixAllowed checks only the shared
 * base, and another org's pointer row naming this org's manifest would be
 * served. So, as src/session-pipeline/lambda.ts does, the org-derived layout is
 * required: PIPELINE_ORG_FROM_PREFIX must be exactly "true" whenever
 * LOCKER_BUCKET is set, and the reader always runs with it on.
 */
import { readerMaxRuleset } from "../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts";
import { zstdDecompressSync } from "node:zlib";
import { cachedProvider } from "../../packages/object-store/src/core.ts";
import { CANONICAL_SCOPE_BYTES, CANONICAL_SCOPE_EVENTS, CanonicalReadError, canonicalSnapshot, canonicalSourceGeneration, checkedCanonicalPointers, type CanonicalIdentity, type CanonicalDeps } from "./canonical.ts";
import { ChunkBodies, SharedSnapshots } from "./canonical-snapshot-cache.ts";
import { canonicalDiagnosticsEnabled, countingChunkStore, emitCanonicalDiagnostic, newCanonicalReadTimings, type CanonicalReadDiagnostic, type CanonicalReadTimings } from "./canonical-diagnostics.ts";
import { canonicalTranscriptSnapshot, type CanonicalTranscript } from "./canonical-transcript.ts";
import type { TenantRunner } from "./liveness.ts";
import { sqlCanonicalPointers, type CanonicalRows } from "./session-timing-source.ts";
import { namespaceCheckedPointers } from "./pointer-namespace.ts";
import { sqlSessionHarnesses } from "./session-turns-source.ts";
import { exactTrueFlag } from "./config.ts";
import { LiveSlots } from "./live-stream.ts";
import { LiveTail, sharedManifests } from "./live-tail.ts";
import type { TimingDeps, TurnsDeps } from "./app.ts";
import type { CatalogDeps } from "./selfhost.ts";
import { log } from "../shared/log.ts";

export interface ServiceCanonicalDeps {
  /** Native brief-only JSONL. Public record-stream routes never invoke this. */
  transcriptSource(identity: CanonicalIdentity, signal: AbortSignal): Promise<CanonicalTranscript | undefined>;
  events: import("./canonical-events.ts").CanonicalEventsDeps;
  /** GET /v1/sessions/:id/live (live-tail.ts): the same pointers, store and checks, read as the manifest advances. */
  live: NonNullable<import("./app.ts").ReadApiDeps["live"]>;
  /** share-transcript only: the same read, with every pointer and stored record shown to the proof first. */
  share: Pick<import("./session-share-transcript.ts").ShareTranscriptDeps, "source" | "generation" | "deadlineMs" | "fenceMs">;
  /** share-transcript only (session-share-fence.ts). Absent without PIPELINE_KEY_PREFIX, the ledger's key root. */
  shareFenced?: NonNullable<import("./session-share-transcript.ts").ShareTranscriptDeps["fenced"]>;
  timing: TimingDeps;
  turns: TurnsDeps;
  catalog: CatalogDeps;
}

/** zstd under the projection's output bound; any failure is the projection's `chunk_decompress_failed` refusal. */
const decompress = (bytes: Uint8Array, max: number): Uint8Array => new Uint8Array(zstdDecompressSync(bytes, { maxOutputLength: max }));

const MiB = 1024 * 1024;
/** READ_API_CANONICAL_SCOPE_BYTES bounds: the canonical.ts default up to the `large` node source budget (node-read-profile.ts). */
export const SCOPE_BYTES_MIN = CANONICAL_SCOPE_BYTES, SCOPE_BYTES_MAX = 2 * 1024 * MiB;
/** READ_API_CANONICAL_SCOPE_EVENTS bounds: the canonical.ts default up to 4,000,000 records. */
/**
 * The self-host default byte budget when READ_API_CANONICAL_SCOPE_BYTES is unset or empty. Sized for the chart's read
 * API pod limits (512Mi dev/standalone, 1Gi umbrella): a raw scope is held several times over per request. Half the
 * search indexer's 64 MiB SEARCH_INDEX_DEFAULT_LIMITS.maxScopeBytes, so a session the indexer handles between 32 and
 * 64 MiB raw still needs READ_API_CANONICAL_SCOPE_BYTES raised together with the pod memory limit. The Worker/Lambda
 * default stays 16 MiB (CANONICAL_SCOPE_BYTES).
 */
export const SELFHOST_CANONICAL_SCOPE_BYTES = 32 * MiB;
export const SCOPE_EVENTS_MIN = CANONICAL_SCOPE_EVENTS, SCOPE_EVENTS_MAX = 4_000_000;

/**
 * The self-host canonical snapshot budget (see the header). scopeBytes is always
 * explicit (the self-host default); scopeEvents appears only when set, so an unset
 * one leaves canonicalSnapshot on its default. Throws at startup on a malformed or out-of-range value, naming the
 * variable and its range (not the value); never clamps.
 */
export function canonicalScopeBudget(env: NodeJS.ProcessEnv): { scopeBytes: number; scopeEvents?: number } {
  const parse = (name: string, raw: string | undefined, suffixes: boolean, min: number, max: number, range: string): number | undefined => {
    if (raw === undefined || raw === "") return undefined;
    const m = (suffixes ? /^([1-9][0-9]{0,12})(MiB|GiB)?$/u : /^([1-9][0-9]{0,12})()$/u).exec(raw);
    const value = m ? Number(m[1]) * (m[2] === "GiB" ? 1024 * MiB : m[2] === "MiB" ? MiB : 1) : NaN;
    if (!Number.isSafeInteger(value) || value < min || value > max)
      throw new Error(`session read api: ${name} must be ${suffixes ? "a whole number of bytes (optional MiB or GiB suffix)" : "a whole number of records"} in ${range}`);
    return value;
  };
  const scopeBytes = parse("READ_API_CANONICAL_SCOPE_BYTES", env.READ_API_CANONICAL_SCOPE_BYTES, true, SCOPE_BYTES_MIN, SCOPE_BYTES_MAX, "16MiB..2GiB") ?? SELFHOST_CANONICAL_SCOPE_BYTES;
  const scopeEvents = parse("READ_API_CANONICAL_SCOPE_EVENTS", env.READ_API_CANONICAL_SCOPE_EVENTS, false, SCOPE_EVENTS_MIN, SCOPE_EVENTS_MAX, "100000..4000000");
  return { scopeBytes, ...(scopeEvents !== undefined ? { scopeEvents } : {}) };
}

/** READ_API_CANONICAL_DEADLINE_MS bounds: the app.ts / canonical-events.ts route default up to 60 s (stock ingress-nginx read timeout). */
export const CANONICAL_DEADLINE_MS_MIN = 3000, CANONICAL_DEADLINE_MS_MAX = 60_000;

/**
 * The self-host canonical read deadline (see the header): undefined when unset or empty, so the routes keep their
 * `?? 3000` default. Throws at startup on a malformed or out-of-range value, naming the variable and its range (not
 * the value); never clamps.
 */
export function canonicalDeadlineMs(env: NodeJS.ProcessEnv): number | undefined {
  const raw = env.READ_API_CANONICAL_DEADLINE_MS;
  if (raw === undefined || raw === "") return undefined;
  const m = /^([1-9][0-9]{0,12})$/u.exec(raw);
  const value = m ? Number(m[1]) : NaN;
  if (!Number.isSafeInteger(value) || value < CANONICAL_DEADLINE_MS_MIN || value > CANONICAL_DEADLINE_MS_MAX)
    throw new Error(`session read api: READ_API_CANONICAL_DEADLINE_MS must be a whole number of milliseconds in ${CANONICAL_DEADLINE_MS_MIN}..${CANONICAL_DEADLINE_MS_MAX}`);
  return value;
}

/** READ_API_CANONICAL_FETCH_CONCURRENCY bounds: 1 (sequential, the default) up to 64 chunk fetches in flight. */
export const CANONICAL_FETCH_CONCURRENCY_MIN = 1, CANONICAL_FETCH_CONCURRENCY_MAX = 64;

/**
 * The self-host canonical chunk-fetch concurrency (see the header): 1 when unset or empty (sequential, unchanged).
 * Throws at startup on a malformed or out-of-range value, naming the variable and its range (not the value); never
 * clamps.
 */
export function canonicalFetchConcurrency(env: NodeJS.ProcessEnv): number {
  const raw = env.READ_API_CANONICAL_FETCH_CONCURRENCY;
  if (raw === undefined || raw === "") return CANONICAL_FETCH_CONCURRENCY_MIN;
  const m = /^([1-9][0-9]?)$/u.exec(raw);
  const value = m ? Number(m[1]) : NaN;
  if (!Number.isSafeInteger(value) || value < CANONICAL_FETCH_CONCURRENCY_MIN || value > CANONICAL_FETCH_CONCURRENCY_MAX)
    throw new Error(`session read api: READ_API_CANONICAL_FETCH_CONCURRENCY must be a whole number in ${CANONICAL_FETCH_CONCURRENCY_MIN}..${CANONICAL_FETCH_CONCURRENCY_MAX}`);
  return value;
}

/** READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES / READ_API_CANONICAL_CHUNK_CACHE_BYTES bounds. */
export const CANONICAL_CACHE_BYTES_MIN = MiB, CANONICAL_CACHE_BYTES_MAX = 8 * 1024 * MiB;
/** READ_API_CANONICAL_BUILD_DEADLINE_MS bounds and default. */
export const CANONICAL_BUILD_DEADLINE_MS_MIN = 3000, CANONICAL_BUILD_DEADLINE_MS_MAX = 300_000, CANONICAL_BUILD_DEADLINE_MS_DEFAULT = 120_000;
/** Shared reads running at once; past it a request reads on its own under its own deadline, as without the cache. */
export const CANONICAL_SHARED_BUILDS_MAX = 4;

/**
 * The self-host canonical caches (see the header): each budget undefined when unset or empty (that cache is off).
 * Throws at startup on a malformed or out-of-range value, naming the variable and its range (not the value); never
 * clamps.
 */
export function canonicalCaches(env: NodeJS.ProcessEnv): { snapshotBytes?: number; chunkBytes?: number; buildDeadlineMs: number } {
  const bytes = (name: string): number | undefined => {
    const raw = env[name];
    if (raw === undefined || raw === "") return undefined;
    const m = /^([1-9][0-9]{0,12})(MiB|GiB)?$/u.exec(raw);
    const value = m ? Number(m[1]) * (m[2] === "GiB" ? 1024 * MiB : m[2] === "MiB" ? MiB : 1) : NaN;
    if (!Number.isSafeInteger(value) || value < CANONICAL_CACHE_BYTES_MIN || value > CANONICAL_CACHE_BYTES_MAX)
      throw new Error(`session read api: ${name} must be a whole number of bytes (optional MiB or GiB suffix) in 1MiB..8GiB`);
    return value;
  };
  const snapshotBytes = bytes("READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES"), chunkBytes = bytes("READ_API_CANONICAL_CHUNK_CACHE_BYTES");
  const raw = env.READ_API_CANONICAL_BUILD_DEADLINE_MS;
  let buildDeadlineMs = CANONICAL_BUILD_DEADLINE_MS_DEFAULT;
  if (raw !== undefined && raw !== "") {
    const m = /^([1-9][0-9]{0,12})$/u.exec(raw);
    buildDeadlineMs = m ? Number(m[1]) : NaN;
    if (!Number.isSafeInteger(buildDeadlineMs) || buildDeadlineMs < CANONICAL_BUILD_DEADLINE_MS_MIN || buildDeadlineMs > CANONICAL_BUILD_DEADLINE_MS_MAX)
      throw new Error(`session read api: READ_API_CANONICAL_BUILD_DEADLINE_MS must be a whole number of milliseconds in ${CANONICAL_BUILD_DEADLINE_MS_MIN}..${CANONICAL_BUILD_DEADLINE_MS_MAX}`);
  }
  return { ...(snapshotBytes !== undefined ? { snapshotBytes } : {}), ...(chunkBytes !== undefined ? { chunkBytes } : {}), buildDeadlineMs };
}

/** A query on a dead connection never settles (statement_timeout is the server's): a share read must still end at its deadline. */
function untilAborted<T>(work: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const stop = () => reject(new Error("share read aborted"));
    if (signal.aborted) stop(); else signal.addEventListener("abort", stop, { once: true });
    work.then(resolve, reject).finally(() => signal.removeEventListener("abort", stop));
  });
}

/**
 * The canonical source for the service, or undefined when LOCKER_BUCKET is unset
 * (the routes then answer 501 `*_not_configured`, unchanged). Throws at startup
 * on a selection that names a bucket but cannot build a store.
 */
export async function serviceCanonicalDeps(
  env: NodeJS.ProcessEnv,
  run: TenantRunner,
  fetcher: typeof fetch = (input, init) => fetch(input, init),
  /** READ_API_CANONICAL_DIAGNOSTICS lines go here (tests); stdout by default. */
  diagnosticsSink?: (line: string) => void,
): Promise<ServiceCanonicalDeps | undefined> {
  const maximum = readerMaxRuleset(env);
  if (!env.LOCKER_BUCKET?.trim()) return undefined;
  // Self-host only, default off (canonical-diagnostics.ts): one allowlisted line per canonical read.
  const diagnostics = canonicalDiagnosticsEnabled(env);
  if (env.PIPELINE_ORG_FROM_PREFIX !== "true")
    throw new Error("session read api: LOCKER_BUCKET needs PIPELINE_ORG_FROM_PREFIX=true (the org-prefix layout binds each object to its org)");
  // Loaded only here, so the hosted Lambda (which never calls this) never evaluates the Locker client.
  const { buildLockerStore, credentialSource, gcsMetadataToken, lockerCredentials, lockerStorageNamespace, trustedCredentialsUri } = await import("../shared/locker.ts");
  const { assertLockerSelection, lockerProvider } = await import("../shared/locker-selection.ts");
  // Startup validation: provider selection and endpoint/token-URI trust (assertLockerSelection), and
  // for S3 a credentials source (static keys, or Pod Identity whose token goes only to a trusted host).
  // fs: assertLockerSelection is its whole validation; building the store here would create LOCKER_FS_ROOT.
  const provider = lockerProvider(env);
  if (provider === "fs") assertLockerSelection(env);
  else buildLockerStore(env);
  const gcs = provider === "gcs";
  // fs and azure carry their own settings; only S3 needs a credentials source.
  const s3 = provider === "s3";
  if (s3 && credentialSource(env) === "pod-identity" && !trustedCredentialsUri(env.AWS_CONTAINER_CREDENTIALS_FULL_URI!))
    throw new Error("session read api: AWS_CONTAINER_CREDENTIALS_FULL_URI is not a trusted credentials endpoint");
  // One process-wide credentials provider (or GCS token source), cached and refreshed before expiry.
  const credentials = s3 ? cachedProvider(lockerCredentials(env)) : undefined;
  const gcsToken = gcs ? cachedProvider(() => gcsMetadataToken(env)) : undefined;
  const prefix = { PIPELINE_KEY_PREFIX: env.PIPELINE_KEY_PREFIX || undefined, PIPELINE_ORG_FROM_PREFIX: "true" };
  // Azure: the configured Locker's physical namespace (startup fails without PIPELINE_KEY_PREFIX); every pointer lookup
  // is checked against it before any Blob GET (pointer-namespace.ts). Undefined, and the unchanged SQL, elsewhere.
  const namespace = lockerStorageNamespace(env);
  const pointers = sqlCanonicalPointers(run, { namespace: namespace !== undefined });
  const checkedPointers = namespaceCheckedPointers((identity) => pointers.pointers(identity), namespace);
  // Self-host only, default off: see READ_API_CANONICAL_PIN_LAGGING_POINTER in the header.
  const pinLaggingPointer = env.READ_API_CANONICAL_PIN_LAGGING_POINTER?.trim() === "true";
  // Existing public ndjson reader budgets remain managed separately. The
  // brief-only JSONL reader retains its fixed canonical byte/record bounds.
  const scope = canonicalScopeBudget(env);
  // Self-host only; absent when unset, so every route keeps its `?? 3000` default (see the header).
  const deadlineMs = canonicalDeadlineMs(env);
  const deadline = deadlineMs !== undefined ? { deadlineMs } : {};
  // Self-host only; 1 (unset) leaves CanonicalDeps without the field: the sequential read, as before.
  const fetchConcurrency = canonicalFetchConcurrency(env);
  // Self-host only, both off when unset (see the header and canonical-snapshot-cache.ts).
  const caches = canonicalCaches(env);
  const chunkBodies = caches.chunkBytes !== undefined ? new ChunkBodies(caches.chunkBytes) : undefined;
  type Source = CanonicalRows & { generation: string; exists: boolean };
  const snapshots = caches.snapshotBytes !== undefined
    ? new SharedSnapshots<Source>({ maxBytes: caches.snapshotBytes, buildDeadlineMs: caches.buildDeadlineMs, maxBuilds: CANONICAL_SHARED_BUILDS_MAX,
      // The read found a newer generation than the request's own pointers named: a 503 retry, which reads them again.
      superseded: () => new CanonicalReadError("source_generation_changed") })
    : undefined;
  /** `cached: false` (share-transcript): no chunk body cache, so every object behind a public link is read by its own GET. */
  function deps(signal: AbortSignal, cached = true, timings?: CanonicalReadTimings): CanonicalDeps {
    // Every object read of this request is aborted at the route's deadline.
    const bounded: typeof fetch = (input, init) => fetcher(input, { ...init, signal: init?.signal ? AbortSignal.any([init.signal, signal]) : signal });
    const raw = buildLockerStore(env, { fetch: bounded, ...(credentials ? { credentials } : {}), ...(gcsToken ? { gcsToken } : {}) });
    return { readerMaxRuleset: maximum, store: raw.store, provider: raw.provider, bucket: raw.bucket, prefix, pointers: checkedPointers, decompress, ...(pinLaggingPointer ? { pinLaggingPointer } : {}), ...(fetchConcurrency > 1 ? { fetchConcurrency } : {}), ...(chunkBodies && cached ? { chunkBodies: timings ? countingChunkStore(chunkBodies, timings) : chunkBodies } : {}), ...(timings ? { timings } : {}) };
  }
  // One view of the watched manifests for the whole process, so viewers of a session share its reads. Each read
  // carries its own deadline (SharedManifests), and no request's abort can end another viewer's.
  const manifests = sharedManifests(deps(new AbortController().signal));
  // One share-transcript fence read; the slot backstop adds it up (shareFinalBackstopMs).
  const fenceMs = deadlineMs ?? CANONICAL_DEADLINE_MS_MIN;
  async function read(identity: CanonicalIdentity, signal: AbortSignal, timings?: CanonicalReadTimings): Promise<{ value: Source; rawBytes: number }> {
    let rawBytes = 0;
    const snapshot = await canonicalSnapshot(deps(signal, true, timings), identity, snapshots ? { ...scope, scopeRawBytes: (n) => { rawBytes = n; } } : scope);
    if (snapshot.legacyDroppedReason)
      log.warn("canonical legacy evidence dropped", {
        reason: snapshot.legacyDroppedReason,
      });
    return { value: { rows: snapshot.rows, legacyCoverage: snapshot.legacyCoverage, generation: snapshot.generation, exists: snapshot.exists }, rawBytes };
  }
  const snapshotKey = (identity: CanonicalIdentity, generation: string) =>
    JSON.stringify([identity.orgId, identity.workspaceId, identity.source, identity.sessionId, generation]);
  /** The canonical read with, when READ_API_CANONICAL_DIAGNOSTICS is on, its one diagnostic line (success or not). */
  async function source(requested: CanonicalIdentity, signal: AbortSignal): Promise<Source> {
    if (!diagnostics) return sourceRead(requested, signal);
    const started = performance.now();
    const d: CanonicalReadDiagnostic = { cache: snapshots ? "unserved" : "uncached", ok: false, totalMs: 0 };
    try {
      const value = await sourceRead(requested, signal, d);
      d.ok = true;
      return value;
    } catch (error) {
      // Mapped to closed sets only (canonical-diagnostics.ts canonicalErrorFields), never the error's text.
      d.error = error;
      throw error;
    } finally {
      d.totalMs = performance.now() - started;
      emitCanonicalDiagnostic(d, diagnosticsSink);
    }
  }
  async function sourceRead(requested: CanonicalIdentity, signal: AbortSignal, d?: CanonicalReadDiagnostic): Promise<Source> {
    if (!snapshots) {
      if (d) d.read = newCanonicalReadTimings();
      return (await read(requested, signal, d?.read)).value;
    }
    // canonicalSourceGeneration hashes the identity object as given, key order included, and each route builds it in
    // its own order. Shared reads use one order, the events route's (canonical-events.ts), so its cursors keep their
    // generation and every route's request for the same pointers is the same key.
    const identity: CanonicalIdentity = { orgId: requested.orgId, workspaceId: requested.workspaceId, sessionId: requested.sessionId, source: requested.source };
    // The request's own tenant-bound pointer read decides which generation it may be served (the authorization
    // boundary): a refused pointer set refuses exactly as canonicalSnapshot would; no live pointer reads as before.
    const bound = deps(signal);
    const pointerStart = performance.now();
    let pointers: Awaited<ReturnType<typeof checkedCanonicalPointers>>;
    try {
      pointers = checkedCanonicalPointers(await bound.pointers(identity), identity, bound);
    } finally {
      // Recorded however the lookup ends: a failed or refused lookup reports the time it took.
      if (d) d.pointerMs = performance.now() - pointerStart;
    }
    const group = snapshotKey(identity, "");
    // No live pointer (erased, deleted): nothing is served from memory, and what was kept of it is let go.
    if (pointers.length === 0) {
      snapshots.drop(group);
      if (d) d.cache = "absent";
      return (await read(identity, signal)).value;
    }
    const waitStart = performance.now();
    try {
      return await snapshots.get(group, snapshotKey(identity, canonicalSourceGeneration(pointers, identity)), async (shared) => {
        // d.read is set (below) only for the call that runs this read: its line carries the read's phases.
        const built = await read(identity, shared, d?.read);
        // A source that moved while it was read is kept under the generation it really is.
        return { value: built.value, cost: built.rawBytes, key: snapshotKey(identity, built.value.generation) };
      }, signal, d ? (how) => { d.cache = how; if (how === "built" || how === "unshared") d.read = newCanonicalReadTimings(); } : undefined);
    } finally {
      if (d) d.waitMs = performance.now() - waitStart;
    }
  }
  return {
    transcriptSource: (identity, signal) => canonicalTranscriptSnapshot(deps(signal), identity, signal),
    share: {
      source: (identity, proof, signal) => {
        const bound = deps(signal, false);
        const proven = async (id: CanonicalIdentity) => { const rows = await untilAborted(bound.pointers(id), signal); proof.pointers(rows); return rows; };
        // A public link must not make one pod hold what an operator allowed for signed-in reads: never above the default.
        return canonicalSnapshot({ ...bound, pointers: proven, admitParts: proof.parts }, identity, { ...scope, scopeBytes: Math.min(scope.scopeBytes, SELFHOST_CANONICAL_SCOPE_BYTES) });
      },
      generation: async (identity) => canonicalSourceGeneration(await checkedPointers(identity), identity),
      fenceMs,
      ...deadline,
    },
    ...(prefix.PIPELINE_KEY_PREFIX ? { shareFenced: async (key) => {
      const { shareFenced } = await import("./session-share-fence.ts");
      return shareFenced(deps(AbortSignal.timeout(fenceMs), false).store, prefix.PIPELINE_KEY_PREFIX!, key);
    } } : {}),
    events: { source, ...deadline },
    live: { tail: (identity, maxContent) => new LiveTail({ canonical: deps, manifests, originLabels: exactTrueFlag(env.MESSAGE_ORIGIN_LABELS_ENABLED) }, identity, maxContent), slots: new LiveSlots() },
    timing: { state: pointers.state, source, assumeNoTurns: env.READ_API_TIMING_ASSUME_NO_TURNS?.trim() === "true", ...deadline },
    turns: { harnesses: sqlSessionHarnesses(run), source, assumeNoLegacy: env.READ_API_TURNS_ASSUME_NO_LEGACY === "true", ...deadline },
    catalog: { state: pointers.state, source, ...deadline },
  };
}
