/**
 * The live tail of one session, read straight from its canonical S3 manifests.
 *
 * Ingest seals a batch's scrubbed chunk and swaps the session's manifest before
 * it acknowledges the upload, so the manifest is already the durable live log.
 * What used to be slow was finding out: the pointer, search and poll stages run
 * after it. This reader watches the manifest itself and fetches only the chunks
 * added since its last look, so nothing is copied and no second store has to be
 * scrubbed, erased or reconciled.
 *
 * The live pointer row (sessions.session_index, read as the tenant-bound read
 * role) stays the authorization boundary: only a manifest a live pointer names is
 * ever read, its identity must match that pointer, and the pointer's own
 * generation must be a prefix of the manifest's chunk hash chain. A manifest may
 * be AHEAD of its pointer (that lag is what this removes) but never diverge.
 *
 * Events come out of the same projection as every other canonical read. A bounded
 * window of recent records is projected before and after each advance, and the
 * difference is what changed: revisions replace, deletes are reported in `removed`.
 * Whatever the window cannot answer exactly is a `resync`: the client reloads
 * the session from /events instead of trusting a guess.
 */
import { createHash } from "node:crypto";
import {
  contentSha256Chain,
  isManifestRest,
  objectKey,
  parseSessionKey,
  type ManifestV1,
  ObjectStoreError,
  type ObjectStore,
} from "../../packages/object-store/src/index.ts";
import { objectStoreManifestReader, prefixAllowed, type ManifestReader } from "../../packages/pipeline/src/lib/pipeline/adapter.ts";
import { PipelineError } from "../../packages/pipeline/src/lib/pipeline/errors.ts";
import { CONVERGENCE_EVENT_KIND, deliveryMachine } from "../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import {
  isLegacyRelayhistoryRecord,
  normalizeRelayhistoryRecords,
  relayhistoryRecordKey,
  type RelayhistoryStreamRecord,
} from "../../packages/pipeline/src/lib/pipeline/relayhistory-transform.ts";
import { canonicalManifestIdentity } from "../shared/manifest-identity.ts";
import { CANONICAL_MANIFEST_BYTES, CanonicalReadError, checkedCanonicalPointers, type CanonicalDeps, type CanonicalIdentity, type CanonicalPointer } from "./canonical.ts";
import { manifestUserId, projectEventRows, streamManifestRecords } from "./canonical-projection.ts";
import { eventRowFromIndex } from "./owner-buffered.ts";
import { withNativeKind } from "./native-kind.ts";
import { shapeRow, type ShapedEvent } from "./page.ts";

/** `b96l1:` is taken: Cloud wraps events cursors in it. */
export const LIVE_CURSOR_PREFIX = "b96s1:";
/** The recent records a stream opens with: enough for an opening screen, and all of most sessions. */
export const LIVE_WINDOW_BYTES = 1024 * 1024;
/**
 * The recent records it keeps while it follows: enough to pair a tool call with its capture. Each advance projects
 * them once, so this is also what an advance costs. Let grow to twice this, so most advances need no trim.
 */
export const LIVE_FOLLOW_BYTES = 256 * 1024;
/** The most one advance or one resume reads. Past it the client reloads from /events. */
export const LIVE_CATCHUP_BYTES = 8 * 1024 * 1024;
/** Each upload is an object of its own, often under 1 KiB, so reads are bounded by count as well. */
export const LIVE_WINDOW_CHUNKS = 128;
export const LIVE_CATCHUP_CHUNKS = 512;
/** What one parsed manifest chunk entry and its chain link cost in memory (measured: about 570 bytes; rounded up). */
export const LIVE_MANIFEST_ENTRY_BYTES = 640;
/** What one trimmed record's evidence costs (a key and a revision). */
export const LIVE_EVIDENCE_BYTES = 200;
/** The tail would hold more than its stream may: the route answers live_busy, a stream ends with a resync. */
export class LiveBusy extends Error {
  constructor() { super("live_busy"); this.name = "LiveBusy"; }
}
/**
 * Every manifest load slot of this process or isolate is taken. Nothing waits for one: a wait would be released by
 * another request's `finally`, which a Worker isolate cannot be relied on to deliver across requests, and an owner
 * that never settles would hold every later open with no deadline. An open answers live_busy; a poll tries again on
 * its next tick; a check before content ends the stream resumably.
 */
export class LiveLoadsBusy extends LiveBusy {
  constructor() { super(); this.name = "LiveLoadsBusy"; }
}
const READ_CONCURRENCY = 16;
/**
 * A manifest body costs about this many times its stored size once parsed with its chain: an entry is about 400
 * stored bytes and LIVE_MANIFEST_ENTRY_BYTES in memory (1.6), rounded up.
 */
export const LIVE_MANIFEST_PARSE_FACTOR = 2;
/** Manifest bodies read and parsed at once, per process or isolate, whatever the number of streams. */
export const LIVE_MANIFEST_LOADS = 4;
let loadsRunning = 0;
async function oneLoad<T>(load: () => Promise<T>): Promise<T> {
  if (loadsRunning >= LIVE_MANIFEST_LOADS) throw new LiveLoadsBusy();
  loadsRunning++;
  try { return await load(); } finally { loadsRunning--; }
}
/** Test only: the load slots in use. */
export const liveManifestLoadsRunning = () => loadsRunning;
const digest = (value: string) => value.replace(/^\\x/u, "").toLowerCase();
const keyTag = (key: string) => createHash("sha256").update(key).digest("hex").slice(0, 16);

/** The identity a client merges on: the same four fields every stored event row is keyed by. */
export interface LiveEventKey { machineId: string; source: string; kind: string; eventId: string }
export interface LiveAdvance {
  events: ShapedEvent[];
  removed: LiveEventKey[];
  /** When the newest manifest of this advance was stored (S3 Last-Modified, whole seconds on S3). */
  storedAtMs: number | null;
}
/** The client must reload from /events: `reason` is a bounded code, never content. */
export class LiveResync extends Error {
  constructor(readonly reason: string) { super(reason); this.name = "LiveResync"; }
}

interface Position { chunks: number; chain: string }
interface Windowed { seq: number; bytes: number; records: RelayhistoryStreamRecord[] }
/** What a record that aged out of the window still proves: its newest revision, and whether that was a delete. */
interface Evidence { revision: bigint; deleted: boolean }
/**
 * `from`: the first chunk this stream ever held for the source. Records before it were never seen here, so a
 * later revision of one of them cannot be placed; `evidence` remembers every record trimmed since.
 */
/**
 * `unseen`: this source has delivery records the stream does not hold (before its window, or trimmed from it).
 * The session keeps one copy of a record across machines; nothing the stream holds says which copies those are.
 */
interface Source { key: string; manifest: ManifestV1; position: Position; window: Windowed[]; from: number; evidence: Map<string, Evidence>; unseen: boolean }
interface Head { manifest: ManifestV1; chain: string[]; storedAtMs: number }

export interface LiveTailDeps {
  canonical(signal: AbortSignal): CanonicalDeps;
  manifests: SharedManifests;
  originLabels?: boolean;
}

/**
 * One process-wide view of the manifests being watched. Viewers of the same session
 * share a HEAD, and the body is fetched only when the ETag moved.
 */
/** Parsed manifests kept by a SharedManifests that no stream may be holding: at most this much, oldest out first. */
export const LIVE_MANIFEST_CACHE_BYTES = 16 * 1024 * 1024;
const headBytes = (head: Head) => head.manifest.raw.chunks.length * LIVE_MANIFEST_ENTRY_BYTES;

export class SharedManifests {
  private readonly entries = new Map<string, { at: number; etag: string; head?: Head; pending?: Promise<Head | null> }>();
  /** `reader(maxBytes)`: a manifest reader that refuses a body larger than maxBytes. */
  constructor(private readonly store: ObjectStore, private readonly reader: (maxBytes: number) => ManifestReader, private readonly freshMs = 100,
    private readonly timeoutMs = 3000, private readonly now: () => number = Date.now, private readonly cacheBytes = LIVE_MANIFEST_CACHE_BYTES) {}

  /** About what the cache keeps in memory. */
  cachedBytes(): number {
    let bytes = 0;
    for (const e of this.entries.values()) if (e.head) bytes += headBytes(e.head);
    return bytes;
  }

  /**
   * Oldest first, until the cache fits, after every load has settled (a load still pending is swept when it
   * settles). A stream holds its own reference to what it read: dropping it here frees only the cache's.
   */
  private evict(): void {
    let bytes = this.cachedBytes();
    for (const [k, e] of [...this.entries].sort((a, b) => a[1].at - b[1].at)) {
      if (bytes <= this.cacheBytes) return;
      if (e.pending || !e.head) continue;
      bytes -= headBytes(e.head);
      this.entries.delete(k);
    }
  }

  /**
   * `admit` is asked, with the body's estimated parsed size, before a manifest body is read; false refuses the read
   * (LiveBusy). A caller that joins another's pending read is not asked: its tail charges the manifest it keeps.
   */
  async head(key: string, admit: (bytes: number) => boolean = () => true): Promise<Head | null> {
    const at = this.now();
    const entry = this.entries.get(key);
    if (entry?.pending) return entry.pending;
    if (entry?.head && at - entry.at < this.freshMs) return entry.head;
    for (const [k, e] of this.entries) if (!e.pending && at - e.at > 10_000) this.entries.delete(k);
    const next = entry ?? { at, etag: "" };
    this.entries.set(key, next);
    const pending = this.load(key, next, admit).finally(() => { next.pending = undefined; this.evict(); });
    next.pending = pending;
    return pending;
  }

  private async load(key: string, entry: { at: number; etag: string; head?: Head }, admit: (bytes: number) => boolean): Promise<Head | null> {
    const signal = AbortSignal.timeout(this.timeoutMs);
    const meta = await this.store.head(objectKey(key), { signal });
    if (!meta) { this.entries.delete(key); return null; }
    const tag = `${meta.version.eTag ?? ""}:${meta.version.version ?? ""}`;
    if (!entry.head || tag === ":" || tag !== entry.etag) {
      if (!admit(Math.ceil(meta.size * LIVE_MANIFEST_PARSE_FACTOR))) throw new LiveBusy();
      const loaded = await oneLoad(async () => {
        // The body read is held to the size admitted: one replaced by a larger object since the HEAD is refused.
        let read: Awaited<ReturnType<ManifestReader["read"]>>;
        try { read = await this.reader(meta.size).read(key, { signal }); }
        catch (error) {
          if (error instanceof ObjectStoreError && error.code === "invalid_argument") throw new LiveResync("source_replaced");
          throw error;
        }
        if (!read) return null;
        const chain: string[] = [];
        for await (const step of contentSha256Chain(read.manifest.raw.chunks)) chain.push(step);
        return { manifest: read.manifest, chain };
      });
      if (!loaded) { this.entries.delete(key); return null; }
      entry.head = { ...loaded, storedAtMs: meta.lastModified.getTime() };
      // The HEAD's tag: a body newer than it only costs one more GET on the next look.
      entry.etag = tag;
    }
    entry.at = this.now();
    return entry.head;
  }
}

export function sharedManifests(deps: Pick<CanonicalDeps, "store" | "provider" | "bucket">, freshMs?: number): SharedManifests {
  return new SharedManifests(deps.store,
    (maxBytes) => objectStoreManifestReader(deps.store, { provider: deps.provider as "s3", bucket: deps.bucket, maxBytes: Math.min(maxBytes, CANONICAL_MANIFEST_BYTES) }), freshMs);
}

const size = (c: ManifestV1["raw"]["chunks"][number]) => Math.max(c.bytes, c.stored_raw_bytes ?? 0);

type Projected = Map<string, { key: LiveEventKey; fingerprint: string; event: ShapedEvent }>;

export class LiveTail {
  private readonly sources = new Map<string, Source>();
  private pointers: CanonicalPointer[] = [];
  /** True once every chunk of the session has been shown, so the client needs nothing from /events. */
  complete = false;
  /** Migrated legacy evidence was left out of the window: only /events can show it. */
  private skipped = false;
  /** The window's projection, kept until the window changes: it costs as much as the window is large. */
  private projected?: Projected;
  /** Window records an opening leaves to /events: [origin, record, revision]. */
  private readonly hidden = new Set<string>();
  /**
   * Asked before the tail reads or keeps anything more, with the total it would then hold (heldBytes after the
   * change); false refuses the read. The route wires it to its stream slot. Default: no limit.
   */
  reserve: (bytes: number) => boolean = () => true;
  /** The batch the last open or advance returned, held until the stream says it was sent (delivered). */
  private inFlight = 0;

  constructor(private readonly deps: LiveTailDeps, private readonly identity: CanonicalIdentity, private readonly maxContent?: number) {}

  /** Re-reads the live pointers. False: the session has none (unknown, erased, or not indexed yet). */
  async refresh(signal: AbortSignal): Promise<boolean> {
    const canonical = this.deps.canonical(signal);
    this.pointers = checkedCanonicalPointers(await canonical.pointers(this.identity), this.identity, canonical);
    return this.pointers.length > 0;
  }

  /**
   * Run right before content leaves. Throws unless every source that content came from still has its live
   * pointer and its manifest still holds what was read: one of two machines losing its copy is enough to stop.
   */
  async verify(signal: AbortSignal): Promise<void> {
    if (!(await this.refresh(signal))) throw new LiveResync("not_available");
    const current = new Map((await this.heads()).map(({ key, head }) => [key, head]));
    for (const key of this.sources.keys()) {
      const head = current.get(key);
      if (!head) throw new LiveResync("source_removed");
      if (!this.same(key, head)) throw new LiveResync("source_replaced");
    }
  }

  /** Opens at the newest chunks, or just after `cursor`. Returns what the client has not seen. */
  async open(signal: AbortSignal, cursor?: string): Promise<LiveAdvance> {
    const resume = cursor === undefined ? undefined : decodeLiveCursor(cursor, this.identity);
    let complete = true, stretched = false;
    const heads = await this.heads();
    if (resume) {
      const tags = new Set(heads.map(({ key }) => keyTag(key)));
      for (const tag of resume.keys()) if (!tags.has(tag)) throw new LiveResync("source_removed");
    }
    const plans: Array<{ key: string; head: Head; start: number; end: number; bytes: number }> = [];
    const indexedOf = new Map<string, number>();
    for (const { key, head } of heads) {
      const chunks = head.manifest.raw.chunks;
      const at = resume?.get(keyTag(key));
      // A machine that joined since the cursor: advance() below reads all of it as new.
      if (resume && !at) continue;
      if (at && (at.chunks > chunks.length || (at.chunks > 0 && head.chain[at.chunks - 1] !== at.chain)))
        throw new LiveResync("cursor_superseded");
      const end = at ? at.chunks : chunks.length;
      let start = end, bytes = 0;
      while (start > 0 && end - start < LIVE_WINDOW_CHUNKS && bytes + size(chunks[start - 1]!) <= LIVE_WINDOW_BYTES) bytes += size(chunks[--start]!);
      // One chunk larger than the window is still the newest activity: show it.
      if (start === end && end > 0) start = end - 1;
      if (!at) {
        // /events shows the session only as far as its pointer (the indexed generation). The window must reach back
        // to it, or what was stored in between would come from neither; past the catch-up caps the client waits.
        const pointer = this.pointers.find((p) => p.manifest_key === key)!;
        const indexed = head.chain.indexOf(digest(pointer.content_sha256)) + 1;
        indexedOf.set(key, indexed);
        if (indexed < start) {
          const gap = chunks.slice(indexed, end);
          if (gap.length > LIVE_CATCHUP_CHUNKS || gap.reduce((n, c) => n + size(c), 0) > LIVE_CATCHUP_BYTES) throw new LiveResync("index_behind");
          start = indexed; stretched = true;
        }
      }
      if (start > 0) complete = false;
      // Twice the chunks: the window it keeps and the batch it returns (held until sent), at most the same bytes.
      plans.push({ key, head, start, end, bytes: 2 * chunks.slice(start, end).reduce((n, c) => n + size(c), 0) + chunks.length * LIVE_MANIFEST_ENTRY_BYTES });
    }
    // Every source's opening is charged at its peak before any of it is read, so concurrent opens cannot overrun the budget.
    if (!this.reserve(plans.reduce((n, p) => n + p.bytes, 0))) throw new LiveBusy();
    for (const { key, head, start, end } of plans)
      this.sources.set(key, { key, manifest: head.manifest, position: position(head, end), window: await this.read(head.manifest, start, end, signal), from: start, evidence: new Map(),
        unseen: start > 0 });
    this.complete = resume === undefined && complete && !this.skipped;
    if (resume) return this.advance(signal);
    // A copy another machine's unseen history may outrank: /events (which folds the whole session) shows the winner
    // if it reaches the copy's chunk; otherwise the client waits for the index, as when it is behind.
    for (const source of this.sources.values()) {
      const indexed = indexedOf.get(source.key) ?? 0;
      source.window.forEach((w, i) => {
        for (const r of w.records) {
          if (!this.unproven(r, source.key)) continue;
          if (source.from + i >= indexed) throw new LiveResync("index_behind");
          this.hidden.add(hiddenKey(r));
        }
      });
    }
    const now = this.project();
    // A window stretched back to the pointer is shown once, then kept only as large as following needs.
    let trimmed = false;
    if (stretched) for (const source of this.sources.values()) trimmed = trim(source) || trimmed;
    this.projected = trimmed ? undefined : now;
    const events = [...now.values()].map((e) => e.event);
    // A stretched opening is trimmed now, but its batch stays charged until it has been sent.
    this.hold(events, 0, true);
    return { events, removed: [], storedAtMs: newest(heads) };
  }

  /** Whatever was stored since the last call, or null. Reads one HEAD per manifest when nothing changed. */
  async poll(signal: AbortSignal): Promise<LiveAdvance | null> {
    let heads;
    try { heads = await this.heads(); }
    catch (error) {
      // No load slot free: nothing changes for this stream; the next tick looks again.
      if (error instanceof LiveLoadsBusy) return null;
      throw error;
    }
    if (heads.every(({ key, head }) => this.sources.get(key)?.position.chunks === head.manifest.raw.chunks.length)
      && heads.length === this.sources.size && heads.every(({ key, head }) => this.same(key, head))) return null;
    return this.advance(signal, heads);
  }

  /** The returned batch is sent: its charge goes back. Called by the stream after its last frame of an advance. */
  delivered(): void {
    this.inFlight = 0;
    this.reserve(this.heldBytes());
  }

  private hold(events: ShapedEvent[], removed = 0, opening = false): void {
    this.inFlight = events.reduce((n, e) => n + JSON.stringify(e).length, 0) + removed * 256;
    if (!this.reserve(this.heldBytes())) throw opening ? new LiveBusy() : new LiveResync("live_busy");
  }

  /** About what this tail holds in memory: its windows, the parsed manifests (with chains), and the batch in flight. */
  heldBytes(): number {
    let bytes = this.inFlight;
    for (const s of this.sources.values())
      bytes += s.window.reduce((n, w) => n + w.bytes, 0) + s.manifest.raw.chunks.length * LIVE_MANIFEST_ENTRY_BYTES + s.evidence.size * LIVE_EVIDENCE_BYTES;
    return bytes + this.hidden.size * LIVE_EVIDENCE_BYTES;
  }

  cursor(): string {
    const at = [...this.sources.values()].map((s) => [keyTag(s.key), s.position.chunks, s.position.chain]);
    return LIVE_CURSOR_PREFIX + Buffer.from(JSON.stringify([scopeTag(this.identity), at])).toString("base64url");
  }

  private same(key: string, head: Head): boolean {
    const at = this.sources.get(key)!.position;
    return at.chunks === 0 || head.chain[at.chunks - 1] === at.chain;
  }

  private async advance(signal: AbortSignal, heads?: Array<{ key: string; head: Head }>): Promise<LiveAdvance> {
    const current = heads ?? (await this.heads());
    // A manifest that lost its pointer took its events with it.
    for (const key of this.sources.keys()) if (!current.some((h) => h.key === key)) throw new LiveResync("source_removed");
    const before = this.projected ?? this.project();
    // Charged once, before anything is read: every source's new chunks (window and batch) and manifest growth.
    let grows = 0;
    for (const { key, head } of current) {
      const known = this.sources.get(key), from = known?.position.chunks ?? 0;
      grows += 2 * head.manifest.raw.chunks.slice(from).reduce((n, c) => n + size(c), 0) + manifestGrowth(head, known);
    }
    if (!this.reserve(this.heldBytes() + grows)) throw new LiveResync("live_busy");
    let bytes = 0, count = 0, storedAtMs: number | null = null;
    for (const { key, head } of current) {
      const known = this.sources.get(key);
      const from = known?.position.chunks ?? 0, to = head.manifest.raw.chunks.length;
      if (known && (from > to || !this.same(key, head))) throw new LiveResync("source_replaced");
      if (from === to) continue;
      bytes += head.manifest.raw.chunks.slice(from).reduce((n, c) => n + size(c), 0);
      count += to - from;
      if (bytes > LIVE_CATCHUP_BYTES || count > LIVE_CATCHUP_CHUNKS) throw new LiveResync("too_far_behind");
      const skipped = this.skipped;
      this.skipped = false;
      const added = await this.read(head.manifest, from, to, signal);
      // New activity this stream cannot show must not pass in silence.
      if (this.skipped) throw new LiveResync("legacy_evidence");
      this.skipped = skipped;
      // A delete for a record outside the window has no event here to name.
      const held = new Set([...(known?.window ?? []), ...added].flatMap((w) => w.records).filter((r) => r.operation !== "delete").map(relayhistoryRecordKey));
      if (added.some((w) => w.records.some((r) => r.operation === "delete" && !held.has(relayhistoryRecordKey(r))))) throw new LiveResync("deleted_earlier_event");
      // A later revision of a record from before what this stream ever held: whether a newer one or a delete came
      // first cannot be told here, so it is not guessed.
      const from0 = known?.from ?? 0;
      if (from0 > 0) {
        const seen = new Set([...(known?.window ?? []).flatMap((w) => w.records).map(relayhistoryRecordKey), ...(known?.evidence.keys() ?? [])]);
        for (const r of added.flatMap((w) => w.records)) {
          const k = relayhistoryRecordKey(r);
          if (!seen.has(k) && BigInt(r.revision) > 1n) throw new LiveResync("revision_without_history");
          seen.add(k);
        }
      }
      // Another machine's record while one machine has history this stream never held: which copy wins is not guessed.
      for (const r of added.flatMap((w) => w.records)) if (this.unproven(r, key)) throw new LiveResync("acceptance_without_history");
      this.sources.set(key, { key, manifest: head.manifest, position: position(head, to), window: [...(known?.window ?? []), ...added], from: from0, evidence: known?.evidence ?? new Map(), unseen: known?.unseen ?? false });
      storedAtMs = Math.max(storedAtMs ?? 0, head.storedAtMs);
    }
    const after = this.project();
    const events = [...after].filter(([id, e]) => before.get(id)?.fingerprint !== e.fingerprint).map(([, e]) => e.event);
    const removed = [...before].filter(([id]) => !after.has(id)).map(([, e]) => e.key);
    let trimmed = false;
    for (const source of this.sources.values()) trimmed = trim(source) || trimmed;
    this.projected = trimmed ? undefined : after;
    this.hold(events, removed.length);
    return { events, removed, storedAtMs };
  }

  /**
   * Whether a delivery record's copy could lose (or meet a delete), across machines, to one the stream does not
   * hold: with or without seats, only the whole session's fold can tell. (One machine is one origin.)
   */
  private unproven(r: RelayhistoryStreamRecord, key: string): boolean {
    if (r.kind === CONVERGENCE_EVENT_KIND) return false;
    for (const other of this.sources.values()) if (other.key !== key && other.unseen) return true;
    return false;
  }

  /**
   * Every head is charged as it is taken, on top of what the tail holds and the heads taken before it: a body
   * before it is read (its parse estimate), and any head (read, cached or joined) for the entries it holds beyond
   * the tail's copy. The charge stays until the caller reserves again.
   */
  private async heads(): Promise<Array<{ key: string; head: Head }>> {
    const canonical = this.deps.canonical(new AbortController().signal);
    const out: Array<{ key: string; head: Head }> = [];
    let taken = 0;
    for (const p of this.pointers) {
      const head = await this.deps.manifests.head(p.manifest_key, (bytes) => this.reserve(this.heldBytes() + taken + bytes));
      if (!head) throw new LiveResync("source_removed");
      assertPointerOwns(p, head, this.identity, canonical.prefix);
      taken += manifestGrowth(head, this.sources.get(p.manifest_key));
      if (!this.reserve(this.heldBytes() + taken)) throw new LiveBusy();
      out.push({ key: p.manifest_key, head });
    }
    return out;
  }

  private async read(manifest: ManifestV1, from: number, to: number, signal: AbortSignal): Promise<Windowed[]> {
    const chunks = manifest.raw.chunks.slice(from, to);
    const out: Windowed[] = new Array(chunks.length);
    const canonical = this.deps.canonical(signal);
    const prefix = parseSessionKey(this.pointers.find((p) => this.keyOf(p, manifest))!.manifest_key)!.prefix ?? "";
    let next = 0, failed = false, first: unknown;
    // A failed read stops the others taking more, and is thrown only once every read under way has ended.
    const reader = async () => {
      while (!failed && next < chunks.length) {
        const i = next++;
        try { out[i] = await one(chunks[i]!); } catch (error) { if (!failed) first = error; failed = true; }
      }
    };
    const one = async (chunk: ManifestV1["raw"]["chunks"][number]): Promise<Windowed> => {
      const records: RelayhistoryStreamRecord[] = [];
      // Same verified reader as every canonical read: stored and raw digests, scrub marker, size caps.
      const only = { ...manifest, raw: { ...manifest.raw, chunks: [chunk] } };
      for await (const record of streamManifestRecords(only, canonical.store, prefix, canonical.decompress, undefined, canonical.readerMaxRuleset))
        // Migrated legacy evidence needs the whole session to be trusted (legacy-provenance.ts); /events carries it.
        if (isLegacyRelayhistoryRecord(record)) this.skipped = true; else records.push(record);
      return { seq: chunk.seq, bytes: size(chunk), records };
    };
    await Promise.all(Array.from({ length: Math.min(READ_CONCURRENCY, chunks.length) }, reader));
    if (failed) throw first;
    return out;
  }

  private keyOf(p: CanonicalPointer, manifest: ManifestV1): boolean {
    const at = parseSessionKey(p.manifest_key);
    return at !== null && at !== undefined && at.machineId === manifest.session.machine_id && at.sessionId === manifest.session.session_id;
  }

  /** The window's events, folded across machines exactly as readCanonicalScope groups them. */
  private project(): Projected {
    const sources = [...this.sources.values()];
    const out: Projected = new Map();
    const owner = new Map<string, Source>();
    const all: RelayhistoryStreamRecord[] = [];
    for (const s of sources) for (const w of s.window) for (const r of w.records) {
      // A record whose newer revision, or delete, has aged out of the window is stale: it stays hidden.
      const aged = s.evidence.get(relayhistoryRecordKey(r));
      if (aged && (aged.revision > BigInt(r.revision) || (aged.deleted && aged.revision === BigInt(r.revision)))) continue;
      if (this.hidden.size && this.hidden.has(hiddenKey(r))) continue;
      all.push(r);
      const k = JSON.stringify([r.origin_id, r.record_id]);
      if (!owner.has(k)) owner.set(k, s);
    }
    let folded: RelayhistoryStreamRecord[];
    try { folded = normalizeRelayhistoryRecords(all); }
    catch (error) { throw new LiveResync(error instanceof PipelineError ? error.code : "fold_failed"); }
    const groups = new Map<Source, RelayhistoryStreamRecord[]>();
    const activity: RelayhistoryStreamRecord[] = [];
    for (const r of folded) {
      if (r.kind !== CONVERGENCE_EVENT_KIND) { activity.push(r); continue; }
      const s = owner.get(JSON.stringify([r.origin_id, r.record_id]))!;
      groups.set(s, [...(groups.get(s) ?? []), r]);
    }
    const passes: Array<[Source, RelayhistoryStreamRecord[]]> = [...groups];
    if (activity.length && sources[0]) passes.push([sources[0], activity]);
    const owners = new Map<string, { userId: string; sessionId: string }>();
    for (const r of activity) {
      const s = owner.get(JSON.stringify([r.origin_id, r.record_id]))!;
      owners.set(JSON.stringify([deliveryMachine(this.identity.workspaceId, r.origin_id), r.record_id]),
        { userId: manifestUserId(s.manifest), sessionId: this.identity.sessionId });
    }
    for (const [s, records] of passes) {
      const projected = projectEventRows(records,
        { orgId: this.identity.orgId, workspaceId: this.identity.workspaceId, harness: this.identity.source, sessionId: this.identity.sessionId },
        { sessionId: this.identity.sessionId, machineId: canonicalManifestIdentity(s.manifest).machineId, userId: manifestUserId(s.manifest) },
        0, (row) => owners.get(JSON.stringify([row.machine_id, row.delivery_record_id])), this.deps.originLabels === true);
      if ("error" in projected) throw new LiveResync(projected.error instanceof PipelineError ? projected.error.code : "projection_failed");
      for (const { row, indexRow } of projected.events) {
        if (indexRow.org_id !== this.identity.orgId || indexRow.workspace_id !== this.identity.workspaceId ||
            indexRow.session_id !== this.identity.sessionId || indexRow.source !== this.identity.source) throw new CanonicalReadError("tenant_mismatch");
        const key = { machineId: indexRow.machine_id, source: indexRow.source, kind: indexRow.kind, eventId: indexRow.event_id };
        const event = shapeRow(withNativeKind(eventRowFromIndex(indexRow), row), this.maxContent);
        out.set(JSON.stringify([key.machineId, key.source, key.kind, key.eventId]),
          { key, fingerprint: `${indexRow.ts} ${indexRow.fingerprint}${event.nativeKind === undefined ? "" : ` ${event.nativeKind}`}`, event });
      }
    }
    return out;
  }
}

/**
 * What taking a head adds to what the tail holds: nothing if it is the tail's own copy, otherwise all of it, as a
 * newly parsed (or cached, or shared) manifest and the tail's old one are both reachable until the tail swaps.
 */
const manifestGrowth = (head: Head, known?: Source) =>
  head.manifest === known?.manifest ? 0 : head.manifest.raw.chunks.length * LIVE_MANIFEST_ENTRY_BYTES;
const hiddenKey = (r: RelayhistoryStreamRecord) => JSON.stringify([r.origin_id, r.record_id, String(r.revision)]);
function trim(source: Source): boolean {
  const had = source.window.length;
  let bytes = source.window.reduce((n, w) => n + w.bytes, 0);
  if (bytes <= 2 * LIVE_FOLLOW_BYTES) return false;
  while (source.window.length > 1 && bytes > LIVE_FOLLOW_BYTES) {
    const gone = source.window.shift()!;
    bytes -= gone.bytes;
    // What a trimmed record proves is kept, so a stale copy that arrives later is not shown as new.
    if (gone.records.some((r) => r.kind !== CONVERGENCE_EVENT_KIND)) source.unseen = true;
    for (const r of gone.records) {
      const k = relayhistoryRecordKey(r), revision = BigInt(r.revision), prev = source.evidence.get(k);
      if (!prev || revision > prev.revision) source.evidence.set(k, { revision, deleted: r.operation === "delete" });
      else if (revision === prev.revision && r.operation === "delete") prev.deleted = true;
    }
  }
  return source.window.length < had;
}

const newest = (heads: Array<{ head: Head }>) => heads.length ? Math.max(...heads.map((h) => h.head.storedAtMs)) : null;
const position = (head: Head, chunks: number): Position => ({ chunks, chain: chunks === 0 ? "" : head.chain[chunks - 1]! });

/** The checks canonicalSnapshot makes, except that the manifest may have advanced past the pointer. */
function assertPointerOwns(p: CanonicalPointer, head: Head, identity: CanonicalIdentity, prefix: CanonicalDeps["prefix"]): void {
  const m = head.manifest, canonical = canonicalManifestIdentity(m), at = parseSessionKey(p.manifest_key);
  if (
    !head.chain.includes(digest(p.content_sha256)) ||
    m.revision < Number(p.revision) ||
    manifestUserId(m) !== p.user_id ||
    canonical.sessionId !== p.session_id ||
    canonical.machineId !== p.machine_id ||
    m.session.workspace_id !== identity.workspaceId ||
    m.session.harness !== identity.source
  ) throw new CanonicalReadError("manifest_mismatch");
  if (!at || !isManifestRest(at.rest) || at.sessionId !== m.session.session_id || at.machineId !== m.session.machine_id ||
      !prefixAllowed(prefix, at.prefix, identity.orgId)) throw new CanonicalReadError("prefix_mismatch");
  // Unscrubbed raw is quarantined and never read (manifest spec, "Scrubbing").
  if (!m.raw.scrub) throw new CanonicalReadError("manifest_unscrubbed");
}

const scopeTag = (i: CanonicalIdentity) => createHash("sha256").update(JSON.stringify([i.orgId, i.workspaceId, i.source, i.sessionId])).digest("hex").slice(0, 32);

/** Only a position inside a session the caller is already authorized for; every field is checked against the manifest. */
function decodeLiveCursor(raw: string, identity: CanonicalIdentity): Map<string, Position> {
  const invalid = () => new CanonicalReadError("cursor_scope", 400);
  if (!raw.startsWith(LIVE_CURSOR_PREFIX) || raw.length > 8192) throw invalid();
  let parsed: unknown;
  try { parsed = JSON.parse(Buffer.from(raw.slice(LIVE_CURSOR_PREFIX.length), "base64url").toString("utf8")); } catch { throw invalid(); }
  if (!Array.isArray(parsed) || parsed.length !== 2 || parsed[0] !== scopeTag(identity) || !Array.isArray(parsed[1]) || parsed[1].length > 64) throw invalid();
  const out = new Map<string, Position>();
  for (const item of parsed[1] as unknown[]) {
    if (!Array.isArray(item) || item.length !== 3) throw invalid();
    const [tag, chunks, chain] = item as [unknown, unknown, unknown];
    if (typeof tag !== "string" || !/^[a-f0-9]{16}$/.test(tag) || !Number.isSafeInteger(chunks) || (chunks as number) < 0 ||
        typeof chain !== "string" || !((chunks as number) === 0 ? chain === "" : /^[a-f0-9]{64}$/.test(chain))) throw invalid();
    out.set(tag, { chunks: chunks as number, chain });
  }
  return out;
}
