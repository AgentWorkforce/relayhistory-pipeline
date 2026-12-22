/**
 * SEARCH_INDEX_LAG_CERTIFY: proves that a session's newest pointer revisions changed nothing its last complete
 * search pass indexed, only added to it, so the read API may keep serving that pass's rows ("lagging") while the
 * full pass runs (READ_API_LAGGING_AS_COMPLETE). Reads the new chunks only: O(what was appended), not the session.
 *
 * The epoch the pointer stage bumps cannot tell growth from removal: a pointer move, an exporter re-export at the
 * same key, a canonical-id rewrite and record retractions inside appended chunks all bump it like an append. So a
 * certificate needs all of:
 *   (a) the same canonical id, and the same live pointers, by pointer identity (manifest key), as the complete pass
 *       covered (no tombstone, no move, no new or lost sibling). One canonical session can have several live pointers
 *       on ONE machine (session_index's key is org, workspace, harness, session_id, machine_id, and a canonical id
 *       gathers several physical session_ids), so pointers are never keyed by machine: a machine-keyed map would keep
 *       one of them and miss a sibling's rewrite or retraction;
 *   (b) every manifest's content_sha256 chain over its current chunks passes through the value the complete pass
 *       recorded (packages/object-store/src/manifest.ts contentSha256Chain): its chunks strictly extend those;
 *   (c) every record in the new chunks is a plain insert that the fold (relayhistory-transform.ts
 *       normalizeRelayhistoryRecords) can only add: operation "upsert", a payload, revision "1", and a kind that
 *       never contends across origins (convergence events and legacy tables). A newer revision, a delete, a null
 *       payload or a contending delivery record can retract or replace content, so it refuses the certificate.
 * Anything else, anything unreadable, and any proof that cannot read the new chunks within its budget (bytes,
 * LAG_CERTIFY_MAX_NEW_BYTES; time, LAG_CERTIFY_MAX_READ_MS) fails closed: the scope stays uncertified, partial,
 * exactly as before, never lagging. The same proof (proveAppend) serves D2 (search-index.ts lagComplete).
 *
 * The certificate binds the directory epoch it was proved for and the exact live pointers (manifest key, digest)
 * it read (postgres-search-state.ts certify): the UPDATE only lands while both are unchanged, and any later revision,
 * key, tombstone or canonical change bumps the epoch, so a stale certificate never covers a newer revision. Nothing
 * here logs content.
 */
import { contentSha256Chain, type ManifestV1 } from "../../packages/object-store/src/manifest.ts";
import { CONVERGENCE_EVENT_KIND } from "../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import { isLegacyRelayhistoryRecord, type RelayhistoryStreamRecord } from "../../packages/pipeline/src/lib/pipeline/relayhistory-transform.ts";
import type { LastComplete } from "./postgres-search-state.ts";

/** The most stored bytes of new chunks one certificate reads; past it the scope waits for its full pass. */
export const LAG_CERTIFY_MAX_NEW_BYTES = 64 * 1024 * 1024;
/** The longest one proof may read; past it the proof fails closed (the session stays partial). */
export const LAG_CERTIFY_MAX_READ_MS = 30_000;

export interface LagScope { orgId: string; workspaceId: string; harness: string; sessionId: string }

/**
 * A scope's live pointers by pointer identity: manifest_key -> [manifest key, content_sha256 hex]. Keyed by the
 * manifest key (as writeDirectoryEvents keys its sources), never by machine: one machine can hold several live
 * pointers of one canonical session. Every producer fails closed when two pointers would collapse onto one key.
 */
export type PointerSources = Record<string, [string, string]>;

/** The scope's live pointers and directory epoch, read in one snapshot. */
export interface LagSnapshot {
  scope: LagScope;
  canonicalId: string;
  epoch: string;
  /** manifest_key -> [manifest key, content_sha256 hex] of the live pointers (PointerSources). */
  sources: PointerSources;
  last: LastComplete | null;
}

export interface LagCertifyIo {
  /** The snapshot of the scope `manifestKey` belongs to, or null when the key has no live pointer. */
  snapshot(manifestKey: string): Promise<LagSnapshot | null>;
  /** The manifest at `key`, or null when gone. */
  manifest(key: string): Promise<ManifestV1 | null>;
  /** The records of `chunks` of `manifest`, in order, digests verified. */
  records(manifest: ManifestV1, chunks: ManifestV1["raw"]["chunks"], scope: LagScope): AsyncIterable<RelayhistoryStreamRecord>;
  /** postgres-search-state.ts certify: true when the certificate was written. */
  certify(scope: LagScope, lastEpoch: string, epoch: string, sources: PointerSources): Promise<boolean>;
  maxNewBytes?: number;
  /** Default LAG_CERTIFY_MAX_READ_MS. */
  maxReadMs?: number;
  /** Tests only: the clock of the read budget. */
  now?: () => number;
}

export type LagCertifyOutcome =
  | { status: "certified"; scope: LagScope; epoch: string; manifests: number; newChunks: number; records: number }
  | { status: "current" | "already_certified" | "no_complete_pass" | "no_pointer"; scope?: LagScope }
  | { status: "refused"; scope: LagScope; reason: string };

/** The index of the chunk after which the chain equals `digest` (-1: the empty chain), or null when it never does. */
export async function chainPrefix(chunks: ManifestV1["raw"]["chunks"], digest: string): Promise<number | null> {
  if (/^0{64}$/.test(digest)) return -1;
  let i = 0;
  for await (const step of contentSha256Chain(chunks)) {
    if (step === digest) return i;
    i++;
  }
  return null;
}

/** (c): a record the fold can only add. Exported for tests. */
export function plainInsert(record: RelayhistoryStreamRecord): boolean {
  return record.operation === "upsert" && record.payload !== null && typeof record.payload === "object" && record.revision === "1" &&
    (record.kind === CONVERGENCE_EVENT_KIND || isLegacyRelayhistoryRecord(record));
}

/** One side of an append proof: a scope's canonical id and its live pointers (PointerSources). */
export interface AppendSide { canonicalId: string; sources: PointerSources }
export type AppendProof = { ok: true; manifests: number; newChunks: number; records: number } | { ok: false; reason: string };

/**
 * (a)-(c) above: `now` differs from `before` only by plain inserts appended to the same manifests. Reads only the
 * appended chunks of the manifests whose digest moved.
 */
export async function proveAppend(scope: LagScope, before: AppendSide, now: AppendSide, io: Pick<LagCertifyIo, "manifest" | "records" | "maxNewBytes" | "maxReadMs" | "now">): Promise<AppendProof> {
  // Fails closed: an unreadable manifest or chunk, or a read past its budget, is no proof (never thrown).
  try { return await proveAppendRead(scope, before, now, io); }
  catch { return { ok: false, reason: "append_unreadable" }; }
}

async function proveAppendRead(scope: LagScope, before: AppendSide, now: AppendSide, io: Pick<LagCertifyIo, "manifest" | "records" | "maxNewBytes" | "maxReadMs" | "now">): Promise<AppendProof> {
  const refuse = (reason: string): AppendProof => ({ ok: false, reason });
  const clock = io.now ?? Date.now;
  const deadline = clock() + (io.maxReadMs ?? LAG_CERTIFY_MAX_READ_MS);
  const late = () => clock() > deadline;
  // (a) the same scope: canonical id and the same pointers, by pointer identity.
  if (now.canonicalId !== before.canonicalId) return refuse("canonical_changed");
  const pointers = Object.keys(now.sources).sort(), was = Object.keys(before.sources).sort();
  if (pointers.length === 0 || pointers.join("\u0000") !== was.join("\u0000")) return refuse("siblings_changed");
  const budget = io.maxNewBytes ?? LAG_CERTIFY_MAX_NEW_BYTES;
  let bytes = 0, manifests = 0, newChunks = 0, records = 0;
  for (const pointer of pointers) {
    const [key, sha] = now.sources[pointer]!;
    const [lastKey, lastSha] = before.sources[pointer]!;
    // A map whose entry names another key than its own is not a pointer-identity map: no proof.
    if (key !== pointer || lastKey !== pointer) return refuse("moved");
    if (sha === lastSha) continue;
    if (late()) return refuse("append_read_budget");
    const manifest = await io.manifest(key);
    if (!manifest) return refuse("manifest_missing");
    // The body must be the revision the pointer names, else it moved again under us: the next hint retries.
    if (manifest.raw.content_sha256 !== sha) return refuse("manifest_raced");
    // (b) its chunks strictly extend those `before` covered.
    const at = await chainPrefix(manifest.raw.chunks, lastSha);
    if (at === null) return refuse("not_append");
    const added = manifest.raw.chunks.slice(at + 1);
    for (const c of added) bytes += c.stored_bytes;
    if (bytes > budget) return refuse("append_too_large");
    // (c) every new record a plain insert.
    for await (const record of io.records(manifest, added, scope)) {
      records++;
      if (!plainInsert(record)) return refuse("not_plain_insert");
      if (late()) return refuse("append_read_budget");
    }
    if (late()) return refuse("append_read_budget");
    manifests++;
    newChunks += added.length;
  }
  return { ok: true, manifests, newChunks, records };
}

export async function certifyLagSafe(manifestKey: string, io: LagCertifyIo): Promise<LagCertifyOutcome> {
  const snap = await io.snapshot(manifestKey);
  if (!snap) return { status: "no_pointer" };
  const { scope, last } = snap;
  if (!last) return { status: "no_complete_pass", scope };
  if (BigInt(snap.epoch) <= BigInt(last.epoch)) return { status: "current", scope };
  // Already certified for this very epoch: nothing to read or write. (A re-proof could not withdraw it either: a
  // refused certify() leaves the row as it was; only a complete record or an epoch move supersedes a certificate.)
  if (last.lagSafeEpoch != null && last.lagSafeEpoch === snap.epoch) return { status: "already_certified", scope };
  const proof = await proveAppend(scope, last, snap, io);
  if (!proof.ok) return { status: "refused", scope, reason: proof.reason };
  if (!(await io.certify(scope, last.epoch, snap.epoch, snap.sources))) return { status: "refused", scope, reason: "epoch_moved" };
  return { status: "certified", scope, epoch: snap.epoch, manifests: proof.manifests, newChunks: proof.newChunks, records: proof.records };
}

/**
 * The pointers a pass read, from the manifests it read: manifest key -> [key, the body's content_sha256]. Null when
 * two reads collapse onto one key (the map would not stand for every pointer read): the caller has no proof.
 */
export function readSources(read: ReadonlyArray<{ key: string; manifest: ManifestV1 }>): PointerSources | null {
  const out: PointerSources = {};
  for (const { key, manifest } of read) out[key] = [key, manifest.raw.content_sha256];
  return Object.keys(out).length === read.length ? out : null;
}
