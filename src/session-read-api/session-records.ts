/**
 * GET /v1/sessions/:sessionId/records: the stored records of one session, for its owner.
 *
 * /events answers what a viewer draws: a tool call is its name and target. Continuing a session on another
 * computer needs the call itself, its full arguments and id, which only the stored records hold. They are the
 * scrubbed records ingest accepted, nothing more, and they go to the user who uploaded them: a workspace
 * member who can watch the session cannot download it.
 *
 * The first page fixes what is read: how many chunks each machine's manifest holds and its hash there. Chunks
 * are append-only, so later pages read the same session whatever is uploaded meanwhile, and a manifest that
 * no longer contains that prefix ends the download. Pages go out in upload order, unfolded and bounded, so the
 * size of the session does not matter here: the client keeps the newest revision of each record.
 */
import type { ManifestV1 } from "../../packages/object-store/src/index.ts";
import { parseSessionKey } from "../../packages/object-store/src/index.ts";
import { isLegacyRelayhistoryRecord, type RelayhistoryStreamRecord } from "../../packages/pipeline/src/lib/pipeline/relayhistory-transform.ts";
import { streamManifestRecords } from "./canonical-projection.ts";
import { CanonicalReadError, checkedCanonicalPointers, type CanonicalDeps, type CanonicalIdentity } from "./canonical.ts";
import { assertPointerOwns, keyTag, LiveResync, READ_CONCURRENCY, scopeTag, type Head, type SharedManifests } from "./live-tail.ts";

export const RECORDS_CURSOR_PREFIX = "b96r1:";
/** One page reads at most this much raw data, or one chunk when that alone is larger. */
export const RECORDS_PAGE_BYTES = 4 * 1024 * 1024;
export const RECORDS_PAGE_CHUNKS = 256;
/** What a session is continued from. File edits, turns and derived rows are left out. */
const KINDS: ReadonlySet<string> = new Set(["session", "session_event", "tool_call"]);

export interface SessionRecord {
  machineId: string;
  kind: string;
  originId: string;
  recordId: string;
  revision: string;
  operation: "upsert" | "delete";
  receivedAt: string;
  payload: Record<string, unknown> | null;
}
export interface RecordsPage { records: SessionRecord[]; nextCursor: string | null }
/** The session has a copy somebody else uploaded. */
export class NotSessionOwner extends Error {}

/** One machine's copy: the chunks the download covers, the hash there, and the next chunk to read. */
interface Part { tag: string; end: number; chain: string; next: number }

export class SessionRecords {
  constructor(private readonly deps: { canonical(signal: AbortSignal): CanonicalDeps; manifests: SharedManifests },
    private readonly identity: CanonicalIdentity, private readonly userId: string,
    private readonly limits = { bytes: RECORDS_PAGE_BYTES, chunks: RECORDS_PAGE_CHUNKS }) {}

  /** Null: no live session of this id. Throws NotSessionOwner, or LiveResync when the download must start again. */
  async page(signal: AbortSignal, cursor?: string): Promise<RecordsPage | null> {
    const heads = await this.heads(signal);
    if (!heads) return null;
    const parts = cursor === undefined
      ? heads.map(({ key, head }): Part => ({ tag: keyTag(key), end: head.chain.length, chain: head.chain.at(-1) ?? "", next: 0 }))
      : decodeCursor(cursor, this.identity);
    const open = this.matched(parts, heads);
    const records: SessionRecord[] = [];
    let bytes = 0, chunks = 0, full = false;
    for (const { part, head, prefix } of open) {
      const all = head.manifest.raw.chunks, from = part.next;
      while (part.next < part.end) {
        const size = Math.max(all[part.next]!.bytes, all[part.next]!.stored_raw_bytes ?? 0);
        if (chunks > 0 && (bytes + size > this.limits.bytes || chunks >= this.limits.chunks)) { full = true; break; }
        bytes += size; chunks++; part.next++;
      }
      if (part.next > from) await this.read(head.manifest, from, part.next, prefix, signal, records);
      if (full) break;
    }
    // Asked again after the read: nothing leaves once the owner withdrew the session or a copy changed.
    const fresh = await this.heads(signal);
    if (!fresh) return null;
    this.matched(parts, fresh);
    return { records, nextCursor: parts.some((p) => p.next < p.end) ? encodeCursor(this.identity, parts) : null };
  }

  private async heads(signal: AbortSignal): Promise<Array<{ key: string; head: Head }> | null> {
    const canonical = this.deps.canonical(signal);
    const pointers = checkedCanonicalPointers(await canonical.pointers(this.identity), this.identity, canonical);
    if (pointers.length === 0) return null;
    if (pointers.some((p) => p.user_id !== this.userId)) throw new NotSessionOwner();
    return Promise.all(pointers.map(async (p) => {
      const head = await this.deps.manifests.head(p.manifest_key);
      if (!head) throw new LiveResync("source_removed");
      assertPointerOwns(p, head, this.identity, canonical.prefix);
      return { key: p.manifest_key, head };
    }));
  }

  /** Every part of the download, still stored as it was. A machine that joined since is not part of it. */
  private matched(parts: Part[], heads: Array<{ key: string; head: Head }>) {
    const byTag = new Map(heads.map((h) => [keyTag(h.key), h]));
    return parts.map((part) => {
      const found = byTag.get(part.tag);
      if (!found) throw new LiveResync("source_removed");
      if (part.end > found.head.chain.length || (part.end > 0 && found.head.chain[part.end - 1] !== part.chain)) throw new LiveResync("source_replaced");
      return { part, head: found.head, prefix: parseSessionKey(found.key)!.prefix ?? "" };
    });
  }

  private async read(manifest: ManifestV1, from: number, to: number, prefix: string, signal: AbortSignal, into: SessionRecord[]): Promise<void> {
    const canonical = this.deps.canonical(signal);
    const only = { ...manifest, raw: { ...manifest.raw, chunks: manifest.raw.chunks.slice(from, to) } };
    // Same verified reader as every canonical read: stored and raw digests, scrub marker, size caps.
    for await (const r of streamManifestRecords(only, canonical.store, prefix, canonical.decompress, undefined, canonical.readerMaxRuleset, READ_CONCURRENCY)) {
      // Migrated legacy evidence is not what this user's computer recorded (legacy-provenance.ts).
      if (isLegacyRelayhistoryRecord(r)) throw new CanonicalReadError("records_legacy_evidence", 501);
      if (KINDS.has(r.kind)) into.push(shape(r, manifest.session.machine_id));
    }
  }
}

const shape = (r: RelayhistoryStreamRecord, machineId: string): SessionRecord => ({
  machineId, kind: r.kind, originId: r.origin_id, recordId: r.record_id, revision: r.revision, operation: r.operation, receivedAt: r.received_at, payload: r.payload,
});

/** Integers JSON numbers cannot hold come out of the reader as BigInt; they are sent as strings. */
export const recordsJson = (body: unknown): string => JSON.stringify(body, (_key, value: unknown) => typeof value === "bigint" ? value.toString() : value);

const encodeCursor = (identity: CanonicalIdentity, parts: Part[]) =>
  RECORDS_CURSOR_PREFIX + Buffer.from(JSON.stringify([scopeTag(identity), parts.map((p) => [p.tag, p.end, p.chain, p.next])])).toString("base64url");

/** A position inside a session the caller owns; every field is checked against the manifests. */
function decodeCursor(raw: string, identity: CanonicalIdentity): Part[] {
  const invalid = () => new CanonicalReadError("cursor_scope", 400);
  if (!raw.startsWith(RECORDS_CURSOR_PREFIX) || raw.length > 16_384) throw invalid();
  let parsed: unknown;
  try { parsed = JSON.parse(Buffer.from(raw.slice(RECORDS_CURSOR_PREFIX.length), "base64url").toString("utf8")); } catch { throw invalid(); }
  if (!Array.isArray(parsed) || parsed.length !== 2 || parsed[0] !== scopeTag(identity) || !Array.isArray(parsed[1]) || parsed[1].length === 0 || parsed[1].length > 64) throw invalid();
  const count = (v: unknown): v is number => Number.isSafeInteger(v) && (v as number) >= 0;
  const parts = (parsed[1] as unknown[]).map((item): Part => {
    if (!Array.isArray(item) || item.length !== 4) throw invalid();
    const [tag, end, chain, next] = item as unknown[];
    if (typeof tag !== "string" || !/^[a-f0-9]{16}$/.test(tag) || !count(end) || !count(next) || next > end ||
        typeof chain !== "string" || !(end === 0 ? chain === "" : /^[a-f0-9]{64}$/.test(chain))) throw invalid();
    return { tag, end, chain, next };
  });
  if (new Set(parts.map((p) => p.tag)).size !== parts.length) throw invalid();
  return parts;
}
