/**
 * GET /v1/sessions/:sessionId/share-transcript (READ_API_SESSION_SHARE_TRANSCRIPT_ENABLED, self-host service only,
 * default off): one page of a session's transcript for a public link, and the proof that it may be shown, in one read.
 *
 * Promise: every stored line behind the page was stored under the caller's own account. It does not depend on the
 * ingest ledger (INGEST_LEDGER=s3 keeps ownership out of SQL). Every page, in order:
 *   1. SQL refusals (session_share_check_for, basis `objects`): erased, fenced, tombstoned, deselected, reset,
 *      quarantined, or a live pointer naming anyone but the caller.
 *   2. The canonical read (canonical.ts): only objects live pointers name, each checked against its pointer, every chunk
 *      against its manifest digests, and the pointers read again afterwards.
 *   3. In that read, proveUploads: every manifest came from the delivery writer, and EVERY stored line's origin, with
 *      this workspace and this user, derives the machine id the object is stored under (writer.ts liveMachineId; the
 *      user is inside that hash).
 *   4. The refusals again, after the object reads. Only then does a byte leave.
 *
 * What the proof cannot see is how a user signed in when a line was uploaded: that is an operator's finding per
 * workspace, hence READ_API_SHARE_VERIFIED_WORKSPACES, empty by default, with no "all".
 *
 * Never used here: the search index, buffered rows, stored titles, summaries or analysis. They are not bound to the
 * proven bytes, so they are stated as not available.
 */
import { LEGACY_EXPORT_ORIGIN_ID } from "../shared/legacy-export-machine.ts";
import { neonDerivedManifest } from "../shared/never-in-neon.ts";
import { TURN_ORIGIN_ID } from "../session-ingest/turns.ts";
import { LIVE_OWNER, liveMachineId } from "../session-ingest/writer.ts";
import { manifestUserId } from "./canonical-projection.ts";
import { CanonicalReadError, type CanonicalDeps, type CanonicalIdentity, type CanonicalPointer } from "./canonical.ts";
import { CANONICAL_CURSOR_PREFIX, canonicalEventPage } from "./canonical-events.ts";
import type { ShapedEvent } from "./page.ts";
import type { SessionShareCheck, ShareCheckVerdict } from "./session-share-check.ts";
import type { CanonicalRows } from "./session-timing-source.ts";

export const SHARE_CURSOR_PREFIX = "b96s1:";

type AdmitParts = NonNullable<CanonicalDeps["admitParts"]>;
export interface UploadProof {
  pointers(pointers: readonly CanonicalPointer[]): void;
  parts: AdmitParts;
}
export type ShareSource = (identity: CanonicalIdentity, proof: UploadProof, signal: AbortSignal) => Promise<CanonicalRows & { generation: string; exists: boolean }>;

export type ShareRefusal = Exclude<ShareCheckVerdict, "eligible"> | "unverifiable_origin" | "too_large" | "workspace_not_verified";
/** Permanent: the stored lines do not prove their uploader. */
class UnverifiableOrigin extends Error {}
/** The session changed under a cursor: the reader starts again. */
export class ShareGenerationChanged extends Error {
  constructor() { super("the session changed"); this.name = "share_generation_changed"; }
}
/** The caller's cursor is malformed or another session's. */
export class ShareCursorInvalid extends Error {
  constructor() { super("cursor is not valid"); this.name = "share_cursor_invalid"; }
}

/** Origins our own services use: their machine ids carry the user, but a line there may hold someone else's words. */
const SYNTHETIC_ORIGINS: ReadonlySet<string> = new Set([TURN_ORIGIN_ID, LEGACY_EXPORT_ORIGIN_ID]);

/** The per-line proof for one caller. Throws on the first pointer, manifest or line that does not prove it. */
export function proveUploads(workspaceId: string, userId: string): UploadProof {
  const no = (): never => { throw new UnverifiableOrigin(); };
  const machines = new Map<string, string>();
  return {
    // Couriers and exports, refused before an object is read.
    pointers(pointers) {
      for (const p of pointers) if (p.user_id !== userId || p.raw_format !== "ndjson" || !/^srv_[0-9a-f]{32}$/u.test(p.machine_id)) no();
    },
    parts(parts) {
      for (const { manifest, records } of parts) {
        if (manifestUserId(manifest) !== userId || manifest.session.workspace_id !== workspaceId || manifest.raw.owner !== LIVE_OWNER ||
            manifest.raw.epochs.some((e) => e.opened_by !== LIVE_OWNER) || neonDerivedManifest(manifest)) no();
        for (const { origin_id: origin } of records) {
          if (typeof origin !== "string" || origin === "" || SYNTHETIC_ORIGINS.has(origin)) no();
          let machine = machines.get(origin);
          if (machine === undefined) machines.set(origin, (machine = liveMachineId(workspaceId, origin, userId)));
          if (machine !== manifest.session.machine_id) no();
        }
      }
    },
  };
}

/** What a stranger may see of an event: no user, machine, project or file list. */
export type SharedEvent = Pick<ShapedEvent, "eventId" | "kind" | "type" | "ts" | "actorName" | "actorRole" | "toolName" | "toolStatus" | "content" | "contentTruncated">;
const sharedEvent = (e: ShapedEvent): SharedEvent => ({
  eventId: e.eventId, kind: e.kind, type: e.type, ts: e.ts, actorName: e.actorName, actorRole: e.actorRole,
  toolName: e.toolName, toolStatus: e.toolStatus, content: e.content, contentTruncated: e.contentTruncated,
});

export type ShareTranscriptResult =
  | { eligible: false; reason: ShareRefusal }
  | { eligible: true; generation: string; events: SharedEvent[]; nextCursor: string | null };
export interface ShareTranscriptKey { orgId: string; workspaceId: string; userId: string; source: string; sessionId: string; limit: number; cursor?: string }
export type SessionShareTranscript = (key: ShareTranscriptKey) => Promise<ShareTranscriptResult>;

export interface ShareTranscriptDeps {
  check: SessionShareCheck;
  source: ShareSource;
  verifiedWorkspaces: ReadonlySet<string>;
  deadlineMs?: number;
}

/**
 * Every page rereads the whole session (a 32 MiB one holds about 400 MiB while it is read), and strangers drive the
 * reads: at most `running` at once in this process, `waiting` behind them, the rest fail (503).
 */
export const SHARE_READS_RUNNING = 2, SHARE_READS_WAITING = 8;
function readSlots(running: number, waiting: number) {
  let active = 0;
  const queue: Array<() => void> = [];
  return async <T>(work: () => Promise<T>): Promise<T> => {
    if (active < running) active++;
    else if (queue.length < waiting) await new Promise<void>((go) => queue.push(go));
    else throw new Error("too many share reads");
    // A finished read hands its slot to the next in line, so `active` does not change then.
    try { return await work(); } finally { const next = queue.shift(); if (next) next(); else active--; }
  };
}

/** A refusal that will not go away by itself, so it is not a 503: the session is over a read bound. */
const tooLarge = (e: CanonicalReadError) => e.reason === "pointer_bound" || e.details.some((d) => d.endsWith("_too_large"));

export function sessionShareTranscript(deps: ShareTranscriptDeps): SessionShareTranscript {
  const slot = readSlots(SHARE_READS_RUNNING, SHARE_READS_WAITING);
  return async (key) => {
    const { orgId, workspaceId, userId, source, sessionId, limit } = key;
    if (!deps.verifiedWorkspaces.has(workspaceId)) return { eligible: false, reason: "workspace_not_verified" };
    if (key.cursor !== undefined && !key.cursor.startsWith(SHARE_CURSOR_PREFIX)) throw new ShareCursorInvalid();
    const cursor = key.cursor === undefined ? undefined : CANONICAL_CURSOR_PREFIX + key.cursor.slice(SHARE_CURSOR_PREFIX.length);

    const who = { orgId, workspaceId, userId, source, sessionId };
    const before = await deps.check(who);
    if (before !== "eligible") return { eligible: false, reason: before };

    const proof = proveUploads(workspaceId, userId);
    let generation = "";
    const read = () => canonicalEventPage({
      source: async (identity, signal) => {
        const snapshot = await deps.source(identity, proof, signal);
        // Legacy evidence has no uploader. The proof refuses it already; this is the read's own word for it.
        if (snapshot.legacyCoverage) throw new UnverifiableOrigin();
        generation = snapshot.generation;
        return snapshot;
      },
      ...(deps.deadlineMs !== undefined ? { deadlineMs: deps.deadlineMs } : {}),
    // Erasure is the second check below, over every id form.
    }, { erased: async () => new Set<string>() }, { orgId, workspaceId, sessionId, source, order: "asc", limit }, cursor);

    let page: Awaited<ReturnType<typeof canonicalEventPage>>;
    try {
      page = await slot(() => read().catch((error) => {
        // One retry: an upload landed while the first page was being read.
        if (cursor === undefined && error instanceof CanonicalReadError && error.reason === "source_generation_changed") return read();
        throw error;
      }));
    } catch (error) {
      // A session erased or claimed meanwhile is that answer, whatever the read tripped over.
      const during = await deps.check(who);
      if (during !== "eligible") return { eligible: false, reason: during };
      if (error instanceof UnverifiableOrigin) return { eligible: false, reason: "unverifiable_origin" };
      if (error instanceof CanonicalReadError) {
        if (error.status === 400) throw new ShareCursorInvalid();
        if (cursor !== undefined && error.reason === "source_generation_changed") throw new ShareGenerationChanged();
        if (tooLarge(error)) return { eligible: false, reason: "too_large" };
      }
      throw error;
    }
    const after = await deps.check(who);
    if (after !== "eligible") return { eligible: false, reason: after };
    return {
      eligible: true, generation, events: page.events.map(sharedEvent),
      nextCursor: page.nextCursor === null ? null : SHARE_CURSOR_PREFIX + page.nextCursor.slice(CANONICAL_CURSOR_PREFIX.length),
    };
  };
}

/** READ_API_SHARE_VERIFIED_WORKSPACES: comma-separated workspace ids. "*" is refused: each is verified by a person. */
export function parseVerifiedWorkspaces(raw: string | undefined): ReadonlySet<string> {
  const ids = (raw ?? "").split(",").map((v) => v.trim()).filter(Boolean);
  if (ids.some((id) => id.includes("*"))) throw new Error("session read api: READ_API_SHARE_VERIFIED_WORKSPACES lists exact workspace ids; a wildcard is refused");
  return new Set(ids);
}
