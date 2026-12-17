/**
 * GET /v1/sessions/:sessionId/share-transcript (READ_API_SESSION_SHARE_TRANSCRIPT_ENABLED, self-host service only,
 * default off): one page of a session's transcript for a public link, and the proof that it may be shown, in one read.
 *
 * Promise: every stored line behind the page was stored under the caller's own account. It does not depend on
 * SQL ownership rows (INGEST_LEDGER=s3 has none); with INGEST_LEDGER=sql the share-check's own proof must hold as well. Every page, in order:
 *   1. SQL refusals (session_share_check_for, basis `objects`, or `ledger` with the SQL ledger): erased, fenced, tombstoned, deselected, reset,
 *      quarantined, or a live pointer naming anyone but the caller.
 *   2. The canonical read (canonical.ts): only objects live pointers name, each checked against its pointer, every chunk
 *      against its manifest digests, and the pointers read again afterwards.
 *   3. In that read, proveUploads: every manifest came from the delivery writer, and EVERY stored line's origin, with
 *      this workspace and this user, derives the machine id the object is stored under (writer.ts liveMachineId; the
 *      user is inside that hash). And every manifest names the asked id as the session's original one: deletions are
 *      kept under that id, so without it one could not be seen.
 *   4. The refusals again, then the live pointers once more: still the proven generation. Only then does a byte leave.
 * The refusals also read the S3 ledger's fence, which a deselection or reset reaches before SQL. They do so whatever
 * INGEST_LEDGER says in this process: it cannot see ingest's own setting, and a wrong `sql` must not hide a withdrawal.
 * The promise, per request: no page is served if the withdrawal was recorded before that request's final check looked
 * for it.
 *
 * What the proof cannot see is how a user signed in when a line was uploaded: that is an operator's finding per
 * workspace, hence READ_API_SHARE_VERIFIED_WORKSPACES, empty by default, with no "all".
 *
 * Never used here: the search index, buffered rows, stored titles, summaries or analysis. They are not bound to the
 * proven bytes, so they are stated as not available.
 */
import { deliveryMachine } from "../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import { LEGACY_EXPORT_ORIGIN_ID } from "../shared/legacy-export-machine.ts";
import { neonDerivedManifest } from "../shared/never-in-neon.ts";
import { TURN_ORIGIN_ID } from "../session-ingest/turns.ts";
import { LIVE_OWNER, liveMachineId } from "../session-ingest/writer.ts";
import { manifestUserId } from "./canonical-projection.ts";
import { CanonicalReadError, type CanonicalDeps, type CanonicalIdentity, type CanonicalPointer } from "./canonical.ts";
import { CANONICAL_CURSOR_PREFIX, canonicalEventPage } from "./canonical-events.ts";
import { tenantLookupLimitMs } from "./liveness.ts";
import type { ShapedEvent } from "./page.ts";
import type { SessionShareCheck, ShareCheckVerdict } from "./session-share-check.ts";
import type { ShareFenceVerdict } from "./session-share-fence.ts";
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
/** No pointer carries this id as its own (another alias, or just gone), or a manifest does not say it is the original id. */
class NoSuchSession extends Error {}
/** The session changed while it was read, or since the cursor was issued: the reader starts again. */
export class ShareGenerationChanged extends Error {
  constructor() { super("the session changed"); this.name = "share_generation_changed"; }
}
/** The caller's cursor is malformed or another session's. */
export class ShareCursorInvalid extends Error {
  constructor() { super("cursor is not valid"); this.name = "share_cursor_invalid"; }
}

/** Origins our own services use: their machine ids carry the user, but a line there may hold someone else's words. */
const SYNTHETIC_ORIGINS: ReadonlySet<string> = new Set([TURN_ORIGIN_ID, LEGACY_EXPORT_ORIGIN_ID]);

/** The per-line proof for one caller and session. Throws on the first pointer, manifest or line that does not prove it. */
export function proveUploads(workspaceId: string, userId: string, sessionId: string): UploadProof {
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
        // The writer has recorded the id the client sent since 31c17d70b. A manifest without it may hide a changed id.
        if ((manifest.extensions?.["96bulls"] as { canonical_session_id?: unknown } | undefined)?.canonical_session_id !== sessionId) throw new NoSuchSession();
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
export type SharedEvent = Pick<ShapedEvent, "eventId" | "kind" | "type" | "ts" | "actorName" | "actorRole" | "toolName" | "toolStatus" | "content" | "contentTruncated"> & {
  /** "text": words the person or the assistant addressed to the other. "other": anything else, or not known. */
  contentKind: "text" | "other";
};
const sharedEvent = (e: ShapedEvent, contentKind: SharedEvent["contentKind"]): SharedEvent => ({
  eventId: e.eventId, kind: e.kind, type: e.type, ts: e.ts, actorName: e.actorName, actorRole: e.actorRole,
  toolName: e.toolName, toolStatus: e.toolStatus, content: e.content, contentTruncated: e.contentTruncated, contentKind,
});

/** A flag the client left out or stored as false. Any other value counts as set. */
const unset = (v: unknown) => v === undefined || v === null || v === false || v === 0 || v === "" || v === "0" || v === "false";

/**
 * Text a program put into the conversation, by how it begins, whatever origin was recorded: a compaction summary, which the
 * client stores as an ordinary user message, a message another session sent, or a harness's wrapper. An Agent Relay header
 * counts anywhere, because a delivery can have a line in front of it.
 */
const INJECTED = /^\s*(?:This session is being continued from a previous conversation|Another Claude session sent a message|Held peer message|<(?:command-|local-command-|bash-|system-reminder|task-notification|teammate-message|user-prompt-submit-hook))|\[(?:via Agent Relay|Agent Relay native input)\b/iu;

/**
 * Whose plain words is this stored record: the person's, the assistant's, or (null) neither, or not known? The capture client
 * stores reasoning, tool calls and tool results as session events too, under the assistant's role, and tells them apart only
 * in its own payload field `kind`, which the projected event does not carry. The person's words need a recorded human
 * origin: most harnesses record none, and then a program may have typed them. A sidechain, or any other origin, is neither's,
 * whatever the role. The prompt log (`history`) names no author.
 */
export function plainWords(record: { kind: string; payload?: unknown }): "user" | "assistant" | null {
  const p = record.payload;
  if (record.kind !== "session_event" || !p || typeof p !== "object" || Array.isArray(p)) return null;
  const { kind, role, text, origin_kind: origin, is_sidechain, is_meta, control_kind, subagent_session_id } = p as Record<string, unknown>;
  if (kind !== "text" || (role !== "user" && role !== "assistant") || typeof text !== "string" || INJECTED.test(text)) return null;
  if (![is_sidechain, is_meta, control_kind, subagent_session_id].every(unset)) return null;
  if (origin === "human") return role;
  return role === "assistant" && unset(origin) ? role : null;
}

/**
 * Does this stored record say that the session is itself a subagent's? Only a catalog record (`session`) can, and not every
 * child has one: a Codex child thread's own lines look like any session's. So a session without any words of a person is
 * treated as a child as well.
 */
export function marksChildSession(record: { kind: string; payload?: unknown }): boolean {
  const p = record.payload;
  if (record.kind !== "session" || !p || typeof p !== "object") return false;
  const { session_kind, lifecycle_json: facts } = p as Record<string, unknown>;
  if (typeof session_kind === "string" && /subagent/iu.test(session_kind)) return true;
  if (unset(facts)) return false;
  try {
    const parsed: unknown = JSON.parse(String(facts));
    return !parsed || typeof parsed !== "object" || !unset((parsed as Record<string, unknown>).parent_session_id);
  } catch { return true; } // Present and unreadable: not known to be a session of its own.
}

export type ShareTranscriptResult =
  | { eligible: false; reason: ShareRefusal }
  | { eligible: true; generation: string; events: SharedEvent[]; nextCursor: string | null };
export interface ShareTranscriptKey { orgId: string; workspaceId: string; userId: string; source: string; sessionId: string; limit: number; cursor?: string; signal?: AbortSignal }
export type SessionShareTranscript = (key: ShareTranscriptKey) => Promise<ShareTranscriptResult>;

export interface ShareTranscriptDeps {
  check: SessionShareCheck;
  source: ShareSource;
  /** The generation the live pointers name now. Takes the read's own identity object: its key order is in the hash. */
  generation(identity: CanonicalIdentity): Promise<string>;
  /** Has the caller withdrawn the session in the S3 ledger's own fence (session-share-fence.ts)? Asked whatever INGEST_LEDGER says here. */
  fenced(key: { orgId: string; workspaceId: string; userId: string; source: string; sessionId: string }): Promise<ShareFenceVerdict>;
  verifiedWorkspaces: VerifiedWorkspaces;
  deadlineMs?: number;
  /** Default SHARE_FINAL_CHECK_MS. */
  finalCheckMs?: number;
  /** The limit on one `fenced` read. Default SHARE_FENCE_MS. */
  fenceMs?: number;
  /** Default shareFinalBackstopMs(fenceMs). */
  finalBackstopMs?: number;
}

/** The last refusals and the generation check together: a page must not leave long after the check that allowed it. */
export const SHARE_FINAL_CHECK_MS = 3000;
export const SHARE_FENCE_MS = 3000;
/** A line's time is the ingest host's clock, a reset's may be the database's: the margin buffered-drain.ts allows between them. */
export const SHARE_RESET_MARGIN_MS = 5 * 60_000;
/**
 * A read keeps its slot until those lookups have really ended, also after it gave up on them. This timer, from their
 * start, is only for a dead connection, which never says so. It is above everything they can take on a live one:
 *   the share check   2 s connection wait + 6 statements x 2 s (user setting and function, and the runner's 4)  14 s
 *   the fence read    its own limit, `fenceMs`                                                                   3 s
 *   the generation    2 s connection wait + 5 statements x 2 s (the pointer query, and the runner's 4)          12 s
 *   and 1 s to spare: 30 s with the default fence limit.
 */
export const shareFinalBackstopMs = (fenceMs: number): number => tenantLookupLimitMs(2) + fenceMs + tenantLookupLimitMs(1) + 1000;
const settled = (work: Promise<unknown>) => work.then(() => {}, () => {});
class FinalCheckStalled extends Error {}
async function within<T>(ms: number, work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try { return await Promise.race([work, new Promise<never>((_, no) => { timer = setTimeout(() => no(new FinalCheckStalled("the final share check did not finish in time")), ms); })]); }
  finally { clearTimeout(timer); }
}

/**
 * Every page rereads the whole session (a 32 MiB one holds up to 380 MiB while it is read), and strangers drive the
 * reads. Per service instance: at most `running` reads at once, one of them per session, and `waiting` behind them;
 * the rest fail (503). A waiting read leaves when its signal aborts: the read deadline, or the reader going away.
 */
export const SHARE_READS_RUNNING = 2, SHARE_READS_WAITING = 8, SHARE_READS_WAITING_PER_SESSION = 3;
export function shareReadSlots(running = SHARE_READS_RUNNING, waiting = SHARE_READS_WAITING, perSession = SHARE_READS_WAITING_PER_SESSION) {
  const active = new Set<string>();
  let queue: Array<{ session: string; go: () => void }> = [];
  const next = () => {
    for (const w of [...queue]) {
      if (active.size >= running) return;
      if (active.has(w.session)) continue;
      queue = queue.filter((x) => x !== w);
      active.add(w.session);
      w.go();
    }
  };
  /** Resolves to the release (a second call does nothing), to be called when the read's work has really ended. */
  return async (session: string, signal: AbortSignal): Promise<() => void> => {
    signal.throwIfAborted();
    const mustWait = active.size >= running || active.has(session);
    if (mustWait && (queue.length >= waiting || queue.filter((w) => w.session === session).length >= perSession)) throw new Error("too many share reads");
    await new Promise<void>((resolve, reject) => {
      const leave = () => { queue = queue.filter((w) => w !== me); reject(new Error("share read gave up waiting")); };
      const me = { session, go: () => { signal.removeEventListener("abort", leave); resolve(); } };
      signal.addEventListener("abort", leave, { once: true });
      queue.push(me);
      next();
    });
    let held = true;
    return () => { if (!held) return; held = false; active.delete(session); next(); };
  };
}

/** A refusal that will not go away by itself, so it is not a 503: the session is over a read bound. */
const tooLarge = (e: CanonicalReadError) => e.reason === "pointer_bound" || e.details.some((d) => d.endsWith("_too_large"));

export function sessionShareTranscript(deps: ShareTranscriptDeps): SessionShareTranscript {
  const slots = shareReadSlots(), finalCheckMs = deps.finalCheckMs ?? SHARE_FINAL_CHECK_MS, finalBackstopMs = deps.finalBackstopMs ?? shareFinalBackstopMs(deps.fenceMs ?? SHARE_FENCE_MS);
  return async (key) => {
    const { orgId, workspaceId, userId, source, sessionId, limit } = key;
    if (!deps.verifiedWorkspaces.has(orgId, workspaceId)) return { eligible: false, reason: "workspace_not_verified" };
    if (key.cursor !== undefined && !key.cursor.startsWith(SHARE_CURSOR_PREFIX)) throw new ShareCursorInvalid();
    const cursor = key.cursor === undefined ? undefined : CANONICAL_CURSOR_PREFIX + key.cursor.slice(SHARE_CURSOR_PREFIX.length);

    const who = { orgId, workspaceId, userId, source, sessionId };
    // SQL first, the fence last: a withdrawal reaches the fence before SQL.
    // "Delete all my uploads" does not remove the old lines of a session that is uploaded to again: they are still in its
    // objects. So once the lines are read, ONE received before the caller's last reset, or within the clock margin after it,
    // refuses the whole session.
    // NaN, an unreadable time, counts as older than any reset.
    let oldestMs: number | undefined;
    const refusal = async (): Promise<ShareRefusal | undefined> => {
      const verdict = await deps.check(who, oldestMs === undefined ? "infinity" : Number.isFinite(oldestMs) ? new Date(oldestMs).toISOString() : "-infinity");
      if (verdict !== "eligible") return verdict;
      const fence = await deps.fenced(who);
      return fence.withdrawn || (oldestMs !== undefined && fence.lastResetAtMs > 0 && !(oldestMs >= fence.lastResetAtMs + SHARE_RESET_MARGIN_MS)) ? "not_found" : undefined;
    };
    const before = await refusal();
    if (before) return { eligible: false, reason: before };

    const uploads = proveUploads(workspaceId, userId, sessionId);
    const words = new Map<string, ReturnType<typeof plainWords>>();
    let child = false;
    const proof: UploadProof = {
      // The pointer lookup also answers to a session's physical id; the read itself takes only the canonical one.
      pointers(pointers) { if (pointers.some((p) => p.session_id !== sessionId)) throw new NoSuchSession(); uploads.pointers(pointers); },
      parts(parts) {
        uploads.parts(parts);
        // By event id, as the projection builds it. An id stored more than once is text only if every copy is, in one role.
        for (const r of parts.flatMap((p) => p.records)) {
          const id = `${deliveryMachine(workspaceId, r.origin_id)}:${r.record_id}`;
          const role = plainWords(r);
          words.set(id, words.has(id) && words.get(id) !== role ? null : role);
          child ||= marksChildSession(r);
        }
        oldestMs = NaN;
        for (const [i, r] of parts.flatMap((p) => p.records).entries()) {
          const ms = Date.parse(String(r.received_at));
          oldestMs = i === 0 ? ms : Math.min(oldestMs, ms); // Math.min keeps a NaN.
        }
      },
    };
    const session = JSON.stringify([orgId, workspaceId, source, sessionId]);
    const changed = (error: unknown) => error instanceof CanonicalReadError && error.reason === "source_generation_changed";
    /** Ends when the lookups do, or at the backstop for a dead connection. */
    const ended = (lookups: Promise<unknown>): Promise<void> => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      return Promise.race([settled(lookups), new Promise<void>((done) => { timer = setTimeout(done, finalBackstopMs); })]).finally(() => clearTimeout(timer));
    };
    const attempt = async (mayRetry: boolean) => {
      words.clear();
      child = false;
      let generation = "", read: CanonicalIdentity | undefined, release: (() => void) | undefined, work: Promise<unknown> = Promise.resolve(), over = false;
      try {
        const page = await canonicalEventPage({
          source: async (identity, deadline) => {
            const signal = key.signal ? AbortSignal.any([deadline, key.signal]) : deadline;
            const done = await slots(session, signal);
            // Granted just as the read gave up: nobody else is left to hand the slot back.
            if (signal.aborted) { done(); throw new Error("share read gave up waiting"); }
            release = done;
            read = identity;
            const reading = deps.source(identity, proof, signal);
            work = settled(reading);
            const snapshot = await reading;
            if (!snapshot.exists) throw new NoSuchSession();
            // Legacy evidence has no uploader. The proof refuses it already; this is the read's own word for it.
            if (snapshot.legacyCoverage) throw new UnverifiableOrigin();
            generation = snapshot.generation;
            return snapshot;
          },
          ...(deps.deadlineMs !== undefined ? { deadlineMs: deps.deadlineMs } : {}),
        // Erasure is the check below, over every id form.
        }, { erased: async () => new Set<string>() }, { orgId, workspaceId, sessionId, source, order: "asc", limit }, cursor);

        // The decision point. The read ended on this generation and it is still the live one after the checks, so the
        // checks judged exactly the lines that were proven. A withdrawal that lands after its own check, in the moment
        // before the page leaves, is not seen: it stops the next page.
        const proven = read!;
        const final = (async () => {
          const reason = await refusal();
          if (reason) return { eligible: false as const, reason };
          if (over) throw new FinalCheckStalled("the final share check did not finish in time");
          if ((await deps.generation(proven)) !== generation) throw new CanonicalReadError("source_generation_changed");
          return { eligible: true as const, generation };
        })();
        work = ended(final);
        const decided = await within(finalCheckMs, final);
        return decided.eligible ? { ...decided, page } : decided;
      } catch (error) {
        // Without a slot nothing was read, and the first refusals stand. A changed first page is read again instead.
        if (!release || error instanceof FinalCheckStalled || (mayRetry && changed(error))) throw error;
        // A session erased or claimed meanwhile is that answer, whatever the read tripped over.
        const again = refusal();
        work = Promise.all([work, ended(again)]);
        const reason = await within(finalCheckMs, again);
        if (reason) return { eligible: false as const, reason };
        throw error;
      } finally {
        over = true;
        // A read past its deadline still holds its memory, and a stalled check its query, until that work has ended.
        if (release) void work.then(release);
      }
    };
    let result: Awaited<ReturnType<typeof attempt>>;
    try {
      // One retry: an upload landed while the first page was being read.
      result = await attempt(cursor === undefined).catch((error) => { if (cursor === undefined && changed(error)) return attempt(false); throw error; });
    } catch (error) {
      if (error instanceof NoSuchSession) return { eligible: false, reason: "not_found" };
      if (error instanceof UnverifiableOrigin) return { eligible: false, reason: "unverifiable_origin" };
      if (changed(error)) throw new ShareGenerationChanged();
      if (error instanceof CanonicalReadError) {
        if (error.status === 400) throw new ShareCursorInvalid();
        if (tooLarge(error)) return { eligible: false, reason: "too_large" };
      }
      throw error;
    }
    if (!result.eligible) return result;
    const { page, generation } = result;
    // The whole session is read for every page, so this does not depend on the page.
    const personal = !child && [...words.values()].includes("user");
    return {
      eligible: true, generation, events: page.events.map((e) => sharedEvent(e, personal && words.get(e.eventId) ? "text" : "other")),
      nextCursor: page.nextCursor === null ? null : SHARE_CURSOR_PREFIX + page.nextCursor.slice(CANONICAL_CURSOR_PREFIX.length),
    };
  };
}

export interface VerifiedWorkspaces { has(orgId: string, workspaceId: string): boolean }
/**
 * READ_API_SHARE_VERIFIED_WORKSPACES: comma-separated `<org id>/<workspace id>` (a workspace id alone can repeat across
 * organizations). "*" is refused: each is verified by a person.
 */
export function parseVerifiedWorkspaces(raw: string | undefined): VerifiedWorkspaces {
  const pairs = (raw ?? "").split(",").map((v) => v.trim()).filter(Boolean).map((v) => {
    const at = v.indexOf("/"), pair = [v.slice(0, Math.max(at, 0)), v.slice(at + 1)];
    if (v.includes("*") || pair.some((id) => !id || id.trim() !== id))
      throw new Error("session read api: READ_API_SHARE_VERIFIED_WORKSPACES lists exact <org id>/<workspace id> pairs; a wildcard or a workspace alone is refused");
    return JSON.stringify(pair);
  });
  const set = new Set(pairs);
  return { has: (orgId, workspaceId) => set.has(JSON.stringify([orgId, workspaceId])) };
}
