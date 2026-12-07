/**
 * FULL-to-drain materialization (decision 0005, "The buffered backlog"; wave-1 blocker).
 *
 * The FULL's revisions section (upload-fence-backfill.ts) puts every owned lazy native slot into the S3 revision index
 * as [revision, null revision id, current_digest]. For a buffered org those slots name lines that exist only in the
 * staged backlog: the publisher that would have written them never ran. An index entry is therefore NOT proof of
 * canonical bytes. The drain (buffered-drain.ts step 4) always writes a slot-entry line (a replay is a no-op under the
 * manifest's batch-digest dedupe), and trusts a full entry (revision id set) only when the session's canonical
 * manifest holds that exact line (`canonicalHolds`).
 *
 * `verifyDrainMaterialization` proves the result, record by record, from S3 alone (no aggregate check):
 *
 *   allowed    every line the drain may have written: a line SQL kept (the stage's accepted v2 sidecar, live, not
 *              superseded) of a stage marked `drained`, in a session the user's CURRENT S3 fence does not delete.
 *   expected   per (origin, record id), the highest allowed revision (supersession: a newer revision wins).
 *   excluded   every other line of the org's staged backlog (not kept, not live, superseded, unacknowledged, pre-reset,
 *              or in a deleted session): erased or never published.
 *   winners    every digest-bearing index entry of the backlog's users the fence has not forgotten, located by the
 *              owner stubs (revision-only seeded entries are not judged).
 *
 * Judged per record: an expected record at the winner's revision must be canonical as exactly the expected line (the
 * stored, scrubbed chunk line, byte-equal), else `missing` / `mismatch`; an index below it is `index_missing`. Any
 * other winner (a higher revision than the backlog holds, or a record the backlog never staged) must have a canonical
 * line AT that revision: the index is never trusted on its own word; without one it is `unrecoverable` (no staged
 * bytes, no canonical bytes). Every canonical line of a touched session must be allowed, the winner beyond the backlog,
 * or in the pre-drain `baseline` (preserved); else `unexpected`, or `erased_present` for an excluded line. An accepted,
 * live stage without its marker is `undrained`; an org without its export completion is `export_missing`. A listed
 * stage whose bytes cannot be read is never an exclusion: `stage_corrupt`, `stage_key_mismatch` or `stage_vanished`
 * (only a verified redaction barrier excludes a stage, counted in `stages_redacted`). `ok` only when every list is
 * empty.
 *
 * Nothing here logs. Records in the result are named by sha256 of their identity tuple, never by id or content.
 */
import { createHash } from "node:crypto";
import {
  chunkKeys, isObjectStoreError, manifestKey, objectKey, parseManifest, readAll, type ManifestV1, type ObjectStore,
} from "../shared/vendor.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { scrubRecords } from "../../packages/pipeline/src/lib/scrub-engine/index.ts";
import { fitLine } from "./oversize.ts";
import { entryForgotten, isDeletedForAdmission, s3LedgerObjects, sessionKeyHash, type FenceDoc, type IndexEntry } from "./ledger-s3.ts";
import type { LedgerTenant } from "./ledger.ts";
import { NO_SESSION_HARNESS, NO_SESSION_ID, liveMachineId } from "./writer.ts";
// A cycle with buffered-drain.ts (which imports canonicalHolds): only called at run time, never at module init.
import { acceptedCompleteKey, parseAcceptedComplete, parseAcceptedMarker } from "./buffered-drain.ts";

const decoder = new TextDecoder("utf-8", { fatal: true });
const encoder = new TextEncoder();
const sha256Hex = (v: string | Uint8Array) => createHash("sha256").update(v).digest("hex");
const MAX_CHUNK_BYTES = 16 * 1024 * 1024;

export class CanonicalReadError extends Error {
  constructor(readonly code: "pointer_invalid" | "manifest_invalid" | "chunk_missing" | "chunk_digest_mismatch" | "chunk_invalid") {
    super(`canonical read: ${code}`);
    this.name = "CanonicalReadError";
  }
}

export interface CanonicalSessionRef {
  keyRoot: string;
  orgId: string;
  workspaceId: string;
  machineId: string;
  source: string;
  sessionId: string;
}

/** One canonical chunk line, as stored (scrubbed), with the fields the fold uses. */
export interface CanonicalLine {
  text: string;
  originId: string;
  recordId: string;
  revision: number;
  operation: string;
}

async function getText(store: ObjectStore, key: string, max: number): Promise<string | null> {
  let object;
  try {
    object = await store.getObject(objectKey(key));
  } catch (error) {
    if (isObjectStoreError(error, "not_found")) return null;
    throw error;
  }
  const bytes = await readAll(object.body);
  if (bytes.byteLength > max) throw new CanonicalReadError("manifest_invalid");
  return decoder.decode(bytes);
}

/**
 * Every canonical line of one session, in manifest order, or null when the session has no pointer (never written).
 * Fails closed (throws) on an unreadable pointer, manifest or chunk: a missing chunk is never read as "absent".
 */
export async function readCanonicalSession(
  store: ObjectStore,
  ref: CanonicalSessionRef,
  decompress: (bytes: Uint8Array) => Uint8Array,
): Promise<CanonicalLine[] | null> {
  const prefix = `${ref.keyRoot}/${ref.orgId}`;
  const base = {
    prefix, workspaceId: layoutComponent(ref.workspaceId), machineId: ref.machineId,
    harness: layoutComponent(ref.source), sessionId: layoutComponent(ref.sessionId),
  };
  const pointerKey = `${prefix}/live-sessions/v1/ws=${base.workspaceId}/m=${base.machineId}/h=${base.harness}/s=${base.sessionId}.json`;
  const pointerText = await getText(store, pointerKey, 64 * 1024);
  if (pointerText === null) return null;
  // The pointer's target is bound to the REQUESTED session: the manifest key is derived, as the writer derives it
  // (writer.ts resolveLocation: the session's location plus the pointer's started_at), and the pointer's own
  // manifest_key must equal it. A pointer naming any other manifest (another session, org or root) is invalid, never
  // followed: parseManifest checks a manifest only against the key it was read from.
  let manifestKeyOfSession: string;
  try {
    const p = JSON.parse(pointerText) as { v?: unknown; manifest_key?: unknown; started_at?: unknown };
    const started = typeof p.started_at === "string" ? Date.parse(p.started_at) : NaN;
    if (p.v !== 1 || typeof p.manifest_key !== "string" || !Number.isFinite(started)) throw new Error();
    manifestKeyOfSession = manifestKey({ ...base, startDate: new Date(started) });
    if (p.manifest_key !== manifestKeyOfSession) throw new Error();
  } catch {
    throw new CanonicalReadError("pointer_invalid");
  }
  const manifestKeyRead = manifestKeyOfSession;
  // The pointer is written before the manifest's first CAS: a pointer without a manifest holds nothing yet.
  const manifestText = await getText(store, manifestKeyRead, 8 * 1024 * 1024);
  if (manifestText === null) return [];
  let manifest: ManifestV1;
  try {
    manifest = await parseManifest(manifestText, manifestKeyRead);
  } catch {
    throw new CanonicalReadError("manifest_invalid");
  }
  const out: CanonicalLine[] = [];
  for (const { entry, key } of chunkKeys(manifest, { prefix })) {
    let stored: Uint8Array;
    try {
      stored = await readAll((await store.getObject(key)).body);
    } catch (error) {
      if (isObjectStoreError(error, "not_found")) throw new CanonicalReadError("chunk_missing");
      throw error;
    }
    if (stored.byteLength !== entry.stored_bytes || sha256Hex(stored) !== entry.stored_sha256) throw new CanonicalReadError("chunk_digest_mismatch");
    let text: string;
    try {
      const raw = decompress(stored);
      if (raw.byteLength > MAX_CHUNK_BYTES || (entry.raw_sha256 && sha256Hex(raw) !== entry.raw_sha256)) throw new Error();
      text = decoder.decode(raw);
    } catch {
      throw new CanonicalReadError("chunk_invalid");
    }
    for (const line of text.split("\n")) {
      if (!line) continue;
      let r: Record<string, unknown>;
      try {
        r = JSON.parse(line) as Record<string, unknown>;
      } catch {
        throw new CanonicalReadError("chunk_invalid");
      }
      const revision = Number(r.revision);
      if (typeof r.record_id !== "string" || typeof r.origin_id !== "string" || !Number.isSafeInteger(revision) || typeof r.operation !== "string")
        throw new CanonicalReadError("chunk_invalid");
      out.push({ text: line, originId: r.origin_id, recordId: r.record_id, revision, operation: r.operation });
    }
  }
  return out;
}

/** The exact canonical form of a staged line: the drain's refit (`fitLine`), scrubbed as the sealer scrubs a chunk. */
export function canonicalFormOf(stagedLine: string): string {
  const scrubbed = decoder.decode(scrubRecords(encoder.encode(fitLine(stagedLine) + "\n")).scrubbed);
  return scrubbed.endsWith("\n") ? scrubbed.slice(0, -1) : scrubbed;
}

/**
 * Whether the canonical session already holds this exact staged line: the same (origin, record, revision, operation)
 * and the same stored bytes. The writer stores lines only through the sealer, so equal bytes are the same record.
 */
export function canonicalHolds(canonical: readonly CanonicalLine[] | null, stagedLine: string): boolean {
  if (!canonical || canonical.length === 0) return false;
  const want = canonicalFormOf(stagedLine);
  return canonical.some((c) => c.text === want);
}

// ---- verification ----

export type VerifyFailure =
  | "export_missing" | "missing" | "mismatch" | "index_missing" | "unrecoverable" | "unexpected" | "erased_present" | "baseline_lost" | "undrained" | "marker_invalid" | "no_verdict" | "winner_unbound" | "winner_digest_unproven" | "winner_digest_mismatch" | "winner_session_mismatch" | "unreadable"
  | "stage_corrupt" | "stage_key_mismatch" | "stage_vanished";

export interface VerifyResult {
  ok: boolean;
  /** Expected records whose canonical fold is exactly the expected line. */
  exact: number;
  /** Expected records a later admission superseded (the index holds a higher revision, canonical at that revision). */
  superseded_later: number;
  /** Index winners outside the backlog's expected set whose canonical bytes a staged line with the winner's digest binds. */
  index_winners_canonical: number;
  /**
   * Full-entry winners (revision id set: an admission's commit or SQL's record revisions) with a canonical line at their
   * revision that no staged line binds to their digest (S3 alone cannot recompute a record digest). Each is also a
   * `winner_digest_unproven` failure: non-qualifying, distinct from missing or corrupt. A slot-form winner in the same
   * position is `winner_unbound`.
   */
  winners_digest_unproven: number;
  /** Staged lines excluded from the expected set (erased, not kept, not live, pre-reset) and not canonical. */
  excluded_absent: number;
  /** Canonical lines in the baseline (before the drain) that the backlog does not account for: preserved, not judged. */
  baseline_preserved: number;
  /** Listed stages replaced by a verified redaction barrier (bound to the key): excluded by policy, not a failure. */
  stages_redacted: number;
  counts: Record<VerifyFailure, number>;
  /** Per record (or per stage for `undrained`, per org for `export_missing`): sha256 of its identity tuple. */
  failures: { kind: VerifyFailure; ref: string }[];
}

export interface VerifyOptions {
  store: ObjectStore;
  keyRoot: string;
  orgId: string;
  decompress: (bytes: Uint8Array) => Uint8Array;
  /**
   * The org's canonical lines before the drain (`snapshotCanonical`). With it, a canonical line the backlog does not
   * account for is `unexpected` (or `erased_present`) only when the drain introduced it; lines already there are
   * preserved. Without it every such line fails (fail closed).
   */
  baseline?: CanonicalSnapshot;
}

/** A staged object as the verifier needs it (buffered-drain.ts readLiveStaged). */
export interface StagedForVerify {
  header: { org_id: string; workspace_id: string; origin_id: string; user_id: string };
  groups: { source: string; sessionId: string; lines: string[]; meta?: [string, string, string, string | null][] }[];
  sha256: string;
}

export interface VerifyDeps {
  /** List every key under a prefix (S3 key order). */
  list(prefix: string): Promise<string[]>;
  /**
   * The staged object at `key` (buffered-drain.ts readLiveStaged): live with its content, a verified redaction, or why
   * its bytes are unavailable. Only `redacted` excludes the stage; `corrupt`, `key_mismatch` and `vanished` fail.
   */
  readStaged(key: string): Promise<{ kind: "live"; decoded: StagedForVerify } | { kind: "redacted" | "vanished" | "corrupt" | "key_mismatch" }>;
  /** buffered-drain.ts parseStagedKey: only exact staged keys of this org are read. */
  parseStagedKey(key: string): { orgId: string } | null;
}

/** Canonical lines per session (sessionKey below), as read before a drain. */
export interface CanonicalSnapshot { sessions: Map<string, string[]> }

type Line = { tenant: LedgerTenant; origin: string; source: string; sessionId: string; line: string; recordId: string; revision: number; digest: string | null };
type Session = { tenant: LedgerTenant; origin: string; source: string; sessionId: string };
const sessionKey = (t: LedgerTenant, origin: string, source: string, sessionId: string) => JSON.stringify([t.orgId, t.workspaceId, t.userId, origin, source, sessionId]);
const recordKey = (t: LedgerTenant, origin: string, recordId: string) => JSON.stringify([t.orgId, t.workspaceId, t.userId, origin, recordId]);
const userKey = (t: LedgerTenant) => JSON.stringify([t.orgId, t.workspaceId, t.userId]);
const ref = (s: string) => sha256Hex(s);

interface Backlog {
  allowed: Line[];
  /** Lines an erasure excludes: a deleted session or user (current fence), or a pre-reset stage. Never canonical. */
  erased: Line[];
  /**
   * Lines SQL's verdict withholds from this stage (not kept, not live, superseded): not this stage's custody. Their
   * bytes may legitimately be canonical through another writer when the index still names that revision as the winner.
   */
  withheld: Line[];
  sessions: Map<string, Session>;
  /** Every (user, origin) of the backlog. */
  origins: Map<string, { tenant: LedgerTenant; origin: string }>;
  fences: Map<string, FenceDoc | null>;
  undrained: string[];
  /** Listed stages whose bytes are unavailable: never an exclusion. */
  unavailable: { key: string; kind: "stage_corrupt" | "stage_key_mismatch" | "stage_vanished" }[];
  /** Listed stages replaced by a verified redaction barrier. */
  redacted: number;
  /** Stages whose sidecar or marker is malformed, bound to other bytes, or carries an unknown outcome: refused. */
  invalid: string[];
  /** Live stages without an exported verdict (no sidecar): refused, never assumed unacknowledged. */
  noVerdict: string[];
  exportComplete: boolean;
  /** Sessions (sessionKey) the user's CURRENT S3 fence deletes, or whose user has no fence (erased). */
  deleted: Set<string>;
}

async function collectBacklog(opts: VerifyOptions, deps: VerifyDeps): Promise<Backlog> {
  const { store, keyRoot, orgId } = opts;
  const io = s3LedgerObjects(store, keyRoot);
  const complete = await getText(store, acceptedCompleteKey(keyRoot, orgId), 64 * 1024);
  const keys = await deps.list(`${keyRoot}/${orgId}/buffered-batches/v1`);
  const all = new Set(keys);
  const staged = keys.filter((k) => k.endsWith(".staged.ndjson.zst") && deps.parseStagedKey(k)?.orgId === orgId);
  const b: Backlog = { allowed: [], erased: [], withheld: [], sessions: new Map(), origins: new Map(), fences: new Map(), undrained: [], unavailable: [], redacted: 0, invalid: [], noVerdict: [], exportComplete: complete !== null && parseAcceptedComplete(complete) !== null, deleted: new Set() };
  const fenceOf = async (t: LedgerTenant): Promise<FenceDoc | null> => {
    const k = userKey(t);
    if (!b.fences.has(k)) {
      const read = await io.readFence(io.keysFor(t).fence);
      b.fences.set(k, read.state === "present" ? read.fence : null);
    }
    return b.fences.get(k)!;
  };
  const doc = async (key: string): Promise<{ state: "absent" } | { state: "invalid" } | { state: "ok"; text: string }> => {
    if (!all.has(key)) return { state: "absent" };
    try {
      const text = await getText(store, key, 1024 * 1024);
      return text === null ? { state: "absent" } : { state: "ok", text };
    } catch {
      return { state: "invalid" };
    }
  };
  const markDeleted = async (t: LedgerTenant, origin: string, source: string, sessionId: string) => {
    const fence = await fenceOf(t);
    if (fence === null || (sessionId !== NO_SESSION_ID && isDeletedForAdmission(fence, origin, source, sessionId))) b.deleted.add(sessionKey(t, origin, source, sessionId));
  };
  for (const key of staged) {
    const read = await deps.readStaged(key);
    // A verified redaction is the only exclusion: nothing of it can be canonical through the drain.
    if (read.kind === "redacted") { b.redacted++; continue; }
    // Bytes the proof cannot read are never an exclusion: the stage may owe records, so the proof fails.
    if (read.kind !== "live") { b.unavailable.push({ key, kind: `stage_${read.kind}` }); continue; }
    const s = read.decoded;
    const tenant: LedgerTenant = { orgId: s.header.org_id, workspaceId: s.header.workspace_id, userId: s.header.user_id };
    const origin = s.header.origin_id;
    b.origins.set(JSON.stringify([userKey(tenant), origin]), { tenant, origin });
    const items = s.groups.map((g) => g.lines.map((line, j) => {
      const r = JSON.parse(line) as { record_id: string; revision: string };
      return { tenant, origin, source: g.source, sessionId: g.sessionId, line, recordId: r.record_id, revision: Number(r.revision), digest: g.meta?.[j]?.[1] ?? null } satisfies Line;
    }));
    for (const g of s.groups) {
      b.sessions.set(sessionKey(tenant, origin, g.source, g.sessionId), { tenant, origin, source: g.source, sessionId: g.sessionId });
      await markDeleted(tenant, origin, g.source, g.sessionId);
    }
    // The export's sidecar. Absent proves nothing by itself: no exported verdict (the export has not run, is not
    // complete, or the stage arrived after it). Calling such a stage unacknowledged needs a complete export that
    // provably covered it, and the pinned export records no per-stage coverage, so it is refused as `no_verdict`.
    // Present but malformed, bound to other bytes, or not matching the stage's groups: refused, never silently excluded.
    const sidecar = await doc(key + ".accepted.json");
    if (sidecar.state === "absent" && !all.has(key + ".superseded.json")) { b.noVerdict.push(key); continue; }
    if (sidecar.state === "invalid") { b.invalid.push(key); continue; }
    const marker = sidecar.state === "ok" ? parseAcceptedMarker(sidecar.text) : null;
    if (sidecar.state === "ok" && (!marker || marker.stage_sha256 !== s.sha256 ||
        (marker.live && (marker.kept.length !== s.groups.length || marker.kept.some((ks, gi) => ks.some((j) => j >= s.groups[gi]!.lines.length)))))) {
      b.invalid.push(key);
      continue;
    }
    if (!marker || !marker.live || all.has(key + ".superseded.json")) {
      b.withheld.push(...items.flat());
      continue;
    }
    // The drain's marker. Absent: not drained. Known outcomes only, over these exact bytes: `drained` (allowed) and
    // `pre_reset` (excluded). Anything else (malformed, another kind or digest, an outcome this proof does not know,
    // such as a per-session settlement before its format is agreed) is refused, never silently excluded.
    const drained = await doc(key + ".drained.json");
    if (drained.state === "absent") { b.undrained.push(key); continue; }
    let md: Record<string, unknown> | null = null;
    try {
      md = drained.state === "ok" ? (JSON.parse(drained.text) as Record<string, unknown>) : null;
    } catch {
      md = null;
    }
    const outcome = md && typeof md === "object" && md.kind === "buffered-drained" && md.staged_sha256 === s.sha256 ? md.outcome : undefined;
    if (outcome === "pre_reset") {
      b.erased.push(...items.flat());
      continue;
    }
    if (outcome !== "drained") {
      b.invalid.push(key);
      continue;
    }
    const fence = await fenceOf(tenant);
    const kept = marker!.kept as number[][];
    items.forEach((lines, gi) => {
      const keep = new Set(kept[gi] ?? []);
      lines.forEach((item, j) => {
        const meta = s.groups[gi]!.meta?.[j];
        const session = meta ? meta[3] : item.sessionId;
        const deleted = fence === null || (session !== null && isDeletedForAdmission(fence, origin, meta ? meta[2] : item.source, session));
        (deleted ? b.erased : keep.has(j) ? b.allowed : b.withheld).push(item);
      });
    });
  }
  return b;
}

/** Every digest-bearing index entry of the backlog's users and origins, with the session it names (owner stubs). */
async function collectIndex(opts: VerifyOptions, deps: VerifyDeps, b: Backlog) {
  const io = s3LedgerObjects(opts.store, opts.keyRoot);
  const out: { tenant: LedgerTenant; origin: string; recordId: string; entry: IndexEntry; session: Session | null }[] = [];
  const owners = new Map<string, Map<string, Session>>();
  for (const { tenant, origin } of b.origins.values()) {
    const keys = io.keysFor(tenant);
    const fence = b.fences.get(userKey(tenant)) ?? (await (async () => {
      const read = await io.readFence(keys.fence);
      return read.state === "present" ? read.fence : null;
    })());
    if (fence === null) continue; // the user is erased: no winner is owed
    if (!owners.has(userKey(tenant))) {
      const m = new Map<string, Session>();
      for (const d of await io.listOwners(keys)) m.set(JSON.stringify([d.originId, sessionKeyHash(d.source, d.sessionId)]), { tenant, origin: d.originId, source: d.source, sessionId: d.sessionId });
      owners.set(userKey(tenant), m);
    }
    const byHash = owners.get(userKey(tenant))!;
    for (const s of b.sessions.values()) if (userKey(s.tenant) === userKey(tenant)) byHash.set(JSON.stringify([s.origin, sessionKeyHash(s.source, s.sessionId)]), s);
    for (const shardKey of await deps.list(keys.revisionsRoot)) {
      if (!shardKey.endsWith(".json")) continue;
      const doc = (await io.readIndex(shardKey))?.doc;
      if (!doc || doc.originId !== origin) continue;
      for (const [recordId, e] of Object.entries(doc.records)) {
        if (e[2] === null || entryForgotten(fence, origin, e)) continue; // revision-only (seeded) or forgotten (erased)
        const session = e[3] === null
          ? { tenant, origin, source: NO_SESSION_HARNESS, sessionId: NO_SESSION_ID }
          : byHash.get(JSON.stringify([origin, e[3]])) ?? null;
        out.push({ tenant, origin, recordId, entry: e, session });
      }
    }
  }
  return out;
}

async function readSessions(opts: VerifyOptions, sessions: Iterable<[string, Session]>, onError: (sk: string) => void): Promise<Map<string, CanonicalLine[] | null>> {
  const out = new Map<string, CanonicalLine[] | null>();
  for (const [sk, s] of sessions) {
    if (out.has(sk)) continue;
    try {
      out.set(sk, await readCanonicalSession(opts.store, {
        keyRoot: opts.keyRoot, orgId: s.tenant.orgId, workspaceId: s.tenant.workspaceId, machineId: liveMachineId(s.tenant.workspaceId, s.origin, s.tenant.userId),
        source: s.source, sessionId: s.sessionId,
      }, opts.decompress));
    } catch {
      onError(sk);
    }
  }
  return out;
}

/**
 * The org's canonical lines before a drain: every session of its staged backlog and every session its index names.
 * Take it right before the drain and pass it to verifyDrainMaterialization as `baseline`. Throws when any session is
 * unreadable (a baseline must be whole).
 */
export async function snapshotCanonical(opts: Omit<VerifyOptions, "baseline">, deps: VerifyDeps): Promise<CanonicalSnapshot> {
  const b = await collectBacklog(opts, deps);
  const idx = await collectIndex(opts, deps, b);
  const sessions = new Map(b.sessions);
  for (const i of idx) if (i.session) sessions.set(sessionKey(i.session.tenant, i.session.origin, i.session.source, i.session.sessionId), i.session);
  const read = await readSessions(opts, sessions, () => { throw new CanonicalReadError("chunk_invalid"); });
  return { sessions: new Map([...read].map(([sk, lines]) => [sk, (lines ?? []).map((l) => l.text)])) };
}

/**
 * The record-by-record proof (see the header). Expected records, index winners, excluded lines and every canonical
 * line of the touched sessions are each judged; `ok` only when no failure list has an entry.
 */
export async function verifyDrainMaterialization(opts: VerifyOptions, deps: VerifyDeps): Promise<VerifyResult> {
  const result: VerifyResult = {
    ok: false, exact: 0, superseded_later: 0, index_winners_canonical: 0, winners_digest_unproven: 0, excluded_absent: 0, baseline_preserved: 0, stages_redacted: 0,
    counts: { export_missing: 0, missing: 0, mismatch: 0, index_missing: 0, unrecoverable: 0, unexpected: 0, erased_present: 0, baseline_lost: 0, undrained: 0, marker_invalid: 0, no_verdict: 0, winner_unbound: 0, winner_digest_unproven: 0, winner_digest_mismatch: 0, winner_session_mismatch: 0, unreadable: 0, stage_corrupt: 0, stage_key_mismatch: 0, stage_vanished: 0 },
    failures: [],
  };
  const fail = (kind: VerifyFailure, r: string) => {
    result.counts[kind]++;
    result.failures.push({ kind, ref: r });
  };
  // Without the org's accepted-stage completion the drain writes nothing of it, and no verdict is final: no proof.
  const b = await collectBacklog(opts, deps);
  if (!b.exportComplete) fail("export_missing", ref(opts.orgId));
  for (const k of b.undrained) fail("undrained", ref(k));
  for (const u of b.unavailable) fail(u.kind, ref(u.key));
  result.stages_redacted = b.redacted;
  for (const k of b.invalid) fail("marker_invalid", ref(k));
  for (const k of b.noVerdict) fail("no_verdict", ref(k));
  let idx: Awaited<ReturnType<typeof collectIndex>> = [];
  try {
    idx = await collectIndex(opts, deps, b);
  } catch {
    fail("unreadable", ref(JSON.stringify(["index", opts.orgId])));
  }

  // expected: per record, the highest allowed revision; every allowed form per session (any revision).
  const expected = new Map<string, Line>();
  const allowedForms = new Map<string, Set<string>>();
  const allowedAt = new Set<string>();
  /** Every allowed line by (record, revision): the candidates an equal-revision winner must be one of. */
  const allowedLines = new Map<string, Line[]>();
  for (const l of b.allowed) {
    const rk = recordKey(l.tenant, l.origin, l.recordId);
    const prev = expected.get(rk);
    if (!prev || l.revision > prev.revision) expected.set(rk, l);
    allowedAt.add(JSON.stringify([rk, l.revision]));
    allowedLines.set(JSON.stringify([rk, l.revision]), [...(allowedLines.get(JSON.stringify([rk, l.revision])) ?? []), l]);
    const sk = sessionKey(l.tenant, l.origin, l.source, l.sessionId);
    const set = allowedForms.get(sk) ?? new Set<string>();
    set.add(canonicalFormOf(l.line));
    allowedForms.set(sk, set);
  }
  const sessions = new Map(b.sessions);
  for (const i of idx) if (i.session) sessions.set(sessionKey(i.session.tenant, i.session.origin, i.session.source, i.session.sessionId), i.session);
  for (const sk of opts.baseline?.sessions.keys() ?? []) if (!sessions.has(sk)) {
    const [orgId, workspaceId, userId, origin, source, sessionId] = JSON.parse(sk) as string[];
    sessions.set(sk, { tenant: { orgId: orgId!, workspaceId: workspaceId!, userId: userId! }, origin: origin!, source: source!, sessionId: sessionId! });
  }
  const canonical = await readSessions(opts, sessions, (sk) => fail("unreadable", ref(sk)));
  const winners = new Map(idx.map((i) => [recordKey(i.tenant, i.origin, i.recordId), i]));
  /** Canonical forms of every staged line (kept or withheld, any stage), by (record, revision, digest). */
  const stagedByDigest = new Map<string, string[]>();
  for (const l of [...b.allowed, ...b.withheld, ...b.erased]) {
    if (l.digest === null) continue;
    const k = JSON.stringify([recordKey(l.tenant, l.origin, l.recordId), l.revision, l.digest]);
    stagedByDigest.set(k, [...(stagedByDigest.get(k) ?? []), canonicalFormOf(l.line)]);
  }

  for (const [rk, l] of expected) {
    const sk = sessionKey(l.tenant, l.origin, l.source, l.sessionId);
    if (!canonical.has(sk)) continue; // unreadable, already failed
    const w = winners.get(rk);
    if (!w || w.entry[0] < l.revision) {
      fail("index_missing", ref(rk));
      continue;
    }
    if (w.entry[0] > l.revision) continue; // judged as an index winner below
    // At the expected revision the winner must BE the staged original: its digest and its session, not only its
    // revision. The canonical bytes are then judged against that original's canonical form.
    const original = allowedLines.get(JSON.stringify([rk, l.revision]))?.find((a) => a.digest !== null && a.digest === w.entry[2]);
    if (!original) {
      fail("winner_digest_mismatch", ref(rk));
      continue;
    }
    const osk = sessionKey(original.tenant, original.origin, original.source, original.sessionId);
    if (w.session === null || sessionKey(w.session.tenant, w.session.origin, w.session.source, w.session.sessionId) !== osk) {
      fail("winner_session_mismatch", ref(rk));
      continue;
    }
    if (!canonical.has(osk)) continue; // unreadable, already failed
    const lines = (canonical.get(osk) ?? []).filter((c) => c.originId === original.origin && c.recordId === original.recordId);
    const top = lines.reduce<CanonicalLine | null>((a, c) => (!a || c.revision > a.revision ? c : a), null);
    if (!top) fail("missing", ref(rk));
    else if (top.revision !== l.revision || top.text !== canonicalFormOf(original.line) || lines.some((c) => c.revision === l.revision && c.text !== top.text)) fail("mismatch", ref(rk));
    else result.exact++;
  }

  // Every index winner the backlog does not hold at its revision: canonical must hold it, else nothing can recover it.
  /**
   * Winners beyond the backlog judged here: their own session and revision. Every canonical line of the record at that
   * revision IN THAT SESSION is judged by this loop (bound, or failed winner_unbound / winner_digest_unproven), so only
   * those lines are exempt from the per-line judgment below. A copy in any other session is not the winner.
   */
  const judgedWinner = new Map<string, { sk: string; revision: number }>();
  for (const [rk, w] of winners) {
    const e = expected.get(rk);
    if (e && e.revision === w.entry[0]) continue; // judged above
    if (allowedAt.has(JSON.stringify([rk, w.entry[0]]))) continue; // never: expected is the highest allowed
    const sk = w.session && sessionKey(w.session.tenant, w.session.origin, w.session.source, w.session.sessionId);
    if (sk && !canonical.has(sk)) continue; // unreadable, already failed
    const at = sk ? (canonical.get(sk) ?? []).filter((c) => c.originId === w.origin && c.recordId === w.recordId && c.revision === w.entry[0]) : [];
    if (at.length === 0) {
      fail("unrecoverable", ref(rk));
      continue;
    }
    // A canonical line at the winning revision is not yet the winning BYTES: the record digest is over the original
    // record (prepare.ts digest), which a canonical line cannot reproduce. It is bound only through a staged line of
    // the backlog (kept or withheld, any stage) with this record, revision and the winner's digest whose canonical form
    // is exactly what canonical holds, and nothing else at that revision.
    judgedWinner.set(rk, { sk: sk!, revision: w.entry[0] });
    const forms = new Set(stagedByDigest.get(JSON.stringify([rk, w.entry[0], w.entry[2]])) ?? []);
    const bound = forms.size > 0 && at.every((c) => forms.has(c.text));
    if (bound) {
      if (e) result.superseded_later++;
      else result.index_winners_canonical++;
    } else if (w.entry[1] === null) {
      // A slot-form winner (the FULL's copy of SQL's lazy acceptance): no order reference or custody key proves its
      // bytes, and nothing here binds them. Refused at record level.
      fail("winner_unbound", ref(rk));
    } else {
      // A full entry (an admission's commit, or ingest_record_revisions) whose bytes no staged line binds: canonical at
      // its revision, digest unproven from S3 alone. Not missing or corrupt, but not proven either: non-qualifying
      // (lander 4d7d6dcdb7d7). Live admissions carry no per-record digest evidence on S3 (ledger-s3 BatchDoc), so
      // every post-marker winner lands here until such evidence exists: an owner limitation, reported as such.
      result.winners_digest_unproven++;
      fail("winner_digest_unproven", ref(rk));
    }
  }

  // Nothing the drain introduced outside the allowed set (or an index winner); nothing excluded made canonical.
  const formsBySession = (ls: Line[]) => {
    const m = new Map<string, Set<string>>();
    for (const l of ls) {
      const sk = sessionKey(l.tenant, l.origin, l.source, l.sessionId);
      const set = m.get(sk) ?? new Set<string>();
      set.add(canonicalFormOf(l.line));
      m.set(sk, set);
    }
    return m;
  };
  const erasedForms = formsBySession(b.erased);
  const withheldForms = formsBySession(b.withheld);
  for (const [sk, s] of sessions) {
    const lines = canonical.get(sk);
    if (lines === undefined) continue; // unreadable, already failed
    const ok = allowedForms.get(sk) ?? new Set<string>();
    const erasedHere = erasedForms.get(sk) ?? new Set<string>();
    const withheldHere = withheldForms.get(sk) ?? new Set<string>();
    const bad = new Set([...erasedHere, ...withheldHere]);
    const before = new Set(opts.baseline?.sessions.get(sk) ?? []);
    // An erased session: every readable line is erased_present, whoever wrote it and whenever (baseline included).
    if (b.deleted.has(sk)) {
      for (const c of lines ?? []) fail("erased_present", ref(JSON.stringify([sk, c.recordId, c.revision])));
      for (const form of bad) if (!(lines ?? []).some((c) => c.text === form)) result.excluded_absent++;
      continue;
    }
    // Canonical is append-only outside an erase: every baseline line of a live session must still be readable as is.
    const now = new Set((lines ?? []).map((c) => c.text));
    for (const t of before) if (!now.has(t)) fail("baseline_lost", ref(JSON.stringify([sk, sha256Hex(t)])));
    for (const c of lines ?? []) {
      if (ok.has(c.text)) continue;
      // An erased line is erased_present while readable, even if it was there before the drain.
      if (erasedHere.has(c.text)) {
        fail("erased_present", ref(JSON.stringify([sk, c.recordId, c.revision])));
        continue;
      }
      const rk = recordKey(s.tenant, c.originId, c.recordId);
      // The index's current, unforgotten winner beyond the backlog's expected revision (a later admission, or a
      // withheld line whose custody is another writer's): canonical may hold it, but only in the winner's own session
      // (its bytes judged above). A copy at the same record and revision in any other touched session is not the
      // winner. At an expected revision only the expected bytes count.
      const jw = judgedWinner.get(rk);
      if (jw && jw.sk === sk && jw.revision === c.revision && (expected.get(rk)?.revision ?? -1) < c.revision) continue;
      // A withheld line that is not the index's winner: excluded, yet readable.
      if (withheldHere.has(c.text)) {
        fail("erased_present", ref(JSON.stringify([sk, c.recordId, c.revision])));
        continue;
      }
      if (before.has(c.text)) {
        result.baseline_preserved++;
        continue;
      }
      fail("unexpected", ref(JSON.stringify([sk, c.recordId, c.revision])));
    }
    for (const form of bad) if (!ok.has(form) && !(lines ?? []).some((c) => c.text === form)) result.excluded_absent++;
  }
  result.ok = Object.values(result.counts).every((n) => n === 0);
  return result;
}
