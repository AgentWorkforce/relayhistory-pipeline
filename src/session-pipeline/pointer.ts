/**
 * Stage 1 for an S3 event: the pipeline's `object-landed` handler, then
 * `session-indexed` through the HoopDb pointer index, run in process instead
 * of across two Postgres queue hops. The handler code is the same the
 * hoopdb-indexer runs (packages/pipeline stages.ts + src/hoopdb/index.ts):
 * the Supabase row is written only by `sessions.upsert_session_index`
 * (revision-fenced: a late, duplicated or replayed event never rolls a row
 * back), then `session_index_ext` and the logical `session_directory` row.
 *
 * Serialization. The read and the upsert run under the session's pointer lock
 * (a transaction-scoped advisory lock in Supabase), so a put
 * whose read raced an erasure cannot upsert after the delete's tombstone: the
 * second holder re-reads S3 and sees what the first left. Without it, a
 * revision-2 upsert that read before the delete would land after the
 * tombstone and bring the row back for good (`upsert_session_index` lets a
 * newer revision undelete).
 *
 * The event is a hint. The manifest is always re-read, so:
 *   - a put whose manifest is gone again is handled as a delete;
 *   - a delete whose key still has a current manifest (an old version deleted
 *     by id, or a re-upload) indexes the current manifest instead.
 */
import {
  buildObjectDeletedMessage,
  buildObjectLandedMessage,
  objectLandedHandler,
  PipelineError,
  PipelineRecorder,
  logOnlyPipelineEventSink,
  manifestKey,
  parseSessionKey,
  type ManifestReader,
  type ManifestV1,
  type OrgResolver,
  type PipelineQueue,
  type StageMessage,
} from "../shared/vendor.ts";
import { RETENTION_BUCKET_HARNESS, type ObjectLanded } from "@rhc/lib/pipeline/adapter.ts";
import type { HoopDb,Transact } from "../shared/db.ts";
import { enrichMessage } from "../shared/enrich.ts";
import { hoopDbSessionIndex } from "../hoopdb/index.ts";
import { NO_SESSION_HARNESS, NO_SESSION_ID } from "../session-ingest/writer.ts";

export interface SessionScope {
  orgId: string;
  workspaceId: string;
  harness: string;
  sessionId: string;
}

export type PointerOutcome =
  | { status: "ignored"; reason: string; scope?: SessionScope }
  | {
      status: "indexed" | "unchanged" | "deleted" | "moved";
      scope: SessionScope;
      manifestKey: string;
      revision?: number;
      /**
       * Telemetry only (consumer.ts "pointer indexed" content_sha256; shared/latency-digest.ts): no stage or write
       * reads it. Present only on `indexed` and `moved`, and only when the upsert that established the state wrote the
       * row (upsert_session_index applied) and proved which manifest it wrote (indexLocked provenDigest): never on
       * `unchanged` (a skipped upsert), `deleted`, a fenced write that only completed a pending fan-out, or a manifest
       * that changed between the outcome's read and the upsert's own hydration.
       */
      contentSha256?: string;
      /** "two_live_keys": a move decided by movePrecedence while the other key is still live. */
      reason?: string;
      /** The ETag of the manifest this stage read at `manifestKey`, when the store gave one (never on a delete). */
      etag?: string;
    };

/**
 * The per-session lock keys. The pointer stage and the search stage each
 * serialize among themselves. They need not exclude each other, because a
 * search pass takes its lock after its own event's pointer committed. Keeping
 * them apart means a long search pass never holds up a pointer write.
 */
export function scopeLockKey(scope: SessionScope, stage: "pointer" | "search" = "pointer"): string {
  return [`96bulls:${stage}`, scope.orgId, scope.workspaceId, scope.harness, scope.sessionId].join("\u001f");
}

/** Run `work` while holding the session's lock (lambda.ts: pg_advisory_xact_lock in Supabase). */
export type ScopeLock = <T>(scope: SessionScope, work: () => Promise<T>) => Promise<T>;

export interface PointerDeps {
  db: HoopDb;
  lock: ScopeLock;
  reader: ManifestReader;
  /** HEAD: whether a manifest key has a current object (the move probe). */
  exists(key: string): Promise<boolean>;
  orgs: OrgResolver;
  allowPrefix(prefix: string | undefined, orgId: string): boolean;
  /** Where the index's fan-out (summary-short, summary-long, status-classify) goes. */
  fanout: PipelineQueue;
  publication?:{schemaGeneration:string;transact:Transact;enqueueSearchWake?:boolean};
  now?: () => Date;
  /**
   * SESSION_POINTER_PREREAD_ENABLED=true only (the hosted Lambda): the normal path runs every object-store
   * call BEFORE the scope lock, so its lock holds SQL only (indexPreRead). After two stamp changes the safety
   * fallback uses the original locked-read path. Absent: as before, the manifest is re-read under the lock.
   */
  preRead?: boolean;
  /**
   * SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED=true only: a manifest key of the sessionless per-origin
   * bucket (h=_none/s=_origin, writer.ts NO_SESSION_HARNESS / NO_SESSION_ID) is ignored before any lookup.
   * Absent: such a key is indexed as a session, as before.
   */
  skipOriginBucket?: boolean;
}

/** A fan-out queue that drops messages: no summary or state consumer runs in production yet. */
export const droppedFanout: PipelineQueue = {
  backend: "memory",
  async send() {},
  async sendBatch() {},
};

export async function indexPointer(landed: ObjectLanded, deps: PointerDeps): Promise<PointerOutcome> {
  const location = parseSessionKey(landed.key);
  if (!location) return { status: "ignored", reason: "not_a_session_key" };
  if(location.prefix?.includes('/upload-generations/'))return{status:"ignored",reason:"managed_publication_hint"};
  // Babysitter retention buckets (src/session-ingest/babysitter-retention.ts) are not sessions.
  if (location.harness === RETENTION_BUCKET_HARNESS) return { status: "ignored", reason: "retention_bucket" };
  // Flagged (default off): the sessionless per-origin bucket is an archival carrier, not a session
  // (runbooks/buffered-canonical-drain.md). Put and delete events alike are ignored here, before any
  // object-store or database call, so this slice writes no pointer row and also leaves existing
  // `_none/_origin` rows as they are (their deletes are ignored too).
  if (deps.skipOriginBucket && location.harness === NO_SESSION_HARNESS && location.sessionId === NO_SESSION_ID)
    return { status: "ignored", reason: "no_session_origin" };
  if (location.rest !== "manifest.json") return { status: "ignored", reason: "not_a_manifest" };
  if (landed.bucket && deps.reader.bucket && landed.bucket !== deps.reader.bucket)
    return { status: "ignored", reason: "other_bucket" };
  const orgId = await deps.orgs.orgFor(location);
  // A key under the deployment prefix always names its org; no org means a key
  // this deployment does not own.
  if (!orgId) return { status: "ignored", reason: "org_unresolved" };
  if (!deps.allowPrefix(location.prefix, orgId)) return { status: "ignored", reason: "outside_prefix" };
  // A legacy key of an adopted managed carrier must not update ext/fanout either.
  if(location.machineId.startsWith('srv_')){
    const managed=await deps.db.query<{managed:boolean}>("SELECT sessions.session_publication_is_managed($1,$2,$3,$4,$5) AS managed",
      [orgId,location.workspaceId,location.harness,location.sessionId,location.machineId]);
    if(managed.rows[0]?.managed===true)return{status:"ignored",reason:"managed_publication_hint"};
  }
  const scope: SessionScope = {
    orgId,
    workspaceId: location.workspaceId,
    harness: location.harness,
    sessionId: location.sessionId,
  };

  if (deps.preRead) return indexPreRead(landed, orgId, scope, deps);
  return deps.lock(scope, () => indexLocked(landed, orgId, scope, deps));
}

/**
 * The scope's pointer rows as one comparable value: every pointer write to the scope (an insert, a newer
 * revision, a tombstone, a rekey) changes it, because each moves indexed_at (and revision, deleted_at or
 * manifest_key). Read before the object-store reads and again under the lock.
 */
async function scopeStamp(db: HoopDb, scope: SessionScope): Promise<string> {
  const { rows } = await db.query<{ stamp: string }>(
    `SELECT coalesce(jsonb_agg(jsonb_build_array(machine_id, manifest_key, revision::text, manifest_etag, deleted_at, indexed_at)
              ORDER BY machine_id), '[]'::jsonb)::text AS stamp
       FROM sessions.session_index WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4`,
    [scope.orgId, scope.workspaceId, scope.harness, scope.sessionId],
  );
  return rows[0]?.stamp ?? "[]";
}

/** The object-store results of one attempt, by key: a manifest read (null: gone) and a HEAD. */
interface PreReadCache {
  reads: Map<string, Awaited<ReturnType<ManifestReader["read"]>>>;
  heads: Map<string, boolean>;
}

/**
 * Every object-store call indexLocked would make for this event, made now (outside the lock) in the same
 * order: the manifest; if it is gone, the move probe and the sibling's manifest; then, for a live manifest,
 * the stored row of its machine and, when that row names another live key, that key's manifest. The
 * enrich and upsert reads are of the same keys.
 */
async function preReadEvent(landed: ObjectLanded, orgId: string, scope: SessionScope, deps: PointerDeps): Promise<PreReadCache> {
  const cache: PreReadCache = { reads: new Map(), heads: new Map() };
  const read = async (key: string) => {
    if (!cache.reads.has(key)) cache.reads.set(key, await deps.reader.read(key));
    return cache.reads.get(key)!;
  };
  const exists = async (key: string) => {
    if (!cache.heads.has(key)) cache.heads.set(key, await deps.exists(key));
    return cache.heads.get(key)!;
  };
  let key = landed.key;
  let got = await read(key);
  if (!got) {
    const sibling = await findMovedSibling(key, exists);
    if (sibling) {
      key = sibling;
      got = await read(sibling);
    }
  }
  if (got) {
    const stored = (
      await deps.db.query<{ manifest_key: string; deleted: boolean }>(
        `SELECT manifest_key, deleted_at IS NOT NULL AS deleted FROM sessions.session_index
          WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5`,
        [orgId, scope.workspaceId, scope.harness, scope.sessionId, got.manifest.session.machine_id],
      )
    ).rows[0];
    if (stored && stored.manifest_key !== key && !stored.deleted) await read(stored.manifest_key);
  }
  return cache;
}

/** Under the lock, object-store calls answer only from the attempt's pre-read; anything else is a bug. */
function replayDeps(deps: PointerDeps, cache: PreReadCache): PointerDeps {
  const miss = (key: string) => new PipelineError("pointer_preread_miss", `no pre-read for ${key}`, true);
  return {
    ...deps,
    reader: {
      ...deps.reader,
      read: async (key: string) => {
        if (!cache.reads.has(key)) throw miss(key);
        return cache.reads.get(key)!;
      },
    },
    exists: async (key: string) => {
      if (!cache.heads.has(key)) throw miss(key);
      return cache.heads.get(key)!;
    },
  };
}

const SCOPE_CHANGED = Symbol("scope_changed");

/**
 * SESSION_POINTER_PREREAD_ENABLED: the object-store reads before the scope lock, a short lock that holds
 * SQL only. The scope's pointer rows are stamped before the reads and re-read under the lock: unchanged
 * means no other pointer stage wrote this scope since the reads began, so indexLocked runs exactly as
 * before against the pre-read (the revision fence still answers a non-newer revision); changed means the
 * reads may be stale (the put whose read raced an erasure), so they are made again, once. A second change
 * falls back to the original locked read: contention can make the optimization miss, but cannot send an
 * otherwise valid event toward the dead-letter queue.
 */
async function indexPreRead(landed: ObjectLanded, orgId: string, scope: SessionScope, deps: PointerDeps): Promise<PointerOutcome> {
  for (let attempt = 0; attempt < 2; attempt++) {
    const stamp = await scopeStamp(deps.db, scope);
    const cache = await preReadEvent(landed, orgId, scope, deps);
    const out = await deps.lock(scope, async () => {
      if ((await scopeStamp(deps.db, scope)) !== stamp) return SCOPE_CHANGED;
      return indexLocked(landed, orgId, scope, replayDeps(deps, cache));
    });
    if (out !== SCOPE_CHANGED) return out;
  }
  // The flag is an optimization. Under sustained churn, preserve the base path's liveness instead of
  // inventing a new retry/DLQ route. This rare fallback deliberately reads under the original lock.
  return deps.lock(scope, () => indexLocked(landed, orgId, scope, deps));
}

/** How far either side of a deleted key's date the same session is looked for (an exporter date move). */
export const MOVE_PROBE_DAYS = 45;

/**
 * The same session (same machine) live under another start date, if any. The
 * exporter re-keys a session whose first record moved earlier, writes the new
 * key, then erases the old prefix; the pointer row (whose identity has no date)
 * must follow the new key, not be tombstoned with the old one. Returns the
 * nearest live key, or undefined.
 */
export async function findMovedSibling(key: string, exists: (key: string) => Promise<boolean>): Promise<string | undefined> {
  const loc = parseSessionKey(key);
  if (!loc) return undefined;
  const base = Date.parse(`${loc.startDate}T00:00:00Z`);
  const offsets: number[] = [];
  for (let d = 1; d <= MOVE_PROBE_DAYS; d++) offsets.push(-d, d);
  for (let i = 0; i < offsets.length; i += 10) {
    const batch = offsets.slice(i, i + 10).map((d) => manifestKey({ ...loc, startDate: new Date(base + d * 86_400_000).toISOString().slice(0, 10) }));
    const found = await Promise.all(batch.map(async (k) => ((await exists(k)) ? k : undefined)));
    const hit = found.find((k) => k !== undefined);
    if (hit) return hit;
  }
  return undefined;
}

/**
 * How long two live manifest keys of one session (one machine) are treated as a move in flight: the
 * exporter writes the new key, then the erasure job (every 10 min) removes the old prefix, and the old
 * key's delete event moves the pointer. Inside this window a put for the key the row does not name is
 * retried as `pointer_move_pending` and writes nothing, whichever key holds the higher revision. Past it
 * the pair is no longer a move in flight (the old key is not being erased: a stale prefix held for
 * approval, a fork made before the exporter's date pin), and movePrecedence decides instead, so the
 * event completes. One hour resolves a stuck pair well inside the hosted queue's redrive budget
 * (8 receives, 30 min apart) and the self-host consumer's.
 */
export const MOVE_SETTLE_MS = 60 * 60_000;

type KeyedManifest = { key: string; manifest: ManifestV1 };

/**
 * Whether two live keys of one session are still a move in flight: the later of the two manifests'
 * `created_at` (when the second key first appeared) is within MOVE_SETTLE_MS of now, either side (a
 * writer's clock may run ahead). A creation time that is unreadable or further ahead than that holds
 * nothing: an implausible clock must not keep an event retrying into the dead-letter queue.
 */
export function moveInFlight(a: ManifestV1, b: ManifestV1, nowMs: number): boolean {
  const created = [a.created_at, b.created_at].map((t) => Date.parse(t)).filter(Number.isFinite);
  if (created.length === 0) return false;
  return Math.abs(nowMs - Math.max(...created)) < MOVE_SETTLE_MS;
}

/**
 * The winner of two live manifest keys of one session, a total order on what the keys hold (never on the
 * event, its order or its arrival), so every event of either key, in any order and on any replay, reaches
 * the same answer:
 *   1. the later manifest `updated_at`: the key its writer wrote last. A writer moving a session writes the
 *      new key and stops writing the old one, so this is the key a finished move would have kept;
 *   2. on an `updated_at` tie, the higher `revision`. Deterministic but arbitrary: each key counts its own
 *      revisions, so the counts say nothing about which key is current, and the older key, written more
 *      often, can win here. That includes two manifests whose `updated_at` cannot be read (both rank last
 *      on step 1); a manifest that passed validation always has a readable one;
 *   3. on a full tie, the lexicographically smaller key: the keys differ only in their `d=` date, so the
 *      earlier start date. Deterministic, and equally arbitrary.
 * A losing key's event is logged as a warning (move_superseded), so a pair decided the wrong way is visible.
 */
export function movePrecedence(a: KeyedManifest, b: KeyedManifest): string {
  const at = (m: ManifestV1) => {
    const t = Date.parse(m.updated_at);
    return Number.isFinite(t) ? t : Number.NEGATIVE_INFINITY;
  };
  const rev = (m: ManifestV1) => (Number.isSafeInteger(m.revision) ? m.revision : Number.NEGATIVE_INFINITY);
  if (at(a.manifest) !== at(b.manifest)) return at(a.manifest) > at(b.manifest) ? a.key : b.key;
  if (rev(a.manifest) !== rev(b.manifest)) return rev(a.manifest) > rev(b.manifest) ? a.key : b.key;
  return a.key < b.key ? a.key : b.key;
}

/** An upload generation's managed publication manifest key (the same test indexPointer applies to an event key). */
const managedPublicationKey = (key: string) => key.includes("/upload-generations/");

/** The stored pointer row of one machine of the session, if any. */
async function storedPointer(db: HoopDb, pk: unknown[]): Promise<{ manifest_key: string; deleted: boolean } | undefined> {
  return (
    await db.query<{ manifest_key: string; deleted: boolean }>(
      `SELECT manifest_key, deleted_at IS NOT NULL AS deleted FROM sessions.session_index
        WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5`,
      pk,
    )
  ).rows[0];
}

async function indexLocked(landed: ObjectLanded, orgId: string, scope: SessionScope, deps: PointerDeps, followed = false): Promise<PointerOutcome> {
  // Canonical state, not the event: re-read the manifest, under the lock.
  const read = await deps.reader.read(landed.key);
  if (!read && !followed) {
    // Gone. Before tombstoning, look for the same session under another date.
    const sibling = await findMovedSibling(landed.key, deps.exists);
    if (sibling) {
      const { etag: _e, version: _v, size: _s, deleted: _d, ...rest } = landed;
      return indexLocked({ ...rest, key: sibling }, orgId, scope, deps, true);
    }
  }
  const built = read
    ? buildObjectLandedMessage({
        landed: { ...landed, deleted: false },
        orgId,
        manifest: read.manifest,
        read: { ...(read.etag ? { etag: read.etag } : {}), ...(read.version ? { version: read.version } : {}) },
      })
    : buildObjectDeletedMessage({
        landed: { ...landed, deleted: true },
        orgId,
        ...(deps.now ? { now: deps.now() } : {}),
      });
  if (built.status === "ignored") return { status: "ignored", reason: built.reason };
  const landedMessage = await enrichMessage(built.message, deps.reader);

  let indexed: StageMessage | undefined;
  const recorder = new PipelineRecorder(landedMessage.ctx, { sink: logOnlyPipelineEventSink });
  await objectLandedHandler({
    senders: {
      async send(stage, message) {
        if (stage === "session-indexed") indexed = message;
      },
    },
    quarantine: async () => {
      throw new PipelineError("transform_disabled", "file-normalize is not enabled here", false);
    },
    transformEnabled: false,
  })(landedMessage, recorder, 1);
  if (!indexed) return { status: "ignored", reason: "no_pointer" };
  const message = await enrichMessage(indexed, deps.reader);

  // Telemetry only (the outcome's contentSha256): every manifest the upsert itself hydrates for this key, observed
  // through a pass-through reader. The same calls on the same reader, in the same order and with the same arguments,
  // and no read of its own: the index behaves exactly as with deps.reader. Reset before each upsert call, so it
  // holds only the call whose result the outcome reports.
  let hydrated: (Awaited<ReturnType<ManifestReader["read"]>>)[] = [];
  // ...and the `applied` bit upsert_session_index already returned to that call (UpsertOptions.onApplied: no query
  // of its own). False is a fenced write: the row was not written by this call, even when the index goes on to
  // finish a pending fan-out and returns ordinary success.
  let appliedWrite: boolean | undefined;
  const onApplied = (applied: boolean) => { appliedWrite = applied; };
  const observed: ManifestReader = Object.assign(Object.create(deps.reader) as ManifestReader, {
    read: async (key: string, options?: { signal?: AbortSignal }) => {
      const got = options === undefined ? await deps.reader.read(key) : await deps.reader.read(key, options);
      if (key === landed.key) hydrated.push(got);
      return got;
    },
  });
  const index = hoopDbSessionIndex({ db: deps.db, reader: observed, queue: deps.fanout, current: () => message,publication:deps.publication });
  const upsert = () => {
    hydrated = [];
    appliedWrite = undefined;
    return index.upsertRawPointer(message.payload as Parameters<typeof index.upsertRawPointer>[0], message.ctx, { onApplied });
  };
  const revision = message.revision;
  /**
   * The digest of the manifest the last upsert call wrote, or nothing when that is not proven: upsert_session_index
   * reported the row applied (a fenced write that only completes a pending fan-out is not a pointer write, so it is
   * not timestamped as indexing), it hydrated this key at least once, and every hydration returned a manifest at the
   * outcome's revision with the same digest as the manifest the outcome's message was built from. A newer revision
   * (or new content) landing between this attempt's read and the upsert's own read, a vanished manifest, or no
   * hydration at all: no digest. Called only for an upsert that was not skipped.
   */
  const provenDigest = (): { contentSha256?: string } => {
    const digest = read?.manifest.raw.content_sha256;
    if (appliedWrite !== true || digest === undefined || read!.manifest.revision !== revision || hydrated.length === 0) return {};
    const same = hydrated.every((h) => h !== null && h.manifest.revision === revision && h.manifest.raw.content_sha256 === digest);
    return same ? { contentSha256: digest } : {};
  };

  // Re-key the row from `from` (another key of this identity) to this key. The row is derived, and the
  // upsert rebuilds it from this manifest. The delete and the re-insert run inside the upsert's
  // transaction (the publication transaction, or a pooled one; a test double without a pool runs them in
  // sequence), and the new row keeps least(old, new) created_at (first-seen survives the move: the
  // analysis cutover proof, 20261105062120). Every outcome that inserts no new row throws inside that
  // transaction, so the delete rolls back and the old row stays.
  const rekey = async (from: string, reason?: string): Promise<PointerOutcome> => {
    let moved: Awaited<ReturnType<typeof index.upsertRawPointer>>;
    try {
      hydrated = [];
      appliedWrite = undefined;
      moved = await index.upsertRawPointer(message.payload as Parameters<typeof index.upsertRawPointer>[0], message.ctx, { rekeyFrom: from, onApplied });
    } catch (error) {
      // An erased (fenced) or guarded session: terminal. The old row (its tombstone) stays; retrying
      // would only repeat the refusal until the dead-letter queue.
      if ((error as { code?: unknown }).code === "pointer_move_fenced") {
        const why = (error as { reason?: unknown }).reason;
        return { status: "ignored", reason: why === "operator_erased" ? "operator_erased" : "move_guarded" };
      }
      throw error;
    }
    // Skipped before the delete ran (nothing changed). A retired managed publication is terminal, as
    // on the in-place path; anything else (a manifest read that vanished) is retried.
    if (moved && moved.status === "skipped") {
      if (moved.reason === "publication_retired") return { status: "ignored", reason: "managed_publication_hint" };
      throw new PipelineError("pointer_move_skipped", `the session's move was not applied (${moved.reason}); retry`, true);
    }
    return { status: "moved", scope, manifestKey: landed.key, ...(revision !== undefined ? { revision } : {}), ...provenDigest(), ...(reason ? { reason } : {}), ...(read?.etag ? { etag: read.etag } : {}) };
  };

  // Two live keys of one identity: the row names another key (the start date, and so `d=`, changed) and
  // that key's manifest is still current. Decided BEFORE the in-place upsert, because that upsert compares
  // revisions across the two keys (each key counts its own) and would hand the row to whichever key
  // happens to hold the higher count, so the result would depend on event order. Inside MOVE_SETTLE_MS
  // this is a move in flight: the event retries as pointer_move_pending until the old key's erasure, and
  // nothing is written (no cross-key row change inside the window, whichever key holds the higher
  // revision). Past it, movePrecedence picks the key: this one takes the row now, or this event completes
  // as a no-op. Either way it is never retried.
  // A pair where either key is a managed publication key (an upload generation's publication manifest) is not
  // a date move: the upload publication owns that row, and the historical path below, through the publication
  // authority, decides it (publication_retired: the ignored managed_publication_hint). It never reaches this
  // check. Such an event key was already ignored in indexPointer; here it is the row's key that is managed.
  /** The row identity this manifest feeds: one machine of the session. */
  const rowOf = (manifest: ManifestV1) => [orgId, scope.workspaceId, scope.harness, scope.sessionId, manifest.session.machine_id];
  /** The other key's manifest as read for this attempt, so the historical path below does not read it twice. */
  let otherRead: { key: string; read: Awaited<ReturnType<ManifestReader["read"]>> } | undefined;
  if (read) {
    const prior = await storedPointer(deps.db, rowOf(read.manifest));
    if (prior && prior.manifest_key !== landed.key && !prior.deleted && !managedPublicationKey(prior.manifest_key) && !managedPublicationKey(landed.key)) {
      otherRead = { key: prior.manifest_key, read: await deps.reader.read(prior.manifest_key) };
      const other = otherRead.read;
      if (other && moveInFlight(read.manifest, other.manifest, (deps.now?.() ?? new Date()).getTime()))
        throw new PipelineError("pointer_move_pending", "the session's other key is still live; retry after its erasure", true);
      if (other) {
        const winner = movePrecedence({ key: landed.key, manifest: read.manifest }, { key: prior.manifest_key, manifest: other.manifest });
        if (winner === landed.key) return rekey(prior.manifest_key, "two_live_keys");
        // The row's key wins: nothing is written for this one, and a replay of this event (or any event
        // of this key, until either manifest changes) reaches the same answer.
        return { status: "ignored", reason: "move_superseded", scope };
      }
    }
  }

  const result = await upsert();
  if(result?.status==="skipped"&&result.reason==="publication_retired")return{status:"ignored",reason:"managed_publication_hint"};
  if (!read) return { status: "deleted", scope, manifestKey: landed.key };

  // A moved session: the row names another key of the same identity, and the revision fence kept this
  // key out, because a new key restarts its revision count. The check above already handled a live other
  // key; here the stored key is gone or tombstoned. A row that changed to name another live key since
  // that check (a writer outside this lock) retries, and the next attempt's check decides it.
  const stored = await storedPointer(deps.db, rowOf(read.manifest));
  if (stored && stored.manifest_key !== landed.key) {
    const otherManifest = stored.deleted ? null : otherRead?.key === stored.manifest_key ? otherRead.read : await deps.reader.read(stored.manifest_key);
    if (otherManifest !== null)
      throw new PipelineError("pointer_move_pending", "the session's other key is still live; retry after its erasure", true);
    // The stored key is gone (or tombstoned): re-key the row to this one.
    return rekey(stored.manifest_key);
  }
  const skipped = result !== undefined && result !== null && result.status === "skipped";
  return {
    status: skipped ? "unchanged" : "indexed",
    scope,
    manifestKey: landed.key,
    ...(revision !== undefined ? { revision } : {}),
    ...(read.etag ? { etag: read.etag } : {}),
    // A skipped upsert (stale or equal revision, manifest gone, erased) established nothing: no digest.
    ...(skipped ? {} : provenDigest()),
  };
}
