/**
 * The session pointer index for HoopDb (upstream has only test fakes): reads the
 * manifest a `session-indexed` message points at, upserts the row through the
 * vendored `sessions.upsert_session_index`, records the session uuid in
 * `session_index_ext`, then fans out to Bob Costas (summaries) and the Referee
 * (state) with the same trace and session ids.
 */
import {
  pointerFields,
  postgresPipelineQueue,
  type ManifestReader,
  type PipelineQueue,
  type RawPointer,
  type SessionPointerIndex,
  type StageMessage,
  type TraceContext,
} from "../shared/vendor.ts";
import { createHash } from "node:crypto";
import type { HoopDb,Transact } from "../shared/db.ts";
import {publicationEvidence,withPublicationAuthority,type PublicationEvidence}from "../shared/publication-authority.ts";
import { ctxOf, enrichMessage, sessionExt } from "../shared/enrich.ts";
import { log } from "../shared/log.ts";
import { uuidv7 } from "../shared/ids.ts";
import { propagatePointerTombstone } from "./session-directory-summary.ts";
import { projectSessionDirectory } from "./session-directory-projector.ts";
import { briefConfig } from "../session-brief/config.ts";
import { armWakeup } from "../session-brief/store.ts";
import { ERASE_FENCE_FLAG, eraseRuntimeFlag } from "../session-erase/flags.ts";
import {
  canonicalManifestIdentity,
  manifestUserId,
} from "../shared/manifest-identity.ts";

export const FAN_OUT_STAGES = [
  "summary-short",
  "summary-long",
  "status-classify",
] as const;

export interface IndexDeps {
  db: HoopDb;
  reader: ManifestReader;
  queue: PipelineQueue;
  /** The message being handled, so fan-out continues its trace and ids. */
  current: () => StageMessage | undefined;
  /**
   * Compiled schema identity and one short final metadata transaction. `enqueueSearchWake`: write the
   * managed `search-index` wake inside the authority transaction (docs/handoffs/incremental-search-indexing.md
   * §2; needs migration 20261105062300 and the owner's EXECUTE grant). Explicit opt-in: only exactly `true`
   * writes the wake; absent or false writes nothing (the pre-M2 behaviour). Each production caller passes its own
   * flag (lambda.ts SEARCH_WAKE_ENQUEUE, indexer.ts PIPELINE_MANAGED_SEARCH_WAKE_ENABLED, consumer-service.ts
   * SEARCH_WAKE_ENQUEUE; each default off).
   */
  publication?:{schemaGeneration:string;transact:Transact; enqueueSearchWake?:boolean};
  /**
   * Session briefs (src/session-brief): the wakeup debounce, or null when briefs are off.
   * Defaults to SESSION_BRIEF_ENABLED and its timings from env.
   */
  brief?: { idleSeconds: number; maxWaitSeconds: number } | null;
  /**
   * Absent by default (SESSION_POINTER_REINCARNATION_ENABLED, T139): a re-created session that reuses a revision
   * number may replace its tombstone or its equal-revision row (migration 20261105062360's opt-in branch). Only
   * inside a transaction this code can roll back (the publication transaction, a move, or its own pooled one). After
   * the upsert statement and before commit, `stamp` HEADs the manifest: if it is no longer the object that was
   * read, the upsert throws `pointer_not_current` (retryable) and the transaction rolls back, so a stale read
   * never publishes. Absent: exactly the previous revision-only fence.
   */
  reincarnation?: { stamp(key: string): Promise<{ etag?: string; version?: string } | null> };
  /**
   * T139 TWO-PHASE OFFLINE PROTOTYPE (tests only; fixtures/t139-twophase.prototype.sql). Absent by default. When set, every
   * pointer write runs in its own transaction, and `gate` runs in it before the upsert. The gate takes the session lock (k)
   * SHARED then the key lock (kk), and asks the intent authority whether the manifest read names the highest done write.
   * Only `publish: true` writes the row, which then replaces the stored row at any revision (the authority orders writes,
   * not the revision number). A delete event is gated too: it tombstones only when the authority's pointer is deleted.
   * `retry: true` (a newer intent, or this one, is not settled yet) fails the delivery as retryable; anything else is
   * skipped (`two_phase_<verdict>`) and acknowledged. Either way nothing is written.
   */
  twoPhase?: TwoPhaseGate;
}
export interface TwoPhaseGate {
  gate(db: { query: HoopDb["query"] }, input: { manifestKey: string; deleted: boolean; manifest?: { extensions?: Record<string, unknown> }; read?: { etag?: string; version?: string } }): Promise<{ publish: boolean; verdict: string; retry?: boolean }>;
}

const unquote = (v: string | undefined) => (v ? v.replace(/^"|"$/g, "") : undefined);
/** Is `live` the same physical object as `read`? versionId when both carry one, else ETag. */
export function sameObject(read: { etag?: string; version?: string }, live: { etag?: string; version?: string } | null): boolean {
  if (!live) return false;
  if (read.version && live.version) return read.version === live.version;
  const a = unquote(read.etag), b = unquote(live.etag);
  return a !== undefined && a === b;
}
/** T139 prototype: post-commit repairs of a displaced pointer within one delivery (bounded). */
const POST_COMMIT_REPAIRS = 3;
/** T139 prototype: the manifest's incarnation (extensions["96bulls"].incarnation; absent or invalid: 0). */
function manifestIncarnation(m: { extensions?: Record<string, unknown> }): number {
  const v = (m.extensions?.["96bulls"] as { incarnation?: unknown } | undefined)?.incarnation;
  return typeof v === "number" && Number.isSafeInteger(v) && v >= 0 ? v : 0;
}
/** The physical write's digest (the same value as T126's revision dedup ID for a PUT): a log join key only. */
const incarnationDigest = (key: string, read: { etag?: string; version?: string }) =>
  createHash("sha256").update(JSON.stringify(["96bulls:revision-dedup", key, "put", read.version ?? "", unquote(read.etag) ?? "", ""])).digest("hex");

/**
 * A pointer move (src/session-pipeline/pointer.ts): the row still names `rekeyFrom`, an older key of
 * the same identity. The upsert deletes that row and inserts the new one in ONE transaction, keeping
 * least(old, new) created_at, so a failure in between leaves the old row and its first-seen intact.
 */
export interface UpsertOptions { rekeyFrom?: string }
export type HoopDbSessionPointerIndex = SessionPointerIndex & {
  upsertRawPointer(pointer: RawPointer, ctx: TraceContext, opts?: UpsertOptions): ReturnType<SessionPointerIndex["upsertRawPointer"]>;
};

/**
 * One transaction on one pooled connection (shared/db.ts inTransaction, inlined: importing db.ts
 * as a value pulls its schema-asset reads into the large-read worker bundle).
 */
async function moveTransaction<T>(db: HoopDb, work: (tx: { query: HoopDb["query"] }) => Promise<T>): Promise<T> {
  const client = await db.pool.connect();
  try {
    await client.query("BEGIN");
    const result = await work({
      query: (async (text: string, params?: unknown[]) => ({ rows: (await client.query(text, params as unknown[])).rows })) as HoopDb["query"],
    });
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK").catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

/** A move the erase fence (or a guard) refuses: terminal, mapped to an ignored outcome by pointer.ts. */
const movedFenced = (reason: "operator_erased" | "move_guarded") =>
  Object.assign(new Error(`pointer move refused (${reason})`), { code: "pointer_move_fenced", reason, retryable: false });

const ROW_IDENTITY=(p:{org_id:string;workspace_id:string;harness:string;session_id:string;machine_id:string})=>JSON.stringify([p.org_id,p.workspace_id,p.harness,p.session_id,p.machine_id]);
export function hoopDbSessionIndex(deps: IndexDeps): HoopDbSessionPointerIndex {return sessionIndex(deps,false);}
type ManagedSearchWake={evidence:PublicationEvidence};
function sessionIndex(deps:IndexDeps,authorized:boolean,managedSearch?:ManagedSearchWake):HoopDbSessionPointerIndex{
  const operatorErase = eraseRuntimeFlag(process.env, ERASE_FENCE_FLAG);
  const fromEnv = briefConfig();
  const brief =
    deps.brief !== undefined ? deps.brief : fromEnv.enabled ? fromEnv : null;
  return {
    async upsertRawPointer(pointer: RawPointer, ctx: TraceContext, opts: UpsertOptions = {}) {
      const pk = {
        org_id: ctx.orgId,
        workspace_id: pointer.workspaceId,
        harness: pointer.harness ?? ctx.harness ?? "unknown",
        session_id: pointer.sessionId ?? ctx.sessionId ?? "unknown",
        machine_id: pointer.machineId ?? ctx.machineId ?? "unknown",
      };
      // T139 two-phase prototype: the gate and the write (an upsert or a tombstone) commit, or roll back, together.
      if (!authorized && deps.twoPhase && deps.db.pool)
        return moveTransaction(deps.db, tx => sessionIndex({ ...deps, db: { ...deps.db, query: tx.query } as HoopDb }, true).upsertRawPointer(pointer, ctx, opts));
      if (pointer.deleted && authorized && deps.twoPhase) {
        // A delete event tombstones the row only when the authority's pointer for this key is deleted (a done tombstone is
        // the highest done intent). A delayed delete of an earlier incarnation never tombstones a recreated row.
        const g = await deps.twoPhase.gate(deps.db, { manifestKey: pointer.manifestKey, deleted: true });
        if (!g.publish && g.retry) throw Object.assign(new Error(`two-phase authority not settled (${g.verdict}); retry`), { code: "pointer_not_current", retryable: true });
        if (!g.publish) {
          log.info("pointer tombstone refused by two-phase authority", { stage: "session-indexed", reason: g.verdict });
          return { status: "skipped", reason: `two_phase_${g.verdict}` };
        }
      }
      if (pointer.deleted) {
        // Fenced on the deleted key: one row (org, ws, harness, session, machine)
        // can be fed by two keys when a session's start date moves (the d=
        // segment is in the key, not in the row's identity). Deleting the old
        // key must not tombstone a row that already names the new one.
        const { rows: tombstoned } = await deps.db.query(
          `UPDATE sessions.session_index SET deleted_at = now(), indexed_at = now()
            WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5
              AND manifest_key = $6
            RETURNING 1`,
          [
            pk.org_id,
            pk.workspace_id,
            pk.harness,
            pk.session_id,
            pk.machine_id,
            pointer.manifestKey,
          ],
        );
        if (tombstoned.length === 0) {
          log.info("pointer tombstone skipped", { stage: "session-indexed", reason: "row_names_another_key" });
          return { status: "skipped", reason: "row_names_another_key" };
        }
        // Propagate to the logical directory: clear the summary now (it may include this
        // machine's content), then re-project. With machines still live the projector
        // rebuilds metadata and memberships; with none left it tombstones the row and
        // deletes its memberships.
        const logical = {
          orgId: pk.org_id,
          workspaceId: pk.workspace_id,
          harness: pk.harness,
          sessionId: pk.session_id,
        };
        await propagatePointerTombstone(deps.db, logical);
        await projectSessionDirectory(deps.db, logical);
        return;
      }
      const read = await deps.reader.read(pointer.manifestKey);
      if (!read) return { status: "skipped", reason: "manifest_missing" };
      const m = read.manifest;
      if(!authorized&&deps.publication){
        const config=deps.publication;
        if(ROW_IDENTITY(pk)!==ROW_IDENTITY({org_id:ctx.orgId,workspace_id:m.session.workspace_id,harness:m.session.harness,session_id:m.session.session_id,machine_id:m.session.machine_id}))
          throw Object.assign(Error("publication_pointer_identity"),{code:"publication_pointer_identity"});
        const evidence=publicationEvidence(ctx.orgId,pointer.manifestKey,m,config.schemaGeneration);
        // Hydration above; all later reads use the same immutable RAM manifest.
        const cached:ManifestReader={provider:deps.reader.provider,bucket:deps.reader.bucket,async read(key){
          if(key!==pointer.manifestKey)throw new Error("publication_cached_manifest_key");return read;
        }};
        const final=await withPublicationAuthority(config.transact,evidence,async (tx,authority)=>{
          const db={...deps.db,query:tx.query.bind(tx)}as HoopDb;
          return sessionIndex({...deps,db,reader:cached,queue:postgresPipelineQueue(tx)},true,authority.managed && config.enqueueSearchWake === true ? {evidence} : undefined).upsertRawPointer(pointer,ctx,opts);
        });
        return final.current?final.value:{status:"skipped",reason:"publication_retired"};
      }
      if(!authorized&&pointer.manifestKey.includes('/upload-generations/'))
        throw Object.assign(Error("publication_authority_unconfigured"),{code:"publication_authority_unconfigured"});
      // A move without the publication transaction (no publication config): the delete and the
      // re-insert still commit together. (A test double without a pool runs them in sequence.)
      if(!authorized&&opts.rekeyFrom&&deps.db.pool)
        return moveTransaction(deps.db,tx=>sessionIndex({...deps,db:{...deps.db,query:tx.query}as HoopDb},true).upsertRawPointer(pointer,ctx,opts));
      // T139: the opt-in reincarnation branch needs a transaction to roll back; the plain path gets its own.
      if (!authorized && deps.reincarnation && deps.db.pool) {
        // Post-commit verification (Pipeline HOLD at 35e75976, the final-HEAD gap): an S3 PUT after the commit-time HEAD and
        // before COMMIT cannot be excluded by a database lock, so after COMMIT the current key is HEADed again. If the live
        // object is not the one the row now names, the pointer step re-runs IN THIS DELIVERY (bounded): it re-reads the live
        // object and applies it through the same verified paths (a newer incarnation, or the same-incarnation equal-revision
        // refresh). A displaced object therefore never stays persisted past this delivery.
        const run = () => moveTransaction(deps.db, tx => sessionIndex({ ...deps, db: { ...deps.db, query: tx.query } as HoopDb }, true).upsertRawPointer(pointer, ctx, opts));
        let result = await run();
        for (let i = 0; i <= POST_COMMIT_REPAIRS; i++) {
          const stored = (await deps.db.query<{ manifest_etag: string | null; deleted: boolean }>(
            `SELECT manifest_etag, deleted_at IS NOT NULL AS deleted FROM sessions.session_index
              WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND manifest_key = $5`,
            [ctx.orgId, (m.session as { workspace_id: string }).workspace_id, (m.session as { harness: string }).harness,
             (m.session as { session_id: string }).session_id, pointer.manifestKey])).rows[0];
          const live = await deps.reincarnation.stamp(pointer.manifestKey);
          if (!stored || stored.deleted || !live || sameObject({ etag: stored.manifest_etag ?? undefined }, live)) break;
          if (i === POST_COMMIT_REPAIRS) {
            // Exhausted (Pipeline HOLD at 02dc4e40): the object kept being replaced. NEVER acknowledge a delivery whose
            // persisted pointer names a displaced object: fail it as retryable, so SQS redelivers and a later attempt repairs.
            log.warn("pointer displaced after repairs, retrying delivery", { stage: "session-indexed", reason: "post_commit_repairs_exhausted", revision: Number(m.revision) });
            throw Object.assign(new Error("pointer displaced after post-commit repairs; retry"), { code: "pointer_not_current", retryable: true });
          }
          log.info("pointer displaced after commit, repairing", { stage: "session-indexed", reason: "post_commit_displaced", revision: Number(m.revision) });
          result = await run();
        }
        return result;
      }
      const verify = authorized && deps.reincarnation !== undefined;
      const f = pointerFields(m);
      const ext = sessionExt(m);
      const canonical = canonicalManifestIdentity(m);
      const ectx = ctx as unknown as {
        user_id?: string;
        session_uuid?: string;
      };
      // Prefer identity from the authenticated request. Reconcile has no request identity,
      // so retain the server-side value, then use only validated server-admitted manifest
      // metadata. Never let the placeholder replace a real identity.
      const existing = (
        await deps.db.query<{
          session_uuid: string;
          user_id: string | null;
          fanout_revision: string;
        }>(
          `SELECT session_uuid::text, user_id, fanout_revision::text FROM sessions.session_index_ext
          WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5`,
          [
            pk.org_id,
            pk.workspace_id,
            pk.harness,
            pk.session_id,
            pk.machine_id,
          ],
        )
      ).rows[0];
      const recordedUser =
        existing?.user_id && existing.user_id !== "unknown"
          ? existing.user_id
          : undefined;
      const requestUser =
        ectx.user_id && ectx.user_id !== "unknown" ? ectx.user_id : undefined;
      const realUserId = requestUser ?? recordedUser ?? manifestUserId(m);
      const userId = realUserId ?? "unknown";
      // T139 OFFLINE PROTOTYPE (tests only; fixtures/t139-*.prototype.sql): active authority under k SHARED, in THIS
      // transaction, before the upsert. Owner = (user, machine) here; the production owner mapping is open (design rev 3 Q4).
      let verified = false;
      let manifestInc = 0;
      let twoPhaseActivated = false;
      if (authorized && deps.twoPhase) {
        const g = await deps.twoPhase.gate(deps.db, { manifestKey: pointer.manifestKey, deleted: false, manifest: m as { extensions?: Record<string, unknown> }, read });
        if (!g.publish && g.retry) throw Object.assign(new Error(`two-phase authority not settled (${g.verdict}); retry`), { code: "pointer_not_current", retryable: true });
        if (!g.publish) {
          log.info("pointer write refused by two-phase authority", { stage: "session-indexed", reason: g.verdict, revision: Number(m.revision) });
          if (opts.rekeyFrom) throw Object.assign(new Error(`two-phase refused a move (${g.verdict}); retry`), { code: "pointer_not_current", retryable: true });
          return { status: "skipped", reason: `two_phase_${g.verdict}` };
        }
        twoPhaseActivated = true;
      }
      if (verify) {
        manifestInc = manifestIncarnation(m);
        const authority = (await deps.db.query<{ v: string }>("SELECT sessions.t139_publish_check($1,$2,$3,$4,$5,$6,$7) v",
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, userId, pk.machine_id, manifestInc])).rows[0]?.v;
        if (authority !== "ok") {
          log.info("pointer write refused by incarnation authority", { stage: "session-indexed", reason: authority ?? "unknown", revision: Number(m.revision) });
          return { status: "skipped", reason: `incarnation_${authority ?? "unknown"}` };
        }
        const stored = (await deps.db.query<{ incarnation: string }>(
          "SELECT incarnation::text FROM sessions.t139_pointer_incarnations WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5",
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, pk.machine_id])).rows[0];
        verified = manifestInc > Number(stored?.incarnation ?? 0);
      }
      const row = {
        ...pk,
        user_id: userId,
        project_id: null,
        title: null,
        state: null,
        state_classified_at: null,
        created_at: f.startedAt,
        last_activity_at: f.endedAt ?? m.raw.updated_at,
        git_repo: f.gitRemoteUrl,
        git_branch: null,
        git_commit: null,
        model: null,
        event_count: m.raw.chunks.reduce(
          (n: number, c: { records?: number }) => n + (c.records ?? 0),
          0,
        ),
        storage_provider: pointer.provider ?? deps.reader.provider ?? "s3",
        bucket: pointer.bucket ?? deps.reader.bucket ?? "",
        manifest_key: pointer.manifestKey,
        content_sha256: `\\x${f.contentSha256}`,
        raw_bytes: f.rawBytes,
        chunk_count: f.chunkCount,
        raw_format: m.raw.format,
        format_version: 1,
        normalized_version: f.normalizedVersion,
        scrubbed: f.scrubbed,
        manifest_etag: read.etag ?? pointer.manifestVersion ?? null,
        revision: f.manifestRevision,
        trace_id: f.traceId,
        deleted_at: null,
        // Read by the T139 prototype upsert's predicate only (jsonb_populate_recordset ignores it): a NEWER incarnation.
        ...(verified || twoPhaseActivated ? { reincarnation_verified: true } : {}),
        // Same incarnation (authority ok, not newer): an equal-revision replacement may refresh a live row (prototype
        // predicate); the commit-time HEAD below rolls it back unless this object is still the live one.
        ...(verify && !verified ? { refresh_verified: true } : {}),
      };
      if (opts.rekeyFrom) {
        // The move's delete, in this upsert's transaction; the new row keeps the older first-seen.
        const removed = await deps.db.query<{ created_at: unknown }>(
          `DELETE FROM sessions.session_index
            WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5
              AND manifest_key = $6
            RETURNING created_at`,
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, pk.machine_id, opts.rekeyFrom],
        );
        const before = removed.rows[0]?.created_at;
        const prior = before instanceof Date ? before.getTime() : before == null ? Number.NaN : Date.parse(String(before));
        if (Number.isFinite(prior) && (row.created_at == null || prior < Date.parse(String(row.created_at))))
          row.created_at = new Date(prior).toISOString();
      }
      const { rows } = await deps.db.query<{
        applied: boolean;
        revision: string;
        fenced?: boolean;
      }>(
        operatorErase ? "SELECT applied,revision,fenced FROM sessions.ingest_operator_runtime_upsert($1::jsonb,$2,$3)"
          : "SELECT applied, revision FROM sessions.upsert_session_index($1::jsonb)",
        operatorErase ? [JSON.stringify([row]), canonical.sessionId, canonical.machineId] : [JSON.stringify([row])],
      );
      // A move (opts.rekeyFrom) has already deleted the old-key row in this transaction. Every outcome
      // that does not insert the new row must THROW, so the transaction rolls the delete back and the old
      // row (often a tombstone) stays: returning would commit the delete with no new row.
      if (rows[0]?.fenced === true) {
        if (opts.rekeyFrom) throw movedFenced("operator_erased");
        return { status: "skipped", reason: "operator_erased" };
      }
      const applied = rows[0]?.applied ?? false;
      if (verify && applied && verified) {
        // The row now publishes the newer incarnation: record it, and lower this machine's directory resurrection fence
        // (decision 0002 amended: the fence holds per incarnation; a new incarnation is a new upload).
        await deps.db.query(`INSERT INTO sessions.t139_pointer_incarnations (org_id, workspace_id, harness, session_id, machine_id, incarnation)
          VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (org_id, workspace_id, harness, session_id, machine_id) DO UPDATE SET incarnation = excluded.incarnation`,
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, pk.machine_id, manifestInc]);
        await deps.db.query("DELETE FROM sessions.session_directory_resurrection_fences WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5",
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, pk.machine_id]);
      }
      if (twoPhaseActivated && applied)
        // The authority activated this write (a recreation included): lower the directory resurrection fence, as a newer
        // incarnation does above.
        await deps.db.query("DELETE FROM sessions.session_directory_resurrection_fences WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5",
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, pk.machine_id]);
      // HEAD of the CURRENT key (not a version-specific HEAD), compared with the captured version: an observation before
      // commit. A PUT after it and before COMMIT is the residual same-incarnation window (design rev 3 Q2).
      if (verify && applied && !sameObject(read, await deps.reincarnation!.stamp(pointer.manifestKey))) {
        // The manifest changed (or went) after this pass read it: nothing this transaction wrote may commit. The
        // newer write's own event re-reads under the scope lock.
        log.info("pointer write not current, rolled back", { stage: "session-indexed", reason: "pointer_not_current", revision: Number(m.revision) });
        throw Object.assign(new Error("pointer write not current; retry"), { code: "pointer_not_current", retryable: true });
      }
      if (verify && !applied) {
        // Refused even with the opt-in branch: count it (T139 sizing). Distinct candidates join on incarnation_sha256.
        const stored = (await deps.db.query<{ revision: string; manifest_etag: string | null; deleted: boolean }>(
          `SELECT revision::text, manifest_etag, deleted_at IS NOT NULL AS deleted FROM sessions.session_index
            WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5`,
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, pk.machine_id])).rows[0];
        if (stored && unquote(stored.manifest_etag ?? undefined) !== unquote((row.manifest_etag as string | null) ?? undefined))
          log.info("pointer fence refused live write", { stage: "session-indexed", reason: "revision_fence",
            revision: Number(m.revision), stored_revision: Number(stored.revision), stored_deleted: stored.deleted,
            incarnation_sha256: incarnationDigest(pointer.manifestKey, read) });
      }
      if (opts.rekeyFrom && !applied) {
        // The old row is gone, so nothing could fence the insert by revision: a missing row means a
        // BEFORE INSERT guard suppressed it (20261105050010's erase-fence guard with the fence flag off,
        // or the publication pointer guard). That is terminal: retrying cannot change it.
        const present = await deps.db.query(
          `SELECT 1 FROM sessions.session_index
            WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5`,
          [pk.org_id, pk.workspace_id, pk.harness, pk.session_id, pk.machine_id],
        );
        if (present.rows.length === 0) throw movedFenced("move_guarded");
        throw Object.assign(new Error("pointer move: the re-keyed row was not applied; retry"), { code: "pointer_move_not_applied", retryable: true });
      }
      // The customer-level id. Minted client-side; if an older client sent no
      // uuid we derive one here ONCE (reusing the stored one on later revisions) and say so.
      const sessionUuid =
        ext?.session_uuid ?? existing?.session_uuid ?? uuidv7();
      const source = ext ? ext.session_uuid_source : "derived";
      await deps.db.query(
        `INSERT INTO sessions.session_index_ext
           (org_id, workspace_id, harness, session_id, machine_id, session_uuid, session_uuid_source,
            tenant_id, user_id, first_trace_id, last_trace_id, last_revision)
         VALUES ($1,$2,$3,$4,$5,$6::uuid,$7,$8,$9,$10::uuid,$10::uuid,$11)
         ON CONFLICT (org_id, workspace_id, harness, session_id, machine_id) DO UPDATE SET
           last_trace_id = excluded.last_trace_id,
           last_revision = greatest(sessions.session_index_ext.last_revision, excluded.last_revision),
           user_id = coalesce(excluded.user_id, sessions.session_index_ext.user_id),
           updated_at = now()`,
        [
          pk.org_id,
          pk.workspace_id,
          pk.harness,
          pk.session_id,
          pk.machine_id,
          sessionUuid,
          source,
          ctx.orgId,
          realUserId ?? null,
          f.traceId,
          f.manifestRevision,
        ],
      );
      // `upsert_session_index` is revision-fenced, so an equal-revision S3
      // notification may have won the race with the authenticated manifest POST and
      // stored `unknown`. Repair identity separately, but only while this physical row
      // still names the manifest we just read; a newer pointer is never overwritten.
      await deps.db.query(
        `UPDATE sessions.session_index
            SET user_id = CASE WHEN $7::text IS NULL THEN user_id ELSE $7 END,
                canonical_session_id = $8,
                canonical_machine_id = $9
          WHERE org_id = $1 AND workspace_id = $2 AND harness = $3
            AND session_id = $4 AND machine_id = $5
            AND manifest_key = $6 AND deleted_at IS NULL`,
        [
          pk.org_id,
          pk.workspace_id,
          pk.harness,
          pk.session_id,
          pk.machine_id,
          pointer.manifestKey,
          realUserId ?? null,
          canonical.sessionId,
          canonical.machineId,
        ],
      );
      // Logical-session directory projection (idempotent; resurrects a tombstone only for
      // a live pointer indexed after it, per the V1 precedence contract).
      await projectSessionDirectory(deps.db, {
        orgId: pk.org_id,
        workspaceId: pk.workspace_id,
        harness: pk.harness,
        sessionId: pk.session_id,
      });
      if (managedSearch) await enqueueManagedSearchWake(deps.db, managedSearch, ctx.traceId);
      const fanoutDone = existing
        ? Number(existing.fanout_revision) >= f.manifestRevision
        : false;
      if (!applied && fanoutDone) {
        log.info("session index unchanged", {
          revision: f.manifestRevision,
          reason: "stale_or_equal_revision",
        });
        return { status: "skipped", reason: "stale_revision" };
      }
      if (fanoutDone) return;
      // Fan out, then record it. A crash in between repeats the fan-out on retry
      // (consumers are idempotent by revision / content hash); nothing is lost.
      const current = deps.current();
      const base: StageMessage = {
        v: 1,
        stage: "session-indexed",
        ctx: {
          ...(current?.ctx ?? ctx),
          session_uuid: sessionUuid,
          session_uuid_source: source,
        } as StageMessage["ctx"],
        workKey:
          current?.workKey ??
          `${pointer.manifestKey}@${read.etag ?? read.version ?? ""}`,
        revision: f.manifestRevision,
        payload: pointer,
      };
      for (const stage of FAN_OUT_STAGES) {
        const enriched = await enrichMessage({ ...base, stage }, deps.reader);
        await deps.queue.send(enriched);
      }
      // The model brief is debounced per logical session rather than queued per revision:
      // each new revision pushes the wakeup back (src/session-brief/store.ts armWakeup).
      if (brief)
        await armWakeup(
          deps.db,
          {
            orgId: pk.org_id,
            workspaceId: pk.workspace_id,
            harness: pk.harness,
            sessionId: pk.session_id,
          },
          brief,
        );
      await deps.db.query(
        `UPDATE sessions.session_index_ext SET fanout_revision = greatest(fanout_revision, $6)
          WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5`,
        [
          pk.org_id,
          pk.workspace_id,
          pk.harness,
          pk.session_id,
          pk.machine_id,
          f.manifestRevision,
        ],
      );
      log.info("session indexed", {
        stage: "session-indexed",
        revision: f.manifestRevision,
        session_uuid: sessionUuid,
        session_uuid_source: source,
        chunk_count: f.chunkCount,
        bytes_raw: f.rawBytes,
        trace_id: f.traceId,
        traceparent: ctxOf(base).traceparent,
      });
      return;
    },
  };
}

/**
 * §2: the managed wake, inside the authority transaction, through sessions.managed_search_wake_v1 (SECURITY
 * DEFINER, migration 20261105062300): it proves the publish clock and either enqueues or, when the clock is
 * unprovable, writes no job and commits one clock_unprovable refusal row with the pointer [rev 7]. Anything else
 * raises and rolls the authority transaction back, as the enqueue always did.
 */
async function enqueueManagedSearchWake(db: HoopDb, wake: ManagedSearchWake, traceId: string): Promise<void> {
  const { rows } = await db.query<{ outcome: string }>("SELECT sessions.managed_search_wake_v1($1::jsonb,$2::uuid) AS outcome",
    [JSON.stringify(wake.evidence), traceId]);
  if (rows[0]?.outcome === "clock_unprovable")
    log.error("search wake refused", { stage: "search-index", outcome: "skipped", reason: "clock_unprovable", error_code: "clock_unprovable",
      org_id: wake.evidence.orgId, workspace_id: wake.evidence.workspaceId, harness: wake.evidence.harness, trace_id: traceId,
      manifest_key_sha256: createHash("sha256").update(wake.evidence.manifestKey).digest("hex") });
}
