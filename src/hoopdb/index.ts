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
import { coalescePrivileged, summaryEnqueueCoalesceFromEnv } from "./summary-coalesce.ts";
import type { AzureStorageNamespace } from "../shared/storage-namespace.ts";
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
  /**
   * `storageNamespace`: the configured Azure Locker's physical namespace (shared/locker.ts lockerManifestReader). An
   * Azure pointer is written ONLY through the qualified RPCs with its digest as a separate argument (slot
   * 20261205174327); an Azure pointer without it, or naming another container, is refused before any write.
   */
  reader: ManifestReader & { readonly storageNamespace?: AzureStorageNamespace };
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
   * SUMMARY_ENQUEUE_COALESCE (summary-coalesce.ts): undefined reads the environment. On, the publication
   * path's fan-out keeps one pending summary job per session and kind (queue.ts coalesceSql); the
   * non-publication path and status-classify always take the plain INSERT.
   */
  summaryEnqueueCoalesce?: boolean;
}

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
      if (pointer.deleted) {
        // Notifications cannot select a different provider's deletion path. Readers
        // without an explicit provider retain the legacy S3 default.
        const provider = deps.reader.provider ?? "s3";
        if (pointer.provider !== undefined && pointer.provider !== provider)
          throw Object.assign(new Error("96bulls: pointer provider differs from configured reader"), { code: "storage_namespace_invalid" });
        const bucket = pointer.bucket ?? deps.reader.bucket ?? "";
        // A delete has no manifest to hydrate: carry the configured reader's physical
        // namespace into the UPDATE itself, never a stamp supplied by the message.
        const namespace = provider === "azure" ? deps.reader.storageNamespace : undefined;
        if (provider === "azure" && (namespace?.provider !== "azure" || namespace.container !== bucket
          || !/^[a-f0-9]{64}$/.test(namespace.storageNamespaceSha256)))
          throw Object.assign(new Error("96bulls: Azure pointer has no configured storage namespace"), { code: "storage_namespace_invalid" });
        // Fenced on the deleted key: one row (org, ws, harness, session, machine)
        // can be fed by two keys when a session's start date moves (the d=
        // segment is in the key, not in the row's identity). Deleting the old
        // key must not tombstone a row that already names the new one.
        // Non-Azure callers also support schema prefixes before the Azure stamp
        // column was added; do not mention that column in their SQL at all.
        const { rows: tombstoned } = await deps.db.query(
          `UPDATE sessions.session_index SET deleted_at = now(), indexed_at = now()
            WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5
              AND manifest_key = $6 AND storage_provider = $7
              ${provider === "azure" ? "AND bucket = $8 AND storage_namespace_sha256 IS NOT DISTINCT FROM $9::text" : ""}
            RETURNING 1`,
          [
            pk.org_id,
            pk.workspace_id,
            pk.harness,
            pk.session_id,
            pk.machine_id,
            pointer.manifestKey,
            provider,
            ...(namespace ? [bucket, namespace.storageNamespaceSha256] : []),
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
        // The configured store's namespace capability travels with the cached reader (never from the message or manifest).
        const cached:IndexDeps["reader"]={provider:deps.reader.provider,bucket:deps.reader.bucket,
          ...(deps.reader.storageNamespace?{storageNamespace:deps.reader.storageNamespace}:{}),async read(key){
          if(key!==pointer.manifestKey)throw new Error("publication_cached_manifest_key");return read;
        }};
        // SUMMARY_ENQUEUE_COALESCE: decided (and the role's queue privileges probed, once per handle) before the
        // transaction opens. Off: the fan-out queue is today's, unchanged.
        const coalesce=(deps.summaryEnqueueCoalesce??summaryEnqueueCoalesceFromEnv())
          && await coalescePrivileged(deps.db.pool??deps.db,deps.db);
        const final=await withPublicationAuthority(config.transact,evidence,async (tx,authority)=>{
          const db={...deps.db,query:tx.query.bind(tx)}as HoopDb;
          const queue=coalesce?postgresPipelineQueue(tx,{coalesceSummaries:true}):postgresPipelineQueue(tx);
          return sessionIndex({...deps,db,reader:cached,queue},true,authority.managed && config.enqueueSearchWake === true ? {evidence} : undefined).upsertRawPointer(pointer,ctx,opts);
        });
        return final.current?final.value:{status:"skipped",reason:"publication_retired"};
      }
      if(!authorized&&pointer.manifestKey.includes('/upload-generations/'))
        throw Object.assign(Error("publication_authority_unconfigured"),{code:"publication_authority_unconfigured"});
      // A move without the publication transaction (no publication config): the delete and the
      // re-insert still commit together. (A test double without a pool runs them in sequence.)
      if(!authorized&&opts.rekeyFrom&&deps.db.pool)
        return moveTransaction(deps.db,tx=>sessionIndex({...deps,db:{...deps.db,query:tx.query}as HoopDb},true).upsertRawPointer(pointer,ctx,opts));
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
      };
      // Azure: bind the row to the configured physical namespace before anything is written (the move's delete too).
      const azureNamespace = row.storage_provider === "azure" ? deps.reader.storageNamespace : undefined;
      if (row.storage_provider === "azure" && (azureNamespace === undefined || azureNamespace.container !== row.bucket))
        throw Object.assign(new Error("96bulls: Azure pointer has no configured storage namespace"), { code: "storage_namespace_invalid" });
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
        azureNamespace
          ? operatorErase ? "SELECT applied,revision,fenced FROM sessions.ingest_operator_runtime_upsert_azure($1::jsonb,$2,$3,$4)"
            : "SELECT applied, revision FROM sessions.upsert_session_index_azure($1::jsonb,$2)"
          : operatorErase ? "SELECT applied,revision,fenced FROM sessions.ingest_operator_runtime_upsert($1::jsonb,$2,$3)"
            : "SELECT applied, revision FROM sessions.upsert_session_index($1::jsonb)",
        azureNamespace
          ? operatorErase ? [JSON.stringify([row]), canonical.sessionId, canonical.machineId, azureNamespace.storageNamespaceSha256]
            : [JSON.stringify([row]), azureNamespace.storageNamespaceSha256]
          : operatorErase ? [JSON.stringify([row]), canonical.sessionId, canonical.machineId] : [JSON.stringify([row])],
      );
      // A move (opts.rekeyFrom) has already deleted the old-key row in this transaction. Every outcome
      // that does not insert the new row must THROW, so the transaction rolls the delete back and the old
      // row (often a tombstone) stays: returning would commit the delete with no new row.
      if (rows[0]?.fenced === true) {
        if (opts.rekeyFrom) throw movedFenced("operator_erased");
        return { status: "skipped", reason: "operator_erased" };
      }
      const applied = rows[0]?.applied ?? false;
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
