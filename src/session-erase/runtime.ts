/** Runtime ports for the default-off self-host operator erase. Provider messages never leave here. */
import { layoutComponent } from "../shared/layout-component.ts";
import type { SqlRun } from "../session-ingest/ledger-sql.ts";
import { OWNER_REFUSAL_REASONS, type OwnerEraseResult, type OwnerRefusalReason, type SessionEraseRequest, type SessionEraseService } from "../session-ingest/session-erase.ts";
import { dbErrorSnapshot } from "../session-ingest/db-error-class.ts";
import { DeliveryError } from "../session-ingest/vendor/delivery/delivery-contracts.ts";
import { erasureReceipt, SessionEraseServiceError, type ArtifactKey, type EraseKey, type ErasureReceipt } from "./receipt.ts";
import type { SessionEraseBytesResult } from "./selfhost-eraser.ts";

export type SessionWriteGuard = <T>(tenant: { orgId: string; workspaceId: string }, sessions: readonly [string, string][], work: () => Promise<T>) => Promise<T>;
export interface EraseStoreIdentity { bucket: string; keyRoot: string; storeRef: string; storageNamespaceSha256?: string }
export interface EraseWork extends EraseKey, EraseStoreIdentity { sessionIds: string[] }
export interface EraseLedger extends SessionEraseService {
  next(lease: string): Promise<EraseWork | null>;
  authorize(work: EraseWork, lease: string): Promise<boolean>;
  release(work: EraseWork, lease: string): Promise<void>;
  purge(work: EraseWork, lease: string): Promise<void>;
  step(work: EraseWork, lease: string, artifact: ArtifactKey, state: "done" | "pending" | "not_applicable" | "failed_retryable", count: number, code?: string): Promise<void>;
}
const params = (key: EraseKey) => [key.orgId, key.workspaceId, key.source, key.sessionId];
const fn = {
  begin: "ingest_operator_runtime_begin", read: "ingest_operator_erase_receipt", next: "ingest_operator_runtime_next",
  authorize: "ingest_operator_runtime_authorize", release: "ingest_operator_runtime_release", purge: "ingest_operator_runtime_purge",
  step: "ingest_operator_runtime_step", writeBegin: "ingest_operator_runtime_write_begin", writeFinish: "ingest_operator_runtime_write_finish", writeFailed: "ingest_operator_runtime_write_failed",
  decisionEvidenceErase: "relayfacts_evidence_erase_session_v1",
  // Owner route (20261211001000). `ownerRead` and `ownerCapability` serve both storage variants.
  ownerBegin: "ingest_owner_erase_begin", ownerRead: "ingest_owner_erase_receipt", ownerCapability: "ingest_owner_erase_capability",
} as const;
const azureFn = {
  begin: "ingest_operator_runtime_begin_azure", next: "ingest_operator_runtime_next_azure",
  authorize: "ingest_operator_runtime_authorize_azure", release: "ingest_operator_runtime_release_azure", purge: "ingest_operator_runtime_purge_azure",
  step: "ingest_operator_runtime_step_azure", decisionEvidenceErase: "relayfacts_evidence_erase_session_azure_v1",
  ownerBegin: "ingest_owner_erase_begin_azure",
} as const;
function namespace(identity?: EraseStoreIdentity): string | undefined {
  const value = identity?.storageNamespaceSha256;
  if (value !== undefined && (typeof value !== "string" || !/^[0-9a-f]{64}$/.test(value))) throw new SessionEraseServiceError("unsupported_storage");
  return value;
}
async function call(run: SqlRun, name: typeof fn[keyof typeof fn] | typeof azureFn[keyof typeof azureFn], values: unknown[]): Promise<unknown> {
  try {
    const { rows } = await run(`SELECT sessions.${name}(${values.map((_, i) => `$${i + 1}`).join(",")}) AS result`, values);
    if (rows.length !== 1) throw new SessionEraseServiceError();
    let value = rows[0]!.result;
    if (typeof value === "string" && /^[{[]/.test(value)) value = JSON.parse(value);
    return value;
  } catch (error) {
    if (error instanceof SessionEraseServiceError) throw error;
    const code = dbErrorSnapshot(error).code;
    throw new SessionEraseServiceError(code === "RH010" ? "too_many_owners" : code === "RH011" || code === "RH013" ? "unsupported_storage" : "unavailable");
  }
}

/**
 * The owner functions' answer: `{authorized:true, receipt}` (the receipt validated like any other) or
 * `{authorized:false, reason}` with a known reason. Anything else is a fault (`unavailable`), never an authorization.
 */
function ownerResult(value: unknown, key: EraseKey): OwnerEraseResult {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new SessionEraseServiceError();
  const v = value as { authorized?: unknown; receipt?: unknown; reason?: unknown };
  if (v.authorized === true) return { authorized: true, receipt: erasureReceipt(v.receipt, key) };
  if (v.authorized !== false || typeof v.reason !== "string" || !(OWNER_REFUSAL_REASONS as readonly string[]).includes(v.reason)) throw new SessionEraseServiceError();
  return { authorized: false, reason: v.reason as OwnerRefusalReason };
}

/** Successful writes close their obligation only after all object writes and the commit resolve.
 * Failed/ambiguous requests remain durable blockers, even across a process restart. */
export function sqlSessionWriteGuard(run: SqlRun): SessionWriteGuard {
  return async (tenant, sessions, work) => {
    if (sessions.length === 0) return work();
    const writerId = crypto.randomUUID();
    // Writer groups name the canonical logical identity; the object layout is lossy.
    // Fence and retain obligations for both before any path can be written.
    const pairs = new Map<string, readonly [string,string]>();
    for(const [source,session] of sessions) {
      const pair = [layoutComponent(source),layoutComponent(session)] as const;
      pairs.set(JSON.stringify(pair),pair);
    }
    const allowed = await call(run, fn.writeBegin, [JSON.stringify({ orgId: tenant.orgId, workspaceId: tenant.workspaceId, writerId, sessions, physicalSessions: [...pairs.values()] })]);
    if (allowed !== true) throw new DeliveryError("operator_session_erased", 409, "The session object namespace is permanently reserved by an operator erase");
    try {
      const result = await work();
      await call(run, fn.writeFinish, [tenant.orgId, tenant.workspaceId, writerId]);
      return result;
    } catch (error) {
      // An exception cannot prove storage work stopped. Persist failure, retain the
      // obligation and preserve the original error even if failure recording is unavailable.
      await call(run, fn.writeFailed, [tenant.orgId, tenant.workspaceId, writerId]).catch(() => {});
      throw error;
    }
  };
}

/**
 * How long one process reuses the owner capability's answer. The readiness function checks that no org holds a
 * buffered batch, which has no supporting index, and Control polls the capability from every instance (every 10 to
 * 60 s each); cached, the database is asked at most once a minute per ingest process. Only a boolean answer is
 * kept, true or false; an error is never cached. Staleness is bounded by this and is safe either way: a stale
 * `false` hides the button a minute longer, and a stale `true` leads only to an owner request that the database
 * still decides (403, or 503 unsupported_storage).
 */
export const OWNER_CAPABILITY_CACHE_MS = 60_000;

export function sqlEraseLedger(run: SqlRun, configuredIdentity: EraseStoreIdentity, options: { nowMs?: () => number } = {}): EraseLedger {
  const identity = Object.freeze({ ...configuredIdentity });
  const digest = namespace(identity);
  const nowMs = options.nowMs ?? Date.now;
  let capability: { sessionDeleteOwn: boolean; atMs: number } | undefined;
  const bound = (name: "authorize" | "release" | "purge" | "step", values: unknown[]) =>
    call(run, digest === undefined ? fn[name] : azureFn[name], digest === undefined ? values : [...values, digest, identity.storeRef]);
  return {
    async erase(key: EraseKey, request: SessionEraseRequest) {
      const values = [...params(key), request.requestId, request.actor.kind, request.actor.id, identity.bucket, identity.keyRoot, identity.storeRef];
      const r = erasureReceipt(await call(run, digest === undefined ? fn.begin : azureFn.begin,
        digest === undefined ? values : [...values, digest]), key);
      if (r.failure?.step === "fence" && r.failure.code === "RH010") throw new SessionEraseServiceError("too_many_owners");
      return r;
    },
    async receipt(key) {
      const value = await call(run, fn.read, params(key));
      return value === null ? null : erasureReceipt(value, key);
    },
    // Owner route. One statement each: the proof, the operator begin and the binding are one transaction in SQL.
    async eraseOwn(key: EraseKey, ownerUserId: string, request: SessionEraseRequest) {
      const values = [...params(key), ownerUserId, request.requestId, identity.bucket, identity.keyRoot, identity.storeRef];
      const r = ownerResult(await call(run, digest === undefined ? fn.ownerBegin : azureFn.ownerBegin,
        digest === undefined ? values : [...values, digest]), key);
      if (r.authorized) {
        const receipt = r.receipt as ErasureReceipt;
        if (receipt.failure?.step === "fence" && receipt.failure.code === "RH010") throw new SessionEraseServiceError("too_many_owners");
      }
      return r;
    },
    async ownReceipt(key: EraseKey, ownerUserId: string) {
      return ownerResult(await call(run, fn.ownerRead, [...params(key), ownerUserId]), key);
    },
    async ownerCapability() {
      const at = nowMs();
      // A clock that went backwards is not trusted: ask again.
      if (capability && at >= capability.atMs && at - capability.atMs < OWNER_CAPABILITY_CACHE_MS) return { sessionDeleteOwn: capability.sessionDeleteOwn };
      const value = await call(run, fn.ownerCapability, [digest !== undefined]);
      if (!value || typeof value !== "object" || typeof (value as { sessionDeleteOwn?: unknown }).sessionDeleteOwn !== "boolean") throw new SessionEraseServiceError();
      capability = { sessionDeleteOwn: (value as { sessionDeleteOwn: boolean }).sessionDeleteOwn, atMs: at };
      return { sessionDeleteOwn: capability.sessionDeleteOwn };
    },
    async next(lease) {
      const value = await call(run, digest === undefined ? fn.next : azureFn.next,
        digest === undefined ? [lease] : [lease, digest, identity.bucket, identity.keyRoot, identity.storeRef]);
      if (value === null) return null;
      if (!value || typeof value !== "object") throw new SessionEraseServiceError();
      const work = value as EraseWork;
      for (const field of ["orgId", "workspaceId", "source", "sessionId", "bucket", "keyRoot", "storeRef"] as const)
        if (typeof work[field] !== "string" || !work[field] || work[field].length > 512) throw new SessionEraseServiceError();
      if (!Array.isArray(work.sessionIds) || !work.sessionIds.length || work.sessionIds.length > 256
        || work.sessionIds.some(id => typeof id !== "string" || !id || id.length > 512) || !work.sessionIds.includes(work.sessionId)) throw new SessionEraseServiceError();
      if (work.storageNamespaceSha256 !== digest) throw new SessionEraseServiceError("unsupported_storage");
      return work;
    },
    async authorize(work, lease) { return await bound("authorize", [...params(work), lease]) === true; },
    async release(work, lease) { await bound("release", [...params(work), lease]); },
    async purge(work, lease) { await bound("purge", [...params(work), lease]); },
    async step(work, lease, artifact, state, count, code) { await bound("step", [...params(work), lease, artifact, state, count, code ?? null]); },
  };
}

export interface EraseBytesPort {
  erase(key: EraseKey, authorize: () => Promise<void>): Promise<SessionEraseBytesResult>;
  /** Absence of mixed-session staged/buffered/inbox payloads must be proven independently. */
  stagesAbsent(key: EraseKey, authorize: () => Promise<void>): Promise<boolean>;
}
export interface EraseSearchPort {
  /** Return only after a synchronous, tenant-scoped delete and its verification. */
  erase(key: EraseKey, sessionIds: readonly string[]): Promise<void>;
}
/** Relayfacts (20261105062090): deletes the erased sessions' decision evidence and the records
 * it leaves empty. Wired only while SUMMARY_DECISION_RECORDS_ENABLED is "true". */
export interface EraseDecisionRecordsPort {
  erase(work: EraseWork, lease: string): Promise<void>;
}
export function sqlDecisionRecordsErase(run: SqlRun, configuredIdentity?: EraseStoreIdentity): EraseDecisionRecordsPort {
  const identity = configuredIdentity === undefined ? undefined : Object.freeze({ ...configuredIdentity });
  const digest = namespace(identity);
  return {
    async erase(work, lease) {
      const values = [...params(work), lease];
      const value = await call(run, digest === undefined ? fn.decisionEvidenceErase : azureFn.decisionEvidenceErase,
        digest === undefined ? values : [...values, digest, identity!.storeRef]);
      if (!value || typeof value !== "object" || Array.isArray(value)) throw new SessionEraseServiceError();
    },
  };
}
export interface EraseWorkerOptions {
  ledger: EraseLedger; identity: EraseStoreIdentity; bytes: EraseBytesPort; search: EraseSearchPort;
  /** Absent unless decision records are enabled. Present, it runs before purge and its failure fails the pass. */
  decisionRecords?: EraseDecisionRecordsPort;
  /** Same metadata-DB search advisory locks the consumer uses, held across external erasure. */
  searchLock<T>(work: EraseWork, run: () => Promise<T>): Promise<T>;
  log?: (fields: Record<string, unknown>) => void;
  intervalMs?: number;
}
class ErasePending extends Error {}
class DecisionRecordsEraseFailed extends Error {}

export function sessionEraseWorker(options: EraseWorkerOptions) {
  const { ledger, identity } = options;
  const log = options.log ?? (() => {});
  let timer: ReturnType<typeof setInterval> | undefined;
  let running: Promise<boolean> | undefined;
  const runOnce = async (): Promise<boolean> => {
    const lease = crypto.randomUUID();
    const work = await ledger.next(lease);
    if (!work) return false;
    let artifact: ArtifactKey = "transcriptObjects";
    const authorize = async () => { if (!await ledger.authorize(work, lease)) throw new ErasePending(); };
    try {
      await authorize();
      if (work.bucket !== identity.bucket || work.keyRoot !== identity.keyRoot || work.storeRef !== identity.storeRef
        || work.storageNamespaceSha256 !== identity.storageNamespaceSha256)
        throw new SessionEraseServiceError("unsupported_storage");
      if (!await options.bytes.stagesAbsent(work, authorize)) {
        await ledger.step(work, lease, "stagedObjects", "failed_retryable", 0, "staged_objects_require_drain");
        return true;
      }
      let objects = 0;
      for (const sessionId of work.sessionIds) {
        await authorize();
        const result = await options.bytes.erase({ orgId: work.orgId, workspaceId: work.workspaceId, source: work.source, sessionId }, authorize);
        objects += result.transcriptObjects + result.pointerObjects;
        if (!result.verified) { await ledger.step(work, lease, artifact, "pending", objects); return true; }
      }
      await ledger.step(work, lease, artifact, "done", objects);
      artifact = "searchDocuments";
      await options.searchLock(work, async () => {
        await authorize();
        await options.search.erase(work, work.sessionIds);
        if (options.decisionRecords) {
          await authorize();
          // Before purge: purge marks every artifact done, so a record erase after it could fail
          // behind a verified receipt. A failure here leaves the receipt retryable.
          try { await options.decisionRecords.erase(work, lease); }
          catch { throw new DecisionRecordsEraseFailed(); }
        }
        await authorize();
        // Purge verifies metadata and records its counts in one transaction. The search lock
        // drains a pre-fence indexer and prevents it from restoring documents behind our delete.
        await ledger.purge(work, lease);
      });
      // SQL admission proved these independent pipelines absent. Sync self-host creates no stage,
      // buffered rows or history authority; the object-store absence check also passed above.
      for (const name of ["stagedObjects", "bufferedBatches", "bufferedRows", "historyDerivedObjects"] as const)
        await ledger.step(work, lease, name, "not_applicable", 0);
      log({ event: "operator_session_erase_pass", outcome: "verified" });
      return true;
    } catch (error) {
      if (error instanceof ErasePending) { log({ event: "operator_session_erase_pass", outcome: "writes_pending" }); return true; }
      const code = error instanceof DecisionRecordsEraseFailed ? "relayfacts_erase_failed"
        : error instanceof SessionEraseServiceError && error.code === "unsupported_storage" ? "unsupported_storage" : "erase_step_failed";
      await ledger.step(work, lease, artifact, "failed_retryable", 0, code).catch(() => {});
      log({ event: "operator_session_erase_pass", outcome: "failed", step: artifact, code });
      return true;
    } finally { await ledger.release(work, lease).catch(() => {}); }
  };
  const scan = (): Promise<boolean> => {
    if (running) return running;
    running = runOnce().catch(() => { log({ event: "operator_session_erase_tick", outcome: "unavailable" }); return false; })
      .finally(() => { running = undefined; });
    return running;
  };
  return {
    scan,
    start() { if (!timer) { timer = setInterval(() => { void scan(); }, options.intervalMs ?? 1_000); timer.unref?.(); void scan(); } },
    async stop() { if (timer) clearInterval(timer); timer = undefined; await running; },
  };
}
