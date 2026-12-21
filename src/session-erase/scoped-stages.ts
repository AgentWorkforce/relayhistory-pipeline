/**
 * Scoped staged-payload erase: the operator per-session erase's `stagedObjects` step for the direct-to-S3 path
 * (S3 upload ledger, async admission, direct upload). Replaces the global `stagedObjectsAbsent` proof there.
 *
 * Why the global proof cannot work on that path: it requires `<keyRoot>/.admission-inbox/` and
 * `<keyRoot>/.upload-inbox/` to be EMPTY, but the S3 ledger (ledger-store.ts), the privacy journal and the upload
 * fences live under `.admission-inbox/` and are never deleted, and async admission keeps payloads queued there.
 *
 * Why a step is needed at all: async consumption overwrites an inbox attempt with a small tombstone frame
 * (async-admission.ts) and promotion deletes an upload object (upload-admission.ts). In the versioned store the
 * eraser requires, the original payload bytes, which may carry the erased session, survive as NONCURRENT versions
 * under these dot prefixes. Synchronous admission creates no such copies.
 *
 * The step, for the erase's (org, workspace) only:
 *   - Drain: a CURRENT payload version modified at or before fenceAtMs + skewMs is still queued (an inbox attempt
 *     not yet consumed, an upload not yet promoted) and may carry the session: the step is `pending`. A payload
 *     received after that saw the S3 erase tombstone at admission and cannot carry the session. A consumed inbox
 *     attempt is told apart by size alone (its tombstone frame is below INBOX_MIN_BYTES, an admission invariant),
 *     never by reading content; a listing without sizes fails closed as pending.
 *   - Erase: delete every NONCURRENT payload version modified before the pass started, whatever session it carried.
 *     Those copies are already admitted (the canonical layout holds them) or terminally refused, and nothing reads
 *     a noncurrent inbox version, so mixed-session batches need no attribution. The current version is never
 *     deleted: a current tombstone frame keeps a re-read terminal, and deleting a current delete marker would make
 *     the old payload current again and promotable.
 *   - Verify: a fresh strict listing finds no selected version left. Versions written after the pass started are
 *     left to the next pass; the re-verify sweeps re-run this step.
 *
 * Only payload key shapes are selected (inbox `…/m=srv_<32hex>/r=<64hex>/a=<15 digits>-<16hex>.ndjson.zst`, upload
 * `…/u=<32hex>/o=<origin>/b=<32hex>/d=<32hex>-w<n>.json.zst`): the ledger, journal, fences, outcomes and status
 * objects are content-free and are never selected. Deletes go through the shared strict paged primitive.
 */
import { layoutComponent } from "../shared/layout-component.ts";
import type { BeforeFetch, EraseBudget, ListedVersion, PagedEraser } from "../migration/neon-s3-erasure/eraser.ts";
import { INBOX_MIN_BYTES, INBOX_NAMESPACE } from "../session-ingest/async-admission.ts";
import { INBOX_UPLOAD_NAMESPACE, parseUploadKey, isUploadRefusal } from "../session-ingest/upload-inbox-contract.ts";

export interface ScopedStagesKey { orgId: string; workspaceId: string }
export interface ScopedStagesOptions {
  keyRoot: string;
  /**
   * When the erase fence took effect. Absent: delete-only (a re-verify sweep pass), with no drain check; the
   * current version is still never deleted.
   */
  fenceAtMs?: number;
  /** Sweep passes: the per-request deadline gate, passed to every provider request (eraser.ts BeforeFetch). */
  requestGate?: BeforeFetch;
  /** Clock skew allowance between the erase process and admission (default 5 min). */
  skewMs?: number;
  now?: () => number;
  /** Re-checks the erase lease; throws to stop before any delete. */
  authorize: () => Promise<void>;
  budget?: EraseBudget;
}
export type ScopedStagesResult =
  | { state: "pending"; pendingPayloads: number }
  | { state: "erased"; verified: boolean; versionsDeleted: number };

export const DEFAULT_STAGE_SKEW_MS = 5 * 60 * 1000;
const esc = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

export function scopedStagePrefixes(keyRoot: string, key: ScopedStagesKey): [string, string] {
  return [
    `${keyRoot}/${INBOX_NAMESPACE}/${key.orgId}/v1/ws=${layoutComponent(key.workspaceId)}/`,
    `${keyRoot}/${INBOX_UPLOAD_NAMESPACE}/${key.orgId}/v1/ws=${key.workspaceId}/`,
  ];
}

/** True only for a staged payload object (an inbox attempt or an upload object) of exactly this org and workspace. */
export function isScopedStagePayload(keyRoot: string, key: ScopedStagesKey, objectKey: string): boolean {
  const [inbox, upload] = scopedStagePrefixes(keyRoot, key);
  if (objectKey.startsWith(inbox))
    return new RegExp(`^${esc(inbox)}m=srv_[0-9a-f]{32}/r=[0-9a-f]{64}/a=\\d{15}-[0-9a-f]{16}\\.ndjson\\.zst$`).test(objectKey);
  if (objectKey.startsWith(upload)) {
    const parts = parseUploadKey(objectKey);
    return !isUploadRefusal(parts) && parts.keyRoot === keyRoot && parts.orgId === key.orgId && parts.workspaceId === key.workspaceId;
  }
  return false;
}

export async function eraseScopedStages(eraser: PagedEraser, key: ScopedStagesKey, opts: ScopedStagesOptions): Promise<ScopedStagesResult> {
  const skew = opts.skewMs ?? DEFAULT_STAGE_SKEW_MS;
  const drain = opts.fenceAtMs !== undefined;
  if (drain && (!Number.isFinite(opts.fenceAtMs) || opts.fenceAtMs! < 0)) throw Object.assign(new Error("fence time invalid"), { code: "stage_fence_invalid" });
  if (!Number.isFinite(skew) || skew < 0) throw Object.assign(new Error("skew invalid"), { code: "stage_skew_invalid" });
  const now = opts.now ?? Date.now;
  const passStart = now();
  const horizon = (opts.fenceAtMs ?? 0) + skew;
  const extra = { ...(opts.budget ? { budget: opts.budget } : {}), ...(opts.requestGate ? { requestGate: opts.requestGate } : {}) };
  const [inbox, upload] = scopedStagePrefixes(opts.keyRoot, key);
  const payload = (v: ListedVersion) => isScopedStagePayload(opts.keyRoot, key, v.key);
  // A current, unconsumed payload from before the horizon. Unknown size or time: fail closed (queued).
  const queued = (prefix: string) => (v: ListedVersion) => {
    if (!v.latest || v.deleteMarker || !payload(v)) return false;
    if (v.lastModified !== undefined && v.lastModified > horizon) return false;
    if (prefix === inbox) return v.size === undefined || v.size >= INBOX_MIN_BYTES;
    return true;
  };
  const doomed = (v: ListedVersion) => !v.latest && payload(v) && v.lastModified !== undefined && v.lastModified < passStart;

  let pendingPayloads = 0;
  if (drain) for (const prefix of [inbox, upload]) {
    const proof = await eraser.verifyErased(prefix, { select: queued(prefix), authorize: opts.authorize, now, ...extra });
    if (proof.status !== "erased") pendingPayloads += proof.reason === "remaining" ? proof.remaining : 1;
  }
  if (pendingPayloads > 0) return { state: "pending", pendingPayloads };

  let versionsDeleted = 0, verified = true;
  for (const prefix of [inbox, upload]) {
    const step = await eraser.eraseStep(prefix, { scope: `scoped-stages:${prefix}`, select: doomed, authorize: opts.authorize, now, ...extra });
    versionsDeleted += step.deleted;
    if (step.status !== "traversed") { verified = false; continue; }
    const proof = await eraser.verifyErased(prefix, { select: doomed, authorize: opts.authorize, now, ...extra });
    if (proof.status !== "erased") verified = false;
  }
  return { state: "erased", verified, versionsDeleted };
}
