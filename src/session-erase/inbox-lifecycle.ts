/**
 * The inbox lifecycle rule: how the operator erase handles staged payload copies on the direct-to-S3 path
 * (SESSION_ERASE_STAGES=scoped: S3 upload ledger, async admission, direct upload).
 *
 * Async consumption overwrites an inbox attempt with a small tombstone frame (async-admission.ts), and promotion
 * deletes an upload object (upload-admission.ts). In the versioned store the eraser requires, the original payload
 * bytes, which may carry an erased session, stay behind as NONCURRENT versions under two dot prefixes the canonical
 * eraser never lists:
 *
 *   <keyRoot>/.admission-inbox/   and   <keyRoot>/.upload-inbox/
 *
 * Those copies are expired by an S3 lifecycle rule on exactly those prefixes (NoncurrentVersionExpiration), not by
 * the erase worker, about two days after each copy is PROCESSED (becomes noncurrent); store-dependent: S3 rounds
 * eligibility to the next midnight UTC and runs lifecycle asynchronously, and S3-compatible stores can be slower. The rule is bounded in time, needs no listing, and covers every path that stages a copy: a late
 * or refused upload, an alias id, a direct upload. It never touches a current version, so the S3 ledger, the
 * privacy journal, the fences and queued attempts are never affected. The canonical layout (<keyRoot>/<org>/...) is
 * outside both prefixes, so the canonical eraser's "no expiry under the key root" requirement still holds there.
 *
 * The worker refuses a scoped pass unless the bucket's lifecycle configuration has exactly this scope
 * (inboxLifecycleState). It is read through the eraser's own bucketLifecycle (s3:GetLifecycleConfiguration, already
 * in the standard eraser policy; 1 MiB cap, strict UTF-8) and parsed by the ONE hardened parser
 * (selfhost-eraser.ts lifecycleRules), which the summary-sentinel preflight also uses; that preflight exempts exactly
 * these rules (isExactInboxRule) on a scoped install.
 *
 * What the rule does NOT cover: a CURRENT copy (an attempt queued at erase time that is dead-lettered, an upload never
 * promoted, uploads left after direct upload is switched off) never expires under a noncurrent rule. Redriving it
 * makes the consumer refuse the session 409, after which the copy is noncurrent and expires; or delete it manually.
 * The rule also expires the noncurrent history of the S3 ledger, privacy journal, fences, outcome and status objects
 * after a day (nothing reads it; it removes rollback and forensic history).
 */
import type { LifecycleRead } from "../migration/neon-s3-erasure/eraser.ts";
import { INBOX_NAMESPACE } from "../session-ingest/async-admission.ts";
import { INBOX_UPLOAD_NAMESPACE } from "../session-ingest/upload-inbox-contract.ts";
import { DEAD_LETTER_NAMESPACE } from "../session-ingest/selfhost-admission.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { lifecycleRules, ruleTouchesKeyRoot, type LifecycleRule } from "./selfhost-eraser.ts";

/** The only NoncurrentDays accepted. */
export const INBOX_LIFECYCLE_NONCURRENT_DAYS = 1;
/**
 * What the docs and the pass log state: a staged copy expires about this many hours after it is PROCESSED (becomes
 * noncurrent), not after the erase. Store-dependent (S3 rounds eligibility to midnight UTC, then runs lifecycle
 * asynchronously; S3-compatible stores can be slower).
 */
export const INBOX_LIFECYCLE_EXPIRY_AFTER_PROCESSING_HOURS = 48;

export const inboxPrefixes = (keyRoot: string): [string, string] =>
  [`${keyRoot}/${INBOX_NAMESPACE}/`, `${keyRoot}/${INBOX_UPLOAD_NAMESPACE}/`];

/** An enabled rule on exactly one inbox prefix: noncurrent-only expiry after exactly one day, nothing kept or narrowed. */
export function isExactInboxRule(r: LifecycleRule, keyRoot: string): boolean {
  return r.enabled && !r.conditional && inboxPrefixes(keyRoot).includes(r.prefix) && !r.expiresCurrent && r.expiresNoncurrent
    && r.noncurrentDays === INBOX_LIFECYCLE_NONCURRENT_DAYS && !r.keepsNewerNoncurrent;
}

/**
 * Exact scope: each inbox prefix has an exact inbox rule, and no other enabled rule that can touch the key root
 * expires anything (current versions, markers or noncurrent versions; a tag-only or size-only filter touches it).
 * Rules elsewhere in the bucket, transitions and abort-multipart cleanups do not matter.
 */
export function inboxLifecycleCovered(rules: readonly LifecycleRule[], keyRoot: string): boolean {
  const enabled = rules.filter((r) => r.enabled);
  if (enabled.some((r) => (r.expiresCurrent || r.expiresNoncurrent) && ruleTouchesKeyRoot(r, keyRoot) && !isExactInboxRule(r, keyRoot))) return false;
  return inboxPrefixes(keyRoot).every((inbox) => enabled.some((r) => r.prefix === inbox && isExactInboxRule(r, keyRoot)));
}

/** covered, missing (readable but not exact scope) or unreadable (a failed read or a malformed document). */
export type InboxLifecycleState = "covered" | "missing" | "unreadable";
export function inboxLifecycleState(read: LifecycleRead, keyRoot: string): InboxLifecycleState {
  let rules: LifecycleRule[];
  try { rules = lifecycleRules(read); } catch { return "unreadable"; }
  return inboxLifecycleCovered(rules, keyRoot) ? "covered" : "missing";
}

/**
 * The residual the lifecycle rule never covers, made visible: CURRENT dead-letter markers in the erased session's
 * workspace (`<keyRoot>/.admission-dlq/<org>/v1/ws=<ws>/…json`, selfhost-admission.ts deadLetterKey). Each names a
 * dead-lettered attempt whose payload stays current, so it never expires; it may or may not carry the erased session
 * (attributing it would read payload content, which the eraser never does). Markers are content-free. One bounded
 * strict version listing (the eraser's own, under its key-root grant); a listing failure is the caller's to report.
 */
export async function countDeadLetterMarkers(lister: { listVersions(prefix: string, opts?: { beforeRequest?: () => number }): Promise<readonly { key: string; latest: boolean; deleteMarker: boolean }[]> },
  keyRoot: string, key: { orgId: string; workspaceId: string }, beforeRequest?: () => number): Promise<number> {
  const prefix = `${keyRoot}/${DEAD_LETTER_NAMESPACE}/${key.orgId}/v1/ws=${layoutComponent(key.workspaceId)}/`;
  const versions = await lister.listVersions(prefix, beforeRequest ? { beforeRequest } : undefined);
  return versions.filter(v => v.latest && !v.deleteMarker && v.key.startsWith(prefix) && v.key.endsWith(".json")).length;
}
