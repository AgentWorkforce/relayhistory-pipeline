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
 * the erase worker. The rule is bounded in time, needs no listing, and covers every path that stages a copy: a late
 * or refused upload, an alias id, a direct upload. It never touches a current version, so the S3 ledger, the
 * privacy journal, the fences and queued attempts are never affected. The canonical layout (<keyRoot>/<org>/...) is
 * outside both prefixes, so the canonical eraser's "no expiry under the key root" requirement still holds there.
 *
 * The worker refuses a scoped pass unless the bucket's lifecycle configuration covers both prefixes
 * (inboxLifecycleCovered). Reading it uses the eraser's own credentials (s3:GetLifecycleConfiguration, already in the
 * standard eraser policy). Errors carry codes only, never a bucket name or key.
 */
import { createHash } from "node:crypto";
import { signRequest, type AwsCredentials } from "../../packages/object-store/src/sigv4.ts";
import { INBOX_NAMESPACE } from "../session-ingest/async-admission.ts";
import { INBOX_UPLOAD_NAMESPACE } from "../session-ingest/upload-inbox-contract.ts";

/**
 * The only NoncurrentDays accepted. S3 runs lifecycle asynchronously (it may act up to about a day after a version
 * becomes eligible), so staged copies of an erased session are gone within NoncurrentDays plus that lag: about 48 h.
 */
export const INBOX_LIFECYCLE_NONCURRENT_DAYS = 1;
/** What the receipt docs and the pass log state: staged copies expire within this many hours of the erase. */
export const INBOX_LIFECYCLE_EXPIRY_HOURS = 48;

export const inboxPrefixes = (keyRoot: string): [string, string] =>
  [`${keyRoot}/${INBOX_NAMESPACE}/`, `${keyRoot}/${INBOX_UPLOAD_NAMESPACE}/`];

export interface LifecycleRule {
  enabled: boolean;
  /** The rule's plain prefix filter ("" = the whole bucket), or null when it has any other condition (tag, size). */
  prefix: string | null;
  noncurrentDays: number | null;
  /** NewerNoncurrentVersions is set: some noncurrent versions are kept indefinitely. */
  keepsNewerNoncurrent: boolean;
  /** An <Expiration> action (Days, Date or ExpiredObjectDeleteMarker): it acts on CURRENT versions or markers. */
  expiresCurrent: boolean;
}

const coded = (code: string) => Object.assign(new Error(`inbox lifecycle: ${code}`), { code });
const decode = (s: string) => s.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, "\"").replace(/&apos;/g, "'").replace(/&amp;/g, "&");
const blocks = (xml: string, tag: string) => [...xml.matchAll(new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>`, "g"))].map(m => m[1]!);
const text = (xml: string, tag: string): string | undefined => {
  const m = new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>|<${tag}(?:\\s[^>]*)?/>`).exec(xml);
  return m ? decode(m[1] ?? "") : undefined;
};
const strip = (xml: string, tag: string) => xml.replace(new RegExp(`<${tag}(?:\\s[^>]*)?>[\\s\\S]*?</${tag}>|<${tag}(?:\\s[^>]*)?/>`, "g"), "");

/** Strict parse of a GetBucketLifecycleConfiguration body. Anything that is not one throws `lifecycle_malformed`. */
export function parseLifecycleConfiguration(xml: string): LifecycleRule[] {
  if (!/<LifecycleConfiguration[\s>]/.test(xml)) throw coded("lifecycle_malformed");
  return blocks(xml, "Rule").map((rule): LifecycleRule => {
    const status = text(rule, "Status");
    if (status !== "Enabled" && status !== "Disabled") throw coded("lifecycle_malformed");
    let prefix: string | null;
    const filterBlocks = blocks(rule, "Filter");
    if (filterBlocks.length > 1) throw coded("lifecycle_malformed");
    if (filterBlocks.length === 1 || /<Filter\s*\/>/.test(rule)) {
      const filter = filterBlocks[0] ?? "";
      const and = blocks(filter, "And");
      const scope = and.length === 1 ? and[0]! : filter;
      // Only a plain prefix counts: a tag or size condition leaves some copies unexpired.
      const other = /<(Tag|ObjectSizeGreaterThan|ObjectSizeLessThan)[\s>/]/.test(scope) || and.length > 1
        || (and.length === 1 && strip(filter, "And").trim() !== "");
      prefix = other ? null : (text(scope, "Prefix") ?? "");
    } else {
      const legacy = text(rule, "Prefix");
      prefix = legacy ?? "";
    }
    const ncv = blocks(rule, "NoncurrentVersionExpiration");
    if (ncv.length > 1) throw coded("lifecycle_malformed");
    let noncurrentDays: number | null = null, keepsNewerNoncurrent = false;
    if (ncv.length === 1) {
      const days = text(ncv[0]!, "NoncurrentDays");
      noncurrentDays = days !== undefined && /^\d{1,5}$/.test(days.trim()) ? Number(days.trim()) : null;
      keepsNewerNoncurrent = text(ncv[0]!, "NewerNoncurrentVersions") !== undefined;
    }
    const expiresCurrent = blocks(rule, "Expiration").length > 0 || /<Expiration\s*\/>/.test(rule);
    return { enabled: status === "Enabled", prefix, noncurrentDays, keepsNewerNoncurrent, expiresCurrent };
  });
}

/**
 * Fail closed unless the configuration is exactly the expected scope:
 *   - each inbox prefix has an enabled rule whose plain prefix filter is EXACTLY that prefix, expiring noncurrent
 *     versions after exactly INBOX_LIFECYCLE_NONCURRENT_DAYS, keeping no newer noncurrent versions and expiring no
 *     current version;
 *   - no other enabled rule that can touch the key root expires anything (current versions, markers or noncurrent
 *     versions): canonical bytes are never expired behind the eraser. A rule with a tag or size condition has an
 *     unknown scope and counts as touching the key root.
 * Rules that touch nothing under the key root, and actions that delete nothing (transitions, abort incomplete
 * multipart uploads), do not matter.
 */
export function inboxLifecycleCovered(rules: readonly LifecycleRule[], keyRoot: string): boolean {
  const inboxes = inboxPrefixes(keyRoot);
  const root = `${keyRoot}/`;
  const enabled = rules.filter(r => r.enabled);
  const exact = (r: LifecycleRule) => r.prefix !== null && inboxes.includes(r.prefix) && !r.expiresCurrent && !r.keepsNewerNoncurrent
    && r.noncurrentDays === INBOX_LIFECYCLE_NONCURRENT_DAYS;
  const touchesRoot = (r: LifecycleRule) => r.prefix === null || root.startsWith(r.prefix) || r.prefix.startsWith(root);
  const expires = (r: LifecycleRule) => r.expiresCurrent || r.noncurrentDays !== null;
  if (enabled.some(r => touchesRoot(r) && expires(r) && !exact(r))) return false;
  return inboxes.every(inbox => enabled.some(r => exact(r) && r.prefix === inbox));
}

export interface LifecycleReadConfig {
  bucket: string;
  region: string;
  /** Path-style override (MinIO), as createS3Eraser. */
  endpoint?: string;
  credentials: AwsCredentials | (() => Promise<AwsCredentials>);
  fetch?: typeof fetch;
}

/**
 * The bucket's lifecycle rules, read with the eraser's own credentials (signed GET ?lifecycle). No configuration
 * (404 NoSuchLifecycleConfiguration) is no rules. Any other failure throws `lifecycle_unavailable`: fail closed.
 */
export async function fetchBucketLifecycle(cfg: LifecycleReadConfig): Promise<LifecycleRule[]> {
  const url = cfg.endpoint ? new URL(cfg.endpoint) : new URL(`https://${cfg.bucket}.s3.${cfg.region}.amazonaws.com/`);
  if (cfg.endpoint) url.pathname = `${url.pathname.replace(/\/+$/, "")}/${cfg.bucket}/`;
  url.search = "lifecycle";
  const headers = new Headers();
  let res: Response;
  try {
    const credentials = typeof cfg.credentials === "function" ? await cfg.credentials() : cfg.credentials;
    await signRequest({ method: "GET", url, headers, payloadSha256: createHash("sha256").update("").digest("hex"), region: cfg.region, credentials });
    res = await (cfg.fetch ?? fetch)(url, { method: "GET", headers, redirect: "error", signal: AbortSignal.timeout(10_000) });
  } catch { throw coded("lifecycle_unavailable"); }
  const body = await res.text().catch(() => { throw coded("lifecycle_unavailable"); });
  if (res.status === 404 && text(body, "Code") === "NoSuchLifecycleConfiguration") return [];
  if (res.status !== 200) throw coded("lifecycle_unavailable");
  return parseLifecycleConfiguration(body);
}
