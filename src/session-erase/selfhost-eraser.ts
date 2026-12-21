/**
 * Self-host per-session byte eraser (operator per-session hard delete, lane C).
 *
 * Deletes EVERY version and delete marker of one session's bytes in an S3-compatible,
 * versioned self-host store, then lists again to prove it:
 *
 *   {keyRoot}/{org}/v1/ws=…/m=…/h=…/d=yyyy/mm/dd/s=…/            transcript dir (manifest + raw/…)
 *   {keyRoot}/{org}/live-sessions/v1/ws=…/m=…/h=…/s=….json       live location pointer (erased last)
 *   {keyRoot}/{org}/live-batches/v1/ws=…/m=srv_…/b=….staged.ndjson.zst   staged batches (listed by the caller)
 *
 * Inputs mirror `session_index` rows (one `SessionEraseLocation` per row) so the operator
 * orchestrator (lane D) passes row contents. A staged key carries no session id, so the
 * eraser cannot attribute staged objects itself (that needs the DB ledger or a GetObject of
 * the staged header, which the eraser key does not hold): the orchestrator supplies them.
 *
 * Safety: every target prefix and every doomed key is checked against the allow-list computed
 * from the request before any delete (on top of the shared primitive's own per-page prefix
 * check); `buffered-batches` objects are refused (the buffered-GC redaction protocol owns them);
 * staged versions younger than the 48 h fan-out redrive window are kept and reported pending.
 *
 * Deletes go through the shared strict paged primitive (neon-s3-erasure/eraser.ts eraseStep /
 * verifyErased): by version id, paged, bounded per run, resumable by checkpoint.
 *
 * Completion means bytes gone: `verified` is true only when a fresh strict listing of every
 * target finds zero versions and zero delete markers. Log lines carry counts and codes only,
 * never a key, a session id or any other identifier.
 */
import { createHash } from "node:crypto";
import { parseUploadGenerationPrefix } from "../../packages/object-store/src/layout.ts";
import type { BeforeFetch, ConditionalPutter, EraseCheckpoint, LifecycleRead, ListedVersion, PagedEraser } from "../migration/neon-s3-erasure/eraser.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { newSummarySentinelBody, SUMMARY_SENTINEL_CONTENT_TYPE, SUMMARY_SENTINEL_META, SUMMARY_SENTINEL_META_VALUE, SUMMARY_SENTINEL_SIZE, summarySentinelKeys } from "./summary-sentinel.ts";
import { capturePolicySessionPatterns } from "../session-ingest/capture-policy-layout.ts";

/** The fan-out redrive window (neon-s3-erasure/job.ts STAGED_ERASE_AFTER_MS, pinned by a test). */
export const STAGED_MIN_AGE_MS = 48 * 60 * 60 * 1000;
export const DEFAULT_CONCURRENCY = 4;
export const MAX_CONCURRENCY = 16;
/** Bounded eraseStep runs per target (each run is capped at 10k versions / 100 pages). */
export const DEFAULT_MAX_RUNS_PER_TARGET = 50;
const MAX_LOCATIONS = 64;
const MAX_STAGED_KEYS = 1000;
const MAX_DATES = 32;

/** The operator erase key (canonical, pre-layout-encoding source ids). */
export interface SessionEraseKey {
  orgId: string;
  /** The canonical workspace id, as stored on publication rows (`tenant.workspaceId`). */
  workspaceId: string;
  /** The harness/source, e.g. `claude-code`. */
  source: string;
  sessionId: string;
}

/**
 * One `session_index` row's storage coordinates. `workspaceId`, `machineId`, `harness` and
 * `sessionId` are the row's values; each must equal `layoutComponent` of the erase key's id
 * (the physical path segment). Rows store the canonical workspace id; a layout-safe id is
 * identical to its physical value, and any other id is refused (`location_not_this_session`,
 * fail closed). Through `layoutComponent` two raw ids (e.g. `a:b` and `a_b`) can share one
 * physical directory, and erasing one erases that shared directory. At least one date source
 * is required: the row's `manifestKey` (authoritative: it fixes `d=`; required unless the row
 * has none) and/or explicit `dates` (`yyyy-mm-dd`). A `manifestKey` under the upload-generation
 * layout (`{keyRoot}/{org}/upload-generations/g=<uuid>/…`) is a publication generation, which
 * this eraser does not cover: it is refused with `location_publication_generation`.
 */
export interface SessionEraseLocation {
  workspaceId: string;
  machineId: string;
  harness: string;
  sessionId: string;
  manifestKey?: string | null;
  dates?: readonly string[];
  /** The row's `storage_provider`: only `s3` / `r2` (S3-compatible, versioned) are accepted. */
  storageProvider?: string | null;
  /** The row's `bucket`: must equal the eraser's bucket when present. */
  bucket?: string | null;
}

export interface SessionEraseBytesRequest {
  key: SessionEraseKey;
  locations: readonly SessionEraseLocation[];
  /** Staged batch keys attributed to this session by the orchestrator (DB ledger / header read). */
  stagedKeys?: readonly string[];
}

export interface SessionEraseBytesOptions {
  /**
   * The caller's per-request gate (review R3): passed to EVERY provider request of this run (each listing page, each
   * single version DELETE, each sentinel PUT) and checked synchronously immediately before that request is sent. It
   * returns the milliseconds left to the caller's absolute deadline; a request whose armed deadline does not fit is
   * refused unsent. Absent: unchanged behaviour.
   */
  requestGate?: BeforeFetch;
  keyRoot: string;
  /** The eraser's bucket (checked against each location's `bucket`; on Azure, the container). */
  bucket: string;
  /**
   * The eraser's store: absent is the versioned S3-compatible store (rows of `s3` / `r2`), "azure" the Azure Blob
   * eraser (rows of `azure` only). A row of the other provider is refused, never erased through the wrong store.
   */
  provider?: "azure";
  dryRun?: boolean;
  /** Targets processed at once (default 4, max 16). */
  concurrency?: number;
  maxRunsPerTarget?: number;
  /** Staged versions younger than this are kept and reported pending (default 48 h). */
  stagedMinAgeMs?: number;
  now?: () => number;
  /** Re-checks the caller's authority before every page's deletes (default: none). */
  authorize?: () => Promise<void>;
  /**
   * Successor cutoff (ms since epoch): only versions last modified BEFORE it are erased (a version without a
   * timestamp is never erased), as the hosted live lane keeps versions newer than its fence re-read (neon-s3-erasure
   * job.ts LIVE_SKEW_MS). Kept versions still count against verification, so `verified` stays false while any remain.
   * Default: none (every version).
   */
  modifiedBefore?: number;
  log?: (line: Record<string, unknown>) => void;
  /**
   * Summary sentinels (docs/design/operator-erase-summary-workers.md, rev 6). Absent: unchanged behaviour. Present (the
   * in-service runtime): before any other deletion, every session directory the plan covers (every discovered machine,
   * date and generation dir) is fenced under Bob Costas's own summary locks; see `fenceSummaryDirs`. Never on a dry run.
   */
  summarySentinels?: SummarySentinelPort;
  /**
   * With summary sentinels: the session directories (`…/d=yyyy/mm/dd/s=<sid>/`) of every `session_index` manifest_key
   * of the scope, live and tombstoned, supplied by the caller. The fenced set is the UNION of these and storage
   * discovery. A known dir with no version at all (so no sentinel either) refuses `summary_target_evidence_missing`:
   * nothing proves where a writer could still target, so no sentinel is installed and nothing completes.
   */
  knownSessionDirs?: readonly string[];
}

/** What the summary sentinel step needs beyond the paged eraser. */
export interface SummarySentinelPort {
  /**
   * Hold Bob Costas's per-key summary advisory locks, EXCLUSIVE, for `keys` (already in C order) across `work`, on one
   * dedicated transaction: `pg_advisory_xact_lock(hashtextextended('96bulls:summary:' || key, 0))`, the exact lock Bob
   * holds from before its HEAD until its COMMIT (src/bob-costas/handler.ts). Only these locks: no GLOBAL, org or pair
   * lock, so it never orders against erase admission.
   */
  summaryLocks<T>(keys: readonly string[], work: () => Promise<T>): Promise<T>;
  /** The conditional PUT, signed with the eraser's own credential. */
  store: ConditionalPutter;
  /**
   * Read-only store preflight, before any sentinel is written: refuse a store whose lifecycle could expire the
   * sentinel or its successors (see `assertNoExpiryUnderRoot`). Optional for stores without lifecycle (Azure has its
   * own data-plane preflight).
   */
  preflight?: (gate?: BeforeFetch) => Promise<void>;
}

/** Bounded rounds of install, purge and re-enumerate per directory under its locks. */
export const SENTINEL_ROUNDS = 5;
/** Bounded conditional install attempts per key per round (a 409/412 re-lists the key and decides again). */
export const SENTINEL_PUT_ATTEMPTS = 4;

/**
 * One parsed lifecycle rule (lifecycleRules). `prefix` is the rule's single prefix ("" when it has none: the whole
 * bucket, or a tag/size-only filter); `conditional` is a tag or size condition narrowing it further.
 */
export interface LifecycleRule {
  enabled: boolean;
  prefix: string;
  conditional: boolean;
  /** An <Expiration> action (Days, Date or ExpiredObjectDeleteMarker): current versions or delete markers. */
  expiresCurrent: boolean;
  /** A <NoncurrentVersionExpiration> action. */
  expiresNoncurrent: boolean;
  /** Its NoncurrentDays when it is a decimal integer, else null. */
  noncurrentDays: number | null;
  /** Its NewerNoncurrentVersions is set: some noncurrent versions are kept indefinitely. */
  keepsNewerNoncurrent: boolean;
}

/**
 * The bucket's lifecycle rules through the hardened parser (review R4): "none" is no rules; an unreadable read or
 * any malformed document refuses `lifecycle_unreadable`. A rule needs exactly one Status (Enabled or Disabled) and at
 * most one prefix.
 */
export function lifecycleRules(read: LifecycleRead): LifecycleRule[] {
  if (read.status === "none") return [];
  if (read.status !== "rules") refuse("lifecycle_unreadable");
  // Review R4: the WHOLE document is parsed and consumed. One LifecycleConfiguration root; only the S3 lifecycle schema's
  // elements, each in its documented parent; matched open/close tags; text only in leaves; no attributes except the
  // root's xmlns; nothing after the root. Any other structure (a second root, an unknown or unclosed element) fails
  // closed as lifecycle_unreadable, never as "no rules".
  const doc = parseLifecycleXml((read as { xml: string }).xml);
  return doc.children.map((rule): LifecycleRule => {
    const status = rule.children.filter((c) => c.name === "Status");
    if (status.length !== 1 || (status[0]!.text !== "Enabled" && status[0]!.text !== "Disabled")) refuse("lifecycle_unreadable");
    const prefixes: string[] = [];
    let conditional = false;
    const collect = (n: XmlNode) => {
      for (const c of n.children) {
        if (c.name === "Prefix") prefixes.push(c.text);
        else if (c.name === "Tag" || c.name === "ObjectSizeGreaterThan" || c.name === "ObjectSizeLessThan") conditional = true;
        else collect(c);
      }
    };
    for (const c of rule.children) if (c.name === "Prefix") prefixes.push(c.text); else if (c.name === "Filter") collect(c);
    if (prefixes.length > 1) refuse("lifecycle_unreadable");
    const one = (name: string) => rule.children.filter((c) => c.name === name);
    const ncv = one("NoncurrentVersionExpiration");
    if (ncv.length > 1 || one("Expiration").length > 1) refuse("lifecycle_unreadable");
    const days = ncv[0]?.children.filter((c) => c.name === "NoncurrentDays") ?? [];
    if (days.length > 1) refuse("lifecycle_unreadable");
    return {
      enabled: status[0]!.text === "Enabled", prefix: prefixes[0] ?? "", conditional,
      expiresCurrent: one("Expiration").length === 1, expiresNoncurrent: ncv.length === 1,
      noncurrentDays: days.length === 1 && /^\d{1,5}$/.test(days[0]!.text) ? Number(days[0]!.text) : null,
      keepsNewerNoncurrent: (ncv[0]?.children ?? []).some((c) => c.name === "NewerNoncurrentVersions"),
    };
  });
}

/** Whether a rule can reach objects under `${keyRoot}/` (its prefix is empty, contains the root, or lies inside it). */
export function ruleTouchesKeyRoot(rule: Pick<LifecycleRule, "prefix">, keyRoot: string): boolean {
  const root = `${keyRoot}/`;
  return rule.prefix === "" || root.startsWith(rule.prefix) || rule.prefix.startsWith(root);
}

/**
 * Refuse a bucket lifecycle that could remove the sentinel (current-version Expiration), a noncurrent version
 * the eraser relies on being gone or kept (NoncurrentVersionExpiration), or a delete marker (ExpiredObjectDeleteMarker)
 * anywhere under the key root. An unreadable configuration refuses. Rules are matched conservatively: any rule
 * whose prefix filter is absent, empty, or overlaps `${keyRoot}/` counts; tag-only or size filters count too.
 * `exempt` (SESSION_ERASE_STAGES=scoped only) admits exactly the inbox lifecycle rules (inbox-lifecycle.ts
 * isExactInboxRule): noncurrent-only expiry on the two dot-prefixed inbox namespaces, which hold no session dir.
 */
export function assertNoExpiryUnderRoot(read: LifecycleRead, keyRoot: string, opts: { exempt?: (rule: LifecycleRule) => boolean } = {}): void {
  for (const rule of lifecycleRules(read)) {
    if (!rule.enabled || !(rule.expiresCurrent || rule.expiresNoncurrent)) continue;
    if (ruleTouchesKeyRoot(rule, keyRoot) && !opts.exempt?.(rule)) refuse("lifecycle_expires_key_root");
  }
}

interface XmlNode { name: string; children: XmlNode[]; text: string }

/** Element -> allowed children (an empty list: a text leaf). The documented S3 PutBucketLifecycleConfiguration schema. */
const LIFECYCLE_SCHEMA: Record<string, readonly string[]> = {
  LifecycleConfiguration: ["Rule"],
  Rule: ["ID", "Prefix", "Filter", "Status", "Expiration", "Transition", "NoncurrentVersionTransition",
    "NoncurrentVersionExpiration", "AbortIncompleteMultipartUpload"],
  Filter: ["Prefix", "Tag", "And", "ObjectSizeGreaterThan", "ObjectSizeLessThan"],
  And: ["Prefix", "Tag", "ObjectSizeGreaterThan", "ObjectSizeLessThan"],
  Tag: ["Key", "Value"],
  Expiration: ["Days", "Date", "ExpiredObjectDeleteMarker"],
  Transition: ["Days", "Date", "StorageClass"],
  NoncurrentVersionTransition: ["NoncurrentDays", "NewerNoncurrentVersions", "StorageClass"],
  NoncurrentVersionExpiration: ["NoncurrentDays", "NewerNoncurrentVersions"],
  AbortIncompleteMultipartUpload: ["DaysAfterInitiation"],
};
const LIFECYCLE_LEAVES = new Set(["ID", "Prefix", "Status", "Key", "Value", "ObjectSizeGreaterThan", "ObjectSizeLessThan",
  "Days", "Date", "ExpiredObjectDeleteMarker", "StorageClass", "NoncurrentDays", "NewerNoncurrentVersions", "DaysAfterInitiation"]);

function parseLifecycleXml(xml: string): XmlNode {
  let i = 0;
  const fail = (): never => refuse("lifecycle_unreadable");
  const ws = () => { while (i < xml.length && /\s/.test(xml[i]!)) i++; };
  ws();
  if (xml.startsWith("<?xml", i)) { const e = xml.indexOf("?>", i); if (e < 0 || /[<>]/.test(xml.slice(i + 5, e))) fail(); i = e + 2; ws(); }
  const element = (parent: string | null): XmlNode => {
    const open = /^<([A-Za-z][A-Za-z0-9]*)(\s+xmlns="[^"<>&]*")?\s*(\/?)>/.exec(xml.slice(i));
    if (!open) fail();
    const name = open![1]!, selfClosing = open![3] === "/";
    if (open![2] && parent !== null) fail(); // xmlns only on the root
    if (parent === null ? name !== "LifecycleConfiguration" : !(LIFECYCLE_SCHEMA[parent] ?? []).includes(name)) fail();
    i += open![0]!.length;
    const node: XmlNode = { name, children: [], text: "" };
    if (selfClosing) return node;
    if (LIFECYCLE_LEAVES.has(name)) {
      const close = xml.indexOf(`</${name}>`, i);
      if (close < 0) fail();
      const raw = xml.slice(i, close);
      if (/[<>]/.test(raw)) fail();
      node.text = decodeXmlText(raw);
      i = close + name.length + 3;
      return node;
    }
    for (;;) {
      ws();
      if (xml.startsWith(`</${name}>`, i)) { i += name.length + 3; return node; }
      if (xml[i] !== "<" || xml[i + 1] === "/" || xml[i + 1] === "!" || xml[i + 1] === "?") fail();
      node.children.push(element(name));
    }
  };
  const doc = element(null);
  ws();
  if (i !== xml.length) fail(); // a second root, trailing markup or text
  return doc;
}

/** XML character data: the five predefined entities and numeric references only; anything else fails closed. */
function decodeXmlText(text: string): string {
  return text.replace(/&(#x[0-9A-Fa-f]{1,6}|#[0-9]{1,7}|[A-Za-z]+);?/g, (whole, ref: string) => {
    if (!whole.endsWith(";")) refuse("lifecycle_unreadable");
    const named: Record<string, string> = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'" };
    if (ref.startsWith("#")) {
      const code = ref[1] === "x" ? parseInt(ref.slice(2), 16) : parseInt(ref.slice(1), 10);
      if (!Number.isInteger(code) || code < 1 || code > 0x10ffff) refuse("lifecycle_unreadable");
      return String.fromCodePoint(code);
    }
    if (!(ref in named)) refuse("lifecycle_unreadable");
    return named[ref]!;
  });
}

/**
 * The sentinel's validator must be one no writer could have read. AWS documents the ETag only for SSE-S3 / unencrypted
 * single-part PutObject (the MD5 of the body, which carries a fresh nonce per install). Refuse
 * `summary_sentinel_encryption_unsupported` unless the bucket default is none or AES256 (SSE-S3) and the writer sends no
 * request-level KMS key; an unreadable configuration refuses too.
 */
export function assertSentinelEncryption(read: { status: "none" } | { status: "algorithms"; algorithms: readonly string[] } | { status: "unreadable"; code: string },
  writerKms: boolean): void {
  if (writerKms) refuse("summary_sentinel_encryption_unsupported");
  if (read.status === "none") return;
  if (read.status !== "algorithms" || !read.algorithms.every((a) => a === "AES256")) refuse("summary_sentinel_encryption_unsupported");
}

export interface SessionEraseBytesResult {
  dryRun: boolean;
  /** Distinct transcript-dir keys deleted (dry run: found). */
  transcriptObjects: number;
  /** Distinct live pointer keys deleted (dry run: found). */
  pointerObjects: number;
  /** Distinct staged keys deleted (dry run: found). */
  stagedObjects: number;
  /**
   * Versions and delete markers deleted (dry run: found). A summary sentinel this eraser installed earlier (this run or
   * a previous one) and now replaces is not counted, so a rerun or sweep pass with no late write reports 0; see
   * `summarySentinelsReplaced`.
   */
  versionsDeleted: number;
  /** Staged versions kept because they are inside the redrive window. */
  stagedPendingVersions: number;
  /** Targets whose bounded runs ended before a full traversal. */
  incompleteTargets: number;
  /**
   * Live pointer targets left in place this run because another target was incomplete or had
   * staged versions still inside the redrive window (always 0 on a dry run).
   */
  deferredPointerTargets: number;
  /** True only when a fresh listing found nothing left under every target (always false on a dry run). */
  verified: boolean;
  /** With summary sentinels: the sentinel keys pinned this run, and directories whose fence did not settle. */
  summarySentinels?: number;
  /** With summary sentinels: earlier sentinel versions purged when this run installed fresh ones (not in versionsDeleted). */
  summarySentinelsReplaced?: number;
  unsettledSentinelDirs?: number;
}

export class SessionEraseRefused extends Error {
  constructor(readonly code: string) {
    super(`session_erase_${code}`);
  }
}
const refuse = (code: string): never => {
  throw new SessionEraseRefused(code);
};

type TargetKind = "transcript" | "pointer" | "staged";
export interface EraseTarget {
  kind: TargetKind;
  /** Listing prefix (ends in `/`). */
  prefix: string;
  /** Exact-key mode: only this key under `prefix`. */
  exactKey?: string;
  /** Internally constructed scope filter; never accepted from an operator request. */
  match?: RegExp;
}

const escapePattern = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
const matchesTarget = (t: EraseTarget, k: string) => k.startsWith(t.prefix)
  && (t.exactKey !== undefined ? k === t.exactKey : k.length > t.prefix.length && (!t.match || t.match.test(k)));

/**
 * Find every date and machine, including objects whose pointer was never indexed.
 * A scope scan selects only exact layout segments. It also covers publication generations;
 * unrelated sessions in the same listing are never destructive authority.
 * The caller must first fence uploads and drain its write obligations.
 */
export function planDiscoveryTargets(key: SessionEraseKey, opts: Pick<SessionEraseBytesOptions, "keyRoot">): EraseTarget[] {
  if (!KEY_ROOT.test(opts.keyRoot)) refuse("key_root_invalid");
  for (const id of [key.orgId, key.workspaceId, key.source, key.sessionId]) {
    // The legacy layout encoder is lossy. Refuse ambiguous ids instead of deleting a neighbour's bytes.
    if (typeof id !== "string" || !SEGMENT.test(id) || id.startsWith(".") || layoutComponent(id) !== id)
      refuse("discovery_key_ambiguous");
  }
  const org = `${opts.keyRoot}/${key.orgId}`;
  const ws = escapePattern(key.workspaceId), h = escapePattern(key.source), s = escapePattern(key.sessionId);
  const machine = "[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}";
  const transcript = `v1/ws=${ws}/m=${machine}/h=${h}/d=\\d{4}/\\d{2}/\\d{2}/s=${s}/.+`;
  return [
    { kind: "transcript", prefix: `${org}/v1/ws=${key.workspaceId}/`, match: new RegExp(`^${escapePattern(org)}/${transcript}$`) },
    { kind: "transcript", prefix: `${org}/upload-generations/`, match: new RegExp(`^${escapePattern(org)}/upload-generations/g=[0-9a-f-]{36}/${transcript}$`) },
    { kind: "pointer", prefix: `${org}/live-sessions/v1/ws=${key.workspaceId}/`, match: new RegExp(`^${escapePattern(org)}/live-sessions/v1/ws=${ws}/m=${machine}/h=${h}/s=${s}\\.json$`) },
    ...capturePolicyTargets(opts.keyRoot, key),
  ];
}

const KEY_ROOT = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
const SEGMENT = /^[A-Za-z0-9._-]{1,128}$/;
const DATE = /^(\d{4})-(\d{2})-(\d{2})$/;
const STAGED_FILE = /^b=[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{32}\.staged\.ndjson\.zst$/;
const S3_PROVIDERS = new Set(["s3", "r2"]);

function physical(value: unknown): string {
  if (typeof value !== "string" || !SEGMENT.test(value) || value.startsWith(".")) return refuse("location_invalid");
  return value as string;
}
function nonEmpty(value: unknown, code: string): string {
  if (typeof value !== "string" || !value || value.length > 1024) return refuse(code);
  return value as string;
}
function validDate(raw: string): [string, string, string] {
  const m = DATE.exec(raw);
  if (!m) return refuse("date_invalid");
  const [, y, mo, d] = m as unknown as [string, string, string, string];
  const t = new Date(`${y}-${mo}-${d}T00:00:00Z`);
  if (Number.isNaN(t.getTime()) || t.toISOString().slice(0, 10) !== raw) refuse("date_invalid");
  return [y, mo, d];
}

/**
 * The exact set of prefixes / keys this request may delete. Pure: refuses (SessionEraseRefused,
 * code only) any malformed id, a location that is not this key's session, a manifest key that
 * is not this location's session dir, a non-S3 or other-bucket row, and any staged key that is
 * not a `live-batches` staged object of one of the request's machines.
 */
export function planTargets(req: SessionEraseBytesRequest, opts: Pick<SessionEraseBytesOptions, "keyRoot" | "bucket" | "provider">): EraseTarget[] {
  if (!KEY_ROOT.test(opts.keyRoot)) refuse("key_root_invalid");
  const { key } = req;
  if (!key || typeof key.orgId !== "string" || !SEGMENT.test(key.orgId) || key.orgId.startsWith(".")) refuse("org_invalid");
  const ws = layoutComponent(nonEmpty(key.workspaceId, "key_invalid"));
  const harness = layoutComponent(nonEmpty(key.source, "key_invalid"));
  const sid = layoutComponent(nonEmpty(key.sessionId, "key_invalid"));
  if (!Array.isArray(req.locations) || req.locations.length < 1 || req.locations.length > MAX_LOCATIONS) refuse("locations_invalid");
  const staged = req.stagedKeys ?? [];
  if (!Array.isArray(staged) || staged.length > MAX_STAGED_KEYS) refuse("staged_invalid");
  const org = `${opts.keyRoot}/${key.orgId}`;

  const targets = new Map<string, EraseTarget>();
  const add = (t: EraseTarget) => targets.set(JSON.stringify([t.prefix, t.exactKey ?? null]), t);
  const stagedDirs = new Set<string>();
  for (const loc of req.locations) {
    if (!loc || typeof loc !== "object") refuse("location_invalid");
    const lws = physical(loc.workspaceId), m = physical(loc.machineId), h = physical(loc.harness), s = physical(loc.sessionId);
    // A row of another session (or another workspace / source) is never erased under this key.
    if (lws !== ws || h !== harness || s !== sid) refuse("location_not_this_session");
    if (opts.provider === "azure") {
      // New path, nothing to stay compatible with: the row must name this store. A row without its provider or
      // bucket (an operator-built request) could hold bytes elsewhere, so it is refused, never reported erased.
      if (loc.storageProvider !== "azure") refuse("store_not_azure");
      if (loc.bucket !== opts.bucket) refuse("bucket_mismatch");
    } else {
      if (loc.storageProvider != null && !S3_PROVIDERS.has(loc.storageProvider)) refuse("store_not_versioned_s3");
      if (loc.bucket != null && loc.bucket !== opts.bucket) refuse("bucket_mismatch");
    }
    const machineBase = `${org}/v1/ws=${lws}/m=${m}/h=${h}/`;
    const dates = new Set<string>();
    if (loc.dates !== undefined) {
      if (!Array.isArray(loc.dates) || loc.dates.length > MAX_DATES) refuse("date_invalid");
      for (const d of loc.dates) dates.add(validDate(String(d)).join("/"));
    }
    if (loc.manifestKey != null) {
      const mk = String(loc.manifestKey);
      if (isPublicationGenerationManifest(mk, org, lws, m, h, s)) refuse("location_publication_generation");
      if (!mk.startsWith(machineBase)) refuse("manifest_key_mismatch");
      const m2 = /^d=(\d{4})\/(\d{2})\/(\d{2})\/s=([^/]+)\/manifest\.json$/.exec(mk.slice(machineBase.length));
      if (!m2 || m2[4] !== s) refuse("manifest_key_mismatch");
      dates.add(validDate(`${m2![1]}-${m2![2]}-${m2![3]}`).join("/"));
    }
    if (!dates.size) refuse("date_required");
    for (const d of dates) add({ kind: "transcript", prefix: `${machineBase}d=${d}/s=${s}/` });
    const pointerDir = `${org}/live-sessions/v1/ws=${lws}/m=${m}/h=${h}/`;
    add({ kind: "pointer", prefix: pointerDir, exactKey: `${pointerDir}s=${s}.json` });
    if (m.startsWith("srv_")) stagedDirs.add(`${org}/live-batches/v1/ws=${lws}/m=${m}/`);
  }
  for (const raw of staged) {
    if (typeof raw !== "string") refuse("staged_invalid");
    if (raw.startsWith(`${org}/buffered-batches/`)) refuse("staged_buffered_owned_by_gc");
    const dir = raw.slice(0, raw.lastIndexOf("/") + 1);
    if (!stagedDirs.has(dir) || !STAGED_FILE.test(raw.slice(dir.length))) refuse("staged_outside_session");
    add({ kind: "staged", prefix: dir, exactKey: raw });
  }
  for (const t of capturePolicyTargets(opts.keyRoot, key)) add(t);
  const list = [...targets.values()];
  // A pattern target (the capture policy directories) admits only its own session's keys, not the bare prefix.
  for (const t of list) assertAllowed(list, t.exactKey ? [t.exactKey] : t.match ? [] : [t.prefix + "x"]);
  return list;
}

/**
 * The session's "new sessions only" verdicts and held records (session-ingest/capture-policy-layout.ts), every user's:
 * held records are this session's bytes awaiting a verdict, so an erase removes them with the rest. Keyed by a hash of
 * the canonical (source, session id) under each user's directory, so the pattern matches exactly this session.
 */
function capturePolicyTargets(keyRoot: string, key: Pick<SessionEraseKey, "orgId" | "workspaceId" | "source" | "sessionId">): EraseTarget[] {
  return capturePolicySessionPatterns(keyRoot, key.orgId, key.workspaceId, key.source, key.sessionId).map(({ prefix, match }) => ({ kind: "transcript" as const, prefix, match }));
}

/**
 * True when `mk` is this location's session manifest under the upload-generation layout
 * (`{org}/upload-generations/g=<uuid>/v1/ws=…/m=…/h=…/d=…/s=<sid>/publications/<uuid>/manifest.json`).
 * Those bytes are a publication generation, a separate erase step: the row is refused with a
 * distinct code so lane D can track it as not erased (a row of another session stays
 * `manifest_key_mismatch`).
 */
function isPublicationGenerationManifest(mk: string, org: string, ws: string, m: string, h: string, s: string): boolean {
  const marker = `${org}/upload-generations/g=`;
  if (!mk.startsWith(marker)) return false;
  const end = mk.indexOf("/", marker.length);
  if (end < 0 || parseUploadGenerationPrefix(mk.slice(0, end))?.base !== org) return false;
  const rest = mk.slice(end + 1);
  const at = /^v1\/ws=([^/]+)\/m=([^/]+)\/h=([^/]+)\/d=\d{4}\/\d{2}\/\d{2}\/s=([^/]+)\/publications\/[^/]+\/manifest\.json$/.exec(rest);
  return !!at && at[1] === ws && at[2] === m && at[3] === h && at[4] === s;
}

/**
 * The eraser's own guard (in addition to the primitive's per-page prefix check): every key
 * must lie inside a transcript dir of the plan or BE one of the plan's exact keys. Throws
 * `session_erase_key_outside_allowed_prefixes` (no key in the message).
 */
export function assertAllowed(targets: readonly EraseTarget[], keys: readonly string[]): void {
  for (const k of keys) {
    const ok = typeof k === "string" && !k.split("/").some((x) => x === "." || x === "..")
      && targets.some((t) => matchesTarget(t, k));
    if (!ok) refuse("key_outside_allowed_prefixes");
  }
}

function scopeOf(key: SessionEraseKey, t: EraseTarget): string {
  return "session_erase_bytes:" + createHash("sha256").update(JSON.stringify([key.orgId, key.workspaceId, key.source, key.sessionId, t.prefix, t.exactKey ?? null])).digest("hex");
}

/**
 * Runs `fn` over `items`, at most `width` at once. The first failure sets a shared `stopped`
 * flag: no lane takes another item, `fn` can poll `stopped()` between its own steps, and the
 * pool waits for every lane to settle before rethrowing that first error (so no lane keeps
 * deleting after the call has failed).
 */
async function pool<T>(items: readonly T[], width: number, fn: (item: T, stopped: () => boolean) => Promise<void>): Promise<void> {
  let next = 0, stopped = false;
  let first: { error: unknown } | undefined;
  const isStopped = () => stopped;
  const lanes = Array.from({ length: Math.min(width, items.length) }, async () => {
    while (!stopped && next < items.length) {
      try {
        await fn(items[next++]!, isStopped);
      } catch (error) {
        if (!first) first = { error };
        stopped = true;
      }
    }
  });
  await Promise.allSettled(lanes);
  if (first) throw first.error;
}

/** Erase (or, dry run, count) one session's bytes, then verify by listing again. */
export async function eraseSessionBytes(eraser: PagedEraser, req: SessionEraseBytesRequest, opts: SessionEraseBytesOptions): Promise<SessionEraseBytesResult> {
  const targets = planTargets(req, opts);
  return executeTargets(eraser, req.key, targets, opts);
}

/** One (workspace, machine, source, session)'s canonical bytes: physical layout segments, as the writer derives them. */
export interface MachineSessionKey {
  orgId: string;
  /** The PHYSICAL workspace segment (`layoutComponent(workspaceId)`, as it appears in `ws=`). */
  workspaceSegment: string;
  /** The writer's machine id (`srv_` + 32 hex: writer.ts liveMachineId). */
  machineId: string;
  /** Canonical (pre-layout) source and session ids; mapped with `layoutComponent` exactly as the writer does. */
  source: string;
  sessionId: string;
}

/**
 * The targets of ONE machine's copy of a session (the S3 ledger's re-arm sweep, ledger-s3.ts): the transcript dir under
 * every date and the live pointer, exactly where writer.ts writeGroup puts them. Unlike planDiscoveryTargets it is
 * fixed to one machine (one user's origin), so another user's session with the same id is never in scope. Ids map
 * through `layoutComponent` like planTargets: two raw ids sharing a physical dir share its erasure.
 */
export function planMachineSessionTargets(key: MachineSessionKey, opts: Pick<SessionEraseBytesOptions, "keyRoot">): EraseTarget[] {
  if (!KEY_ROOT.test(opts.keyRoot)) refuse("key_root_invalid");
  if (!key || typeof key.orgId !== "string" || !SEGMENT.test(key.orgId) || key.orgId.startsWith(".")) refuse("org_invalid");
  const ws = physical(key.workspaceSegment);
  if (typeof key.machineId !== "string" || !/^srv_[0-9a-f]{32}$/.test(key.machineId)) refuse("location_invalid");
  const h = layoutComponent(nonEmpty(key.source, "key_invalid")), s = layoutComponent(nonEmpty(key.sessionId, "key_invalid"));
  const org = `${opts.keyRoot}/${key.orgId}`;
  const base = `${org}/v1/ws=${ws}/m=${key.machineId}/h=${h}/`;
  const pointerDir = `${org}/live-sessions/v1/ws=${ws}/m=${key.machineId}/h=${h}/`;
  const list: EraseTarget[] = [
    { kind: "transcript", prefix: base, match: new RegExp(`^${escapePattern(base)}d=\\d{4}/\\d{2}/\\d{2}/s=${escapePattern(s)}/.+$`) },
    { kind: "pointer", prefix: pointerDir, exactKey: `${pointerDir}s=${s}.json` },
  ];
  for (const t of list) assertAllowed(list, t.exactKey ? [t.exactKey] : []);
  return list;
}

/** Erase (or, dry run, count) one machine's copy of a session through the same executor as every other path. */
export async function eraseMachineSessionBytes(eraser: PagedEraser, key: MachineSessionKey, opts: SessionEraseBytesOptions): Promise<SessionEraseBytesResult> {
  const targets = planMachineSessionTargets(key, opts);
  return executeTargets(eraser, { orgId: key.orgId, workspaceId: key.workspaceSegment, source: key.source, sessionId: key.sessionId }, targets,
    { ...opts, log: opts.log ?? (() => {}) });
}

/** Automatic self-host path: no supplied locations, staged keys or user-built prefixes. */
export async function eraseDiscoveredSessionBytes(eraser: PagedEraser, key: SessionEraseKey, opts: SessionEraseBytesOptions): Promise<SessionEraseBytesResult> {
  return executeTargets(eraser, key, planDiscoveryTargets(key, opts), opts);
}

async function executeTargets(eraser: PagedEraser, key: SessionEraseKey, targets: EraseTarget[], opts: SessionEraseBytesOptions): Promise<SessionEraseBytesResult> {
  const dryRun = opts.dryRun === true;
  const width = opts.concurrency ?? DEFAULT_CONCURRENCY;
  const maxRuns = opts.maxRunsPerTarget ?? DEFAULT_MAX_RUNS_PER_TARGET;
  const minAge = opts.stagedMinAgeMs ?? STAGED_MIN_AGE_MS;
  if (!Number.isInteger(width) || width < 1 || width > MAX_CONCURRENCY) refuse("concurrency_invalid");
  if (!Number.isInteger(maxRuns) || maxRuns < 1 || maxRuns > 1000) refuse("budget_invalid");
  if (!Number.isFinite(minAge) || minAge < 0) refuse("staged_min_age_invalid");
  const now = opts.now ?? Date.now;
  const authorize = opts.authorize ?? (async () => {});
  const log = opts.log ?? ((line) => console.log(JSON.stringify(line)));
  const keys: Record<TargetKind, Set<string>> = { transcript: new Set(), pointer: new Set(), staged: new Set() };
  // Dry run: a page boundary inside one key relists that key's versions, so count each once.
  const seen = new Set<string>();
  let versions = 0, stagedPending = 0, incomplete = 0, stagedKept = false;
  const cutoff = now() - minAge;
  const stagedOld = (v: ListedVersion) => v.lastModified !== undefined && v.lastModified < cutoff;
  const before = opts.modifiedBefore;
  if (before !== undefined && !Number.isFinite(before)) refuse("modified_before_invalid");
  // Successors (written after the caller's authority read) are never erased; they keep `verified` false.
  const settled = (v: ListedVersion) => before === undefined || (v.lastModified !== undefined && v.lastModified < before);

  // Summary sentinels: key -> the version id installed this run. Those exact versions are never deleted and are the
  // only versions verification accepts (each must still be current).
  const pinned = new Map<string, string>();
  const isPinned = (v: ListedVersion) => !v.deleteMarker && pinned.get(v.key) === v.versionId;
  let unsettledDirs = 0, sentinelsReplaced = 0;
  const sentinels = dryRun ? undefined : opts.summarySentinels;
  if (sentinels) {
    await sentinels.preflight?.(opts.requestGate);
    const gateCtx = opts.requestGate ? { requestGate: opts.requestGate } : {};
    const dirs = await sessionDirs(eraser, key, targets, { authorize, now, maxRuns, ...gateCtx }, opts.knownSessionDirs ?? []);
    // ONE directory at a time (review R2): each directory's fence holds a dedicated lock transaction, and the
    // authorize/lease RPCs inside it need another pool connection; `width` concurrent lock transactions could take
    // every connection and starve authorization.
    await pool(dirs, 1, async (dir) => {
      if (!await fenceSummaryDir(eraser, sentinels, targets, dir, pinned, { authorize, now, maxRuns, settled, ...gateCtx, scope: (suffix) => `${scopeOf(key, { kind: "transcript", prefix: dir })}:${suffix}`,
        deleted: (n, keysDeleted, replaced) => { versions += n; sentinelsReplaced += replaced; for (const k of keysDeleted) keys.transcript.add(k); } })) unsettledDirs++;
    });
  }

  const run = async (t: EraseTarget, stopped: () => boolean) => {
    const keep = t.kind === "staged"
      ? (v: ListedVersion) => {
          if (stagedOld(v) && settled(v)) return true;
          if (t.exactKey === undefined || v.key === t.exactKey) stagedKept = true;
          return false;
        }
      : settled;
    const select = dryRun
      ? (v: ListedVersion) => {
          if (!matchesTarget(t, v.key)) return false;
          assertAllowed(targets, [v.key]);
          const id = JSON.stringify([v.key, v.versionId]);
          if ((t.exactKey === undefined || v.key === t.exactKey) && !seen.has(id)) {
            seen.add(id);
            if (keep(v)) { versions++; keys[t.kind].add(v.key); } else if (t.kind === "staged") stagedPending++;
          }
          return false;
        }
      : (v: ListedVersion) => matchesTarget(t, v.key) && keep(v) && !isPinned(v);
    let checkpoint: EraseCheckpoint | null = null;
    for (let r = 0; r < maxRuns; r++) {
      if (stopped()) return; // a sibling lane failed: the pool rethrows its error
      const res = await eraser.eraseStep(t.prefix, {
        scope: scopeOf(key, t), checkpoint, select, authorize, now, ...(opts.requestGate ? { requestGate: opts.requestGate } : {}),
        ...(t.exactKey !== undefined ? { exactKey: t.exactKey } : {}),
        beforeDelete: async (doomed) => {
          assertAllowed(targets, doomed.map((v) => v.key));
          for (const v of doomed) keys[t.kind].add(v.key);
        },
      });
      if (!dryRun) versions += res.deleted;
      if (res.status === "traversed") return;
      checkpoint = res.checkpoint;
    }
    incomplete++;
  };

  // Staged batches and transcript dirs first; the live pointer last. Keeping the pointer does
  // not stop a writer re-creating bytes (a writer that finds it writes into the `d=` dir it
  // names), but it means any such re-creation lands in a PLANNED dir that verify catches,
  // instead of a fresh pointer and a new `d=` dir outside the plan.
  // A pointer is only erased once every other target was fully traversed and no staged
  // version is still pending inside the redrive window (as the cloud eraser erases it only
  // after the session dir); otherwise it stays for the rerun.
  const pointers = targets.filter((t) => t.kind === "pointer");
  await pool(targets.filter((t) => t.kind !== "pointer"), width, run);
  const deferPointers = !dryRun && (incomplete > 0 || stagedKept || unsettledDirs > 0);
  if (!deferPointers) await pool(pointers, width, run);
  const deferredPointers = deferPointers ? pointers.length : 0;

  let remaining = 0, pendingBudget = 0;
  // Every pinned sentinel must be seen, current and not a marker, by the fresh verification listing.
  const sentinelSeen = new Set<string>();
  const accept = (v: ListedVersion) => {
    if (!isPinned(v)) return false;
    if (v.latest) sentinelSeen.add(v.key);
    return true;
  };
  if (!dryRun) {
    await pool(targets, width, async (t) => {
      if (t.match || (pinned.size > 0 && t.kind === "transcript")) {
        // A workspace may exceed verifyErased's single-invocation budget. Compose the same strict
        // paged primitive into a fresh, read-only full pass; never infer zero from a partial listing.
        let checkpoint: EraseCheckpoint | null = null;
        let found = 0;
        for (let r = 0; r < maxRuns; r++) {
          const proof = await eraser.eraseStep(t.prefix, {
            scope: `${scopeOf(key, t)}:verify`, checkpoint, authorize, now, ...(opts.requestGate ? { requestGate: opts.requestGate } : {}),
            select: (v) => { if (matchesTarget(t, v.key) && !accept(v)) found++; return false; },
          });
          if (found > 0 && !pinned.size) { remaining += found; return; }
          if (proof.status === "traversed") { remaining += found; return; }
          checkpoint = proof.checkpoint;
        }
        remaining += found;
        pendingBudget++;
        return;
      }
      const proof = await eraser.verifyErased(t.prefix, { authorize, now, ...(t.exactKey !== undefined ? { exactKey: t.exactKey } : {}),
        ...(opts.requestGate ? { requestGate: opts.requestGate } : {}) });
      if (proof.status === "pending") {
        if (proof.reason === "budget") pendingBudget++;
        remaining += proof.remaining;
        if (t.kind === "staged") stagedPending += proof.remaining;
      }
    });
  }
  if (!dryRun) for (const k of pinned.keys()) if (!sentinelSeen.has(k)) remaining++;
  const result: SessionEraseBytesResult = {
    dryRun,
    transcriptObjects: keys.transcript.size,
    pointerObjects: keys.pointer.size,
    stagedObjects: keys.staged.size,
    versionsDeleted: versions,
    stagedPendingVersions: stagedPending,
    incompleteTargets: incomplete,
    deferredPointerTargets: deferredPointers,
    verified: !dryRun && remaining === 0 && pendingBudget === 0 && incomplete === 0 && deferredPointers === 0 && unsettledDirs === 0,
    ...(sentinels ? { summarySentinels: pinned.size, unsettledSentinelDirs: unsettledDirs, summarySentinelsReplaced: sentinelsReplaced } : {}),
  };
  log({
    event: "session_erase_bytes", dry_run: dryRun, targets: targets.length, transcript_objects: result.transcriptObjects,
    pointer_objects: result.pointerObjects, staged_objects: result.stagedObjects, versions: result.versionsDeleted,
    staged_pending_versions: stagedPending, incomplete_targets: incomplete,
    deferred_pointer_targets: deferredPointers, remaining_versions: remaining,
    verify_budget_exhausted: pendingBudget, verified: result.verified,
    ...(sentinels ? { summary_sentinels: pinned.size, unsettled_sentinel_dirs: unsettledDirs, summary_sentinels_replaced: sentinelsReplaced } : {}),
  });
  return result;
}

// ------------------------------------------------------------------ summary sentinels (rev 6)

interface SentinelCtx {
  authorize: () => Promise<void>;
  requestGate?: BeforeFetch;
  now: () => number;
  maxRuns: number;
}

/** A read-only, strict, complete traversal of `prefix` (optionally one exact key); null when the budget ran out. */
async function listAll(eraser: PagedEraser, prefix: string, scope: string, ctx: SentinelCtx, exactKey?: string): Promise<ListedVersion[] | null> {
  const out: ListedVersion[] = [];
  let checkpoint: EraseCheckpoint | null = null;
  for (let r = 0; r < ctx.maxRuns; r++) {
    const res = await eraser.eraseStep(prefix, {
      scope, checkpoint, authorize: ctx.authorize, now: ctx.now, ...(exactKey !== undefined ? { exactKey } : {}),
      ...(ctx.requestGate ? { requestGate: ctx.requestGate } : {}),
      select: (v) => { if (exactKey === undefined || v.key === exactKey) out.push(v); return false; },
    });
    if (res.status === "traversed") {
      // A page boundary inside one key can relist it: keep each version once.
      const seen = new Set<string>();
      return out.filter((v) => { const id = JSON.stringify([v.key, v.versionId]); if (seen.has(id)) return false; seen.add(id); return true; });
    }
    checkpoint = res.checkpoint;
  }
  return null;
}

/**
 * The physical session directories the plan covers (each ends `/s=<sid>/`): a planned exact dir as is; for discovery
 * targets, the dir of every matched key (a read-only pass). A dir is discoverable as long as any version is in it,
 * and a fenced dir keeps its sentinels, so a rerun after an interruption finds it again.
 */
async function sessionDirs(eraser: PagedEraser, key: SessionEraseKey, targets: readonly EraseTarget[], ctx: SentinelCtx,
  known: readonly string[]): Promise<string[]> {
  const s = escapePattern(layoutComponent(key.sessionId));
  const dirOf = new RegExp(`^(.*?/v1/ws=[^/]+/m=[^/]+/h=[^/]+/d=\\d{4}/\\d{2}/\\d{2}/s=${s}/)`);
  const isDir = (d: string) => dirOf.exec(d)?.[1] === d;
  const dirs = new Set<string>();
  // Dirs a listing proved non-empty in this pass.
  const evidenced = new Set<string>();
  for (const t of targets) {
    if (t.kind !== "transcript") continue;
    if (!t.match) { if (isDir(t.prefix)) dirs.add(t.prefix); continue; }
    const listed = await listAll(eraser, t.prefix, `${scopeOf(key, t)}:sentinel-dirs`, ctx);
    if (!listed) refuse("sentinel_discovery_incomplete");
    for (const v of listed!) {
      if (!matchesTarget(t, v.key)) continue;
      const d = dirOf.exec(v.key)?.[1];
      if (d) { dirs.add(d); evidenced.add(d); }
    }
  }
  if (!Array.isArray(known) || known.length > MAX_LOCATIONS * MAX_DATES) refuse("known_dirs_invalid");
  for (const d of known) {
    if (typeof d !== "string" || !isDir(d) || d.split("/").some((x) => x === "." || x === "..")) refuse("known_dirs_invalid");
    // Must lie inside this plan (same org, workspace, source and session); never a neighbour's dir.
    assertAllowed(targets, summarySentinelKeys(d));
    if (!evidenced.has(d)) {
      const listed = await listAll(eraser, d, `sentinel-known:${createHash("sha256").update(d).digest("hex")}`, ctx);
      if (!listed) refuse("sentinel_discovery_incomplete");
      // No version at all: no sentinel, no manifest, nothing. A writer may still target it; nothing here can fence it.
      if (!listed!.some((v) => v.key.startsWith(d))) refuse("summary_target_evidence_missing");
    }
    dirs.add(d);
  }
  return [...dirs].sort();
}

/**
 * Fence one session directory (design rev 6, eraser ordering):
 *  1. take Bob's summary locks for both summary keys (EXCLUSIVE, C order) on one dedicated transaction; any handler
 *     inside its HEAD/PUT loop holds that lock, so this waits for it to finish;
 *  2. install a fresh sentinel at each key: `If-None-Match: *` when no current object, else `If-Match` on the listed
 *     current ETag (whatever it is: a summary, an older sentinel, a late write). A 409/412 re-lists and decides again;
 *     any other failure throws (an ambiguous outcome is never proof);
 *  3. purge every other version and delete marker in the dir by exact version id (never the pinned sentinel);
 *  4. re-enumerate: done only when nothing but the two pinned sentinels remains and both are current;
 *  5. release the locks.
 * Returns false when the bounded rounds did not settle (the run stays unverified and is retried).
 */
async function fenceSummaryDir(eraser: PagedEraser, port: SummarySentinelPort, targets: readonly EraseTarget[], dir: string,
  pinned: Map<string, string>, ctx: SentinelCtx & { scope: (suffix: string) => string;
    /** `n` purged versions that are not earlier sentinels (late or pre-erase objects), their keys, and `replaced` earlier sentinels. */
    deleted: (n: number, keys: readonly string[], replaced: number) => void;
    /** The caller's successor cutoff: an unsettled version is never erased (it keeps the dir, and the run, unsettled). */
    settled: (v: ListedVersion) => boolean }): Promise<boolean> {
  const sentinelKeys = summarySentinelKeys(dir);
  assertAllowed(targets, sentinelKeys);
  // Every sentinel version this run installed here (a later round replaces an earlier round's).
  const installed = new Set<string>();
  // An earlier sentinel being replaced is not a late object: a version this run installed, or a version at a sentinel key
  // with exactly the sentinel's constant size. Size is used ONLY for this count (operational, never proof): verification
  // still accepts nothing but the pinned version ids. A version without a listed size is counted (conservative).
  const earlierSentinel = (v: ListedVersion) => !v.deleteMarker && sentinelKeys.includes(v.key)
    && (installed.has(JSON.stringify([v.key, v.versionId])) || v.size === SUMMARY_SENTINEL_SIZE);
  return port.summaryLocks(sentinelKeys, async () => {
    for (let round = 0; round < SENTINEL_ROUNDS; round++) {
      await ctx.authorize();
      for (const k of sentinelKeys) {
        const id = await installSentinel(eraser, port.store, dir, k, ctx);
        pinned.set(k, id);
        installed.add(JSON.stringify([k, id]));
      }
      const isKept = (v: ListedVersion) => !v.deleteMarker && pinned.get(v.key) === v.versionId;
      let checkpoint: EraseCheckpoint | null = null, traversed = false;
      for (let r = 0; r < ctx.maxRuns && !traversed; r++) {
        const res = await eraser.eraseStep(dir, {
          scope: ctx.scope(`sentinel-purge:${round}`), checkpoint, authorize: ctx.authorize, now: ctx.now,
          ...(ctx.requestGate ? { requestGate: ctx.requestGate } : {}),
          select: (v) => v.key.startsWith(dir) && !isKept(v) && ctx.settled(v),
          beforeDelete: async (doomed) => {
            assertAllowed(targets, doomed.map((v) => v.key));
            if (doomed.some(isKept)) refuse("sentinel_delete_refused");
            const late = doomed.filter((v) => !earlierSentinel(v));
            ctx.deleted(late.length, [...new Set(late.map((v) => v.key))], doomed.length - late.length);
          },
        });
        if (res.status === "traversed") traversed = true; else checkpoint = res.checkpoint;
      }
      if (!traversed) continue;
      const left = await listAll(eraser, dir, ctx.scope(`sentinel-check:${round}`), ctx);
      if (!left) continue;
      const stray = left.filter((v) => !isKept(v));
      const current = sentinelKeys.every((k) => left.some((v) => v.key === k && v.latest && isKept(v)));
      if (!stray.length && current) return true;
      // A successor the cutoff keeps cannot be purged by another round: stop, unsettled.
      if (stray.some((v) => !ctx.settled(v))) return false;
    }
    return false;
  });
}

/** Install a fresh sentinel at `key`; returns its version id. */
async function installSentinel(eraser: PagedEraser, store: ConditionalPutter, dir: string, key: string, ctx: SentinelCtx): Promise<string> {
  for (let attempt = 0; attempt < SENTINEL_PUT_ATTEMPTS; attempt++) {
    const versions = await listAll(eraser, dir, `sentinel-key:${createHash("sha256").update(key).digest("hex")}`, ctx, key);
    if (!versions) refuse("sentinel_listing_incomplete");
    const latest = versions!.filter((v) => v.key === key && v.latest);
    if (latest.length > 1) refuse("sentinel_listing_inconsistent");
    const cur = latest[0];
    let condition: { ifNoneMatch: true } | { ifMatch: string };
    if (!cur || cur.deleteMarker) condition = { ifNoneMatch: true };
    else if (cur.etag) condition = { ifMatch: cur.etag };
    else refuse("sentinel_current_without_etag");
    await ctx.authorize();
    const put = await store.putObjectConditional(key, newSummarySentinelBody(), {
      condition: condition!, contentType: SUMMARY_SENTINEL_CONTENT_TYPE, metadata: { [SUMMARY_SENTINEL_META]: SUMMARY_SENTINEL_META_VALUE },
      ...(ctx.requestGate ? { beforeFetch: ctx.requestGate } : {}),
    });
    if (put.status === "written") return put.versionId;
    // 409/412: the key changed between the listing and the put. Never proof of anything: list and decide again.
  }
  return refuse("sentinel_contended");
}
