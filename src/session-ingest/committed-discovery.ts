/** Producer hints only. Neither presence nor an object version authorizes consumption. */
import { createHash } from "node:crypto";
import { layoutComponent } from "../shared/layout-component.ts";
import type { ObjectVersion } from "../shared/vendor.ts";
import type { LedgerTenant } from "./ledger.ts";
import { MAX_DELIVERY_RECORDS } from "./vendor/delivery/delivery-contracts.ts";

export const DISCOVERY_MAX_MANIFESTS = 64;
export const validDiscoveryOrdinals = (v: unknown): v is number[] => Array.isArray(v) && v.length <= MAX_DELIVERY_RECORDS
  && v.every((n, i) => Number.isSafeInteger(n) && n >= 0 && n < MAX_DELIVERY_RECORDS && (i === 0 || v[i - 1] < n));
export const DISCOVERY_MAX_BYTES = 128 * 1024;
export interface DiscoveryManifest { key: string; version: ObjectVersion; revision: number }
/** Operator-supplied canonical identity; the ledger may live in a different bucket. */
export interface DiscoveryCanonical { provider: "s3" | "gcs" | "azure" | "fs"; bucket: string; keyRoot: string }
export interface CommittedDiscovery {
  v: 1;
  tenant: LedgerTenant;
  originId: string;
  batchId: string;
  batchDigest: string;
  batchKey: string;
  claimToken: string;
  fenceInstance: string | null;
  fenceVersion: number;
  resets: number;
  epochs: Record<string, number>;
  canonical: DiscoveryCanonical;
  manifests: DiscoveryManifest[];
  /** Ordinals already stale at the original claim, not revisions merged by this attempt. */
  excludedRecordOrdinals: number[];
  /** Decode-only compatibility with the unreleased 17-field prototype. New writers omit it. */
  writtenRecordOrdinals?: number[];
  discoveredAtMs: number;
  /** Uploaded event timestamps are not authenticated session creation provenance. */
  creation: { kind: "unknown" };
}
export interface DiscoveryIntent { digest: string; key: string; candidate: CommittedDiscovery }
export const discoveryPrefix = (keyRoot: string) => `${keyRoot}/.ledger/committed-discovery/v1`;
export const discoveryDigest = (candidate: CommittedDiscovery) => createHash("sha256").update(JSON.stringify(candidate)).digest("hex");
/** Time is server discovery time, never source-session creation time. A minute is MUTABLE, not sealed by a cursor. */
export function discoveryKey(keyRoot: string, candidate: CommittedDiscovery): string {
  const minute = new Date(candidate.discoveredAtMs).toISOString().slice(0, 16).replace(/[-:T]/g, "");
  return `${discoveryPrefix(keyRoot)}/t=${minute}/${discoveryDigest(candidate)}.json`;
}
const obj = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
const text = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= 2048;
const uint = (v: unknown): v is number => Number.isSafeInteger(v) && (v as number) >= 0;
export function validCanonical(v: unknown): v is DiscoveryCanonical {
  return obj(v) && Object.keys(v).length === 3 && typeof v.provider === "string" && ["s3", "gcs", "azure", "fs"].includes(v.provider)
    && text(v.bucket) && typeof v.keyRoot === "string" && /^[a-z0-9][a-z0-9-]{0,62}$/.test(v.keyRoot);
}
export function validDiscoveryManifest(v: unknown): v is DiscoveryManifest {
  return obj(v) && Object.keys(v).length === 3 && text(v.key) && uint(v.revision) && v.revision > 0 && obj(v.version)
    && Object.keys(v.version).length > 0 && Object.keys(v.version).every((k) => k === "eTag" || k === "version")
    && Object.values(v.version).every(text);
}
export function validDiscoveryIntent(v: unknown): v is DiscoveryIntent {
  if (!obj(v) || Object.keys(v).length !== 3 || !text(v.digest) || !/^[a-f0-9]{64}$/.test(v.digest) || !text(v.key) || !obj(v.candidate)) return false;
  const c = v.candidate, legacyMembership = Object.hasOwn(c, "writtenRecordOrdinals");
  if (Object.keys(c).length !== (legacyMembership ? 17 : 16) || c.v !== 1 || !obj(c.tenant) || Object.keys(c.tenant).length !== 3
    || ![c.tenant.orgId, c.tenant.workspaceId, c.tenant.userId, c.originId, c.batchId, c.batchKey, c.claimToken].every(text)
    || typeof c.batchDigest !== "string" || !/^[a-f0-9]{64}$/.test(c.batchDigest)
    || !(c.fenceInstance === null || text(c.fenceInstance)) || !uint(c.fenceVersion) || !uint(c.resets)
    || !obj(c.epochs) || !Object.entries(c.epochs).every(([k, n]) => /^[a-f0-9]{32}$/.test(k) && uint(n))
    || !validCanonical(c.canonical) || !Array.isArray(c.manifests) || c.manifests.length === 0 || c.manifests.length > DISCOVERY_MAX_MANIFESTS
    || !c.manifests.every(validDiscoveryManifest) || new Set(c.manifests.map((r) => r.key)).size !== c.manifests.length || !validDiscoveryOrdinals(c.excludedRecordOrdinals) || !uint(c.discoveredAtMs) || c.discoveredAtMs > 8_640_000_000_000_000
    || !obj(c.creation) || Object.keys(c.creation).length !== 1 || c.creation.kind !== "unknown") return false;
  if (legacyMembership && (!validDiscoveryOrdinals(c.writtenRecordOrdinals) || c.writtenRecordOrdinals.length === 0
    || c.writtenRecordOrdinals.some((i) => (c.excludedRecordOrdinals as number[]).includes(i)))) return false;
  const candidate = c as unknown as CommittedDiscovery;
  const root = /^([a-z0-9][a-z0-9-]{0,62})\/\.admission-inbox\//.exec(candidate.batchKey)?.[1];
  return root !== undefined && discoveryKey(root, candidate) === v.key
    && Buffer.byteLength(JSON.stringify(c)) <= DISCOVERY_MAX_BYTES && discoveryDigest(candidate) === v.digest;
}

/** Private batch metadata; the committed CAS binds exact raw membership to this intent. */
export interface DiscoveryMembership { intentDigest: string; writtenRecordOrdinals: number[] }
export function validDiscoveryMembership(v: unknown, intent: DiscoveryIntent | undefined,
  excluded: readonly number[] | undefined, recordCount: number | undefined): v is DiscoveryMembership {
  return obj(v) && Object.keys(v).length === 2 && !!intent && !!excluded && v.intentDigest === intent.digest
    && validDiscoveryOrdinals(v.writtenRecordOrdinals) && v.writtenRecordOrdinals.length > 0
    && v.writtenRecordOrdinals.every((i) => !excluded.includes(i) && (recordCount === undefined || i < recordCount));
}
type RawRecord = { source: string; sessionId: string | null };
export const discoveryRecordGroup = (r: RawRecord) => r.sessionId === null ? JSON.stringify(["_none", "_origin"])
  : JSON.stringify([layoutComponent(r.source), layoutComponent(r.sessionId)]);
/** Undefined means distinct kept raw groups share a physical layout path. No IO occurs here. */
export function discoveryRawGroups(records: readonly RawRecord[]) {
  const groups = new Map<string, [string, string] | null>();
  for (const r of records) {
    const key = discoveryRecordGroup(r), raw: [string, string] | null = r.sessionId === null ? null : [r.source, r.sessionId];
    if (groups.has(key) && JSON.stringify(groups.get(key)) !== JSON.stringify(raw)) return undefined;
    groups.set(key, raw);
  }
  return groups;
}
