/**
 * The per-org fence-authority marker, written WITHOUT the W2 admission hold (decision 0005 rollout step 4, the
 * two-phase cutover of docs/backlog-ops-workflow.md). It runs as the backlog-ops workflow's `marker-dry` and
 * `marker-execute` modes (src/session-ingest/backlog-ops.ts) through scripts/fence-authority-marker.ts. Owner decision:
 * Khaliq, 2026-11-30 (#owner-decisions 253029345053110272), for the orgs in BACKLOG_OPS_ORGS only.
 *
 * Writes `<keyRoot>/.ledger/fence-authority/<org>.json` (ledger-s3.ts OrgFenceAuthorityDoc), the object admission
 * (ledger-s3 requireFenceAuthority) and the drain (buffered-drain.ts step 0b) read first for the org. Order: the
 * marker comes AFTER the org's catch-up and BEFORE its drain-execute, because the drain writes nothing of an org
 * without a valid marker (buffered-drain.ts:18-21, :539-556) and the drain's catch-up must still be under 3 h old.
 *
 * What makes each marker field true (ledger-s3.ts:284-310), and how this tool knows it:
 *   fenceBackfill, revisionBackfill, ownershipBackfill   PROVEN by the bound receipts, checked by the credential step
 *       before any credential (scripts/backlog-ops.ts checkBoundReceipts): the FULL backfill-execute (all three
 *       sections complete) and the catch-up after the stop (all three complete, failed 0 each, its t equal to the
 *       gate's), both at this commit, exactly this run's scope, the catch-up under 3 h old.
 *   revisionLayout "4096"   PROVEN here: revision-reshard.ts verify (read-only) over the org's admission directory,
 *       through the same routed store the backfill and the drain use; passes only with missing, invalid and failed 0.
 *   workerHttpAdmission "off", controlMirror "on", rearmSweeper "live"   ATTESTED: deployment state this tool cannot
 *       read (the Worker's INGEST_HTTP_ADMISSION_STOPPED_ORGS and INGEST_S3_FENCE_MIRROR, the admission queue drained,
 *       the org's turns on `neon`, the re-arm sweeper armed against this bucket). The pinned human dispatcher types
 *       each token into the execute's confirmation (`ATTEST ...`, backlogOpsConfirmation); the receipt records them.
 *       A dry run reports them as not attested and never writes.
 *
 * Per org, in order (a refusal stops that org only, with a closed code; the run exits nonzero if any org refused):
 *   0. (run) the deployment-wide stop `.ledger/fence-authority/.stop.json` present, valid or not: every org refused
 *      `fence_authority_stopped` and nothing read or written further.
 *   1. read the org's marker: absent -> continue; present, valid and naming the org -> `present` (nothing to do, not
 *      a refusal); present otherwise (not JSON, wrong shape, another org) -> `marker_invalid_present`.
 *   2. the reshard verify for the org: `revision_layout_unverified` (missing, invalid or failed above 0) or
 *      `revision_layout_unreadable` (it threw).
 *   3. dry run: `ready`. Execute: PUT create-only (If-None-Match: *) of the exact doc, then read it back and require it
 *      byte-equal to what was written (`marker_readback_mismatch`). Lost the create race: re-read; a valid marker for
 *      the org is `present` (it is a valid marker whoever wrote it), anything else `marker_conflict`.
 *
 * Counts and closed codes only in the summary: no org id, key or bucket (the receipt is echoed to a public log).
 */
import { isObjectStoreError, objectKey, readAll, type ObjectStore } from "../shared/vendor.ts";
import { fenceAuthorityStopKey, orgFenceAuthorityKey, validOrgFenceAuthority, type OrgFenceAuthorityDoc } from "./ledger-s3.ts";
import { reshardRevisions, type ReshardSummary } from "./revision-reshard.ts";
import { MARKER_ATTESTATIONS, MARKER_ATTEST_CLAUSE, type MarkerAttestation } from "./backlog-ops.ts";

/** The deployment facts the dispatcher attests on an execute (the contract owns them: backlogOpsConfirmation `ATTEST`). */
export { MARKER_ATTESTATIONS, MARKER_ATTEST_CLAUSE, type MarkerAttestation };

export const MARKER_ORG_CODES = [
  "fence_authority_stopped", "marker_invalid_present", "marker_unreadable", "revision_layout_unverified", "revision_layout_unreadable",
  "marker_write_failed", "marker_readback_mismatch", "marker_conflict",
] as const;
export type MarkerOrgCode = (typeof MARKER_ORG_CODES)[number];

export interface MarkerSummary {
  mode: "dry_run" | "execute";
  orgs: number;
  /** Orgs that pass every check (dry run: would be written). */
  orgs_ready: number;
  /** Orgs whose valid marker is already there (before the run, or written by a concurrent writer). */
  orgs_present: number;
  /** Execute: markers this run wrote. */
  orgs_written: number;
  orgs_refused: number;
  refused_codes: Record<MarkerOrgCode, number>;
  /** The deployment-wide stop: always `absent` on a run that reached the orgs. */
  stop: "absent" | "present";
  /** What the dispatcher attested (execute: all true, or the run refuses before any read). */
  attested: Record<MarkerAttestation, boolean>;
  /** The reshard verify over the scope's orgs, summed. */
  reshard: { listed: number; legacy_shards: number; entries: number; verified: number; missing: number; invalid: number; failed: number };
}

export interface MarkerRunOptions {
  store: ObjectStore;
  keyRoot: string;
  /** The scope's orgs (validated lowercase UUIDs, at least one: an unscoped marker run is refused upstream). */
  orgs: readonly string[];
  execute: boolean;
  /** Execute only: exactly MARKER_ATTESTATIONS (the dispatcher's tokens). */
  attested: readonly string[];
  now?: () => number;
  /** The read-only reshard verify for one org (tests); default revision-reshard.ts reshardRevisions with verify. */
  verify?: (org: string) => Promise<ReshardSummary>;
  concurrency?: number;
}

const ORG_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
const KEY_ROOT = /^[a-z0-9][a-z0-9_.-]{0,63}$/u;

export class MarkerRunRefusal extends Error {
  constructor(readonly code: string) { super(code); this.name = "MarkerRunRefusal"; }
}
const refuseRun = (code: string): never => { throw new MarkerRunRefusal(code); };

/** The exact doc the marker holds for `org` (every field ledger-s3 validOrgFenceAuthority requires). */
export function orgMarkerDoc(org: string, writtenAtMs: number): OrgFenceAuthorityDoc {
  return { v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on",
    rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs, orgId: org };
}

type Read = { kind: "absent" } | { kind: "present"; bytes: Uint8Array };
async function readKey(store: ObjectStore, key: string): Promise<Read> {
  try {
    const o = await store.getObject(objectKey(key));
    return { kind: "present", bytes: await readAll(o.body) };
  } catch (error) {
    if (isObjectStoreError(error, "not_found")) return { kind: "absent" };
    throw error;
  }
}
const parse = (bytes: Uint8Array): unknown => {
  try { return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); } catch { return null; }
};
const validFor = (doc: unknown, org: string) => validOrgFenceAuthority(doc) && doc.orgId === org;
const sameBytes = (a: Uint8Array, b: Uint8Array) => a.length === b.length && a.every((x, i) => x === b[i]);

type OrgVerdict = { verdict: "ready" | "present" | "written" } | { verdict: "refused"; code: MarkerOrgCode };

async function oneOrg(o: MarkerRunOptions, org: string, now: () => number, reshard: MarkerSummary["reshard"]): Promise<OrgVerdict> {
  const key = orgFenceAuthorityKey(o.keyRoot, org);
  let existing: Read;
  try { existing = await readKey(o.store, key); } catch { return { verdict: "refused", code: "marker_unreadable" }; }
  if (existing.kind === "present")
    return validFor(parse(existing.bytes), org) ? { verdict: "present" } : { verdict: "refused", code: "marker_invalid_present" };
  let v: ReshardSummary;
  try {
    v = await (o.verify ?? ((g: string) => reshardRevisions(o.store, o.keyRoot,
      { prefix: `${o.keyRoot}/.admission-inbox/${g}/`, execute: false, verify: true, concurrency: o.concurrency ?? 8 })))(org);
  } catch { return { verdict: "refused", code: "revision_layout_unreadable" }; }
  for (const k of ["listed", "legacy_shards", "entries", "verified", "missing", "invalid", "failed"] as const) {
    const n = v[k];
    if (!Number.isSafeInteger(n) || n < 0) return { verdict: "refused", code: "revision_layout_unreadable" };
    reshard[k] += n;
  }
  if (v.missing !== 0 || v.invalid !== 0 || v.failed !== 0) return { verdict: "refused", code: "revision_layout_unverified" };
  if (!o.execute) return { verdict: "ready" };
  const doc = orgMarkerDoc(org, now());
  if (!validFor(doc, org)) return { verdict: "refused", code: "marker_write_failed" };
  const bytes = new TextEncoder().encode(JSON.stringify(doc));
  try {
    await o.store.put(objectKey(key), bytes, { ifNoneMatch: true, contentType: "application/json" });
  } catch (error) {
    if (!isObjectStoreError(error, "precondition_failed") && !isObjectStoreError(error, "already_exists"))
      return { verdict: "refused", code: "marker_write_failed" };
    // Lost the create race: whoever wrote first, a valid marker for this org is what admission needs.
    let raced: Read;
    try { raced = await readKey(o.store, key); } catch { return { verdict: "refused", code: "marker_unreadable" }; }
    return raced.kind === "present" && validFor(parse(raced.bytes), org) ? { verdict: "present" } : { verdict: "refused", code: "marker_conflict" };
  }
  let back: Read;
  try { back = await readKey(o.store, key); } catch { return { verdict: "refused", code: "marker_readback_mismatch" }; }
  if (back.kind !== "present" || !sameBytes(back.bytes, bytes) || !validFor(parse(back.bytes), org))
    return { verdict: "refused", code: "marker_readback_mismatch" };
  return { verdict: "written" };
}

/** The run (header). Throws MarkerRunRefusal for a run-level refusal before any org is touched. */
export async function runFenceAuthorityMarker(o: MarkerRunOptions): Promise<MarkerSummary> {
  if (!KEY_ROOT.test(o.keyRoot)) refuseRun("marker_key_root");
  if (o.orgs.length === 0 || o.orgs.length > 64 || !o.orgs.every((g) => ORG_UUID.test(g)) || new Set(o.orgs).size !== o.orgs.length)
    refuseRun("marker_scope");
  const attested = Object.fromEntries(MARKER_ATTESTATIONS.map((a) => [a, o.attested.includes(a)])) as Record<MarkerAttestation, boolean>;
  // Exactly the three tokens on an execute; none on a dry run (it attests nothing and writes nothing).
  if (o.execute ? (o.attested.length !== MARKER_ATTESTATIONS.length || !MARKER_ATTESTATIONS.every((a) => attested[a])) : o.attested.length !== 0)
    refuseRun("marker_attestation");
  const now = o.now ?? Date.now;
  const summary: MarkerSummary = {
    mode: o.execute ? "execute" : "dry_run", orgs: o.orgs.length, orgs_ready: 0, orgs_present: 0, orgs_written: 0, orgs_refused: 0,
    refused_codes: Object.fromEntries(MARKER_ORG_CODES.map((c) => [c, 0])) as Record<MarkerOrgCode, number>,
    stop: "absent", attested, reshard: { listed: 0, legacy_shards: 0, entries: 0, verified: 0, missing: 0, invalid: 0, failed: 0 },
  };
  let stop: Read;
  try { stop = await readKey(o.store, fenceAuthorityStopKey(o.keyRoot)); } catch { return refuseRun("marker_stop_unreadable"); }
  if (stop.kind === "present") {
    // Present, valid or not, stops every org (admission's own rule): nothing further is read or written.
    summary.stop = "present";
    summary.orgs_refused = o.orgs.length;
    summary.refused_codes.fence_authority_stopped = o.orgs.length;
    return summary;
  }
  // One org at a time: a marker is one small object, and the verify already runs its own concurrency.
  for (const org of o.orgs) {
    const r = await oneOrg(o, org, now, summary.reshard);
    if (r.verdict === "refused") { summary.orgs_refused++; summary.refused_codes[r.code]++; }
    else if (r.verdict === "ready") summary.orgs_ready++;
    else if (r.verdict === "present") summary.orgs_present++;
    else summary.orgs_written++;
  }
  return summary;
}

/** The run passed: no org refused, and every org is ready (dry run) or present / written (execute). */
export const markerRunPassed = (s: MarkerSummary) =>
  s.orgs_refused === 0 && s.stop === "absent" &&
  (s.mode === "dry_run" ? s.orgs_ready + s.orgs_present === s.orgs && s.orgs_written === 0 : s.orgs_written + s.orgs_present === s.orgs && s.orgs_ready === 0);
