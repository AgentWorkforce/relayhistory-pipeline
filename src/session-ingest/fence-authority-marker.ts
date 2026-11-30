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
 *       gate's), both at this commit, exactly this run's scope, the catch-up under 3 h old. PLUS, here, SQL has not
 *       moved since the catch-up began: the scope's input fingerprint re-read now with the backfill's own SQL
 *       (upload-fence-backfill.ts readBackfillFingerprint) equals the catch-up receipt's, field by field
 *       (`marker_sql_moved` otherwise), and no upload_deletions / upload_resets row of the scope is stamped at or after
 *       the catch-up's created_at minus BACKLOG_OPS_CATCHUP_MARGIN_MS (`marker_sql_controls_moved`), both in one
 *       read-only snapshot. A control, an admission or any other SQL writer after the stop therefore refuses, and the
 *       operator reruns the catch-up.
 *   revisionLayout "4096"   PROVEN here: revision-reshard.ts verify (read-only) over the org's admission directory,
 *       through the same routed store the backfill and the drain use; passes only with missing, invalid and failed 0.
 *       An org that lists no object at all while the catch-up read SQL rows of the scope is `revision_layout_empty`.
 *   rearmSweeper "live"   PROVEN here: rearm-sweeper-receipt.ts freshSweeperPass per org, against the serving sweeper's
 *       expectation from the execute environment's protected variables (never from the store): `rearm_sweeper_unproven`
 *       otherwise. Caveat (freshSweeperPass): a receipt is evidence only where no other principal can write
 *       `.ledger/rearm-sweeper/`; the backlog-ops write role's PutObject on `96bulls/*` is such a principal. Residual.
 *   workerHttpAdmission "off", controlMirror "on"   ATTESTED by the pinned human dispatcher in the execute's
 *       confirmation (`ATTEST <scope id> worker_http_admission_off,control_mirror_on`): the Worker's HTTP admission
 *       stopped for the scope (INGEST_HTTP_ADMISSION_STOPPED_ORGS deployed), its admission queue drained and the orgs'
 *       turns on `neon`, all before the catch-up was dispatched; and INGEST_S3_FENCE_MIRROR on in every serving ingest
 *       Worker since before the catch-up was dispatched (so every control from then on reached the S3 fence first).
 *       The SQL proof above covers most of the first (nothing reached SQL after the catch-up began) and backs the
 *       second (no control after the catch-up). The receipt records the attestation.
 *
 * Run: the deployment-wide stop `.ledger/fence-authority/.stop.json` present, valid or not, refuses every org; then the
 * SQL proof once (a scope-wide refusal refuses every org with its code). Per org, in order (a refusal stops that org
 * only, with a closed code; the run exits nonzero if any org refused):
 *   1. read the org's marker (at most 64 KB): absent -> continue; present, valid and naming the org -> `present`
 *      (nothing to do, not a refusal); present otherwise (not JSON, wrong shape, another org, too large) ->
 *      `marker_invalid_present`.
 *   2. freshSweeperPass for the org.
 *   3. the reshard verify for the org: `revision_layout_unverified` (missing, invalid or failed above 0),
 *      `revision_layout_unreadable` (it threw), `revision_layout_empty`.
 *   4. dry run: `ready`. Execute: past the deadline (the catch-up's created_at plus BACKLOG_OPS_FRESH_BACKFILL_MS, the
 *      drain's own freshness bound) -> `marker_deadline_passed`; the stop re-read -> `fence_authority_stopped`; then PUT
 *      create-only (If-None-Match: *) of the exact doc, read it back and require it byte-equal to what was written
 *      (`marker_readback_mismatch`). Lost the create race: re-read; a valid marker for the org is `present` (it is a
 *      valid marker whoever wrote it), anything else, or nothing, `marker_conflict`.
 *
 * Counts and closed codes only in the summary: no org id, key or bucket (the receipt is echoed to a public log).
 */
import { isObjectStoreError, objectKey, type ObjectStore } from "../shared/vendor.ts";
import { fenceAuthorityStopKey, orgFenceAuthorityKey, validOrgFenceAuthority, type OrgFenceAuthorityDoc } from "./ledger-s3.ts";
import { reshardRevisions, type ReshardSummary } from "./revision-reshard.ts";
import { freshSweeperPass, type FreshSweeperPassRefusal, type RearmPassExpectation } from "./rearm-sweeper-receipt.ts";
import { readBackfillFingerprint, type BackfillFingerprint, type BackfillSql } from "./upload-fence-backfill.ts";
import { BACKLOG_OPS_CATCHUP_MARGIN_MS, BACKLOG_OPS_FINGERPRINT_FIELDS, BACKLOG_OPS_FRESH_BACKFILL_MS, MARKER_ATTESTATIONS, MARKER_ATTEST_CLAUSE,
  type MarkerAttestation } from "./backlog-ops.ts";

/** The deployment facts the dispatcher attests on an execute (the contract owns them: backlogOpsConfirmation `ATTEST`). */
export { MARKER_ATTESTATIONS, MARKER_ATTEST_CLAUSE, type MarkerAttestation };

export const MARKER_ORG_CODES = [
  "fence_authority_stopped", "marker_sql_moved", "marker_sql_controls_moved", "marker_invalid_present", "marker_unreadable",
  "rearm_sweeper_unproven", "revision_layout_unverified", "revision_layout_unreadable", "revision_layout_empty",
  "marker_deadline_passed", "marker_write_failed", "marker_readback_mismatch", "marker_conflict",
] as const;
export type MarkerOrgCode = (typeof MARKER_ORG_CODES)[number];
const REARM_REASONS = ["invalid_request", "out_of_scope", "missing", "malformed", "mismatch", "stale", "future", "unreadable"] as const;
type RearmReason = (typeof REARM_REASONS)[number];

/** A marker object larger than this is not a marker (the drain's orgAuthority reads at most the same). */
export const MARKER_READ_MAX_BYTES = 64 * 1024;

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
  /** The deployment-wide stop at the run's start: always `absent` on a run that reached the orgs. */
  stop: "absent" | "present";
  /** The SQL proof: `unchanged` (fingerprint equal, no control since the catch-up), or why not. */
  sql: "unchanged" | "moved" | "controls_moved" | "not_run";
  /** What the dispatcher attested (execute: all true, or the run refuses before any read). */
  attested: Record<MarkerAttestation, boolean>;
  /** Why freshSweeperPass refused, per reason (counts). */
  rearm_refusals: Record<RearmReason, number>;
  /** The reshard verify over the scope's orgs, summed. */
  reshard: { listed: number; legacy_shards: number; entries: number; verified: number; missing: number; invalid: number; failed: number };
}

/** What the credential step proved from the bound catch-up's receipt, and the serving sweeper's expectation. */
export interface MarkerEvidence {
  /** The catch-up receipt's input fingerprint (every BACKLOG_OPS_FINGERPRINT_FIELDS a non-negative safe integer). */
  fingerprint: BackfillFingerprint;
  /** The SQL rows the catch-up read for the scope (ownership + revisions + owned slots): > 0 means S3 must hold some. */
  catchupRows: number;
  /** The catch-up's created_at (the gate's, from the GitHub API). */
  catchupCreatedMs: number;
  /** The serving re-arm sweeper (protected environment variables) and the receipt's maximum age. */
  rearm: RearmPassExpectation;
  rearmMaxAgeMs: number;
}

export interface MarkerRunOptions {
  store: ObjectStore;
  keyRoot: string;
  /** The scope's orgs (validated lowercase UUIDs, at least one: an unscoped marker run is refused upstream). */
  orgs: readonly string[];
  execute: boolean;
  /** Execute only: exactly MARKER_ATTESTATIONS (the dispatcher's tokens). */
  attested: readonly string[];
  /** Read-only owner database (default_transaction_read_only on); the SQL proof runs in one READ ONLY transaction. */
  sql: BackfillSql;
  evidence: MarkerEvidence;
  now?: () => number;
  /** The read-only reshard verify for one org (tests); default revision-reshard.ts reshardRevisions with verify. */
  verify?: (org: string) => Promise<ReshardSummary>;
  /** freshSweeperPass (tests); default rearm-sweeper-receipt.ts. */
  sweeperPass?: typeof freshSweeperPass;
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

/** The scope's SQL controls in the same snapshot as the fingerprint: the latest deletion and reset, epoch ms (0 = none). */
export const MARKER_CONTROLS_SQL = `
SELECT coalesce(floor(extract(epoch FROM (SELECT max(deleted_at) FROM sessions.upload_deletions WHERE org_id = ANY($1::text[]))) * 1000), 0)::bigint AS deletion_ms,
       coalesce(floor(extract(epoch FROM (SELECT max(reset_at) FROM sessions.upload_resets WHERE org_id = ANY($1::text[]))) * 1000), 0)::bigint AS reset_ms`;

type Read = { kind: "absent" } | { kind: "present"; bytes: Uint8Array } | { kind: "too_large" };
/** A key, at most MARKER_READ_MAX_BYTES (more is `too_large`, never read further). */
async function readKey(store: ObjectStore, key: string): Promise<Read> {
  let o;
  try { o = await store.getObject(objectKey(key)); } catch (error) {
    if (isObjectStoreError(error, "not_found")) return { kind: "absent" };
    throw error;
  }
  const reader = o.body.getReader();
  const parts: Uint8Array[] = [];
  let n = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      n += value.length;
      if (n > MARKER_READ_MAX_BYTES) { await reader.cancel().catch(() => {}); return { kind: "too_large" }; }
      parts.push(value);
    }
  } finally { reader.releaseLock?.(); }
  const bytes = new Uint8Array(n);
  let at = 0;
  for (const p of parts) { bytes.set(p, at); at += p.length; }
  return { kind: "present", bytes };
}
const parse = (bytes: Uint8Array): unknown => {
  try { return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); } catch { return null; }
};
const validFor = (doc: unknown, org: string) => validOrgFenceAuthority(doc) && doc.orgId === org;
const sameBytes = (a: Uint8Array, b: Uint8Array) => a.length === b.length && a.every((x, i) => x === b[i]);
const num = (v: unknown) => {
  const n = typeof v === "bigint" || typeof v === "string" ? Number(v) : v;
  return typeof n === "number" && Number.isSafeInteger(n) && n >= 0 ? n : undefined;
};
const validFingerprint = (f: unknown): f is BackfillFingerprint => !!f && typeof f === "object" && !Array.isArray(f) &&
  Object.keys(f).length === BACKLOG_OPS_FINGERPRINT_FIELDS.length &&
  BACKLOG_OPS_FINGERPRINT_FIELDS.every((k) => num((f as Record<string, unknown>)[k]) !== undefined && typeof (f as Record<string, unknown>)[k] === "number");

type OrgVerdict = { verdict: "ready" | "present" | "written" } | { verdict: "refused"; code: MarkerOrgCode; rearm?: RearmReason };

async function oneOrg(o: MarkerRunOptions, org: string, now: () => number, summary: MarkerSummary): Promise<OrgVerdict> {
  const key = orgFenceAuthorityKey(o.keyRoot, org);
  let existing: Read;
  try { existing = await readKey(o.store, key); } catch { return { verdict: "refused", code: "marker_unreadable" }; }
  if (existing.kind === "too_large") return { verdict: "refused", code: "marker_invalid_present" };
  if (existing.kind === "present")
    return validFor(parse(existing.bytes), org) ? { verdict: "present" } : { verdict: "refused", code: "marker_invalid_present" };
  // rearmSweeper "live": a fresh, clean, full pass of the serving sweeper over this org.
  let pass;
  try { pass = await (o.sweeperPass ?? freshSweeperPass)(o.store, o.keyRoot, org, now(), o.evidence.rearmMaxAgeMs, o.evidence.rearm); }
  catch { return { verdict: "refused", code: "rearm_sweeper_unproven", rearm: "unreadable" }; }
  if (!pass.ok) return { verdict: "refused", code: "rearm_sweeper_unproven", rearm: (REARM_REASONS as readonly string[]).includes(pass.reason) ? pass.reason as FreshSweeperPassRefusal : "unreadable" };
  // revisionLayout "4096".
  let v: ReshardSummary;
  try {
    v = await (o.verify ?? ((g: string) => reshardRevisions(o.store, o.keyRoot,
      { prefix: `${o.keyRoot}/.admission-inbox/${g}/`, execute: false, verify: true, concurrency: o.concurrency ?? 8 })))(org);
  } catch { return { verdict: "refused", code: "revision_layout_unreadable" }; }
  for (const k of ["listed", "legacy_shards", "entries", "verified", "missing", "invalid", "failed"] as const) {
    const n = v[k];
    if (!Number.isSafeInteger(n) || n < 0) return { verdict: "refused", code: "revision_layout_unreadable" };
    summary.reshard[k] += n;
  }
  if (v.missing !== 0 || v.invalid !== 0 || v.failed !== 0) return { verdict: "refused", code: "revision_layout_unverified" };
  // A verify that saw nothing proves nothing when the catch-up read SQL rows: the wrong bucket, prefix or a lost ledger.
  if (v.listed === 0 && o.evidence.catchupRows > 0) return { verdict: "refused", code: "revision_layout_empty" };
  if (!o.execute) return { verdict: "ready" };
  // Past the drain's freshness bound the drain could no longer bind this catch-up: never write a marker for it.
  if (now() >= o.evidence.catchupCreatedMs + BACKLOG_OPS_FRESH_BACKFILL_MS) return { verdict: "refused", code: "marker_deadline_passed" };
  // The stop again, right before the write (it may have been written since the run began).
  try { if ((await readKey(o.store, fenceAuthorityStopKey(o.keyRoot))).kind !== "absent") return { verdict: "refused", code: "fence_authority_stopped" }; }
  catch { return { verdict: "refused", code: "marker_unreadable" }; }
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
  // Exactly the tokens on an execute; none on a dry run (it attests nothing and writes nothing).
  if (o.execute ? (o.attested.length !== MARKER_ATTESTATIONS.length || !MARKER_ATTESTATIONS.every((a) => attested[a])) : o.attested.length !== 0)
    refuseRun("marker_attestation");
  const e = o.evidence;
  if (!e || !validFingerprint(e.fingerprint) || num(e.catchupRows) === undefined || num(e.catchupCreatedMs) === undefined || e.catchupCreatedMs < 1 ||
      !Number.isSafeInteger(e.rearmMaxAgeMs) || e.rearmMaxAgeMs < 1 || !e.rearm || typeof e.rearm !== "object")
    refuseRun("marker_evidence");
  const now = o.now ?? Date.now;
  const summary: MarkerSummary = {
    mode: o.execute ? "execute" : "dry_run", orgs: o.orgs.length, orgs_ready: 0, orgs_present: 0, orgs_written: 0, orgs_refused: 0,
    refused_codes: Object.fromEntries(MARKER_ORG_CODES.map((c) => [c, 0])) as Record<MarkerOrgCode, number>,
    stop: "absent", sql: "not_run", attested,
    rearm_refusals: Object.fromEntries(REARM_REASONS.map((r) => [r, 0])) as Record<RearmReason, number>,
    reshard: { listed: 0, legacy_shards: 0, entries: 0, verified: 0, missing: 0, invalid: 0, failed: 0 },
  };
  const refuseAll = (code: MarkerOrgCode) => { summary.orgs_refused = o.orgs.length; summary.refused_codes[code] = o.orgs.length; return summary; };
  let stop: Read;
  try { stop = await readKey(o.store, fenceAuthorityStopKey(o.keyRoot)); } catch { return refuseRun("marker_stop_unreadable"); }
  if (stop.kind !== "absent") {
    // Present, valid or not, stops every org (admission's own rule): nothing further is read or written.
    summary.stop = "present";
    return refuseAll("fence_authority_stopped");
  }
  // The SQL proof, once, one snapshot: the fingerprint unchanged since the catch-up, and no control since it began.
  let read;
  try { read = await readBackfillFingerprint(o.sql, o.orgs, { extra: [[MARKER_CONTROLS_SQL, [[...o.orgs]]]] }); }
  catch { return refuseRun("marker_sql_unreadable"); }
  if (BACKLOG_OPS_FINGERPRINT_FIELDS.some((k) => read.fingerprint[k] !== e.fingerprint[k])) { summary.sql = "moved"; return refuseAll("marker_sql_moved"); }
  const c = read.extra[0]?.[0], deletionMs = num(c?.deletion_ms), resetMs = num(c?.reset_ms);
  if (deletionMs === undefined || resetMs === undefined) return refuseRun("marker_sql_unreadable");
  const floor = e.catchupCreatedMs - BACKLOG_OPS_CATCHUP_MARGIN_MS;
  if (deletionMs >= floor || resetMs >= floor) { summary.sql = "controls_moved"; return refuseAll("marker_sql_controls_moved"); }
  summary.sql = "unchanged";
  // One org at a time: a marker is one small object, and the verify already runs its own concurrency.
  for (const org of o.orgs) {
    const r = await oneOrg(o, org, now, summary);
    if (r.verdict === "refused") {
      summary.orgs_refused++; summary.refused_codes[r.code]++;
      if (r.rearm) summary.rearm_refusals[r.rearm]++;
    } else if (r.verdict === "ready") summary.orgs_ready++;
    else if (r.verdict === "present") summary.orgs_present++;
    else summary.orgs_written++;
  }
  return summary;
}

/** The run passed: no org refused, and every org is ready (dry run) or present / written (execute). */
export const markerRunPassed = (s: MarkerSummary) =>
  s.orgs_refused === 0 && s.stop === "absent" && s.sql === "unchanged" &&
  (s.mode === "dry_run" ? s.orgs_ready + s.orgs_present === s.orgs && s.orgs_written === 0 : s.orgs_written + s.orgs_present === s.orgs && s.orgs_ready === 0);
