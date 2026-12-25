/**
 * The marker-carried admission stop behind a marker-stop quiet observation: the stop proof for orgs whose Worker HTTP
 * admission is already stopped by their own fence-authority marker rather than by INGEST_HTTP_ADMISSION_STOPPED_ORGS.
 * admission-quiet-dry cannot observe those orgs: its stop proof (admission-stop.ts checkLiveStop) requires the stop list
 * to name every scoped org, and the list is emptied for an org once its marker carries the stop.
 *
 * What the Worker enforces (http-admission-stop.ts, worker.ts, app.ts L626-629): with INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER
 * exactly "true" on the live version, every HTTP admission entry reads the authenticated org's OWN marker
 * (`<keyRoot>/.ledger/fence-authority/<org>.json`) on each request, with no cache, and refuses (503) while that marker is
 * present and valid (validOrgFenceAuthority, orgId matching). An unreadable marker refuses too; an absent or invalid one
 * does NOT stop the org. The deployment-wide `.stop.json` plays no part in the HTTP stop.
 *
 * What this module does NOT establish: WHEN the stop took effect. Enforcement timing is unproven. The live deployment's
 * createdOn is not proof of its 100% activation time (edge propagation, gradual rollouts, earlier deployments that
 * also carried the flag), and a marker's lastModified or writtenAtMs shows when that object version appeared, not when
 * the Worker first refused the org.
 *
 * markerStopBoundary returns:
 *   boundaryMs     = max(deployment createdOn, every scoped marker's S3 lastModified and writtenAtMs): at most a COMMON
 *                    OBSERVATION BOUNDARY, the earliest time from which this evidence shows the stop condition present
 *                    for the whole scope;
 *   orgEvidenceMs  = per scoped org (scope order), max(deployment createdOn, that org's lastModified, writtenAtMs).
 * Neither is an enforcement time. A stop_at LATER than the real enforcement time RELAXES admission-quiet's cutoffs
 * (admission-quiet.ts L30-48): a claim between the two reads as pre-stop (escaping claim_after_stop), and a pre-stop
 * batch committing between the two settle deadlines passes finisher_late. With a staggered scope, the shared max hides
 * an earlier-stopped org's post-enforcement claim. admission-quiet.pglite.test.ts pins all three. So a quiet
 * observation at boundaryMs is evidence of quiet from that boundary only; per-org coverage from effective enforcement
 * (B1 evidence E7) stays a separate, open requirement.
 *
 * Held: the after-read must show the same deployment and version, the flag still "true", and every scoped marker
 * still valid with the same S3 version, eTag and lastModified. A changed marker version refuses even if valid: the
 * window between versions is not observed. LIMITS (not proven here, and stated in the summary): edge propagation of a
 * new deployment (covered only by the settle margin), whether a marker was briefly absent between two reads (version
 * history; see the B1 procedure, E12), and writers outside the Worker (none admit through SQL, but that is a claim
 * about code at this commit, not an observation).
 *
 * Every error is a fixed code; no id, key, org or body is ever logged or returned.
 */
import { isObjectStoreError, objectKey, readAll, type ObjectStore } from "../shared/vendor.ts";
import { refuseBacklogOps as refuse } from "./backlog-ops.ts";
import { orgFenceAuthorityKey, validOrgFenceAuthority } from "./ledger-s3.ts";

export const STOPPED_BY_MARKER_BINDING = "INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER";
/** The Worker's own read cap (http-admission-stop.ts MARKER_MAX_BYTES): a larger marker does not stop the org there. */
export const MARKER_STOP_MAX_BYTES = 64 * 1024;
/** A deployment or marker time further in the future than this is refused (clock skew bound). */
export const MARKER_STOP_FUTURE_SKEW_MS = 10 * 60 * 1000;

/** The live Worker as the stop proof needs it: readLiveStop's identity, the deployment's createdOn, and the flag's text. */
export interface LiveMarkerStop { deploymentId: string; versionId: string; createdOn: string | null; stoppedByMarker: string | null }

/** One scoped org's marker as read: present with its S3 identity, or absent. Never carries the body. */
export type MarkerRead =
  | { present: true; valid: boolean; writtenAtMs: number | null; lastModifiedMs: number; version: string | null; eTag: string | null }
  | { present: false };

const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false });
/** The Worker's org pattern (http-admission-stop.ts ORG): an id failing it is never stopped there, so it never passes here. */
const WORKER_ORG = /^(?!\.)[A-Za-z0-9._-]{1,128}$/u;

/**
 * One org's marker, read as the Worker reads it (same key, same size cap, same validity rule), plus its S3 identity.
 * Absent is { present: false }; any other store error refuses backlog_ops_marker_stop_read.
 */
export async function readMarkerForStop(store: ObjectStore, keyRoot: string, orgId: string): Promise<MarkerRead> {
  if (!WORKER_ORG.test(orgId)) return refuse("backlog_ops_marker_stop_scope");
  let body: ReadableStream<Uint8Array>, meta: { size: number; lastModified: Date; version: { eTag?: string; version?: string } };
  try { ({ body, meta } = await store.getObject(objectKey(orgFenceAuthorityKey(keyRoot, orgId))) as never); }
  catch (error) {
    if (isObjectStoreError(error, "not_found")) return { present: false };
    return refuse("backlog_ops_marker_stop_read");
  }
  const lastModifiedMs = meta.lastModified instanceof Date ? meta.lastModified.getTime() : Number.NaN;
  if (!Number.isSafeInteger(lastModifiedMs) || lastModifiedMs < 1) {
    await body.cancel().catch(() => {});
    return refuse("backlog_ops_marker_stop_read");
  }
  const identity = { lastModifiedMs, version: meta.version?.version ?? null, eTag: meta.version?.eTag ?? null };
  if (meta.size > MARKER_STOP_MAX_BYTES) {
    await body.cancel().catch(() => {});
    return { present: true, valid: false, writtenAtMs: null, ...identity };
  }
  let bytes: Uint8Array;
  try { bytes = await readAll(body); } catch { return refuse("backlog_ops_marker_stop_read"); }
  if (bytes.byteLength !== meta.size) return refuse("backlog_ops_marker_stop_read");
  let doc: unknown;
  try { doc = JSON.parse(decoder.decode(bytes)); } catch { return { present: true, valid: false, writtenAtMs: null, ...identity }; }
  if (!validOrgFenceAuthority(doc) || doc.orgId !== orgId) return { present: true, valid: false, writtenAtMs: null, ...identity };
  return { present: true, valid: true, writtenAtMs: doc.writtenAtMs, ...identity };
}

const ISO_TIME = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$/u;

/**
 * The common observation boundary and per-org evidence times (header: neither is an enforcement time), or a fixed refusal:
 *   backlog_ops_marker_stop_flag      the live version's flag is not exactly "true";
 *   backlog_ops_marker_stop_created   the deployment's createdOn is missing, misshapen, or in the future;
 *   backlog_ops_marker_stop_scope     the scope is empty, or the reads do not cover it exactly;
 *   backlog_ops_marker_stop_marker    a scoped org's marker is absent or invalid (the Worker would admit it);
 *   backlog_ops_marker_stop_future    a marker's time is in the future.
 */
export interface MarkerStopBoundary { boundaryMs: number; orgEvidenceMs: number[] }
export function markerStopBoundary(live: LiveMarkerStop, markers: ReadonlyMap<string, MarkerRead>, scopeOrgs: readonly string[], now: number): MarkerStopBoundary {
  if (live.stoppedByMarker !== "true") refuse("backlog_ops_marker_stop_flag");
  if (typeof live.createdOn !== "string" || !ISO_TIME.test(live.createdOn)) refuse("backlog_ops_marker_stop_created");
  const createdMs = Date.parse(live.createdOn);
  if (!Number.isSafeInteger(createdMs) || createdMs < 1 || createdMs > now + MARKER_STOP_FUTURE_SKEW_MS) refuse("backlog_ops_marker_stop_created");
  if (scopeOrgs.length === 0 || new Set(scopeOrgs).size !== scopeOrgs.length || markers.size !== scopeOrgs.length ||
      !scopeOrgs.every((o) => markers.has(o)))
    refuse("backlog_ops_marker_stop_scope");
  const orgEvidenceMs: number[] = [];
  for (const org of scopeOrgs) {
    const m = markers.get(org)!;
    if (!m.present || !m.valid || m.writtenAtMs === null) refuse("backlog_ops_marker_stop_marker");
    if (m.lastModifiedMs > now + MARKER_STOP_FUTURE_SKEW_MS || m.writtenAtMs > now + MARKER_STOP_FUTURE_SKEW_MS) refuse("backlog_ops_marker_stop_future");
    orgEvidenceMs.push(Math.max(createdMs, m.lastModifiedMs, m.writtenAtMs));
  }
  return { boundaryMs: Math.max(...orgEvidenceMs), orgEvidenceMs };
}

/**
 * The stop still held at the after-read: same deployment and version, flag still "true", and every scoped marker still
 * present, valid and the same S3 object (version, eTag and lastModified unchanged). Fixed codes:
 *   backlog_ops_marker_stop_superseded  the live deployment or version moved;
 *   backlog_ops_marker_stop_flag        the flag is no longer exactly "true";
 *   backlog_ops_marker_stop_marker      a scoped marker is now absent or invalid;
 *   backlog_ops_marker_stop_changed     a scoped marker is a different object than at the before-read, or either read
 *                                       lacks a non-empty S3 VersionId (identity cannot be shown).
 */
export function checkMarkerStopHeld(before: { live: LiveMarkerStop; markers: ReadonlyMap<string, MarkerRead> },
  after: { live: LiveMarkerStop; markers: ReadonlyMap<string, MarkerRead> }, scopeOrgs: readonly string[]): void {
  if (after.live.deploymentId !== before.live.deploymentId || after.live.versionId !== before.live.versionId) refuse("backlog_ops_marker_stop_superseded");
  if (after.live.stoppedByMarker !== "true") refuse("backlog_ops_marker_stop_flag");
  for (const org of scopeOrgs) {
    const a = after.markers.get(org), b = before.markers.get(org);
    if (!a || !a.present || !a.valid) refuse("backlog_ops_marker_stop_marker");
    if (!b || !b.present) refuse("backlog_ops_marker_stop_scope");
    // Endpoint identity needs the S3 VersionId on BOTH reads, non-empty and equal: identical bytes rewritten within
    // timestamp resolution can keep the eTag and writtenAtMs. The S3 adapter maps x-amz-version-id and drops the literal
    // "null" an unversioned object answers (packages/object-store/src/s3.ts versionOf). This is endpoint identity only,
    // never continuity between the reads (B1 E12).
    if (typeof a.version !== "string" || a.version === "" || typeof b.version !== "string" || b.version === "" ||
        a.version !== b.version || a.eTag !== b.eTag ||
        a.lastModifiedMs !== b.lastModifiedMs || a.writtenAtMs !== b.writtenAtMs)
      refuse("backlog_ops_marker_stop_changed");
  }
}
