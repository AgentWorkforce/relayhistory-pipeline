/**
 * The admission stop behind admission-quiet-dry (backlog-ops.ts header; docs/backlog-ops-workflow.md "Admission quiet
 * (admission-quiet-dry)"): that the bound stop deploy really stopped every scoped org, and that its stop is still the
 * one in force when the proof is consumed.
 *
 * The deploy-private-ingest-worker artifacts cannot prove the first: the plan redacts the stop list to a count
 * (private-ingest-operator.ts redactStoppedOrgs) and the readback records only a hash of the whole profile, which this
 * workflow cannot recompute (it holds neither the profile's protected variables nor the full stop list, only its
 * own scope), and a per-org digest in a public artifact would be a membership oracle for anyone holding an org id.
 * So the credential step reads the live Worker through the same read-only Cloudflare path the readback uses
 * (GET .../workers/scripts/<worker>/deployments, then .../versions/<id>; privateIngestActiveVersion): the current
 * deployment's single 100% version, and that version's plain-text INGEST_HTTP_ADMISSION_STOPPED_ORGS binding. It
 * refuses unless the live deployment and version are exactly the readback's (backlog_ops_stop_superseded) and every
 * scoped org is in the binding (backlog_ops_stop_scope). INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER does not count: the
 * markers come after the catch-up this proof gates.
 *
 * Still in force: before the tool starts and again after its last read, the live deployment and version must still be
 * the readback's, and the GitHub API must show no later deploy-private-ingest-worker deploy run (created at or after
 * the stop run, by run-name a deploy) that succeeded or has not finished (backlog_ops_stop_later_deploy). A later
 * failed or cancelled run is left to the live check: if it changed the Worker, the version moved. That workflow runs in
 * its own concurrency group (private-ingest-production), so nothing serialises it with this one; the checks do.
 *
 * marker-execute (backlog-ops.ts header, "Marker") uses the same read right before and right after its write, and also
 * requires the live version's plain-text INGEST_S3_FENCE_MIRROR binding to be exactly "on" (checkLiveMirror,
 * backlog_ops_stop_mirror). readLiveStop reports that binding's text, or null when it is absent or is not one
 * plain-text binding; it never refuses on it, so admission-quiet-dry's read is unchanged.
 *
 * Every error is a fixed code; no response body, id or org is ever logged or returned.
 */
import { PRIVATE_INGEST_RELEASE as P, privateIngestActiveVersion } from "./private-ingest-release.ts";
import { BACKLOG_OPS_STOP_WORKFLOW, backlogOpsStopRunName, refuseBacklogOps as refuse } from "./backlog-ops.ts";

const ORG_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
export const STOPPED_ORGS_BINDING = "INGEST_HTTP_ADMISSION_STOPPED_ORGS";
export const FENCE_MIRROR_BINDING = "INGEST_S3_FENCE_MIRROR";
export const STOPPED_BY_MARKER_LIVE_BINDING = "INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER";

/**
 * The live Worker's current deployment, version and stop list (null: the binding is absent), and its fence mirror
 * binding's text (null: absent, duplicated or not plain text; only "on" passes checkLiveMirror). Also, for the
 * marker-stop proof (marker-stop.ts), the deployment's createdOn (null: absent) and the INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER
 * binding's text (null as for the mirror). Neither ever refuses here, so admission-quiet-dry's read is unchanged.
 */
export interface LiveStop { deploymentId: string; versionId: string; stoppedOrgs: string[] | null; fenceMirror: string | null;
  createdOn: string | null; stoppedByMarker: string | null }

/** One plain-text binding's text, or null when absent, duplicated or not plain text. Never refuses. */
function plainText(bindings: Array<Record<string, unknown>>, name: string): string | null {
  const rows = bindings.filter((b) => b?.name === name);
  return rows.length === 1 && rows[0]!.type === "plain_text" && typeof rows[0]!.text === "string" ? rows[0]!.text as string : null;
}

/** One read-only Cloudflare GET of the ingest Worker (the readback's path), bounded; fixed codes only. */
async function cloudflareGet(token: string, path: string, fetcher: typeof fetch): Promise<unknown> {
  let response: Response;
  try {
    response = await fetcher(`https://api.cloudflare.com/client/v4/accounts/${P.accountId}/workers/scripts/${P.worker}${path}`,
      { headers: { Authorization: `Bearer ${token}` }, redirect: "error", signal: AbortSignal.timeout(15_000) });
  } catch { return refuse("backlog_ops_stop_live_read"); }
  if (!response.ok) refuse("backlog_ops_stop_live_read");
  const text = await response.text().catch(() => "");
  if (text.length === 0 || text.length > 2 * 1024 * 1024) refuse("backlog_ops_stop_live_read");
  let body: { success?: unknown; result?: unknown };
  try { body = JSON.parse(text); } catch { return refuse("backlog_ops_stop_live_shape"); }
  if (body?.success !== true || body.result === undefined) refuse("backlog_ops_stop_live_shape");
  return body.result;
}

export async function readLiveStop(token: string, fetcher: typeof fetch = fetch): Promise<LiveStop> {
  let active: { deploymentId: string; versionId: string; createdOn: string | null };
  try { active = privateIngestActiveVersion(await cloudflareGet(token, "/deployments", fetcher)); }
  catch (e) { const c = (e as { code?: string }).code; return refuse(c?.startsWith("backlog_ops_") ? c : "backlog_ops_stop_live_shape"); }
  const version = await cloudflareGet(token, `/versions/${active.versionId}`, fetcher) as { id?: unknown; resources?: { bindings?: unknown } };
  const bindings = version?.resources?.bindings;
  if (version?.id !== active.versionId || !Array.isArray(bindings)) refuse("backlog_ops_stop_live_shape");
  const fenceMirror = plainText(bindings as Array<Record<string, unknown>>, FENCE_MIRROR_BINDING);
  const stoppedByMarker = plainText(bindings as Array<Record<string, unknown>>, STOPPED_BY_MARKER_LIVE_BINDING);
  const ident = { deploymentId: active.deploymentId, versionId: active.versionId, createdOn: active.createdOn };
  const rows = (bindings as Array<Record<string, unknown>>).filter((b) => b?.name === STOPPED_ORGS_BINDING);
  if (rows.length > 1) refuse("backlog_ops_stop_live_shape");
  if (rows.length === 0) return { ...ident, stoppedOrgs: null, fenceMirror, stoppedByMarker };
  const row = rows[0]!;
  if (row.type !== "plain_text" || typeof row.text !== "string") refuse("backlog_ops_stop_live_shape");
  const orgs = (row.text as string).split(",");
  if (!orgs.every((o) => ORG_UUID.test(o))) refuse("backlog_ops_stop_live_shape");
  return { ...ident, stoppedOrgs: orgs, fenceMirror, stoppedByMarker };
}

/** The live stop is the readback's deployment and version, and names every scoped org. */
export function checkLiveStop(live: LiveStop, readback: { deploymentId: string; versionId: string }, scopeOrgs: readonly string[]): void {
  if (live.deploymentId !== readback.deploymentId || live.versionId !== readback.versionId) refuse("backlog_ops_stop_superseded");
  const stopped = new Set(live.stoppedOrgs ?? []);
  if (scopeOrgs.length === 0 || !scopeOrgs.every((o) => stopped.has(o))) refuse("backlog_ops_stop_scope");
}

/** marker-execute: the live fence mirror is exactly "on" (absent, off, or anything else refuses). */
export function checkLiveMirror(live: Pick<LiveStop, "fenceMirror">): void {
  if (live.fenceMirror !== "on") refuse("backlog_ops_stop_mirror");
}

export type Get = (path: string) => Promise<any>;
/**
 * No later deploy-private-ingest-worker deploy (by run-name) created at or after the stop run that succeeded or is not
 * finished. One page of at most 100 runs; a longer listing refuses (backlog_ops_stop_runs_truncated).
 */
export async function requireNoLaterStopDeploy(get: Get, repository: string, stopRunId: string, stopCreatedMs: number,
  /**
   * marker-execute: ANY later deploy attempt refuses, whatever its status or conclusion. A failed or cancelled deploy
   * may have changed the Worker before it ended, and a later restoration cannot prove the stop held without a gap
   * (backlog-ops.ts header, "The live stop binding"). admission-quiet-dry keeps the rule above (default false).
   */
  anyAttempt = false): Promise<void> {
  const since = new Date(stopCreatedMs).toISOString().replace(/\.\d{3}Z$/u, "Z");
  const workflow = BACKLOG_OPS_STOP_WORKFLOW.split("/").at(-1)!;
  const listing = await get(`/repos/${repository}/actions/workflows/${workflow}/runs?per_page=100&created=${encodeURIComponent(">=" + since)}`);
  const runs = listing?.workflow_runs;
  if (!Array.isArray(runs) || typeof listing.total_count !== "number" || listing.total_count > runs.length) refuse("backlog_ops_stop_runs_truncated");
  for (const run of runs as Array<Record<string, any>>) {
    if (String(run.id) === stopRunId) continue;
    const created = Date.parse(run.created_at);
    if (Number.isFinite(created) && created < stopCreatedMs) continue;
    if (typeof run.display_title !== "string") refuse("backlog_ops_stop_later_deploy");
    // A plan (`private-ingest plan <sha>`) changes nothing; every deploy counts, whatever sha its title names.
    if (!run.display_title.startsWith(backlogOpsStopRunName(""))) continue;
    if (anyAttempt || run.status !== "completed" || run.conclusion === "success") refuse("backlog_ops_stop_later_deploy");
  }
}
