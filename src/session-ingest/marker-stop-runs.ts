/**
 * The deploy-run check of a marker-stop quiet observation (marker-stop.ts): which deploy-private-ingest-worker deploy
 * attempts could have changed the live Worker around the observation, from the COMPLETE workflow history.
 *
 * Why not requireNoLaterStopDeploy (admission-stop.ts): it reads one page of at most 100 runs filtered by creation date
 * and exempts the named stop run. Here there is no stop run, the history is longer than a page, and a run created
 * before the boundary can be rerun, or still be running, after it. So:
 *
 *   Traversal  every page of `.../workflows/<deploy workflow>/runs?per_page=100&page=n` until the collected count equals
 *              total_count. A changed total_count between pages (drift), an empty or short page before the end
 *              (missing page), a duplicate run id, or a final count other than total_count refuses. No date filter.
 *   Classing   each run's display_title must be exactly `private-ingest plan <sha>` or `private-ingest deploy <sha>`
 *              (the workflow's run-name, 40 lowercase hex); anything else is ambiguous and refuses. Plans change
 *              nothing and are skipped.
 *   Attempts   for a deploy run, EVERY attempt 1..run_attempt is read (`.../runs/<id>/attempts/<n>`): a rerun of an old
 *              run is its own attempt with its own times. Each attempt must be `completed` with a parseable
 *              run_started_at and updated_at; otherwise refuse (in flight or ambiguous).
 *   End time   the attempt's end is max(updated_at, every job's completed_at) over ALL its jobs
 *              (`.../runs/<id>/attempts/<n>/jobs`: one page, 1-99 jobs, count matching the rows, distinct job ids, each
 *              job of attempt n, `completed` with a parseable completed_at; else refuse). Basis: the workflow-run object has no completion field.
 *                - updated_at changes when the run moves to `completed`, so it is at or after that moment; any later
 *                  update only moves it later.
 *                - A job's completed_at is GitHub's own recorded completion time for that job.
 *              An attempt's work cannot outlast its last job, and its completion is recorded at or before updated_at, so
 *              the max of both is at or after the real end. Reporting a later end than the real one can only make
 *              overlap (and so the later PRE start) more likely, never less. This rests on GitHub's API behaviour as
 *              described, not on a documented guarantee.
 *
 * The result, against the evidence boundary and the PRE observation time (both epoch ms):
 *   every deploy attempt must have ended strictly before preObservedMs - PAD, or refuse (deploy_overlap_pre);
 *   overlap = some deploy attempt ended at or after boundaryMs - PAD (this includes the deployment that supplied the
 *     live createdOn: its run ends after it creates the deployment). Then the quiet window starts at the PRE observation
 *     time instead (quietStopAtMs = preObservedMs), recorded independently, and is NEVER an enforcement time; the
 *     per-org evidence and the E7 gap are kept as they are. Without overlap quietStopAtMs = boundaryMs.
 * PAD (1 s) covers GitHub's whole-second times. POST re-runs the same traversal and requires the identical set of
 * attempt identities (run id, attempt number, start, end): any new, missing or changed attempt refuses.
 *
 * Limits: this sees only this workflow's runs. A change to the Worker by any other path (the Cloudflare dashboard, the
 * API with another token, another workflow) is invisible here; the live deployment and version check in
 * marker-stop.ts is what catches a change that took effect. Every error is a fixed code.
 */
import { refuseBacklogOps as refuse, BACKLOG_OPS_STOP_WORKFLOW } from "./backlog-ops.ts";

export type Get = (path: string) => Promise<any>;
export const MARKER_STOP_RUNS_PAD_MS = 1000;
export const MARKER_STOP_RUNS_PAGE = 100;
/** A hard cap on pages (and so on history size): a longer history refuses rather than reading without bound. */
export const MARKER_STOP_RUNS_MAX_PAGES = 50;
const TITLE = /^private-ingest (plan|deploy) [0-9a-f]{40}$/u;

export interface DeployAttempt { runId: string; attempt: number; startedMs: number; endedMs: number }
export interface DeployRuns { totalCount: number; attempts: DeployAttempt[] }

const time = (v: unknown): number | null => {
  if (typeof v !== "string") return null;
  const t = Date.parse(v);
  return Number.isSafeInteger(t) && t > 0 ? t : null;
};

/** Every deploy attempt in the complete history of the deploy workflow (header: traversal, classing, attempts). */
export async function readDeployAttempts(get: Get, repository: string): Promise<DeployRuns> {
  const workflow = BACKLOG_OPS_STOP_WORKFLOW.split("/").at(-1)!;
  const base = `/repos/${repository}/actions/workflows/${workflow}/runs?per_page=${MARKER_STOP_RUNS_PAGE}`;
  const seen = new Set<string>();
  const deploys: Array<{ id: string; attempts: number }> = [];
  let total: number | null = null;
  for (let page = 1; ; page++) {
    if (page > MARKER_STOP_RUNS_MAX_PAGES) refuse("backlog_ops_marker_runs_too_many");
    const listing = await get(`${base}&page=${page}`);
    const runs = listing?.workflow_runs, count = listing?.total_count;
    if (!Array.isArray(runs) || typeof count !== "number" || !Number.isSafeInteger(count) || count < 0) refuse("backlog_ops_marker_runs_shape");
    if (total === null) total = count;
    else if (count !== total) refuse("backlog_ops_marker_runs_drift");
    for (const run of runs as Array<Record<string, unknown>>) {
      const id = typeof run?.id === "number" || typeof run?.id === "string" ? String(run.id) : "";
      if (!/^[0-9]{1,20}$/u.test(id)) refuse("backlog_ops_marker_runs_shape");
      if (seen.has(id)) refuse("backlog_ops_marker_runs_duplicate");
      seen.add(id);
      const title = run.display_title, m = typeof title === "string" ? TITLE.exec(title) : null;
      if (!m) refuse("backlog_ops_marker_runs_ambiguous");
      if (m![1] === "plan") continue;
      const attempts = run.run_attempt;
      if (typeof attempts !== "number" || !Number.isSafeInteger(attempts) || attempts < 1 || attempts > 100) refuse("backlog_ops_marker_runs_ambiguous");
      deploys.push({ id, attempts: attempts as number });
    }
    if (seen.size > total) refuse("backlog_ops_marker_runs_drift");
    if (seen.size === total) break;
    // Not done: a page shorter than a full page before the total is reached is a missing page.
    if (runs.length < MARKER_STOP_RUNS_PAGE) refuse("backlog_ops_marker_runs_missing_page");
  }
  const attempts: DeployAttempt[] = [];
  for (const d of deploys) {
    for (let n = 1; n <= d.attempts; n++) {
      const a = await get(`/repos/${repository}/actions/runs/${d.id}/attempts/${n}`);
      if (String(a?.id) !== d.id || a?.run_attempt !== n) refuse("backlog_ops_marker_runs_ambiguous");
      if (a.status !== "completed") refuse("backlog_ops_marker_runs_in_flight");
      const startedMs = time(a.run_started_at), updatedMs = time(a.updated_at);
      if (startedMs === null || updatedMs === null || updatedMs < startedMs) refuse("backlog_ops_marker_runs_ambiguous");
      const jobs = await get(`/repos/${repository}/actions/runs/${d.id}/attempts/${n}/jobs?per_page=100`);
      const list = jobs?.jobs;
      // One page of this attempt's own jobs (the path names the attempt). An empty listing, more jobs than one page holds,
      // a count that disagrees with the rows, or a duplicate job id is ambiguous and refuses.
      if (!Array.isArray(list) || typeof jobs.total_count !== "number" || list.length === 0 || jobs.total_count !== list.length || list.length >= 100)
        refuse("backlog_ops_marker_runs_jobs");
      const jobIds = new Set<string>();
      let endedMs = updatedMs!;
      for (const j of list as Array<Record<string, unknown>>) {
        const jid = typeof j?.id === "number" || typeof j?.id === "string" ? String(j.id) : "";
        if (!/^[0-9]{1,20}$/u.test(jid) || jobIds.has(jid)) refuse("backlog_ops_marker_runs_jobs");
        jobIds.add(jid);
        if (j.run_attempt !== undefined && j.run_attempt !== n) refuse("backlog_ops_marker_runs_jobs");
        if (j?.status !== "completed") refuse("backlog_ops_marker_runs_in_flight");
        const done = time(j.completed_at);
        if (done === null) refuse("backlog_ops_marker_runs_jobs");
        endedMs = Math.max(endedMs, done!);
      }
      attempts.push({ runId: d.id, attempt: n, startedMs: startedMs!, endedMs });
    }
  }
  return { totalCount: total!, attempts };
}

/**
 * PRE: the quiet window's start (header). preStartedMs is the clock read BEFORE PRE's first live read; preObservedMs is
 * read after PRE's last read. Refuses overlap_pre when any deploy attempt ended at or after preStartedMs - PAD: it ended
 * while (or after) PRE was reading the Worker and markers, so it may still have been taking effect then, and POST could
 * not see it because the deploy history is read last and so already contains it. The quiet window still starts at
 * preObservedMs on a boundary overlap.
 */
export function markerQuietStopAt(runs: DeployRuns, boundaryMs: number, preObservedMs: number, preStartedMs: number): { quietStopAtMs: number; overlap: boolean } {
  if (!Number.isSafeInteger(boundaryMs) || !Number.isSafeInteger(preObservedMs) || !Number.isSafeInteger(preStartedMs) ||
    preObservedMs < boundaryMs || preStartedMs > preObservedMs) refuse("backlog_ops_marker_runs_times");
  let overlap = false;
  for (const a of runs.attempts) {
    if (a.endedMs >= preStartedMs - MARKER_STOP_RUNS_PAD_MS) refuse("backlog_ops_marker_runs_overlap_pre");
    if (a.endedMs >= boundaryMs - MARKER_STOP_RUNS_PAD_MS) overlap = true;
  }
  return { quietStopAtMs: overlap ? preObservedMs : boundaryMs, overlap };
}

const identity = (a: DeployAttempt) => `${a.runId}:${a.attempt}:${a.startedMs}:${a.endedMs}`;

/** POST: the identical set of deploy attempts as PRE (no new, missing or changed attempt). */
export function checkDeployAttemptsUnchanged(pre: DeployRuns, post: DeployRuns): void {
  const a = pre.attempts.map(identity).sort(), b = post.attempts.map(identity).sort();
  if (a.length !== b.length || a.some((v, i) => v !== b[i])) refuse("backlog_ops_marker_runs_changed");
}
