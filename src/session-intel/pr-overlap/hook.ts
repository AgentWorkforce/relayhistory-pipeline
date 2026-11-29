/**
 * Overlap alerts inside the analysis runner.
 *
 * - `overlapSessionHook`: after a session analysis completes, each pull request the session opened (relayfacts'
 *   created-PR facts) is checked in the job's own workspace.
 * - `overlapPollTick`: once a tick, the configured repositories' pull requests opened within LATE_MS are checked,
 *   for the ones no session saw. It runs under the deployment's own workspace (the allow-list decides).
 *
 * Both share `checkOpened`'s claim, so each pull request is judged and warned about at most once. Never throws:
 * failures are counts, so overlap alerts can never fail an analysis job or a tick.
 */
import type { AnalysisJob, AnalysisJobOutput } from "../../session-analysis/processor.ts";
import { extractSessionFacts } from "../../relayfacts/features/extract.ts";
import { checkOpened, LATE_MS, type AlertDeps } from "./alert.ts";
import { openedBySession } from "./opened.ts";

const bump = (counts: Record<string, number>, key: string) => { counts[key] = (counts[key] ?? 0) + 1; };

export function overlapSessionHook(deps: AlertDeps, counts: Record<string, number>) {
  return async (job: AnalysisJob, output: AnalysisJobOutput): Promise<void> => {
    try {
      if (!deps.allowed(job.workspaceId)) return;
      for (const opened of openedBySession(extractSessionFacts(output.result.analysis))) {
        try { bump(counts, `overlap_${(await checkOpened(opened, job.workspaceId, deps)).status}`); }
        catch { bump(counts, "overlap_failed"); }
      }
    } catch { bump(counts, "overlap_failed"); }
  };
}

/** The poll runs at most this often, however fast the runner ticks (the EKS runner ticks every few seconds). */
export const POLL_EVERY_MS = 60_000;

export function overlapPollTick(deps: AlertDeps & { repos: readonly string[]; workspaceId: string }) {
  let last = -Infinity;
  return async (counts: Record<string, number>): Promise<void> => {
    if (!deps.allowed(deps.workspaceId)) return;
    const started = deps.now().getTime();
    if (started - last < POLL_EVERY_MS) return;
    last = started;
    // One read of each repository per tick: checkOpened reuses it instead of reading again for every recent PR.
    const read = new Map<string, Promise<Awaited<ReturnType<AlertDeps["listPrs"]>>>>();
    const tick: AlertDeps = { ...deps, listPrs: (repo) => { let r = read.get(repo); if (!r) { r = deps.listPrs(repo); read.set(repo, r); } return r; } };
    for (const repo of deps.repos) {
      try {
        const now = deps.now().getTime();
        const recent = (await tick.listPrs(repo)).filter((p) => p.closedAt === null && now - Date.parse(p.createdAt) <= LATE_MS);
        for (const p of recent) {
          try { bump(counts, `overlap_${(await checkOpened({ repo, number: p.number, seenAt: new Date(now).toISOString(), via: "github" }, deps.workspaceId, tick)).status}`); }
          catch { bump(counts, "overlap_failed"); }
        }
      } catch { bump(counts, "overlap_poll_failed"); }
    }
  };
}
