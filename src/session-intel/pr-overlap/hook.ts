/**
 * Overlap alerts inside the analysis runner, under one deadline per tick.
 *
 * `overlapTick(deps, counts, budgetMs)` gives one tick its session hook and its poll, sharing a single AbortSignal
 * that fires `budgetMs` after the tick's first overlap work. Every GitHub read, judge call and delivery takes that
 * signal, and every await is also raced against it, so overlap work can never hold a tick past its budget, even
 * when a dependency ignores the signal. Analysis jobs never wait on it beyond that.
 *
 * - `session`: after a session analysis completes, each pull request the session opened (relayfacts' created-PR
 *   facts) in a configured repository is checked in the job's own workspace.
 * - `poll`: at most once a minute, the configured repositories' pull requests opened within LATE_MS are checked, for
 *   the ones no session saw, under the deployment's own workspace (the allow-list decides).
 *
 * Never throws: failures and deadlines are counts (`overlap_<status>`, `overlap_failed`, `overlap_poll_failed`).
 */
import type { AnalysisJob, AnalysisJobOutput } from "../../session-analysis/processor.ts";
import { extractSessionFacts } from "../../relayfacts/features/extract.ts";
import { checkOpened, LATE_MS, type AlertDeps, type ForgePr } from "./alert.ts";
import { openedBySession } from "./opened.ts";

/** All overlap work in one tick, session hooks and poll together: well inside the 300 s function timeout analysis shares. */
export const TICK_BUDGET_MS = 60_000;
/** The poll runs at most this often, however fast the runner ticks (the EKS runner ticks every few seconds). */
export const POLL_EVERY_MS = 60_000;
/** Repositories one poll serves: each gets an equal slice of the tick budget, at least 5 s (config.ts enforces it). */
export const MAX_POLL_REPOS = 12;

const bump = (counts: Record<string, number>, key: string) => { counts[key] = (counts[key] ?? 0) + 1; };

class OutOfTime extends Error {}
/** The promise, or OutOfTime as soon as the signal fires: a dependency that ignores the signal cannot hold the tick. */
function within<T>(work: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) { work.catch(() => {}); return Promise.reject(new OutOfTime()); }
  return new Promise<T>((resolve, reject) => {
    const stop = () => reject(new OutOfTime());
    signal.addEventListener("abort", stop, { once: true });
    work.then((v) => { signal.removeEventListener("abort", stop); resolve(v); }, (e) => { signal.removeEventListener("abort", stop); reject(e); });
  });
}
const status = async (work: Promise<{ status: string }>, signal: AbortSignal) => {
  try { return `overlap_${(await within(work, signal)).status}`; }
  catch (e) { return e instanceof OutOfTime || signal.aborted ? "overlap_out-of-time" : "overlap_failed"; }
};

export interface OverlapPollState { last: number }
export interface OverlapTick {
  session(job: AnalysisJob, output: AnalysisJobOutput): Promise<void>;
  poll(): Promise<void>;
}

export function overlapTick(
  deps: AlertDeps & { repos: readonly string[]; pollWorkspace: string },
  counts: Record<string, number>,
  pollState: OverlapPollState,
  budgetMs: number = TICK_BUDGET_MS,
): OverlapTick {
  const repos = new Set(deps.repos.map((r) => r.toLowerCase()));
  let signal: AbortSignal | null = null;
  // The deadline starts with the tick's first overlap work, not when the tick was built.
  const deadline = () => (signal ??= AbortSignal.timeout(budgetMs));
  // One read of each repository per tick, shared by the hook and the poll.
  const reads = new Map<string, Promise<ForgePr[]>>();
  const tick: AlertDeps = { ...deps, listPrs: (repo, s) => { const k = repo.toLowerCase(); let r = reads.get(k); if (!r) { r = deps.listPrs(repo, s); r.catch(() => reads.delete(k)); reads.set(k, r); } return r; } };
  return {
    async session(job, output) {
      try {
        if (!deps.allowed(job.workspaceId)) return;
        const s = deadline();
        for (const opened of openedBySession(extractSessionFacts(output.result.analysis))) {
          if (!repos.has(opened.repo.toLowerCase())) { bump(counts, "overlap_other_repo"); continue; }
          bump(counts, await status(checkOpened(opened, job.workspaceId, tick, s), s));
        }
      } catch { bump(counts, "overlap_failed"); }
    },
    async poll() {
      if (!deps.allowed(deps.pollWorkspace)) return;
      const started = deps.now().getTime();
      if (started - pollState.last < POLL_EVERY_MS) { bump(counts, "overlap_poll_skipped"); return; }
      pollState.last = started;
      const s = deadline();
      // Fair progress: every repository gets its own equal slice of the budget, so one that stalls (even ignoring
      // its signal) costs only its slice, and the order rotates with the clock, so it holds across cold starts.
      const n = deps.repos.length, slice = Math.floor(budgetMs / Math.max(1, n));
      const first = Math.floor(started / POLL_EVERY_MS) % Math.max(1, n);
      for (let i = 0; i < n; i++) {
        if (s.aborted) { bump(counts, "overlap_out-of-time"); return; }
        const repo = deps.repos[(first + i) % n]!;
        const rs = AbortSignal.any([s, AbortSignal.timeout(slice)]);
        let recent: ForgePr[];
        try {
          const now = deps.now().getTime();
          recent = (await within(tick.listPrs(repo, rs), rs)).filter((p) => p.closedAt === null && now - Date.parse(p.createdAt) <= LATE_MS);
        } catch (e) { bump(counts, e instanceof OutOfTime || rs.aborted ? "overlap_out-of-time" : "overlap_poll_failed"); continue; }
        bump(counts, "overlap_poll_read");
        for (const p of recent)
          bump(counts, await status(checkOpened({ repo, number: p.number, seenAt: deps.now().toISOString(), via: "github" }, deps.pollWorkspace, tick, rs), rs));
      }
    },
  };
}
