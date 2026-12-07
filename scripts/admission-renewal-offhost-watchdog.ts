/**
 * Off-host dead-man for the admission renewal autopilot (.github/workflows/admission-renewal-watchdog.yml).
 *
 * The autopilot runs on one host; that host cannot report its own death. This check runs on GitHub's schedule,
 * read-only (GITHUB_TOKEN with actions:read and contents:read, no secret, no environment, never dispatches or
 * writes). It reads the sanitized receipts of recent successful ingest-admission-renewal.yml runs and fails (GitHub
 * then notifies) unless the newest VALIDATED successful read-back receipt is under 48 hours old and shows at least
 * 7 days to expiry. A successful plan or renew run does not count: only a read-back proves the roster's state.
 *
 * Dependency-free on purpose: the workflow runs it with bun and the gh CLI, without installing the repository.
 */

import { spawnSync } from "node:child_process";

const DAY = 24 * 60 * 60 * 1000;
export const OFFHOST_READBACK_MAX_AGE_MS = 2 * DAY;
export const OFFHOST_MIN_REMAINING_MS = 7 * DAY;

/** One renewal-workflow run as GitHub lists it, and its downloaded receipt (null when missing or unreadable). */
export interface ObservedRun {
  runId: string; createdAt: string; receipt: unknown;
  headBranch?: string; headSha?: string; event?: string; conclusion?: string;
}

const iso = (v: unknown) => (typeof v === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/u.test(v) ? Date.parse(v) : Number.NaN);

/** Pure: is this receipt a successful, internally consistent read-back? Returns its expiry (ms) or null. */
export function validatedReadbackExpiry(receipt: unknown): number | null {
  if (typeof receipt !== "object" || receipt === null) return null;
  const r = receipt as Record<string, unknown>;
  if (r.status !== "ADMISSION_RENEWAL_READBACK" || r.mode !== "readback" || r.drift !== null || r.committed !== false) return null;
  if (typeof r.admissionRows !== "number" || !(r.admissionRows > 0)) return null;
  const min = iso(r.admissionMinValidUntil), max = iso(r.admissionMaxValidUntil);
  const policy = iso(r.policyValidUntilAfter ?? r.policyValidUntilBefore);
  if (!Number.isFinite(min) || min !== max || min !== policy) return null;
  return min;
}

/** Pure: null when healthy, otherwise the reason the watchdog fails. Runs are newest first. */
export function offHostVerdict(runs: readonly ObservedRun[], now: number): string | null {
  for (const run of runs) {
    // Provenance: only a successful workflow_dispatch run on main counts, and its receipt must name that run's SHA.
    if (run.headBranch !== "main" || run.event !== "workflow_dispatch" || run.conclusion !== "success") continue;
    if (typeof run.headSha !== "string" || (run.receipt as { sha?: unknown } | null)?.sha !== run.headSha) continue;
    const expiry = validatedReadbackExpiry(run.receipt);
    if (expiry === null) continue;
    const created = Date.parse(run.createdAt);
    if (!Number.isFinite(created) || now - created > OFFHOST_READBACK_MAX_AGE_MS)
      return `newest validated read-back (run ${run.runId}) is older than 48 hours: the autopilot is not running`;
    if (expiry - now < OFFHOST_MIN_REMAINING_MS)
      return `admission expires ${new Date(expiry).toISOString()} (under 7 days) per read-back run ${run.runId}: renewal is overdue`;
    return null;
  }
  return "no validated successful read-back receipt among recent renewal runs: the autopilot is not running";
}

function gh(args: string[]): string {
  const p = spawnSync("gh", args, { encoding: "utf8", timeout: 60_000, killSignal: "SIGKILL", maxBuffer: 64 * 1024 * 1024 });
  if (p.error || p.status !== 0) throw new Error(`gh ${args[0]} failed: ${p.error?.message ?? p.stderr?.slice(0, 300)}`);
  return p.stdout;
}

if (import.meta.main) {
  const repo = process.env.GITHUB_REPOSITORY ?? "";
  const listed = JSON.parse(gh(["api",
    `repos/${repo}/actions/workflows/ingest-admission-renewal.yml/runs?branch=main&event=workflow_dispatch&status=success&per_page=30`]));
  const runs: ObservedRun[] = [];
  for (const r of listed.workflow_runs ?? []) {
    let receipt: unknown = null;
    const dir = `${process.env.RUNNER_TEMP ?? "/tmp"}/renewal-receipt-${r.id}`;
    try {
      gh(["run", "download", String(r.id), "-R", repo, "-n", "ingest-admission-renewal", "-D", dir]);
      receipt = JSON.parse(await Bun.file(`${dir}/ingest-admission-renewal.json`).text());
    } catch { /* an expired or missing artifact is simply not a validated read-back */ }
    runs.push({ runId: String(r.id), createdAt: String(r.created_at), receipt,
      headBranch: String(r.head_branch), headSha: String(r.head_sha), event: String(r.event), conclusion: String(r.conclusion) });
  }
  runs.sort((a, b) => Date.parse(b.createdAt) - Date.parse(a.createdAt));
  const verdict = offHostVerdict(runs, Date.now());
  if (verdict === null) console.log("admission_renewal_offhost_watchdog ok");
  else { console.error(`admission_renewal_offhost_watchdog FAIL: ${verdict}`); process.exitCode = 1; }
}
