// GitHub Actions half of flows/ci.flow.ts. Adapted from relay-app's
// flows/lib/remote-ci.mjs (flows/README.md): the snapshot, the sweep and the
// wait are unchanged; what is dispatched and the pre-push checks are this repo's.
//
//   node flows/lib/remote-ci.mjs watch <base-sha> <workflow file>[,<workflow file>...]
//
// Work lands on main as one squash commit and this repository takes no pull
// requests (AGENTS.md), so there is no branch to run CI on. Instead:
//
// 1. Snapshot the working tree as a commit without touching HEAD, the index
//    or the files: tracked edits plus whatever is staged, so stage a new file
//    for GitHub to see it. Untracked files are never pushed.
// 2. Refuse to push a snapshot that holds machine-local state, a secret-like
//    file, or a production identifier (the repository is public), then push it
//    to a throwaway ci/<sha> branch and dispatch the workflows there
//    (workflow_dispatch; ci.yml and pg-proof.yml carry the trigger). GitHub
//    dispatches a workflow by file name only once its trigger is on the default
//    branch, so the change that adds the trigger is gated by main's own push run.
// 3. Wait (up to two hours) for exactly the dispatched runs, print the failed
//    jobs' log tails and then one verdict line per run, delete the branch, and
//    exit 1 unless every run passed. A SIGTERM or SIGINT (the fleet stopping
//    this step) deletes the branch too, and each watch first sweeps snapshot
//    branches an earlier, harder kill left behind.
//
//   node flows/lib/remote-ci.mjs idle
//
// The idle check AGENTS.md ("Overlapping runs") asks for before a dispatch:
// it reads every run of both gate workflows, then re-checks the newest runs,
// every unfinished state and the wedged runs themselves, and exits 0 with
// IDLE only when none is unfinished other than the original queued attempts
// of the WEDGED_RUNS GitHub will not end. Changed or unverifiable evidence
// prints NOT IDLE (freeze). It grants no authority to dispatch.
import { execFileSync } from "node:child_process";
import { copyFileSync, existsSync, mkdtempSync, rmSync, statSync, utimesSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { MACHINE_LOCAL } from "./changes.ts";

// Failed-job logs run to megabytes; the default 1 MB buffer would throw them away.
const sh = (cmd, args, env) =>
  execFileSync(cmd, args, {
    encoding: "utf8", stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, ...env }, maxBuffer: 256 * 1024 * 1024,
  }).trim();
const git = (args, env) => sh("git", args, env);
const gh = (...args) => sh("gh", args);
const sleep = (ms) => new Promise((done) => setTimeout(done, ms));
// The listing is polled for up to two hours; a few failures in a row are a
// passing API hiccup, not a verdict.
const LISTING_RETRIES = 10;

/** The workflows the gate may dispatch, by file, and the run name GitHub lists each under. */
export const WORKFLOWS = { "ci.yml": "ci", "pg-proof.yml": "pg-proof" };

/**
 * A commit of HEAD plus the working tree's tracked and staged changes, and
 * any untracked, non-ignored files under `include`; HEAD, the index and the
 * files are untouched.
 */
export function snapshot(include = []) {
  const scratch = mkdtempSync(join(tmpdir(), "relay-ci-index-"));
  try {
    const index = join(scratch, "index");
    const real = git(["rev-parse", "--git-path", "index"]);
    if (existsSync(real)) {
      copyFileSync(real, index);
      // Keep the index's own timestamp: git trusts an entry's stat data only
      // when the file is older than the index, so a fresh copy would hide an
      // edit made in the same instant the real index was written.
      const { atime, mtime } = statSync(real);
      utimesSync(index, atime, mtime);
    }
    const env = { GIT_INDEX_FILE: index };
    git(["add", "--update", "--", "."], env);
    const extra = include.length
      ? git(["ls-files", "--others", "--exclude-standard", "-z", "--", ...include], env).split("\0").filter(Boolean)
      : [];
    if (extra.length) git(["add", "--", ...extra], env);
    const tree = git(["write-tree"], env);
    return git(["commit-tree", tree, "-p", "HEAD", "-m", "CI snapshot (flows/ci.flow.ts)"]);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

/** ci.yml's "nothing secret-like committed" guard, widened: env files, keys, credentials files. */
export const SECRET_LIKE = /(^|\/)(\.env(\.[^/]*)?|inputs\.json|[^/]*\.(pem|key|p12|pfx)|id_(rsa|dsa|ecdsa|ed25519)|\.npmrc|\.netrc|\.pypirc|credentials(\.json)?)$/;
const SECRET_ALLOWED = /(^|\/)\.env\.example$/;

/**
 * The one reviewed tracked .npmrc that may publish (#213's scope-registry line, no credential): bound to its exact
 * path, regular-file mode and blob, so any other content, mode, object type or path fails closed.
 */
const REVIEWED_NPMRC = Object.freeze({ path: "agent/.npmrc", mode: "100644", type: "blob", object: "5b0a9766e5c5cf8dcf786b235f69fea7d6920187" });
/** True only when `entry` (one `git ls-tree` line for the snapshot) is exactly the reviewed agent/.npmrc. */
export function reviewedNpmrc(entry) {
  const m = /^(\d{6}) (\w+) ([0-9a-f]{40})\t(.+)$/.exec(entry);
  return !!m && m[1] === REVIEWED_NPMRC.mode && m[2] === REVIEWED_NPMRC.type && m[3] === REVIEWED_NPMRC.object && m[4] === REVIEWED_NPMRC.path;
}

/**
 * Why a snapshot must not leave this machine, or "" when it may. The remote
 * is public (and a sandbox upload leaves too): machine-local state and
 * secret-like files never go; the engine roots must pass the production
 * identifier guard; and no line the snapshot adds over `base`, in any file,
 * may carry a production identifier. The guard is gate code (publish-guard.mjs
 * beside this file), never the snapshot's own script.
 */
export async function refuseToPublish(sha, base, root = ".") {
  const files = git(["-C", root, "ls-tree", "-r", "--name-only", sha]).split("\n");
  const local = files.filter((file) => MACHINE_LOCAL.some((dir) => file === dir || file.startsWith(`${dir}/`) || file.includes(`/${dir}/`)));
  if (local.length) return `the snapshot holds machine-local state (${local.slice(0, 5).join(", ")}); unstage it`;
  const secret = files.filter((file) => SECRET_LIKE.test(file) && !SECRET_ALLOWED.test(file)
    && !(file === REVIEWED_NPMRC.path && reviewedNpmrc(git(["-C", root, "ls-tree", sha, "--", file]))));
  if (secret.length) return `the snapshot holds secret-like files (${secret.slice(0, 5).join(", ")}); unstage them`;
  try {
    const { addedHits } = await import("./publish-guard.mjs");
    const guard = await import(new URL("../../scripts/check-engine-identifiers.ts", import.meta.url).href);
    const hits = [...guard.scanRepository(root), ...(base ? addedHits(root, base, sha) : [])];
    if (hits.length) return `production identifiers, so nothing was published:\n${hits.slice(0, 10).map((h) => `${h.path}:${h.line} (${h.kind})`).join("\n")}`;
  } catch (error) {
    return `the identifier guard could not run, so nothing was published: ${error.message}`;
  }
  return "";
}

const STALE_SNAPSHOT_SECONDS = 3 * 60 * 60;

/**
 * Snapshot branches this checkout left behind: named `ci/<first 12 of their
 * own sha>`, the commit made here (so present locally), and older than any
 * watch can last. Another agent's in-flight snapshot, or a teammate's
 * ci/<topic> branch, is never among them.
 */
export function staleSnapshots(lsRemote, now = Date.now() / 1000) {
  return lsRemote
    .split("\n")
    .map((line) => line.split(/\s+/))
    .filter(([sha, ref]) => {
      if (!sha || ref !== `refs/heads/ci/${sha.slice(0, 12)}`) return false;
      try {
        return now - Number(git(["show", "-s", "--format=%ct", sha])) > STALE_SNAPSHOT_SECONDS;
      } catch {
        return false; // not made here
      }
    })
    .map(([, ref]) => ref.slice("refs/heads/".length));
}

const deleteBranch = (branch) => {
  try {
    git(["push", "--quiet", "origin", "--delete", branch]);
  } catch (error) {
    console.log(`could not delete ${branch}: ${error.message}`);
  }
};

/** The newest run per dispatched workflow, among runs created after `since`. */
export function latestRuns(runs, since, workflows) {
  const byWorkflow = new Map();
  for (const run of runs) {
    if (run.createdAt < since || !workflows.includes(run.workflowName)) continue;
    const seen = byWorkflow.get(run.workflowName);
    if (!seen || run.databaseId > seen.databaseId) byWorkflow.set(run.workflowName, run);
  }
  return [...byWorkflow.values()];
}

/**
 * Gate runs GitHub lists as queued but will not end: queued since 2026-12-07 on a commit long gone, they refuse
 * `gh run cancel` ("completed"), force-cancel (409, "not been queued yet") and delete (403). The idle check (AGENTS.md,
 * "Overlapping runs") ignores a run only while it is exactly this original attempt: the same id, in its own workflow,
 * with the same creation time, run_attempt 1 and status `queued`. A rerun, or either run leaving `queued`, counts as
 * busy again. Remove an entry once GitHub lists that run as completed or gone.
 */
export const WEDGED_RUNS = Object.freeze([
  Object.freeze({ file: "ci.yml", id: 47900218750, createdAt: "2026-12-07T19:22:00Z" }),
  Object.freeze({ file: "pg-proof.yml", id: 47900221129, createdAt: "2026-12-07T19:22:01Z" }),
]);
const RUNS_PAGE = 100;

/** Whether `run` (a REST workflow run listed for `file`) is one of the WEDGED_RUNS, still in its original queued attempt. */
export function wedged(file, run) {
  return !runGap(file, run) && WEDGED_RUNS.some((w) => w.file === file && w.id === run.id && w.createdAt === run.created_at &&
    run.run_attempt === 1 && run.status === "queued");
}

/** Why `run` is not a well-formed REST run of `file`'s own workflow (its actual path), or "" when it is. */
function runGap(file, run) {
  if (!Number.isSafeInteger(run?.id) || typeof run.status !== "string" || !run.status ||
    !Number.isSafeInteger(run.run_attempt) || typeof run.created_at !== "string") return "malformed run";
  if (run.path !== `.github/workflows/${file}`) return "a run of another workflow";
  return "";
}

/**
 * Why `page` is not one well-formed page of `file`'s runs, or "": total_count a nonnegative safe integer, at most a
 * page of runs, each well-formed (runGap) and not already in `seen` (ids across the pages of one listing).
 */
function pageGap(file, page, seen = new Set()) {
  if (!Number.isSafeInteger(page?.total_count) || page.total_count < 0) return "total_count is not a nonnegative integer";
  if (!Array.isArray(page.workflow_runs) || page.workflow_runs.length > RUNS_PAGE) return "malformed page";
  for (const run of page.workflow_runs) {
    const gap = runGap(file, run);
    if (gap) return gap;
    if (seen.has(run.id)) return "a run was listed twice (the listing shifted)";
    seen.add(run.id);
  }
  return "";
}

/**
 * The idle check over complete, unfiltered run listings: one entry per gate workflow, `{ file, pages }`, where pages
 * are GitHub's /actions/workflows/<file>/runs responses in order. Every run is listed whatever its status, so a run
 * moving between unfinished states while the pages are read cannot slip between two filtered reads.
 *
 * A listing counts only when it is provably complete: every page carries the same total_count, a nonnegative safe
 * integer; the runs are unique, each with a safe integer id, a string status, run_attempt and created_at, and this
 * workflow's path; and their number is exactly total_count. Anything else (a run created or deleted while paging,
 * a malformed run, a short or padded listing) goes into `incomplete`.
 *
 * `busy` holds every unfinished run that is not wedged (above), `ignored` the wedged ids seen. Idle means `busy` and
 * `incomplete` are both empty; it is one input to the protected-window accounting, never an authority to dispatch.
 */
export function idleVerdict(listings) {
  const busy = [], ignored = [], incomplete = [];
  for (const { file, pages } of listings) {
    const why = listingGap(file, pages);
    if (why) {
      incomplete.push(`${file}: ${why}`);
      continue;
    }
    for (const run of pages.flatMap((p) => p.workflow_runs)) {
      if (run.status === "completed") continue;
      if (wedged(file, run)) ignored.push(run.id);
      else busy.push({ file, id: run.id, status: run.status, attempt: run.run_attempt, url: run.html_url });
    }
  }
  return { busy, ignored, incomplete };
}

/** Why a listing is not provably complete, or "" when it is (see idleVerdict). */
function listingGap(file, pages) {
  if (!Array.isArray(pages) || !pages.length) return "no pages";
  const total = pages[0]?.total_count;
  const seen = new Set();
  for (const page of pages) {
    const gap = pageGap(file, page, seen);
    if (gap) return gap;
    if (page.total_count !== total) return "total_count changed while paging";
  }
  if (seen.size !== total) return `listed ${seen.size} runs of total_count ${total}`;
  return "";
}

const runsPath = (file, page) => `repos/{owner}/{repo}/actions/workflows/${file}/runs?per_page=${RUNS_PAGE}&page=${page}`;
const statePath = (file, state) => `repos/{owner}/{repo}/actions/workflows/${file}/runs?status=${state}&per_page=${RUNS_PAGE}`;
const runPath = (id) => `repos/{owner}/{repo}/actions/runs/${id}`;
// A failed read throws: an unreadable workflow is never taken for an idle one.
const ghJson = (path) => JSON.parse(gh("api", path));

/**
 * Reads one gate workflow's complete run listing, page by page, with `getJson(path)` (gh by default). It stops at
 * total_count, at an empty page, or one page past what total_count allows; idleVerdict judges the result.
 */
export function listRuns(file, getJson = ghJson) {
  const pages = [];
  for (let page = 1; ; page++) {
    const body = getJson(runsPath(file, page));
    pages.push(body);
    const total = pages[0]?.total_count;
    const seen = pages.reduce((n, p) => n + (Array.isArray(p?.workflow_runs) ? p.workflow_runs.length : 0), 0);
    if (!Number.isSafeInteger(total) || total < 0 || seen >= total || !body?.workflow_runs?.length) return pages;
    if (page > Math.ceil(total / RUNS_PAGE)) return pages;
  }
}

/** Every run status GitHub counts as unfinished, for the final check's filtered reads. */
export const ACTIVE_STATES = Object.freeze(["queued", "waiting", "pending", "requested", "in_progress"]);
/** The final check must finish within this, or its evidence is stale. */
export const FRESHNESS_BUDGET_MS = 30_000;

/**
 * The final freshness check, run after a complete scan read idle and immediately before IDLE is reported: the scan
 * takes minutes and its pages are read at different times, so a run that started, was rerun or was picked up after
 * its page was read is invisible to it. For each workflow it re-reads (a few seconds, bounded by
 * FRESHNESS_BUDGET_MS):
 *   - the newest page: the same total_count and the same newest run ids, in order, as the scan's first page, so no
 *     run was created or deleted since the scan;
 * Every page and record it reads is validated as the scan's are (well-formed unique runs of that workflow's own path,
 * a nonnegative safe total), and ids are compared as numbers, strictly and in order.
 *   - every unfinished state (status-filtered, complete pages only): any run there other than a wedged original
 *     attempt in `queued` is busy, which also covers an older run rerun during the scan;
 * and each wedged run the scan ignored, directly by id, which must still be its original queued attempt.
 * `busy` holds what is running now; `changed` holds evidence that changed or could not be verified (freeze).
 */
export function freshness(scan, ignored, getJson = ghJson, now = Date.now) {
  const busy = [], changed = [];
  const started = now();
  // Both sides are validated pages, so ids are safe integers: compared strictly, in order.
  const sameIds = (a, b) => a.length === b.length && a.every((run, i) => run.id === b[i].id);
  for (const { file, pages } of scan) {
    const before = pages[0];
    const first = getJson(runsPath(file, 1));
    const firstGap = pageGap(file, first);
    if (firstGap) changed.push(`${file} newest page: ${firstGap}`);
    else if (first.total_count !== before.total_count) changed.push(`${file}: total_count ${before.total_count} -> ${first.total_count}`);
    else if (!sameIds(first.workflow_runs, before.workflow_runs)) changed.push(`${file}: the newest runs changed`);
    for (const state of ACTIVE_STATES) {
      const page = getJson(statePath(file, state));
      const gap = pageGap(file, page);
      if (gap || page.total_count !== page.workflow_runs.length) {
        changed.push(`${file} ${state}: listing unverifiable${gap ? ` (${gap})` : ""}`);
        continue;
      }
      for (const run of page.workflow_runs) {
        if (state === "queued" && wedged(file, run)) continue;
        busy.push({ file, id: run.id, status: run.status, attempt: run.run_attempt, url: run.html_url });
      }
    }
  }
  for (const w of WEDGED_RUNS.filter((w) => ignored.includes(w.id))) {
    const run = getJson(runPath(w.id));
    // wedged() checks the run's own path, so a record of another workflow (or none) never passes.
    if (run?.id !== w.id || !wedged(w.file, run)) changed.push(`${w.file} run ${w.id} is no longer its original queued attempt`);
  }
  const spent = now() - started;
  if (!(spent <= FRESHNESS_BUDGET_MS)) changed.push(`the final check took ${spent} ms (budget ${FRESHNESS_BUDGET_MS} ms)`);
  return { busy, changed };
}

/**
 * The idle check against GitHub, for this checkout's repository: a complete scan (idleVerdict), then, only if it
 * read idle, the final freshness check. `changed` is non-empty when the evidence moved or could not be verified.
 */
export function idle(files = Object.keys(WORKFLOWS), getJson = ghJson, now = Date.now) {
  const scan = files.map((file) => ({ file, pages: listRuns(file, getJson) }));
  const verdict = idleVerdict(scan);
  if (verdict.busy.length || verdict.incomplete.length) return { ...verdict, changed: [] };
  const fresh = freshness(scan, verdict.ignored, getJson, now);
  return { ...verdict, busy: fresh.busy, changed: fresh.changed };
}

/** The workflow files to dispatch, validated against WORKFLOWS. */
export function parseWorkflows(csv) {
  const files = String(csv ?? "").split(",").map((s) => s.trim()).filter(Boolean);
  if (!files.length) throw new Error("nothing to dispatch");
  for (const file of files) if (!Object.hasOwn(WORKFLOWS, file)) throw new Error(`not a gate workflow: ${file}`);
  return files;
}

async function watch(base, csv) {
  if (!/^[0-9a-f]{40}$/.test(base ?? "")) throw new Error(`watch needs the merge base as a full sha, got ${base}`);
  const files = parseWorkflows(csv);
  const workflows = files.map((file) => WORKFLOWS[file]);
  // Snapshots a SIGKILL stopped before they could clean up. Best effort: a
  // failed sweep must not stop this run.
  try {
    for (const stale of staleSnapshots(git(["ls-remote", "--heads", "origin", "ci/*"]))) deleteBranch(stale);
  } catch (error) {
    console.log(`could not sweep old snapshot branches: ${error.message}`);
  }
  const sha = snapshot();
  const refused = await refuseToPublish(sha, base);
  if (refused) throw new Error(refused);
  const branch = `ci/${sha.slice(0, 12)}`;
  git(["push", "--quiet", "origin", `${sha}:refs/heads/${branch}`]);
  // The runs seen so far: a stop cancels the ones still going, as the deadline does.
  let runs = [];
  const cancelRunning = () => {
    for (const run of runs.filter((r) => r.status !== "completed")) {
      try { gh("run", "cancel", String(run.databaseId)); } catch (error) { console.log(`could not cancel run ${run.databaseId}: ${error.message}`); }
    }
  };
  const stop = (signal) => {
    cancelRunning();
    deleteBranch(branch);
    process.exit(signal === "SIGINT" ? 130 : 143);
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  // Every other exit below, including a thrown error, goes through this finally.
  try {
    // Generous: runs are matched by the snapshot's own sha, and a local clock
    // running ahead of GitHub's must not hide them.
    const since = new Date(Date.now() - 10 * 60_000).toISOString();
    for (const file of files) gh("workflow", "run", file, "--ref", branch);
    console.log(`Testing snapshot ${sha} on ${branch} (merge base ${base}): ${workflows.join(", ")}`);

    const deadline = Date.now() + 120 * 60_000;
    let misses = 0;
    for (;;) {
      let listed;
      try {
        listed = JSON.parse(gh(
          "run", "list", "--commit", sha, "--event", "workflow_dispatch", "--limit", "50",
          "--json", "databaseId,workflowName,status,conclusion,url,createdAt",
        ));
        misses = 0;
      } catch (error) {
        if (++misses > LISTING_RETRIES) throw new Error(`could not list runs ${misses} times in a row: ${error.message}`);
      }
      if (listed) {
        runs = latestRuns(listed, since, workflows);
        if (runs.length === workflows.length && runs.every((run) => run.status === "completed")) break;
      }
      if (Date.now() > deadline) {
        // Never leave a dispatched run going past the gate's own deadline.
        cancelRunning();
        throw new Error(`GitHub Actions still running after two hours on ${sha}; the dispatched runs were cancelled`);
      }
      await sleep(30_000);
    }
    for (const run of runs.filter((r) => r.conclusion !== "success")) {
      try {
        console.log(gh("run", "view", String(run.databaseId), "--log-failed").split("\n").slice(-80).join("\n"));
      } catch (error) {
        const partial = String(error.stdout ?? "").trim();
        console.log(partial ? partial.split("\n").slice(-80).join("\n") : `could not read the failed log: ${error.message}`);
      }
    }
    // Last, so a size-capped tail of this output always keeps them.
    for (const run of runs) {
      console.log(`${run.conclusion === "success" ? "PASS" : "FAIL"} ${run.workflowName}: ${run.conclusion} ${run.url}`);
    }
    return runs.every((run) => run.conclusion === "success");
  } finally {
    // Runs and their logs outlive the branch; only the ref is removed.
    deleteBranch(branch);
  }
}

/** Whether every gate workflow carries workflow_dispatch on the given ref (the default branch): else main's push run gates. */
export function dispatchable(ref = "origin/main") {
  return Object.keys(WORKFLOWS).every((file) => {
    try {
      return /^\s*workflow_dispatch\s*:/m.test(git(["show", `${ref}:.github/workflows/${file}`]));
    } catch {
      return false;
    }
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [command, base, csv] = process.argv.slice(2);
  try {
    if (command === "watch") process.exitCode = (await watch(base, csv)) ? 0 : 1;
    else if (command === "dispatchable") console.log(dispatchable(base || undefined) ? 1 : 0);
    else if (command === "idle") {
      const { busy, ignored, incomplete, changed } = idle();
      for (const run of busy) console.log(`busy ${run.file} run ${run.id} attempt ${run.attempt} ${run.status} ${run.url ?? ""}`.trim());
      for (const listing of incomplete) console.log(`unreadable listing: ${listing}`);
      for (const what of changed) console.log(`changed or unverifiable: ${what}`);
      if (ignored.length) console.log(`ignored wedged run(s): ${ignored.join(", ")}`);
      const freeze = incomplete.length || changed.length;
      console.log(freeze ? "NOT IDLE (freeze: evidence changed or unverifiable)" : busy.length ? "NOT IDLE" : "IDLE");
      process.exitCode = busy.length || freeze ? 1 : 0;
    }
    else throw new Error("usage: remote-ci.mjs watch <base-sha> <workflow>[,<workflow>] | dispatchable [ref] | idle");
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
