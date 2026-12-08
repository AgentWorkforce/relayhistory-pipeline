// Verifier for .github/workflows/publish-image-release-branch.yml: the
// self-hosted image lane for a reviewed commit that cannot land on main yet.
// The main lane (publish-image.yml + check-image-release.mjs) is unchanged and
// remains the only path to the sha-<source> tags. This lane differs only in
// what it accepts as source and CI evidence:
//   - source_sha must be the exact current head of origin/<release_branch>,
//     the branch must match RELEASE_BRANCH, and the source must share history
//     with main: its merge base with origin/main is a first-parent main commit
//     (a squash landing), and the source itself is not already on main;
//   - CI evidence is the newest ci.yml run for that exact SHA on that branch,
//     triggered by push or workflow_dispatch (ci.yml carries both; a push run
//     exists only when the branch's own ci.yml lists the branch).
// Dispatcher, workflow identity, approval note and CI-job rules are the same.
import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { REPOSITORY, assertExpectedCI, effectiveJobs, githubJSON } from "./check-image-release.mjs";

export const WORKFLOW_FILE = "publish-image-release-branch.yml";
export const CONFIRM_PHRASE = "publish 96bulls-services release-branch";
export const RELEASE_BRANCH = /^(?:release|review)\/selfhost-[a-z0-9-]+$/;
export const TAG_PREFIX = "selfhost";
// ci.yml events whose runs test the exact branch head (pull_request runs test a merge ref).
export const CI_EVENTS = Object.freeze(["push", "workflow_dispatch"]);
const SHA = /^[0-9a-f]{40}$/;
const refuse = (reason) => { throw new Error(`Release-branch image release refused: ${reason}`); };

export function validateBranchRequest(env) {
  if (env.GITHUB_REPOSITORY !== REPOSITORY ||
      env.GITHUB_EVENT_NAME !== "workflow_dispatch" ||
      env.GITHUB_REF !== "refs/heads/main" ||
      env.GITHUB_ACTOR !== "khaliqgant" || env.GITHUB_TRIGGERING_ACTOR !== "khaliqgant" ||
      env.GITHUB_WORKFLOW_REF !== `${REPOSITORY}/.github/workflows/${WORKFLOW_FILE}@refs/heads/main` ||
      env.CONFIRM !== CONFIRM_PHRASE) refuse("dispatcher or workflow identity");
  if (typeof env.SOURCE_SHA !== "string" || !SHA.test(env.SOURCE_SHA) ||
      typeof env.GITHUB_SHA !== "string" || !SHA.test(env.GITHUB_SHA)) refuse("full lowercase source/workflow SHA required");
  if (typeof env.RELEASE_BRANCH !== "string" || !RELEASE_BRANCH.test(env.RELEASE_BRANCH))
    refuse("release branch must match release/selfhost-* or review/selfhost-*");
  const note = env.APPROVAL_NOTE;
  if (typeof note !== "string" || !note.trim() || Buffer.byteLength(note) > 240 ||
      /[\u0000-\u001f\u007f\u2028\u2029]/u.test(note)) refuse("single-line non-sensitive approval reference required");
  return { sourceSha: env.SOURCE_SHA, workflowSha: env.GITHUB_SHA, branch: env.RELEASE_BRANCH, note: note.trim() };
}

export function verifyBranchSource(sourceSha, branch, run = execFileSync, token = process.env.GH_TOKEN) {
  if (!SHA.test(sourceSha)) refuse("full source SHA required");
  if (typeof branch !== "string" || !RELEASE_BRANCH.test(branch)) refuse("invalid release branch");
  const fetchOptions = { stdio: "pipe", ...(token ? { env: {
    ...process.env, GIT_CONFIG_COUNT: "1",
    GIT_CONFIG_KEY_0: "http.https://github.com/.extraheader",
    GIT_CONFIG_VALUE_0: `AUTHORIZATION: basic ${Buffer.from(`x-access-token:${token}`).toString("base64")}`,
  } } : {}) };
  const branchRef = `refs/remotes/origin/${branch}`;
  try {
    run("git", ["fetch", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main",
      `+refs/heads/${branch}:${branchRef}`], fetchOptions);
  } catch { refuse("cannot fetch current main and the release branch"); }
  const out = (args) => String(run("git", args, { stdio: "pipe", encoding: "utf8", maxBuffer: 64 * 1024 * 1024 }) ?? "").trim();
  let head;
  try {
    run("git", ["cat-file", "-e", `${sourceSha}^{commit}`], { stdio: "pipe" });
    head = out(["rev-parse", "--verify", `${branchRef}^{commit}`]);
  } catch { refuse("source or release branch is not a commit"); }
  if (head !== sourceSha) refuse("source is not the exact head of the release branch");
  let base, firstParent;
  try {
    base = out(["merge-base", sourceSha, "refs/remotes/origin/main"]);
    firstParent = out(["rev-list", "--first-parent", "refs/remotes/origin/main"]).split("\n");
  } catch { refuse("source shares no history with current main"); }
  if (!SHA.test(base) || !firstParent.includes(base)) refuse("source shares no history with current main");
  if (base === sourceSha) refuse("source is already on main; publish it with publish-image.yml");
  return { mainMergeBase: base };
}

const isBranchRun = (run, sourceSha, branch) => run.head_sha === sourceSha && run.head_branch === branch &&
  CI_EVENTS.includes(run.event) && run.repository?.full_name === REPOSITORY &&
  run.head_repository?.full_name === REPOSITORY;

export async function verifyBranchCI(sourceSha, branch, getJSON) {
  if (!SHA.test(sourceSha)) refuse("full source SHA required");
  if (typeof branch !== "string" || !RELEASE_BRANCH.test(branch)) refuse("invalid release branch");
  const base = `/repos/${REPOSITORY}/actions`;
  const runsPath = `${base}/workflows/ci.yml/runs?head_sha=${sourceSha}&branch=${encodeURIComponent(branch)}&per_page=100`;
  const response = await getJSON(runsPath);
  if (!Array.isArray(response.workflow_runs)) refuse("missing source CI metadata");
  // Newest exact-branch run of either accepted event; never fall back to an older green run.
  const matching = response.workflow_runs.filter(run => isBranchRun(run, sourceSha, branch));
  if (!matching.length) refuse("source has no ci.yml run on the release branch");
  if (matching.some(run => !Number.isSafeInteger(run.id) || run.id <= 0)) refuse("invalid CI identity");
  const latest = matching.reduce((a, b) => a.id > b.id ? a : b);
  if (latest.status !== "completed" || latest.conclusion !== "success" ||
      !Number.isSafeInteger(latest.run_attempt) || latest.run_attempt < 1) refuse("latest source CI is not successful");
  const jobs = await effectiveJobs(base, latest, sourceSha, getJSON);
  if (!jobs.every(job => job.status === "completed" && job.conclusion === "success") ||
      !jobs.some(job => job.name === "checks")) refuse("source CI jobs are incomplete or unsuccessful");
  const refreshed = await getJSON(runsPath);
  if (!Array.isArray(refreshed.workflow_runs)) refuse("source CI changed during validation");
  const refreshedMatching = refreshed.workflow_runs.filter(run => isBranchRun(run, sourceSha, branch));
  if (!refreshedMatching.length || refreshedMatching.some(run => !Number.isSafeInteger(run.id) || run.id <= 0)) refuse("source CI changed during validation");
  const newest = refreshedMatching.reduce((a, b) => a.id > b.id ? a : b);
  if (newest.id !== latest.id || newest.run_attempt !== latest.run_attempt ||
      newest.status !== "completed" || newest.conclusion !== "success") refuse("source CI changed during validation");
  const current = await getJSON(`${base}/runs/${latest.id}`);
  if (current.head_sha !== sourceSha || current.head_branch !== branch || current.event !== latest.event ||
      current.run_attempt !== latest.run_attempt ||
      current.status !== "completed" || current.conclusion !== "success") refuse("source CI changed during validation");
  return { id: latest.id, event: latest.event };
}

export function assertExpectedMergeBase(base, expected) {
  if (expected !== undefined && (!SHA.test(expected) || base !== expected))
    refuse("main merge base changed after signing");
}

async function main() {
  const request = validateBranchRequest(process.env);
  const { mainMergeBase } = verifyBranchSource(request.sourceSha, request.branch);
  assertExpectedMergeBase(mainMergeBase, process.env.EXPECTED_MAIN_MERGE_BASE);
  const ci = await verifyBranchCI(request.sourceSha, request.branch, githubJSON(process.env.GH_TOKEN));
  try { assertExpectedCI(ci.id, process.env.EXPECTED_CI_RUN); } catch { refuse("source CI run changed after signing"); }
  if (!process.env.GITHUB_OUTPUT) refuse("workflow output missing");
  appendFileSync(process.env.GITHUB_OUTPUT, `sha=${request.sourceSha}\nci_run_id=${ci.id}\nci_event=${ci.event}\n` +
    `release_branch=${request.branch}\nmain_merge_base=${mainMergeBase}\napproval_note=${request.note}\n`);
  console.log(`Approved source ${request.sourceSha} at the head of ${request.branch} (main merge base ${mainMergeBase}); ` +
    `successful ${ci.event} CI run ${ci.id}.`);
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => { console.error(error.message); process.exitCode = 1; });
}
