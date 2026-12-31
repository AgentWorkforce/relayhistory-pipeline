import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

export const REPOSITORY = "AgentWorkforce/relayhistory-pipeline";
// GitHub repository id; unchanged by the 2026-11-07 rename from sessions-pipeline.
export const REPOSITORY_ID = 1437714333;
const SHA = /^[0-9a-f]{40}$/;
const refuse = (reason) => { throw new Error(`Image release refused: ${reason}`); };
export const MAIN_REF = "refs/heads/main";
const MAIN_SOURCE = Object.freeze({ ref: MAIN_REF, branch: "main", anchor: null });
// One-off release-branch sources. Normal publication stays main-only; these are
// the ONLY other sources. Each is one exact branch under the CI push trigger
// release/schema-*, one exact commit, its tree and its base on main. Each branch
// is dedicated: not a schema slot name, so releaseAnchorBranch never resolves to
// it. Their images are tagged selfhost-<sha>, a namespace no main release writes.
// publish:false keeps an already-signed release verifiable after retirement
// (docs/services-image-release.md, "One-off release-branch source").
export const RELEASE_BRANCH_SOURCES = Object.freeze([Object.freeze({
  ref: "refs/heads/release/schema-cut1-36d1e3d4",
  sha: "36d1e3d43c3be41a3074b5738122fc7cebcd72b9",
  tree: "848a6b01edf117cbcb3972c648dfd100958c0fbb",
  base: "947387dfb5021ac8fb1f71fae1e9eae878097bcd",
  publish: true,
}), Object.freeze({
  ref: "refs/heads/release/schema-indexer-discovery-298c9bdb",
  sha: "298c9bdbd52155ce769f6648ea478c679f7e144c",
  tree: "873f629592d3fb1b07513cbee5a0be1a2af3d1cd",
  base: "bda9ce714e9543930f3ca3942cf4a5da3fdf1b47",
  publish: true,
}), Object.freeze({
  ref: "refs/heads/release/schema-indexer-budget-50b6af9a",
  sha: "50b6af9a55ddccf2652cc3035c513afb8c71bccc",
  tree: "6c94718c50fb1a5513b105e83059810a8ea68791",
  base: "bda9ce714e9543930f3ca3942cf4a5da3fdf1b47",
  publish: true,
}), Object.freeze({
  ref: "refs/heads/release/schema-summary-liveness-90072bb3",
  sha: "90072bb3f33e139424c216929149c5a472756992",
  tree: "34a587cf684a9137d8061d89e36e1ff9757fb8d8",
  base: "bda9ce714e9543930f3ca3942cf4a5da3fdf1b47",
  publish: true,
})]);

// The source a release names: main (default), or exactly one pinned release
// branch with exactly its pinned commit. Publishing also requires publish:true.
export function releaseSource(ref, sourceSha, { publishing = true, sources = RELEASE_BRANCH_SOURCES } = {}) {
  if (ref === undefined || ref === MAIN_REF) return MAIN_SOURCE;
  const anchor = typeof ref === "string" ? sources.find(entry => entry.ref === ref) : undefined;
  if (!anchor || sourceSha !== anchor.sha || (publishing && anchor.publish !== true))
    refuse("source ref is not main or the exact pinned release branch source");
  return Object.freeze({ ref, branch: ref.slice("refs/heads/".length), anchor });
}

export function validateRequest(env) {
  if (env.GITHUB_REPOSITORY !== REPOSITORY ||
      env.GITHUB_EVENT_NAME !== "workflow_dispatch" ||
      env.GITHUB_REF !== "refs/heads/main" ||
      env.GITHUB_ACTOR !== "khaliqgant" || env.GITHUB_TRIGGERING_ACTOR !== "khaliqgant" ||
      env.GITHUB_WORKFLOW_REF !== `${REPOSITORY}/.github/workflows/publish-image.yml@refs/heads/main` ||
      env.CONFIRM !== "publish 96bulls-services") refuse("dispatcher or workflow identity");
  if (typeof env.SOURCE_SHA !== "string" || !SHA.test(env.SOURCE_SHA) ||
      typeof env.GITHUB_SHA !== "string" || !SHA.test(env.GITHUB_SHA)) refuse("full lowercase source/workflow SHA required");
  const source = releaseSource(env.SOURCE_REF, env.SOURCE_SHA);
  const note = env.APPROVAL_NOTE;
  if (typeof note !== "string" || !note.trim() || Buffer.byteLength(note) > 240 ||
      /[\u0000-\u001f\u007f\u2028\u2029]/u.test(note)) refuse("single-line non-sensitive approval reference required");
  return { sourceSha: env.SOURCE_SHA, workflowSha: env.GITHUB_SHA, note: note.trim(), sourceRef: source.ref };
}

export function verifyAncestry(sourceSha, run = execFileSync, token = process.env.GH_TOKEN, source = MAIN_SOURCE) {
  if (!SHA.test(sourceSha)) refuse("full source SHA required");
  // Checkout intentionally persists no credentials. Authenticate this one fetch
  // through process configuration, never argv, a credential file or git config.
  const fetchOptions = { stdio: "pipe", ...(token ? { env: {
    ...process.env, GIT_CONFIG_COUNT: "1",
    GIT_CONFIG_KEY_0: "http.https://github.com/.extraheader",
    GIT_CONFIG_VALUE_0: `AUTHORIZATION: basic ${Buffer.from(`x-access-token:${token}`).toString("base64")}`,
  } } : {}) };
  if (source.anchor) return verifyAnchorAncestry(sourceSha, run, fetchOptions, source);
  try { run("git", ["fetch", "--no-tags", "origin", "main"], fetchOptions); }
  catch { refuse("cannot fetch current main"); }
  try {
    run("git", ["cat-file", "-e", `${sourceSha}^{commit}`], { stdio: "pipe" });
    run("git", ["merge-base", "--is-ancestor", sourceSha, "origin/main"], { stdio: "pipe" });
  } catch { refuse("source is not a commit on current main"); }
}

// Pinned release branch: its fetched tip is exactly the pinned commit (a moved,
// appended or deleted branch refuses), the commit has the pinned tree, and the
// pinned base is on current main and under the source.
function verifyAnchorAncestry(sourceSha, run, fetchOptions, { branch, anchor }) {
  if (sourceSha !== anchor.sha) refuse("source is not the pinned release branch commit");
  const remote = `refs/remotes/origin/${branch}`;
  try { run("git", ["fetch", "--no-tags", "origin", "main", `+refs/heads/${branch}:${remote}`], fetchOptions); }
  catch { refuse("cannot fetch current main and the release branch"); }
  const resolve = spec => {
    try { return String(run("git", ["rev-parse", "--verify", "--end-of-options", spec], { stdio: "pipe" })).trim(); }
    catch { return ""; }
  };
  if (resolve(`${remote}^{commit}`) !== anchor.sha) refuse("release branch moved from the pinned source");
  if (resolve(`${sourceSha}^{tree}`) !== anchor.tree) refuse("source tree does not match the pinned tree");
  try {
    run("git", ["merge-base", "--is-ancestor", anchor.base, "origin/main"], { stdio: "pipe" });
    run("git", ["merge-base", "--is-ancestor", anchor.base, sourceSha], { stdio: "pipe" });
  } catch { refuse("pinned base is not on current main under the source"); }
}

// Live GitHub view of the pinned release branch: exactly one exact ref, naming
// the pinned commit. Like main, no branch-protection setting is required: the
// exact commit, tree and base plus every recheck bind the approved bytes, and a
// moved or deleted branch refuses. Main sources need nothing here.
export async function verifyReleaseBranch(source, getJSON) {
  if (!source.anchor) return;
  const matching = await getJSON(`/repos/${REPOSITORY}/git/matching-refs/heads/${source.branch}`);
  const refs = Array.isArray(matching) ? matching.filter(ref => ref?.ref === source.ref) : [];
  if (refs.length !== 1 || refs[0].object?.type !== "commit" || refs[0].object?.sha !== source.anchor.sha)
    refuse("release branch moved from the pinned source");
}

async function effectiveJobs(base, run, sourceSha, getJSON) {
  // Failed-jobs-only reruns carry successful jobs from earlier attempts. Read
  // every execution and retain each named job's newest attempt; an old success
  // must never hide a failed retry. CI job names must be unambiguous.
  const seenIds = new Set();
  const executions = new Set();
  const latestByName = new Map();
  let total;
  for (let page = 1; ; page++) {
    const data = await getJSON(`${base}/runs/${run.id}/jobs?filter=all&per_page=100&page=${page}`);
    if (!Number.isSafeInteger(data.total_count) || data.total_count < 1 || data.total_count > 10_000 ||
        (total !== undefined && data.total_count !== total) || !Array.isArray(data.jobs) ||
        !data.jobs.length || data.jobs.length > 100) refuse("source CI job metadata is incomplete or changing");
    total = data.total_count;
    for (const job of data.jobs) {
      if (!Number.isSafeInteger(job.id) || job.id < 1 || seenIds.has(job.id) || job.run_id !== run.id ||
          job.head_sha !== sourceSha || typeof job.name !== "string" || !job.name.trim() ||
          !Number.isSafeInteger(job.run_attempt) || job.run_attempt < 1 || job.run_attempt > run.run_attempt) {
        refuse("invalid source CI job identity");
      }
      const key = JSON.stringify([job.name, job.run_attempt]);
      if (executions.has(key)) refuse("ambiguous source CI job names");
      seenIds.add(job.id);
      executions.add(key);
      const previous = latestByName.get(job.name);
      if (!previous || job.run_attempt > previous.run_attempt) latestByName.set(job.name, job);
    }
    if (seenIds.size > total) refuse("source CI job metadata is incomplete or changing");
    if (seenIds.size === total) return [...latestByName.values()];
  }
}

export async function verifySourceCI(sourceSha, getJSON, source = MAIN_SOURCE) {
  if (!SHA.test(sourceSha)) refuse("full source SHA required");
  if (source.anchor && sourceSha !== source.anchor.sha) refuse("source is not the pinned release branch commit");
  // The source's own branch: main, or the pinned release branch (push CI runs
  // there through ci.yml's release/schema-* trigger). Never another branch's run.
  const { branch } = source;
  const base = `/repos/${REPOSITORY}/actions`;
  const runsPath = `${base}/workflows/ci.yml/runs?head_sha=${sourceSha}&event=push&branch=${encodeURIComponent(branch)}&per_page=100`;
  const response = await getJSON(runsPath);
  if (!Array.isArray(response.workflow_runs)) refuse("missing source CI metadata");
  // Never fall back to an older green run when the newest matching run is red or pending.
  const matching = response.workflow_runs.filter(run => run.head_sha === sourceSha &&
    run.head_branch === branch && run.event === "push" &&
    run.repository?.full_name === REPOSITORY && run.head_repository?.full_name === REPOSITORY);
  if (!matching.length) refuse(`source has no official ${source.anchor ? "release branch" : "main"} CI run`);
  if (matching.some(run => !Number.isSafeInteger(run.id) || run.id <= 0)) refuse("invalid CI identity");
  const latest = matching.reduce((a, b) => a.id > b.id ? a : b);
  if (latest.status !== "completed" || latest.conclusion !== "success" ||
      !Number.isSafeInteger(latest.run_attempt) || latest.run_attempt < 1) refuse("latest source CI is not successful");
  const jobs = await effectiveJobs(base, latest, sourceSha, getJSON);
  if (!jobs.every(job => job.status === "completed" && job.conclusion === "success") ||
      !jobs.some(job => job.name === "checks")) refuse("source CI jobs are incomplete or unsuccessful");
  const refreshed = await getJSON(runsPath);
  if (!Array.isArray(refreshed.workflow_runs)) refuse("source CI changed during validation");
  const refreshedMatching = refreshed.workflow_runs.filter(run => run.head_sha === sourceSha &&
    run.head_branch === branch && run.event === "push" && run.repository?.full_name === REPOSITORY &&
    run.head_repository?.full_name === REPOSITORY);
  if (!refreshedMatching.length || refreshedMatching.some(run => !Number.isSafeInteger(run.id) || run.id <= 0)) refuse("source CI changed during validation");
  const newest = refreshedMatching.reduce((a, b) => a.id > b.id ? a : b);
  if (newest.id !== latest.id || newest.run_attempt !== latest.run_attempt ||
      newest.status !== "completed" || newest.conclusion !== "success") refuse("source CI changed during validation");
  const current = await getJSON(`${base}/runs/${latest.id}`);
  if (current.head_sha !== sourceSha || current.head_branch !== branch || current.event !== "push" ||
      current.run_attempt !== latest.run_attempt ||
      current.status !== "completed" || current.conclusion !== "success") refuse("source CI changed during validation");
  return latest.id;
}

export function githubJSON(token, fetcher = fetch) {
  if (!token) refuse("GitHub metadata token required");
  return async path => {
    const response = await fetcher(`https://api.github.com${path}`, {
      headers: { Authorization: `Bearer ${token}`, Accept: "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28" },
      redirect: "error", signal: AbortSignal.timeout(30_000),
    });
    if (!response.ok) refuse(`GitHub metadata HTTP ${response.status}`);
    try { return await response.json(); } catch { refuse("invalid GitHub metadata"); }
  };
}

export function assertExpectedCI(ciRun, expected) {
  if (expected !== undefined && (!/^[1-9][0-9]*$/.test(expected) || String(ciRun) !== expected))
    refuse("source CI run changed after signing");
}

async function main() {
  const request = validateRequest(process.env);
  const source = releaseSource(request.sourceRef, request.sourceSha);
  const get = githubJSON(process.env.GH_TOKEN);
  verifyAncestry(request.sourceSha, undefined, undefined, source);
  await verifyReleaseBranch(source, get);
  const ciRun = await verifySourceCI(request.sourceSha, get, source);
  // Point-in-time: the release branch must still name the source after CI is read.
  await verifyReleaseBranch(source, get);
  assertExpectedCI(ciRun, process.env.EXPECTED_CI_RUN);
  if (!process.env.GITHUB_OUTPUT) refuse("workflow output missing");
  appendFileSync(process.env.GITHUB_OUTPUT, `sha=${request.sourceSha}\nsource_ref=${source.ref}\nci_run_id=${ciRun}\napproval_note=${request.note}\n`);
  console.log(`Approved source ${request.sourceSha} at ${source.ref}; successful ${source.branch} push CI run ${ciRun}.`);
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => { console.error(error.message); process.exitCode = 1; });
}
