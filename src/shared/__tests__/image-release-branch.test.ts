import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { REPOSITORY, validateRequest } from "../../../scripts/check-image-release.mjs";
import { CONFIRM_PHRASE, RELEASE_BRANCH, assertExpectedMergeBase, validateBranchRequest, verifyBranchCI, verifyBranchSource } from "../../../scripts/check-image-release-branch.mjs";
import { BUILD_TYPE, LEGACY_SIGNER_REPOSITORY, MAIN_LANE, RELEASE_LAYOUTS, SOURCE_TYPE, predicates, releaseBranchLane, verifyRelease } from "../../../scripts/image-release-provenance.mjs";

const sha = "a".repeat(40), base = "d".repeat(40), branch = "review/selfhost-erase-worker-fence-cut1";
const WORKFLOW_REF = `${REPOSITORY}/.github/workflows/publish-image-release-branch.yml@refs/heads/main`;
const env = () => ({ GITHUB_REPOSITORY: REPOSITORY, GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_REF: "refs/heads/main",
  GITHUB_ACTOR: "khaliqgant", GITHUB_TRIGGERING_ACTOR: "khaliqgant", GITHUB_WORKFLOW_REF: WORKFLOW_REF,
  GITHUB_SHA: "b".repeat(40), SOURCE_SHA: sha, RELEASE_BRANCH: branch, CONFIRM: CONFIRM_PHRASE, APPROVAL_NOTE: "Approved in operator chat" });

// --- request: dispatcher, phrase, workflow identity, branch pattern ---------------------------------
test("accepts an owner dispatch from main for a selfhost review or release branch", () => {
  expect(CONFIRM_PHRASE).toBe("publish 96bulls-services release-branch");
  expect(validateBranchRequest(env())).toEqual({ sourceSha: sha, workflowSha: "b".repeat(40), branch, note: "Approved in operator chat" });
  expect(validateBranchRequest({ ...env(), RELEASE_BRANCH: "release/selfhost-2026-12-07" }).branch).toBe("release/selfhost-2026-12-07");
});
for (const value of ["main", "review/selfhost-", "review/selfhost", "release/schema-a", "feature/selfhost-x", "review/selfhost-Upper",
  "review/selfhost-a/b", "review/selfhost-a.b", "review/selfhost-a b", "refs/heads/review/selfhost-a", " review/selfhost-a",
  "review/selfhost-a\n", "review/selfhost-a;rm", "../review/selfhost-a", "review/selfhost-a..b", "", undefined as unknown as string])
  test(`refuses wrong branch pattern ${JSON.stringify(value)}`, () => {
    expect(() => validateBranchRequest({ ...env(), RELEASE_BRANCH: value })).toThrow("release branch must match");
    expect(RELEASE_BRANCH.test(String(value))).toBe(false);
  });
for (const [field, value] of Object.entries({ GITHUB_REPOSITORY: "fork/relayhistory-pipeline", GITHUB_EVENT_NAME: "push",
  GITHUB_REF: `refs/heads/${branch}`, GITHUB_ACTOR: "another-actor", GITHUB_TRIGGERING_ACTOR: "another-actor",
  GITHUB_WORKFLOW_REF: `${REPOSITORY}/.github/workflows/publish-image.yml@refs/heads/main`,
  CONFIRM: "publish 96bulls-services", GITHUB_SHA: "bad" }))
  test(`refuses wrong ${field}`, () => expect(() => validateBranchRequest({ ...env(), [field]: value })).toThrow());
for (const phrase of ["publish 96bulls-services", "publish 96bulls-services release-branch ", "Publish 96bulls-services release-branch", ""])
  test(`refuses wrong phrase ${JSON.stringify(phrase)}`, () => expect(() => validateBranchRequest({ ...env(), CONFIRM: phrase })).toThrow("dispatcher or workflow identity"));
test("a dispatch from a non-main ref, even of this workflow, is refused", () =>
  expect(() => validateBranchRequest({ ...env(), GITHUB_REF: `refs/heads/${branch}`, GITHUB_WORKFLOW_REF: `${REPOSITORY}/.github/workflows/publish-image-release-branch.yml@refs/heads/${branch}` })).toThrow("dispatcher or workflow identity"));
test("the lanes do not accept each other's dispatch", () => {
  expect(() => validateRequest({ ...env(), CONFIRM: "publish 96bulls-services" })).toThrow("dispatcher or workflow identity");
  expect(() => validateRequest({ ...env(), GITHUB_WORKFLOW_REF: `${REPOSITORY}/.github/workflows/publish-image.yml@refs/heads/main` })).toThrow("dispatcher or workflow identity");
});
for (const value of ["", "a".repeat(7), "A".repeat(40), sha + "\n"]) test(`refuses invalid source ${JSON.stringify(value)}`, () => expect(() => validateBranchRequest({ ...env(), SOURCE_SHA: value })).toThrow("full lowercase"));
for (const note of ["", "line\nnext", "x".repeat(241)]) test(`refuses unsafe note ${JSON.stringify(note)}`, () => expect(() => validateBranchRequest({ ...env(), APPROVAL_NOTE: note })).toThrow("approval reference"));

// --- source: exact branch head, main history -----------------------------------------------------
type Git = { head?: string; mergeBase?: string; firstParent?: string[]; fail?: string };
const git = (o: Git = {}, calls: { args: string[]; options: any }[] = []) => (_cmd: string, args: string[], options: any) => {
  calls.push({ args, options });
  if (o.fail === args[0]) throw new Error("private diagnostic");
  if (args[0] === "rev-parse") return (o.head ?? sha) + "\n";
  if (args[0] === "merge-base") return (o.mergeBase ?? base) + "\n";
  if (args[0] === "rev-list") return (o.firstParent ?? ["e".repeat(40), base, "f".repeat(40)]).join("\n") + "\n";
  return "";
};
test("accepts the exact branch head whose merge base is a first-parent main commit", () => {
  const calls: { args: string[]; options: any }[] = [];
  expect(verifyBranchSource(sha, branch, git({}, calls), "fixture-token-only")).toEqual({ mainMergeBase: base });
  expect(calls.map(c => c.args[0])).toEqual(["fetch", "cat-file", "rev-parse", "merge-base", "rev-list"]);
  expect(calls[0].args).toEqual(["fetch", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main", `+refs/heads/${branch}:refs/remotes/origin/${branch}`]);
  expect(calls[2].args).toEqual(["rev-parse", "--verify", `refs/remotes/origin/${branch}^{commit}`]);
  expect(calls[3].args).toEqual(["merge-base", sha, "refs/remotes/origin/main"]);
  expect(calls[4].args).toEqual(["rev-list", "--first-parent", "refs/remotes/origin/main"]);
  expect(calls[0].options.env.GIT_CONFIG_VALUE_0).toBe(`AUTHORIZATION: basic ${Buffer.from("x-access-token:fixture-token-only").toString("base64")}`);
  expect(calls.every(c => !c.args.join(" ").includes("fixture-token-only"))).toBe(true);
  expect(calls.slice(1).every(c => c.options.env === undefined)).toBe(true);
});
for (const head of ["c".repeat(40), base, ""]) test(`refuses a SHA that is not the branch head (${head.slice(0, 4) || "empty"})`, () =>
  expect(() => verifyBranchSource(sha, branch, git({ head }))).toThrow("not the exact head of the release branch"));
test("refuses source with no main ancestry (merge-base fails)", () =>
  expect(() => verifyBranchSource(sha, branch, git({ fail: "merge-base" }))).toThrow("shares no history with current main"));
test("refuses a merge base reached only through a side branch of main", () =>
  expect(() => verifyBranchSource(sha, branch, git({ firstParent: ["e".repeat(40), "f".repeat(40)] }))).toThrow("shares no history with current main"));
test("refuses a malformed merge base", () =>
  expect(() => verifyBranchSource(sha, branch, git({ mergeBase: "" }))).toThrow("shares no history with current main"));
test("refuses a source already on main (use publish-image.yml)", () =>
  expect(() => verifyBranchSource(sha, branch, git({ mergeBase: sha, firstParent: [sha] }))).toThrow("already on main"));
for (const [failing, message] of [["fetch", "cannot fetch current main and the release branch"], ["cat-file", "not a commit"], ["rev-parse", "not a commit"], ["rev-list", "shares no history"]] as const)
  test(`sanitizes ${failing} failures`, () => {
    let error = "";
    try { verifyBranchSource(sha, branch, git({ fail: failing })); } catch (e) { error = (e as Error).message; }
    expect(error).toContain(message); expect(error).not.toContain("private diagnostic");
  });
test("an invalid branch or SHA never reaches git", () => {
  const unexpected = () => { throw new Error("git reached"); };
  expect(() => verifyBranchSource(sha, "main", unexpected)).toThrow("invalid release branch");
  expect(() => verifyBranchSource("main", branch, unexpected)).toThrow("full source SHA");
});
test("a merge base pinned before signing cannot change afterwards", () => {
  expect(() => assertExpectedMergeBase(base, undefined)).not.toThrow();
  expect(() => assertExpectedMergeBase(base, base)).not.toThrow();
  for (const expected of ["e".repeat(40), "", base.toUpperCase()]) expect(() => assertExpectedMergeBase(base, expected)).toThrow("merge base changed");
});

// --- CI: newest exact-SHA ci.yml run on the branch ------------------------------------------------
const run = (patch = {}) => ({ id: 123, run_attempt: 1, head_sha: sha, head_branch: branch, event: "workflow_dispatch",
  repository: { full_name: REPOSITORY }, head_repository: { full_name: REPOSITORY }, status: "completed", conclusion: "success", ...patch });
const jobs = (patch = {}) => ({ total_count: 1, jobs: [{ id: 1, run_id: 123, run_attempt: 1, name: "checks", head_sha: sha, status: "completed", conclusion: "success", ...patch }] });
const api = (runs = [run()], jobData = jobs(), paths: string[] = []) => async (path: string) => {
  paths.push(path);
  return path.includes("/workflows/") ? { workflow_runs: runs } : path.includes("/jobs?") ? jobData : runs.reduce((a, b) => a.id > b.id ? a : b);
};
for (const event of ["push", "workflow_dispatch"]) test(`accepts a successful ${event} ci.yml run of the exact branch head`, async () => {
  const paths: string[] = [];
  expect(await verifyBranchCI(sha, branch, api([run({ event })], jobs(), paths))).toEqual({ id: 123, event });
  expect(paths[0]).toBe(`/repos/${REPOSITORY}/actions/workflows/ci.yml/runs?head_sha=${sha}&branch=${encodeURIComponent(branch)}&per_page=100`);
});
for (const patch of [{ head_branch: "main" }, { head_branch: "review/selfhost-other" }, { event: "pull_request" }, { event: "schedule" },
  { head_sha: "c".repeat(40) }, { repository: { full_name: "fork/repo" } }, { head_repository: { full_name: "fork/repo" } }])
  test(`refuses no successful CI: unrelated run ${JSON.stringify(patch)}`, async () =>
    await expect(verifyBranchCI(sha, branch, api([run(patch)]))).rejects.toThrow("no ci.yml run on the release branch"));
for (const patch of [{ status: "in_progress" }, { conclusion: "failure" }, { conclusion: "cancelled" }, { conclusion: "skipped" }, { run_attempt: 0 }])
  test(`refuses no successful CI: ${JSON.stringify(patch)}`, async () =>
    await expect(verifyBranchCI(sha, branch, api([run(patch)]))).rejects.toThrow("not successful"));
for (const data of [{}, { workflow_runs: [] }]) test(`refuses missing CI ${JSON.stringify(data)}`, async () =>
  await expect(verifyBranchCI(sha, branch, async () => data)).rejects.toThrow());
test("a newer failed dispatch hides an older green push run", async () =>
  await expect(verifyBranchCI(sha, branch, api([run({ event: "push" }), run({ id: 124, conclusion: "failure" })]))).rejects.toThrow("not successful"));
for (const patch of [{ name: "other" }, { conclusion: "failure" }, { status: "in_progress" }])
  test(`refuses CI without a successful checks gate ${JSON.stringify(patch)}`, async () =>
    await expect(verifyBranchCI(sha, branch, api([run()], jobs(patch)))).rejects.toThrow());
test("refuses a run that changes branch or event during validation", async () => {
  for (const patch of [{ head_branch: "main" }, { event: "push" }, { run_attempt: 2 }]) {
    const get = async (path: string) => path.includes("/workflows/") ? { workflow_runs: [run()] } : path.includes("/jobs?") ? jobs() : run(patch);
    await expect(verifyBranchCI(sha, branch, get)).rejects.toThrow("changed during validation");
  }
});
test("refuses a newer run appearing mid-validation", async () => {
  let lists = 0;
  const get = async (path: string) => path.includes("/workflows/") ? { workflow_runs: ++lists === 1 ? [run()] : [run({ id: 124, status: "in_progress", conclusion: null }), run()] } : path.includes("/jobs?") ? jobs() : run();
  await expect(verifyBranchCI(sha, branch, get)).rejects.toThrow("changed during validation");
});
test("an invalid branch never reaches the API", async () => {
  await expect(verifyBranchCI(sha, "main", async () => { throw new Error("api reached"); })).rejects.toThrow("invalid release branch");
});

// --- provenance lane -------------------------------------------------------------------------------
function fixture(lane: any) {
  const directory = mkdtempSync(join(tmpdir(), "image-release-branch-"));
  const index = JSON.stringify({ schemaVersion: 2, mediaType: "application/vnd.oci.image.index.v1+json", manifests: [
    { platform: { os: "linux", architecture: "amd64" } }, { platform: { os: "linux", architecture: "arm64" } }] });
  const e = { SOURCE_SHA: sha, WORKFLOW_SHA: "b".repeat(40), SOURCE_CI_RUN: "123", PUBLISH_RUN_ID: "456", PUBLISH_RUN_ATTEMPT: "1",
    IMAGE_DIGEST: `sha256:${createHash("sha256").update(index).digest("hex")}` };
  const values = predicates(e, REPOSITORY, RELEASE_LAYOUTS.current, lane);
  writeFileSync(join(directory, "services-index.json"), index);
  for (const [file, type, predicate] of [["build-provenance.sigstore.json", BUILD_TYPE, values.build], ["reviewed-source.sigstore.json", SOURCE_TYPE, values.source]] as const) {
    const payload = { _type: "https://in-toto.io/Statement/v1", predicateType: type, subject: [{ name: "services-index.json", digest: { sha256: e.IMAGE_DIGEST.slice(7) } }], predicate };
    writeFileSync(join(directory, file), JSON.stringify({ dsseEnvelope: { payloadType: "application/vnd.in-toto+json", payload: Buffer.from(JSON.stringify(payload)).toString("base64") } }));
  }
  return { directory, env: e, cleanup: () => rmSync(directory, { recursive: true, force: true }) };
}
test("release-branch provenance names the branch ref and is signed by the release-branch workflow from main", () => {
  const lane = releaseBranchLane(branch);
  const f = fixture(lane); const identities: string[] = [];
  try {
    const values = predicates(f.env, REPOSITORY, RELEASE_LAYOUTS.current, lane);
    expect(values.source.source_ref).toBe(`refs/heads/${branch}`);
    expect(values.build.buildDefinition.externalParameters.source_ref).toBe(`refs/heads/${branch}`);
    expect(values.build.runDetails.builder.id).toBe(`https://github.com/${REPOSITORY}/.github/workflows/publish-image-release-branch.yml@${"b".repeat(40)}`);
    const receipt = verifyRelease(f.env, f.directory, (_c: string, args: string[]) => {
      identities.push(args[args.indexOf("--certificate-identity") + 1]);
      expect(args[args.indexOf("--certificate-github-workflow-ref") + 1]).toBe("refs/heads/main");
    }, REPOSITORY, RELEASE_LAYOUTS.current, lane);
    expect(identities).toEqual(Array(2).fill(`https://github.com/${REPOSITORY}/.github/workflows/publish-image-release-branch.yml@refs/heads/main`));
    expect(receipt.images).toEqual([`ghcr.io/agentworkforce/sessions-pipeline@${f.env.IMAGE_DIGEST}`, `ghcr.io/agentworkforce/96bulls-services@${f.env.IMAGE_DIGEST}`]);
  } finally { f.cleanup(); }
});
test("main-lane defaults are unchanged", () => {
  const f = fixture(MAIN_LANE);
  try {
    expect(predicates(f.env)).toEqual(predicates(f.env, REPOSITORY, RELEASE_LAYOUTS.current, MAIN_LANE));
    expect(predicates(f.env).source.source_ref).toBe("refs/heads/main");
    expect(predicates(f.env).build.runDetails.builder.id).toContain("/.github/workflows/publish-image.yml@");
  } finally { f.cleanup(); }
});
test("a release-branch signature never verifies as a main release, and vice versa", () => {
  const branchRelease = fixture(releaseBranchLane(branch)), mainRelease = fixture(MAIN_LANE);
  try {
    expect(() => verifyRelease(branchRelease.env, branchRelease.directory, () => {})).toThrow("does not match");
    expect(() => verifyRelease(mainRelease.env, mainRelease.directory, () => {}, REPOSITORY, RELEASE_LAYOUTS.current, releaseBranchLane(branch))).toThrow("does not match");
    expect(() => verifyRelease(branchRelease.env, branchRelease.directory, () => {}, REPOSITORY, RELEASE_LAYOUTS.current, releaseBranchLane("review/selfhost-other"))).toThrow("does not match");
  } finally { branchRelease.cleanup(); mainRelease.cleanup(); }
});
test("release-branch lanes are refused for bad branches, forged lanes and the legacy signer name", () => {
  expect(() => releaseBranchLane("main")).toThrow("invalid release branch");
  const f = fixture(MAIN_LANE);
  try {
    for (const lane of [{ workflowFile: "publish-image.yml", sourceRef: "refs/heads/main" }, { workflowFile: "publish-image-release-branch.yml", sourceRef: "refs/heads/main" },
      { workflowFile: "other.yml", sourceRef: `refs/heads/${branch}` }])
      expect(() => predicates(f.env, REPOSITORY, RELEASE_LAYOUTS.current, lane)).toThrow("unknown release lane");
    expect(() => predicates(f.env, LEGACY_SIGNER_REPOSITORY, RELEASE_LAYOUTS.current, releaseBranchLane(branch))).toThrow("unknown release lane");
  } finally { f.cleanup(); }
});

// --- workflow shape ---------------------------------------------------------------------------------
test("the workflow runs from main as khaliqgant, uses the image-publish environment and never writes latest or sha- tags", () => {
  const text = readFileSync(new URL("../../../.github/workflows/publish-image-release-branch.yml", import.meta.url), "utf8");
  const wf = (Bun as any).YAML.parse(text);
  expect(Object.keys(wf.on)).toEqual(["workflow_dispatch"]);
  expect(Object.keys(wf.on.workflow_dispatch.inputs).sort()).toEqual(["confirm", "ref_note", "release_branch", "source_sha"]);
  for (const job of ["preflight", "publish"]) {
    expect(wf.jobs[job].if).toContain("github.ref == 'refs/heads/main'");
    expect(wf.jobs[job].if).toContain("github.actor == 'khaliqgant' && github.triggering_actor == 'khaliqgant'");
    expect(wf.jobs[job].if).toContain(`inputs.confirm == '${CONFIRM_PHRASE}'`);
  }
  expect(wf.jobs.publish.environment).toBe("image-publish");
  expect(wf.jobs.publish.outputs.digest).toBe("${{ steps.build.outputs.digest }}");
  expect(text).not.toMatch(/:latest\b/);
  expect(text).not.toMatch(/:sha-/);
  expect(text).not.toContain("check-image-release.mjs");
  const steps = wf.jobs.publish.steps;
  expect(steps.find((s: any) => s.with?.path === ".publisher").with.ref).toBe("${{ github.sha }}");
  expect(steps.find((s: any) => s.id === "build").with.tags).toBe("ghcr.io/agentworkforce/sessions-pipeline:selfhost-${{ needs.preflight.outputs.sha }}");
  expect(steps.find((s: any) => String(s.run).includes("copy-reviewed-image.py")).env.IMAGE_TAG_PREFIX).toBe("selfhost");
  // Same signing and provenance tooling as the main lane.
  const main = (Bun as any).YAML.parse(readFileSync(new URL("../../../.github/workflows/publish-image.yml", import.meta.url), "utf8"));
  const uses = (s: any[]) => s.map(x => x.uses).filter(Boolean);
  expect(uses(steps)).toEqual(uses(main.jobs.publish.steps));
  expect(steps.find((s: any) => s.id === "build").with.provenance).toBe("mode=max");
  expect(steps.find((s: any) => s.id === "build").with.sbom).toBe(true);
});
