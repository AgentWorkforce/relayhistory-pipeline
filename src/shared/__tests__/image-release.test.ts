import { expect, test } from "bun:test";
import { readFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assertExpectedCI, githubJSON, MAIN_REF, RELEASE_BRANCH_SOURCES, REPOSITORY, releaseSource, validateRequest, verifyAncestry, verifyReleaseBranch, verifySourceCI } from "../../../scripts/check-image-release.mjs";
const sha = "a".repeat(40);
const env = () => ({ GITHUB_REPOSITORY: REPOSITORY, GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_REF: "refs/heads/main", GITHUB_ACTOR: "khaliqgant", GITHUB_TRIGGERING_ACTOR: "khaliqgant", GITHUB_WORKFLOW_REF: `${REPOSITORY}/.github/workflows/publish-image.yml@refs/heads/main`, GITHUB_SHA: "b".repeat(40), SOURCE_SHA: sha, CONFIRM: "publish 96bulls-services", APPROVAL_NOTE: "Approved in operator chat" });
const run = () => ({ id: 123, run_attempt: 1, head_sha: sha, head_branch: "main", event: "push", repository: { full_name: REPOSITORY }, head_repository: { full_name: REPOSITORY }, status: "completed", conclusion: "success" });
const jobs = () => ({ total_count: 1, jobs: [{ id: 1, run_id: 123, run_attempt: 1, name: "checks", head_sha: sha, status: "completed", conclusion: "success" }] });
const api = (runs = [run()], jobData = jobs()) => async (path: string) => path.includes("/workflows/") ? { workflow_runs: runs } : path.includes("/jobs?") ? jobData : runs.reduce((a, b) => a.id > b.id ? a : b);
test("accepts an explicit owner/main/source release with a public approval reference", () => expect(validateRequest(env())).toEqual({ sourceSha: sha, workflowSha: "b".repeat(40), note: "Approved in operator chat", sourceRef: MAIN_REF }));
test("refuses publication from the duplicate import even under the same owner", () => {
 const duplicate = "AgentWorkforce/sessions-pipeline-oss";
 expect(() => validateRequest({ ...env(), GITHUB_REPOSITORY: duplicate, GITHUB_WORKFLOW_REF: `${duplicate}/.github/workflows/publish-image.yml@refs/heads/main` })).toThrow("dispatcher or workflow identity");
});
test("publishes only from the renamed canonical repository", () => expect(REPOSITORY).toBe("AgentWorkforce/relayhistory-pipeline"));
for (const name of ["AgentWorkforce/sessions-pipeline", "AgentWorkforce/sessions-pipeline-cloud", "fork/relayhistory-pipeline", "agentworkforce/relayhistory-pipeline", "AgentWorkforce/relayhistory-pipeline-oss"]) {
 test(`refuses publication or CI identity from unrelated repository ${name}`, async () => {
  expect(() => validateRequest({ ...env(), GITHUB_REPOSITORY: name, GITHUB_WORKFLOW_REF: `${name}/.github/workflows/publish-image.yml@refs/heads/main` })).toThrow("dispatcher or workflow identity");
  await expect(verifySourceCI(sha, api([{ ...run(), repository: { full_name: name }, head_repository: { full_name: name } }]))).rejects.toThrow("no official main CI run");
 });
}
for (const [field, value] of Object.entries({ GITHUB_REPOSITORY: "fork/sessions-pipeline", GITHUB_EVENT_NAME: "push", GITHUB_REF: "refs/heads/topic", GITHUB_ACTOR: "another-actor", GITHUB_TRIGGERING_ACTOR: "another-actor", GITHUB_WORKFLOW_REF: `${REPOSITORY}/.github/workflows/other.yml@refs/heads/main`, CONFIRM: "publish", GITHUB_SHA: "bad" })) {
  test(`refuses foreign ${field}`, () => expect(() => validateRequest({ ...env(), [field]: value })).toThrow());
}
for (const value of ["", "main", "a".repeat(7), "A".repeat(40), sha + "\n", "a".repeat(39) + ";"]) test(`refuses invalid source ${JSON.stringify(value)}`, () => expect(() => validateRequest({ ...env(), SOURCE_SHA: value })).toThrow());
for (const note of ["", "  ", "line\norg.opencontainers.image.revision=other", "line\rnext", "line\u2028next", "x".repeat(241)]) test(`refuses unsafe note ${JSON.stringify(note)}`, () => expect(() => validateRequest({ ...env(), APPROVAL_NOTE: note })).toThrow());
for (const failingCommand of ["fetch", "cat-file", "merge-base"]) {
 test(`sanitizes ${failingCommand} failures and exercises the ancestry gate`, () => {
  let message = ""; const calls: string[] = [];
  try { verifyAncestry(sha, (_command: string, args: string[]) => { calls.push(args[0]); if(args[0] === failingCommand) throw new Error("private diagnostic"); }); }
  catch (error) { message = (error as Error).message; }
  expect(calls).toEqual(["fetch", "cat-file", "merge-base"].slice(0,["fetch", "cat-file", "merge-base"].indexOf(failingCommand)+1));
  expect(message).toBe(`Image release refused: ${failingCommand === "fetch" ? "cannot fetch current main" : "source is not a commit on current main"}`);
  expect(message).not.toContain("private diagnostic");
 });
}
test("accepts only the latest exact-source successful main run and its jobs", async () => expect(await verifySourceCI(sha, api())).toBe(123));
test("private ancestry fetch uses only ephemeral process authentication", () => {
 const calls: {args:string[];options:any}[]=[];
 verifyAncestry(sha, (_command:string,args:string[],options:any)=>{calls.push({args,options});}, "fixture-token-only");
 expect(calls.map(c=>c.args[0])).toEqual(["fetch","cat-file","merge-base"]);
 expect(calls[0].options.env.GIT_CONFIG_VALUE_0).toBe(`AUTHORIZATION: basic ${Buffer.from("x-access-token:fixture-token-only").toString("base64")}`);
 expect(calls.every(c=>!c.args.join(" ").includes("fixture-token-only"))).toBe(true);
 expect(calls.slice(1).every(c=>c.options.env===undefined)).toBe(true);
});
test("a new CI run after signing cannot authorize copying the older signed release", () => {
 expect(()=>assertExpectedCI(123,undefined)).not.toThrow();
 expect(()=>assertExpectedCI(123,"123")).not.toThrow();
 for(const expected of ["124","","0"," 123"]) expect(()=>assertExpectedCI(123,expected)).toThrow("changed after signing");
});
test("refuses green CI from the duplicate import", async () => {
 const duplicate = { full_name: "AgentWorkforce/sessions-pipeline-oss" };
 await expect(verifySourceCI(sha, api([{ ...run(), repository: duplicate, head_repository: duplicate }]))).rejects.toThrow("no official main CI run");
});
for (const patch of [{ head_sha: "c".repeat(40) }, { head_branch: "topic" }, { event: "pull_request" }, { repository: { full_name: "fork/repo" } }, { head_repository: { full_name: "fork/repo" } }, { status: "in_progress" }, { conclusion: "failure" }, { conclusion: "cancelled" }, { conclusion: "skipped" }, { run_attempt: 0 }, { id: -1 }]) {
  test(`refuses invalid CI ${JSON.stringify(patch)}`, async () => { await expect(verifySourceCI(sha, api([{ ...run(), ...patch }]))).rejects.toThrow(); });
}
test("does not reuse an older green run after a newer failure", async () => { await expect(verifySourceCI(sha, api([run(), { ...run(), id: 124, conclusion: "failure" }]))).rejects.toThrow(); });
for (const data of [{}, { workflow_runs: [] }]) test(`refuses missing CI ${JSON.stringify(data)}`, async () => { await expect(verifySourceCI(sha, async () => data)).rejects.toThrow(); });
for (const patch of [{ name: "other" }, { head_sha: "c".repeat(40) }, { status: "in_progress" }, { conclusion: "skipped" }, { conclusion: "failure" }]) {
  test(`refuses unverified job ${JSON.stringify(patch)}`, async () => { await expect(verifySourceCI(sha, api([run()], { total_count: 1, jobs: [{ ...jobs().jobs[0], ...patch }] }))).rejects.toThrow(); });
}
test("refuses incomplete job pagination", async () => { await expect(verifySourceCI(sha, api([run()], { ...jobs(), total_count: 2 }))).rejects.toThrow(); });
test("accepts a successful worker-only rerun with the required gate carried from attempt one", async () => {
 const latest = { ...run(), run_attempt: 2 };
 const worker = { ...jobs().jobs[0], id: 2, name: "session-read-worker / worker", conclusion: "failure" };
 const data = { total_count: 3, jobs: [jobs().jobs[0], worker, { ...worker, id: 3, run_attempt: 2, conclusion: "success" }] };
 const paths: string[] = [];
 const get = async (path: string) => { paths.push(path); return api([latest], data)(path); };
 expect(await verifySourceCI(sha, get)).toBe(123);
 expect(paths).toContain(`/repos/${REPOSITORY}/actions/runs/123/jobs?filter=all&per_page=100&page=1`);
 expect(paths.some(path => path.includes("/attempts/"))).toBe(false);
});
for (const conclusion of ["failure", "cancelled", "skipped"]) test(`an old successful gate cannot hide its ${conclusion} retry`, async () => {
 const latest = { ...run(), run_attempt: 2 };
 const data = { total_count: 2, jobs: [{ ...jobs().jobs[0], id: 2, run_attempt: 2, conclusion }, jobs().jobs[0]] };
 await expect(verifySourceCI(sha, api([latest], data))).rejects.toThrow("incomplete or unsuccessful");
});
for (const patch of [{ id: 0 }, { run_id: 124 }, { run_attempt: 0 }, { run_attempt: 2 }, { name: " " }]) test(`refuses invalid job identity ${JSON.stringify(patch)}`, async () => {
 await expect(verifySourceCI(sha, api([run()], { total_count: 1, jobs: [{ ...jobs().jobs[0], ...patch }] }))).rejects.toThrow("job identity");
});
test("refuses ambiguous same-name jobs within one attempt", async () => {
 await expect(verifySourceCI(sha, api([run()], { total_count: 2, jobs: [jobs().jobs[0], { ...jobs().jobs[0], id: 2 }] }))).rejects.toThrow("ambiguous");
});
for (const failingPage of [false, true]) test(`validates a required gate on page two, failingPage=${failingPage}`, async () => {
 const first = Array.from({ length: 100 }, (_, i) => ({ ...jobs().jobs[0], id: i + 2, name: `job-${i}` }));
 const paths: string[] = [];
 const get = async (path: string) => {
  paths.push(path);
  if (path.includes("/jobs?")) return { total_count: 101, jobs: path.endsWith("page=1") ? first : [{ ...jobs().jobs[0], conclusion: failingPage ? "failure" : "success" }] };
  return api()(path);
 };
 if (failingPage) await expect(verifySourceCI(sha, get)).rejects.toThrow("incomplete or unsuccessful");
 else expect(await verifySourceCI(sha, get)).toBe(123);
 expect(paths.filter(path => path.includes("/jobs?"))).toHaveLength(2);
});
for (const secondPage of [{ total_count: 3, jobs: [{ ...jobs().jobs[0], id: 2, name: "other" }] }, { total_count: 2, jobs: [] }]) test(`refuses incomplete/changing later job page ${JSON.stringify(secondPage)}`, async () => {
 let pages = 0;
 const get = async (path: string) => path.includes("/jobs?") ? ++pages === 1 ? { ...jobs(), total_count: 2 } : secondPage : api()(path);
 await expect(verifySourceCI(sha, get)).rejects.toThrow("incomplete or changing");
});
test("GitHub metadata errors fail closed without reflecting response bodies", async () => { const get = githubJSON("test-only", async () => new Response("private diagnostic", { status: 403 })); let message = ""; try { await get("/repos/test"); } catch(error) { message = (error as Error).message; }
 expect(message).toBe("Image release refused: GitHub metadata HTTP 403"); expect(message).not.toContain("private diagnostic"); });
test("rejects malformed API JSON", async () => { const get = githubJSON("test-only", async () => new Response("not json")); await expect(get("/repos/test")).rejects.toThrow("invalid GitHub metadata"); });

test("refuses a rerun that starts during validation", async () => {
 const get = async (path: string) => path.includes("/workflows/") ? {workflow_runs:[run()]} : path.includes("/jobs?") ? jobs() : {...run(),run_attempt:2,status:"in_progress"};
 await expect(verifySourceCI(sha,get)).rejects.toThrow("changed during validation");
});

for (const status of ["in_progress", "completed"]) test(`refuses a newer CI run appearing mid-validation: ${status}`, async () => {
 let lists=0; const newer={...run(),id:124,status,conclusion:status === "completed" ? "failure" : null};
 const get=async(path:string)=>path.includes("/workflows/") ? {workflow_runs:++lists===1 ? [run()] : [newer,run()]} : path.includes("/jobs?") ? jobs() : run();
 await expect(verifySourceCI(sha,get)).rejects.toThrow("changed during validation");
});

test("documented verification stops if build provenance fails", () => {
 const doc=readFileSync(new URL("../../../docs/services-image-release.md",import.meta.url),"utf8");
 const block=doc.match(/```bash\n([\s\S]*?)```/)?.[1]; expect(block).toBeDefined();
 const dir=mkdtempSync(join(tmpdir(),"image-verification-"));
 try {
  const script=`node() { return 42; }; cosign() { echo unexpected-later-check; };\n${block}\necho unexpected-later-check`;
  const result=Bun.spawnSync(["bash","-c",script],{cwd:dir,env:{PATH:process.env.PATH??"",image:"ghcr.io/agentworkforce/sessions-pipeline@sha256:"+"c".repeat(64),source_sha:sha,workflow_sha:sha,ci_run_id:"123",publish_run_id:"456",publish_run_attempt:"1",receipt_dir:dir},stdout:"pipe",stderr:"pipe"});
  expect(result.exitCode).toBe(42);expect(result.stdout.toString()).not.toContain("unexpected-later-check");
 } finally {rmSync(dir,{recursive:true,force:true});}
});

// One-off release-branch source (docs/services-image-release.md, "One-off release-branch source").
const pin = RELEASE_BRANCH_SOURCES[0]!;
const branch = pin.ref.slice("refs/heads/".length);
const anchor = () => releaseSource(pin.ref, pin.sha);
const anchorEnv = () => ({ ...env(), SOURCE_SHA: pin.sha, SOURCE_REF: pin.ref });
const anchorRun = () => ({ ...run(), head_sha: pin.sha, head_branch: branch });
const anchorJobs = () => ({ total_count: 1, jobs: [{ ...jobs().jobs[0], head_sha: pin.sha }] });
const exactRef = () => ({ ref: pin.ref, object: { type: "commit", sha: pin.sha } });
const branchApi = (refs: any = [exactRef(), { ref: `${pin.ref}-other`, object: { type: "commit", sha: "c".repeat(40) } }]) => {
 const paths: string[] = [];
 const get = async (path: string) => { paths.push(path); return path.includes("/matching-refs/") ? refs : { name: branch, protected: false }; };
 return { get, paths };
};
test("pins exactly four dedicated release branch sources: exact ref, commit, tree and main base", () => {
 expect(RELEASE_BRANCH_SOURCES).toEqual([{ ref: "refs/heads/release/schema-cut1-36d1e3d4",
  sha: "36d1e3d43c3be41a3074b5738122fc7cebcd72b9", tree: "848a6b01edf117cbcb3972c648dfd100958c0fbb",
  base: "947387dfb5021ac8fb1f71fae1e9eae878097bcd", publish: true }, { ref: "refs/heads/release/schema-indexer-discovery-298c9bdb",
  sha: "298c9bdbd52155ce769f6648ea478c679f7e144c", tree: "873f629592d3fb1b07513cbee5a0be1a2af3d1cd",
  base: "bda9ce714e9543930f3ca3942cf4a5da3fdf1b47", publish: true }, { ref: "refs/heads/release/schema-indexer-budget-50b6af9a",
  sha: "50b6af9a55ddccf2652cc3035c513afb8c71bccc", tree: "6c94718c50fb1a5513b105e83059810a8ea68791",
  base: "bda9ce714e9543930f3ca3942cf4a5da3fdf1b47", publish: true }, { ref: "refs/heads/release/schema-summary-liveness-ec4df72d",
  sha: "ec4df72da0bdb869493fd23c143db6d578ca3cb5", tree: "0bbdc464dc3dc30d218cb4afcb7b5819dc4d901d",
  base: "bda9ce714e9543930f3ca3942cf4a5da3fdf1b47", publish: true }]);
 expect(Object.isFrozen(RELEASE_BRANCH_SOURCES) && RELEASE_BRANCH_SOURCES.every(Object.isFrozen)).toBe(true);
 // Under the existing ci.yml push trigger, but never a schema-release slot anchor name.
 const ci = readFileSync(new URL("../../../.github/workflows/ci.yml", import.meta.url), "utf8");
 expect(ci).toContain("branches: [main, 'release/schema-*']");
 // The workflow receipt accepts only this shape.
 for (const { ref } of RELEASE_BRANCH_SOURCES) {
  expect(ref).toMatch(/^refs\/heads\/release\/schema-[a-z0-9][a-z0-9-]*$/);
  expect(ref).not.toMatch(/^refs\/heads\/release\/schema-(?:[0-9]{6}|96bulls-[0-9]{4})$/);
 }
 // The copy step carries the same pin.
 const copy = readFileSync(new URL("../../../scripts/copy-reviewed-image.py", import.meta.url), "utf8");
 for (const { ref, sha } of RELEASE_BRANCH_SOURCES) expect(copy).toContain(`"${ref}": "${sha}",`);
});
test("accepts the pinned release branch with its exact commit under the same owner/main identity", () => {
 expect(validateRequest(anchorEnv())).toEqual({ sourceSha: pin.sha, workflowSha: "b".repeat(40), note: "Approved in operator chat", sourceRef: pin.ref });
 expect(validateRequest({ ...env(), SOURCE_REF: MAIN_REF }).sourceRef).toBe(MAIN_REF);
 expect(anchor()).toEqual({ ref: pin.ref, branch, anchor: pin });
});
for (const [field, value] of Object.entries({ GITHUB_ACTOR: "another-actor", GITHUB_TRIGGERING_ACTOR: "another-actor", GITHUB_REF: pin.ref, GITHUB_EVENT_NAME: "push", GITHUB_WORKFLOW_REF: `${REPOSITORY}/.github/workflows/publish-image.yml@${pin.ref}`, CONFIRM: "publish" }))
 test(`a release branch source still refuses a wrong ${field}`, () => expect(() => validateRequest({ ...anchorEnv(), [field]: value })).toThrow("dispatcher or workflow identity"));
for (const [label, patch] of [
 ["pinned ref with another commit", { SOURCE_SHA: "a".repeat(40) }],
 ["pinned ref with its base commit", { SOURCE_SHA: pin.base }],
 ["pinned commit on main ref name only", { SOURCE_REF: "main" }],
 ["schema slot anchor", { SOURCE_REF: "refs/heads/release/schema-047000" }],
 ["review branch of the same commit", { SOURCE_REF: "refs/heads/review/selfhost-erase-worker-fence-cut1" }],
 ["longer branch name", { SOURCE_REF: `${pin.ref}-x` }],
 ["glob", { SOURCE_REF: "refs/heads/release/schema-*" }],
 ["tag", { SOURCE_REF: "refs/tags/release/schema-cut1-36d1e3d4" }],
 ["unqualified branch", { SOURCE_REF: branch }],
 ["empty", { SOURCE_REF: "" }],
 ["trailing newline", { SOURCE_REF: `${pin.ref}\n` }],
 ["upper case main", { SOURCE_REF: "REFS/HEADS/MAIN" }],
] as const) test(`refuses wrong source: ${label}`, () => expect(() => validateRequest({ ...anchorEnv(), ...patch })).toThrow("exact pinned release branch source"));
test("each pinned release branch accepts only its own commit, never another pin's", () => {
 for (const a of RELEASE_BRANCH_SOURCES) for (const b of RELEASE_BRANCH_SOURCES) {
  const request = () => validateRequest({ ...anchorEnv(), SOURCE_REF: a.ref, SOURCE_SHA: b.sha });
  if (a === b) {
   expect(request().sourceRef).toBe(a.ref);
   expect(releaseSource(a.ref, a.sha).anchor).toBe(a);
  } else {
   expect(request).toThrow("exact pinned release branch source");
   expect(() => releaseSource(a.ref, b.sha, { publishing: false })).toThrow("exact pinned release branch source");
  }
 }
});
test("the superseded c96fd08f source (failed CI) is ineligible under any ref", () => {
 const old = "c96fd08f8d08eb3dd2e6680373657218c0c934e2";
 for (const ref of ["refs/heads/release/schema-cut1-c96fd08f", pin.ref]) {
  expect(() => validateRequest({ ...anchorEnv(), SOURCE_SHA: old, SOURCE_REF: ref })).toThrow("exact pinned release branch source");
  expect(() => releaseSource(ref, old, { publishing: false })).toThrow("exact pinned release branch source");
 }
 expect(RELEASE_BRANCH_SOURCES.some(entry => entry.sha === old || entry.ref.endsWith("c96fd08f"))).toBe(false);
});
test("a retired (verify-only) release branch can no longer publish but still names its source", () => {
 const retired = [{ ...pin, publish: false }];
 expect(() => releaseSource(pin.ref, pin.sha, { sources: retired })).toThrow("exact pinned release branch source");
 expect(releaseSource(pin.ref, pin.sha, { sources: retired, publishing: false }).branch).toBe(branch);
 expect(() => releaseSource(pin.ref, pin.sha, { sources: [] })).toThrow("exact pinned release branch source");
});

const gitStub = (overrides: Record<string, () => unknown> = {}) => {
 const calls: { args: string[]; options: any }[] = [];
 const runGit = (_command: string, args: string[], options: any) => {
  calls.push({ args, options });
  const key = args[0] === "rev-parse" ? `rev-parse ${args.at(-1)}` : args[0] === "merge-base" ? `merge-base ${args.slice(2).join(" ")}` : args[0];
  if (overrides[key]) return overrides[key]!();
  if (key === `rev-parse refs/remotes/origin/${branch}^{commit}`) return Buffer.from(`${pin.sha}\n`);
  if (key === `rev-parse ${pin.sha}^{tree}`) return Buffer.from(`${pin.tree}\n`);
  return Buffer.alloc(0);
 };
 return { calls, runGit };
};
test("release branch ancestry: fetched branch tip, tree and main base must all match the pin", () => {
 const { calls, runGit } = gitStub();
 verifyAncestry(pin.sha, runGit, "fixture-token-only", anchor());
 expect(calls.map(c => c.args)).toEqual([
  ["fetch", "--no-tags", "origin", "main", `+refs/heads/${branch}:refs/remotes/origin/${branch}`],
  ["rev-parse", "--verify", "--end-of-options", `refs/remotes/origin/${branch}^{commit}`],
  ["rev-parse", "--verify", "--end-of-options", `${pin.sha}^{tree}`],
  ["merge-base", "--is-ancestor", pin.base, "origin/main"],
  ["merge-base", "--is-ancestor", pin.base, pin.sha],
 ]);
 expect(calls[0]!.options.env.GIT_CONFIG_VALUE_0).toBe(`AUTHORIZATION: basic ${Buffer.from("x-access-token:fixture-token-only").toString("base64")}`);
 expect(calls.slice(1).every(c => c.options.env === undefined)).toBe(true);
 expect(calls.every(c => !c.args.join(" ").includes("fixture-token-only"))).toBe(true);
});
const throws = () => { throw new Error("private diagnostic"); };
for (const [label, overrides, message] of [
 ["moved (appended) branch", { [`rev-parse refs/remotes/origin/${branch}^{commit}`]: () => Buffer.from(`${"c".repeat(40)}\n`) }, "release branch moved"],
 ["moved back to its base", { [`rev-parse refs/remotes/origin/${branch}^{commit}`]: () => Buffer.from(`${pin.base}\n`) }, "release branch moved"],
 ["deleted branch (fetch fails)", { fetch: throws }, "cannot fetch current main and the release branch"],
 ["unresolvable branch", { [`rev-parse refs/remotes/origin/${branch}^{commit}`]: throws }, "release branch moved"],
 ["wrong tree", { [`rev-parse ${pin.sha}^{tree}`]: () => Buffer.from(`${"d".repeat(40)}\n`) }, "source tree does not match"],
 ["base no longer on main", { [`merge-base ${pin.base} origin/main`]: throws }, "pinned base"],
 ["base not under source", { [`merge-base ${pin.base} ${pin.sha}`]: throws }, "pinned base"],
] as const) test(`release branch ancestry refuses: ${label}`, () => {
 const { runGit } = gitStub(overrides as any);
 let message_ = "";
 try { verifyAncestry(pin.sha, runGit, undefined, anchor()); } catch (error) { message_ = (error as Error).message; }
 expect(message_).toContain(message);
 expect(message_).not.toContain("private diagnostic");
});
test("release branch ancestry refuses another commit before any git command", () => {
 const { calls, runGit } = gitStub();
 expect(() => verifyAncestry("a".repeat(40), runGit, undefined, anchor())).toThrow("not the pinned release branch commit");
 expect(calls).toHaveLength(0);
});
test("main ancestry is unchanged when no source is named", () => {
 const { calls, runGit } = gitStub();
 verifyAncestry(sha, runGit, undefined);
 expect(calls.map(c => c.args)).toEqual([["fetch", "--no-tags", "origin", "main"], ["cat-file", "-e", `${sha}^{commit}`], ["merge-base", "--is-ancestor", sha, "origin/main"]]);
});

test("live release branch: exactly one exact ref at the pinned commit; no protection setting required (as for main)", async () => {
 const { get, paths } = branchApi();
 await verifyReleaseBranch(anchor(), get);
 expect(paths).toEqual([`/repos/${REPOSITORY}/git/matching-refs/heads/${branch}`]);
});
test("a main source makes no release branch request", async () => {
 const { get, paths } = branchApi();
 await verifyReleaseBranch(releaseSource(undefined, sha), get);
 await verifyReleaseBranch(releaseSource(MAIN_REF, sha), get);
 expect(paths).toEqual([]);
});
for (const [label, refs] of [
 ["moved ref", [{ ...exactRef(), object: { type: "commit", sha: "c".repeat(40) } }]],
 ["moved back to its base", [{ ...exactRef(), object: { type: "commit", sha: pin.base } }]],
 ["deleted ref", []],
 ["prefix-only refs", [{ ...exactRef(), ref: `${pin.ref}-x` }]],
 ["duplicate exact refs", [exactRef(), exactRef()]],
 ["annotated tag object", [{ ...exactRef(), object: { type: "tag", sha: pin.sha } }]],
 ["non-list response", { message: "Not Found" }],
] as const) test(`live release branch refuses: ${label}`, async () => {
 const { get } = branchApi(refs);
 await expect(verifyReleaseBranch(anchor(), get)).rejects.toThrow("release branch moved from the pinned source");
});

test("release branch CI: only the latest exact-source push run on the pinned branch, all effective jobs", async () => {
 const paths: string[] = [];
 const get = async (path: string) => { paths.push(path); return api([anchorRun()], anchorJobs())(path); };
 expect(await verifySourceCI(pin.sha, get, anchor())).toBe(123);
 expect(paths[0]).toBe(`/repos/${REPOSITORY}/actions/workflows/ci.yml/runs?head_sha=${pin.sha}&event=push&branch=${encodeURIComponent(branch)}&per_page=100`);
 expect(paths.filter(p => p.includes("/workflows/"))).toHaveLength(2);
});
test("main CI request is byte-identical to the normal policy", async () => {
 const paths: string[] = [];
 const get = async (path: string) => { paths.push(path); return api()(path); };
 await verifySourceCI(sha, get);
 expect(paths[0]).toBe(`/repos/${REPOSITORY}/actions/workflows/ci.yml/runs?head_sha=${sha}&event=push&branch=main&per_page=100`);
});
for (const [label, runs, jobData, message] of [
 ["CI failure", [{ ...anchorRun(), conclusion: "failure" }], anchorJobs(), "not successful"],
 ["CI cancelled", [{ ...anchorRun(), conclusion: "cancelled" }], anchorJobs(), "not successful"],
 ["CI pending", [{ ...anchorRun(), status: "in_progress", conclusion: null }], anchorJobs(), "not successful"],
 ["newer failure after older green", [anchorRun(), { ...anchorRun(), id: 124, conclusion: "failure" }], anchorJobs(), "not successful"],
 ["failed effective job", [anchorRun()], { total_count: 1, jobs: [{ ...anchorJobs().jobs[0], conclusion: "failure" }] }, "incomplete or unsuccessful"],
 ["missing checks job", [anchorRun()], { total_count: 1, jobs: [{ ...anchorJobs().jobs[0], name: "other" }] }, "incomplete or unsuccessful"],
 ["main-branch run only", [{ ...anchorRun(), head_branch: "main" }], anchorJobs(), "no official release branch CI run"],
 ["review-branch run only", [{ ...anchorRun(), head_branch: "review/selfhost-erase-worker-fence-cut1" }], anchorJobs(), "no official release branch CI run"],
 ["dispatched run", [{ ...anchorRun(), event: "workflow_dispatch" }], anchorJobs(), "no official release branch CI run"],
 ["pull request run", [{ ...anchorRun(), event: "pull_request" }], anchorJobs(), "no official release branch CI run"],
 ["fork run", [{ ...anchorRun(), head_repository: { full_name: "fork/relayhistory-pipeline" } }], anchorJobs(), "no official release branch CI run"],
] as const) test(`release branch CI refuses: ${label}`, async () => {
 await expect(verifySourceCI(pin.sha, api(runs as any, jobData as any), anchor())).rejects.toThrow(message);
});
test("release branch CI refuses a run that reports another branch on re-read", async () => {
 const get = async (path: string) => path.includes("/workflows/") ? { workflow_runs: [anchorRun()] } : path.includes("/jobs?") ? anchorJobs() : { ...anchorRun(), head_branch: "main" };
 await expect(verifySourceCI(pin.sha, get, anchor())).rejects.toThrow("changed during validation");
});
test("release branch CI refuses another commit before any request", async () => {
 let calls = 0;
 await expect(verifySourceCI("a".repeat(40), async () => { calls++; return {}; }, anchor())).rejects.toThrow("not the pinned release branch commit");
 expect(calls).toBe(0);
});

test("the trusted main workflow, environment, owner gates and signing identity are unchanged", () => {
 const workflow = readFileSync(new URL("../../../.github/workflows/publish-image.yml", import.meta.url), "utf8");
 const gate = "github.ref == 'refs/heads/main' && github.actor == 'khaliqgant' && github.triggering_actor == 'khaliqgant' && inputs.confirm == 'publish 96bulls-services'";
 expect(workflow.split(gate)).toHaveLength(3);
 expect(workflow).toContain("    environment: image-publish\n");
 expect(workflow).toMatch(/^  workflow_dispatch:$/m);
 expect(workflow).not.toMatch(/^  (?:push|pull_request|workflow_run|schedule):/m);
 expect(workflow).toContain("        default: 'refs/heads/main'\n");
 expect(workflow).toContain("cosign-release: v3.1.4");
 // Every source recheck carries the preflight-validated ref; the receipt names it.
 expect(workflow.match(/SOURCE_REF: \$\{\{ needs\.preflight\.outputs\.source_ref \}\}/g)).toHaveLength(6);
 expect(workflow).toContain("SOURCE_REF: ${{ inputs.source_ref }}");
 expect(workflow).toContain("source_ref: e.SOURCE_REF,");
 expect(workflow).not.toContain("source_ref: 'refs/heads/main'");
 // Tags: main keeps sha-<source>; only the release-branch source writes selfhost-<source>.
 expect(workflow).toContain("sessions-pipeline:${{ needs.preflight.outputs.source_ref == 'refs/heads/main' && 'sha' || 'selfhost' }}-${{ needs.preflight.outputs.sha }}");
 expect(workflow).toContain("const tag = `${e.SOURCE_REF === 'refs/heads/main' ? 'sha' : 'selfhost'}-${e.SOURCE_SHA}`;");
 expect(workflow).toContain("source_ref: e.SOURCE_REF, tag,");
 // Release-branch writes are serialized; main runs keep one group per run.
 expect(workflow).toContain("cancel-in-progress: false");
 expect(workflow).toContain("format('publish-image-run-{0}', github.run_id)");
});
