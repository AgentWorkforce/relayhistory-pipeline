import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { FRESHNESS_BUDGET_MS, SECRET_LIKE, WEDGED_RUNS, WORKFLOWS, freshness, idle, idleVerdict, latestRuns, listRuns, wedged, parseWorkflows, refuseToPublish, snapshot, staleSnapshots, reviewedNpmrc } from "./remote-ci.mjs";

test("the gate dispatches only ci.yml and pg-proof.yml, and both keep their push triggers", () => {
  assert.deepEqual(parseWorkflows("ci.yml,pg-proof.yml"), ["ci.yml", "pg-proof.yml"]);
  assert.throws(() => parseWorkflows(""), /nothing to dispatch/);
  assert.throws(() => parseWorkflows("ci.yml,publish-image.yml"), /not a gate workflow/);
  for (const file of Object.keys(WORKFLOWS)) {
    const text = readFileSync(new URL(`../../.github/workflows/${file}`, import.meta.url), "utf8");
    // The schema release anchors read main's push runs: the gate adds a trigger, never narrows one.
    assert.match(text, /^\s*workflow_dispatch\s*:/m, `${file} has no workflow_dispatch trigger`);
    assert.match(text, /^\s*push:\s*\n(\s*#.*\n)*\s*branches: \[main, 'release\/schema-\*'\]/m, `${file} lost its push trigger`);
  }
});

test("secret-like files: ci.yml's guard and more", () => {
  for (const path of [".env", "a/.env", ".env.local", "inputs.json", "x/key.pem", "tls.key", "id_rsa", "home/.ssh/id_ed25519", ".npmrc", "credentials.json"]) assert.ok(SECRET_LIKE.test(path), path);
  for (const path of ["src/env.ts", "docs/inputs.json.md", "src/keys.ts", "docs/credentials.md"]) assert.ok(!SECRET_LIKE.test(path), path);
});

test("the added-line identifier scan finds what a diff adds and ignores what it removes", async () => {
  const { scanAddedLines } = await import("./publish-guard.mjs");
  const { scanText } = await import("../../scripts/check-engine-identifiers.ts");
  // No real identifier is in this repo's tests: a line the scanner flags is found by trying candidates against its digests.
  assert.equal(scanText("x", "nothing here 123").length, 0);
  const diff = ["diff --git a/docs/x.md b/docs/x.md", "--- a/docs/x.md", "+++ b/docs/x.md", "@@ -1,0 +1,2 @@", "+harmless", "+also harmless"].join("\n");
  assert.deepEqual(scanAddedLines(diff), []);
  // A stand-in scanner that flags "MARK": an added line whose own text starts with "++ " is scanned, not taken
  // for a file header; removed lines are not; line numbers follow the hunk.
  const flag = (path, text) => (text.includes("MARK") ? [{ path, line: 0, kind: "test" }] : []);
  const tricky = [
    "diff --git a/docs/y.md b/docs/y.md", "--- a/docs/y.md", "+++ b/docs/y.md", "@@ -3,1 +3,3 @@",
    "-old MARK", "+fine", "+++ MARK hidden as a header", "+MARK plain",
  ].join("\n");
  assert.deepEqual(scanAddedLines(tricky, flag).map((h) => `${h.path}:${h.line}`), ["docs/y.md:4", "docs/y.md:5"]);
});

// Idle-check fixtures: REST workflow runs as GitHub lists them, and one-workflow listings.
const ghRun = (file, id, status, extra = {}) => ({
  id, status, run_attempt: 1, created_at: "2026-12-20T00:00:00Z", path: `.github/workflows/${file}`, html_url: `https://example.invalid/${id}`, ...extra,
});
const ciWedged = (extra = {}) => ghRun("ci.yml", 47900218750, "queued", { created_at: "2026-12-07T19:22:00Z", ...extra });
const pgWedged = (extra = {}) => ghRun("pg-proof.yml", 47900221129, "queued", { created_at: "2026-12-07T19:22:01Z", ...extra });
const listing = (file, runs, total = runs.length) => ({ file, pages: [{ total_count: total, workflow_runs: runs }] });
const both = (ciRuns, pgRuns) => [listing("ci.yml", ciRuns), listing("pg-proof.yml", pgRuns)];

test("the idle check ignores only the two wedged runs' original queued attempts", () => {
  assert.deepEqual(WEDGED_RUNS.map((w) => [w.file, w.id, w.createdAt]),
    [["ci.yml", 47900218750, "2026-12-07T19:22:00Z"], ["pg-proof.yml", 47900221129, "2026-12-07T19:22:01Z"]]);
  assert.ok(Object.isFrozen(WEDGED_RUNS) && WEDGED_RUNS.every(Object.isFrozen));
  const done = (file, id) => ghRun(file, id, "completed", { conclusion: "success" });
  // Only the wedged pair is unfinished: idle.
  assert.deepEqual(idleVerdict(both([ciWedged(), done("ci.yml", 1)], [pgWedged(), done("pg-proof.yml", 2)])),
    { busy: [], ignored: [47900218750, 47900221129], incomplete: [] });
  // Every other unfinished run is busy, in either workflow, beside the wedged ones too.
  for (const status of ["queued", "waiting", "pending", "requested", "in_progress", "some_future_state"]) {
    const v = idleVerdict(both([ciWedged()], [pgWedged(), ghRun("pg-proof.yml", 51000000001, status)]));
    assert.deepEqual(v.busy.map((r) => [r.file, r.id, r.status]), [["pg-proof.yml", 51000000001, status]], status);
  }
  // Either wedged id leaving queued (picked up, waiting, a rerun in progress), or a later attempt, is busy again.
  for (const change of [{ status: "in_progress" }, { status: "waiting" }, { status: "pending" }, { status: "requested" },
    { run_attempt: 2 }, { run_attempt: 2, status: "queued" }, { created_at: "2026-12-24T00:00:00Z" }]) {
    for (const [file, make] of [["ci.yml", ciWedged], ["pg-proof.yml", pgWedged]]) {
      const v = idleVerdict([listing(file, [make(change)])]);
      assert.equal(v.busy.length, 1, `${file} ${JSON.stringify(change)}`);
      assert.deepEqual(v.ignored, []);
    }
  }
  // The exclusion is by exact numeric id in its own workflow: a near id or the other workflow's id is busy.
  assert.equal(idleVerdict([listing("ci.yml", [ciWedged({ id: 47900218751 })])]).busy.length, 1);
  assert.equal(idleVerdict([listing("pg-proof.yml", [pgWedged({ id: 47900218750, created_at: "2026-12-07T19:22:00Z" })])]).busy.length, 1);
});

test("a listing that is not provably complete is never idle", () => {
  const gap = (l) => idleVerdict([l]).incomplete;
  // Undercounts and bad totals: total_count must be a nonnegative safe integer exactly equal to the runs listed.
  assert.equal(gap(listing("ci.yml", [], -1)).length, 1);
  assert.equal(gap(listing("ci.yml", [ciWedged()], 0)).length, 1);
  assert.equal(gap(listing("ci.yml", [ciWedged()], 2)).length, 1);
  assert.equal(gap(listing("ci.yml", [ciWedged()], 1.5)).length, 1);
  assert.equal(gap(listing("ci.yml", [ciWedged()], "1")).length, 1);
  assert.equal(gap(listing("ci.yml", [], 0)).length, 0);
  // Missing or malformed runs, statuses, attempts, paths or pages stop it.
  for (const bad of [{ status: undefined }, { status: "" }, { status: 3 }, { id: "47900218750" }, { id: undefined },
    { run_attempt: undefined }, { created_at: undefined }, { path: ".github/workflows/pg-proof.yml" }]) {
    assert.equal(gap(listing("ci.yml", [ciWedged(bad)])).length, 1, JSON.stringify(bad));
  }
  assert.equal(gap({ file: "ci.yml", pages: [] }).length, 1);
  assert.equal(gap({ file: "ci.yml", pages: [{ total_count: 1 }] }).length, 1);
  // A run listed twice (the listing shifted under a new run) or a total that moves between pages stops it.
  const run = ghRun("ci.yml", 7, "completed");
  assert.equal(gap({ file: "ci.yml", pages: [{ total_count: 2, workflow_runs: [run] }, { total_count: 2, workflow_runs: [run] }] }).length, 1);
  assert.equal(gap({ file: "ci.yml", pages: [{ total_count: 2, workflow_runs: [run] }, { total_count: 3, workflow_runs: [ghRun("ci.yml", 8, "completed")] }] }).length, 1);
  // And any gap reads NOT IDLE even when every run seen is wedged.
  const v = idleVerdict(both([ciWedged()], [pgWedged()]).map((l, i) => (i ? { ...l, pages: [{ ...l.pages[0], total_count: 2 }] } : l)));
  assert.equal(v.busy.length, 0);
  assert.equal(v.incomplete.length, 1);
});

// A fake of GitHub's REST reads the idle check makes, over a mutable run table. Every response is a structuredClone,
// as each real JSON.parse is: changing a run later never rewrites a page already read. `hook(runs, path, call)` runs
// before every read, so a test can change GitHub between any two reads.
const fakeGitHub = (runs, hook = () => {}) => {
  let call = 0;
  return (path) => {
    hook(runs, path, call++);
    const own = (file) => runs.filter((r) => r.path === `.github/workflows/${file}`).sort((x, y) => y.id - x.id);
    let m;
    if ((m = /\/workflows\/([^/]+)\/runs\?status=(\w+)&per_page=100$/.exec(path))) {
      const hits = own(m[1]).filter((r) => r.status === m[2]);
      return structuredClone({ total_count: hits.length, workflow_runs: hits });
    }
    if ((m = /\/workflows\/([^/]+)\/runs\?per_page=100&page=(\d+)$/.exec(path))) {
      const all = own(m[1]);
      return structuredClone({ total_count: all.length, workflow_runs: all.slice((m[2] - 1) * 100, m[2] * 100) });
    }
    if ((m = /\/actions\/runs\/(\d+)$/.exec(path))) {
      const run = runs.find((r) => r.id === Number(m[1]));
      if (!run) throw new Error("HTTP 404");
      return structuredClone(run);
    }
    throw new Error(`unexpected read ${path}`);
  };
};
const history = (file, from, n) => Array.from({ length: n }, (_, i) => ghRun(file, from + i, "completed", { conclusion: "success" }));
// 250 ci runs over three pages (the wedged one sorts onto page 1, ahead of 2000..2248) and 120 pg-proof runs.
const table = () => [...history("ci.yml", 2000, 249), ciWedged(), ...history("pg-proof.yml", 3000, 119), pgWedged()];
const scanDone = (path) => /pg-proof\.yml\/runs\?per_page=100&page=2$/.test(path); // the scan's last page read

test("a quiet repository reads IDLE after the scan and the final check", () => {
  const v = idle(Object.keys(WORKFLOWS), fakeGitHub(table()));
  assert.deepEqual(v, { busy: [], ignored: [47900218750, 47900221129], incomplete: [], changed: [] });
});

test("a run changing state while the pages are read is still seen", () => {
  const runs = table();
  const old = runs.find((r) => r.id === 2000); // last ci page
  old.status = "waiting";
  const v = idle(Object.keys(WORKFLOWS), fakeGitHub(runs, (rs, path, call) => { if (call === 1) old.status = "queued"; }));
  assert.deepEqual(v.busy.map((r) => [r.id, r.status]), [[2000, "queued"]]);
});

test("a wedged run picked up after its page was read is caught by the final check", () => {
  // Page 1 (holding the wedged ci run, queued) is read first; the run is picked up while later pages are read.
  const v = idle(Object.keys(WORKFLOWS), fakeGitHub(table(), (rs, path, call) => {
    if (call === 2) rs.find((r) => r.id === 47900218750).status = "in_progress";
  }));
  assert.deepEqual(v.busy.map((r) => [r.id, r.status]), [[47900218750, "in_progress"]]);
  assert.ok(v.changed.some((c) => c.includes("47900218750")));
});

test("a ci run created while pg-proof is scanned is caught by the final check", () => {
  const v = idle(Object.keys(WORKFLOWS), fakeGitHub(table(), (rs, path) => {
    if (scanDone(path) && !rs.some((r) => r.id === 9999)) rs.push(ghRun("ci.yml", 9999, "queued"));
  }));
  assert.deepEqual(v.busy.map((r) => [r.file, r.id]), [["ci.yml", 9999]]);
  assert.ok(v.changed.some((c) => c.startsWith("ci.yml: total_count 250 -> 251")));
});

test("an older ci run rerun while pg-proof is scanned is caught by the final check", () => {
  // Same total and the same newest ids: only the filtered reads of unfinished states can see it.
  const v = idle(Object.keys(WORKFLOWS), fakeGitHub(table(), (rs, path) => {
    if (scanDone(path)) Object.assign(rs.find((r) => r.id === 2010), { status: "queued", run_attempt: 2 });
  }));
  assert.deepEqual(v.busy.map((r) => [r.id, r.status, r.attempt]), [[2010, "queued", 2]]);
  assert.deepEqual(v.changed, []);
});

test("the final check freezes on changed or unverifiable evidence", () => {
  const scanOf = (runs) => Object.keys(WORKFLOWS).map((file) => ({ file, pages: listRuns(file, fakeGitHub(runs)) }));
  const ignored = [47900218750, 47900221129];
  // A wedged run whose own record moved to a rerun, though the listings still show it queued.
  const runs = table();
  const reads = fakeGitHub(runs);
  const stale = (path) => (/actions\/runs\/47900221129$/.test(path) ? { ...pgWedged(), run_attempt: 2 } : reads(path));
  assert.ok(freshness(scanOf(runs), ignored, stale).changed.some((c) => c.includes("47900221129")));
  // A filtered listing whose total does not match its rows.
  const short = (path) => (/status=waiting/.test(path) ? { total_count: 1, workflow_runs: [] } : reads(path));
  assert.ok(freshness(scanOf(runs), ignored, short).changed.some((c) => c.includes("waiting: listing unverifiable")));
  // A deleted run: the newest page no longer matches.
  const gone = table();
  const scan = scanOf(gone);
  gone.splice(gone.findIndex((r) => r.id === 2248), 1);
  assert.ok(freshness(scan, ignored, fakeGitHub(gone)).changed.some((c) => c.startsWith("ci.yml: total_count")));
  // A final check slower than its budget is stale.
  let t = 0;
  const clock = () => (t += FRESHNESS_BUDGET_MS + 1);
  assert.ok(freshness(scanOf(runs), ignored, reads, clock).changed.some((c) => c.includes("budget")));
  // A queued page claiming two runs that are one wedged row twice could hide another run: unverifiable.
  const doubled = (path) => (/pg-proof\.yml\/runs\?status=queued/.test(path) ? { total_count: 2, workflow_runs: [pgWedged(), pgWedged()] } : reads(path));
  assert.ok(freshness(scanOf(runs), ignored, doubled).changed.some((c) => c.includes("pg-proof.yml queued: listing unverifiable")));
  // A queued page listing a run of the other workflow: unverifiable.
  const foreign = (path) => (/ci\.yml\/runs\?status=queued/.test(path) ? { total_count: 2, workflow_runs: [ciWedged(), pgWedged()] } : reads(path));
  assert.ok(freshness(scanOf(runs), ignored, foreign).changed.some((c) => c.includes("ci.yml queued: listing unverifiable")));
  // A direct record with the expected id, time, attempt and status but a wrong or missing path: changed.
  for (const path of [".github/workflows/ci.yml", undefined]) {
    const wrong = (p) => (/actions\/runs\/47900221129$/.test(p) ? { ...pgWedged(), path } : reads(p));
    assert.ok(freshness(scanOf(runs), ignored, wrong).changed.some((c) => c.includes("47900221129")), String(path));
  }
  assert.equal(wedged("pg-proof.yml", { ...pgWedged(), path: undefined }), false);
  // A zero-run scan, then a newest page with no workflow_runs at all: unverifiable, not "the same empty list".
  const empty = [{ file: "ci.yml", pages: [{ total_count: 0, workflow_runs: [] }] }];
  const noRows = (path) => (/ci\.yml\/runs\?per_page=100&page=1$/.test(path) ? { total_count: 0 } : { total_count: 0, workflow_runs: [] });
  assert.ok(freshness(empty, [], noRows).changed.some((c) => c.startsWith("ci.yml newest page: malformed page")));
  // String ids on the newest page never match the scan's numeric ids.
  const stringIds = (path) => {
    const body = reads(path);
    return /ci\.yml\/runs\?per_page=100&page=1$/.test(path) ? { ...body, workflow_runs: body.workflow_runs.map((r) => ({ ...r, id: String(r.id) })) } : body;
  };
  assert.ok(freshness(scanOf(runs), ignored, stringIds).changed.some((c) => c.startsWith("ci.yml newest page: malformed run")));
  // The same ids in another order: changed.
  const reordered = (path) => {
    const body = reads(path);
    return /ci\.yml\/runs\?per_page=100&page=1$/.test(path) ? { ...body, workflow_runs: [...body.workflow_runs].reverse() } : body;
  };
  assert.ok(freshness(scanOf(runs), ignored, reordered).changed.some((c) => c === "ci.yml: the newest runs changed"));
  // A wedged run that is gone by the final check (a 404) throws: never idle.
  const vanished = table().filter((r) => r.id !== 47900221129);
  assert.throws(() => freshness(scanOf(runs), ignored, fakeGitHub(vanished)), /404/);
});

test("paging stops at total_count, and at an empty page short of it, which fails closed", () => {
  let reads = 0;
  listRuns("ci.yml", (path) => { reads++; return { total_count: 150, workflow_runs: path.endsWith("page=1") ? history("ci.yml", 1, 100) : history("ci.yml", 101, 50) }; });
  assert.equal(reads, 2);
  const short = listRuns("ci.yml", (path) => ({ total_count: 150, workflow_runs: path.endsWith("page=1") ? history("ci.yml", 1, 100) : [] }));
  assert.equal(idleVerdict([{ file: "ci.yml", pages: short }]).incomplete.length, 1);
  // A run created or deleted while paging shifts the listing: NOT IDLE, never a silent miss.
  const created = idle(["ci.yml"], fakeGitHub([...history("ci.yml", 2000, 250), ciWedged()], (rs, path, call) => { if (call === 1) rs.push(ghRun("ci.yml", 9999, "queued")); }));
  assert.equal(created.incomplete.length, 1);
  const deleted = idle(["ci.yml"], fakeGitHub([...history("ci.yml", 2000, 250), ciWedged()], (rs, path, call) => { if (call === 1) rs.splice(0, 1); }));
  assert.equal(deleted.incomplete.length, 1);
});

test("only this dispatch's newest run per workflow counts", () => {
  const runs = [
    { databaseId: 1, workflowName: "ci", createdAt: "2026-10-29T00:00:00Z" },
    { databaseId: 3, workflowName: "ci", createdAt: "2026-10-29T01:00:00Z" },
    { databaseId: 2, workflowName: "ci", createdAt: "2026-10-29T01:00:00Z" },
    { databaseId: 4, workflowName: "pg-proof", createdAt: "2026-10-29T01:00:00Z" },
    { databaseId: 5, workflowName: "publish-image", createdAt: "2026-10-29T01:00:00Z" },
  ];
  assert.deepEqual(latestRuns(runs, "2026-10-29T00:30:00Z", ["ci"]).map((r) => r.databaseId), [3]);
  assert.deepEqual(latestRuns(runs, "2026-10-29T00:30:00Z", ["ci", "pg-proof"]).map((r) => r.databaseId), [3, 4]);
});

test("the snapshot holds tracked and staged edits, works on main, and touches nothing", () => {
  const repo = mkdtempSync(join(tmpdir(), "snapshot-test-"));
  const git = (...args) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8" }).trim();
  git("init", "-q", "-b", "main");
  git("config", "user.email", "t@example.com");
  git("config", "user.name", "t");
  writeFileSync(join(repo, "a.txt"), "one\n");
  git("add", "a.txt");
  git("commit", "-qm", "base");
  writeFileSync(join(repo, "a.txt"), "two\n"); // tracked edit, unstaged
  writeFileSync(join(repo, "new.txt"), "staged\n");
  git("add", "new.txt"); // new file, staged
  writeFileSync(join(repo, "junk.txt"), "untracked\n"); // never sent
  const head = git("rev-parse", "HEAD");
  const index = git("write-tree");

  const cwd = process.cwd();
  process.chdir(repo);
  let sha;
  try {
    sha = snapshot();
  } finally {
    process.chdir(cwd);
  }
  assert.equal(git("show", `${sha}:a.txt`), "two");
  assert.equal(git("show", `${sha}:new.txt`), "staged");
  assert.throws(() => git("show", `${sha}:junk.txt`));
  assert.equal(git("rev-parse", `${sha}^`), head);
  assert.equal(git("rev-parse", "HEAD"), head, "HEAD moved");
  assert.equal(git("write-tree"), index, "the index changed");
  assert.equal(git("rev-parse", "--abbrev-ref", "HEAD"), "main");
});

test("only old snapshot branches made in this checkout are swept", () => {
  const repo = mkdtempSync(join(tmpdir(), "sweep-test-"));
  const git = (args, env = {}) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8", env: { ...process.env, ...env } }).trim();
  git(["init", "-q", "-b", "main"]);
  git(["config", "user.email", "t@example.com"]);
  git(["config", "user.name", "t"]);
  writeFileSync(join(repo, "a.txt"), "one\n");
  git(["add", "a.txt"]);
  const old = "2026-01-01T00:00:00Z";
  git(["commit", "-qm", "old"], { GIT_COMMITTER_DATE: old, GIT_AUTHOR_DATE: old });
  const oldSha = git(["rev-parse", "HEAD"]);
  writeFileSync(join(repo, "a.txt"), "two\n");
  git(["commit", "-qam", "new"]);
  const newSha = git(["rev-parse", "HEAD"]);
  const elsewhere = "f".repeat(40); // a snapshot another machine made: not in this repo
  const listing = [
    `${oldSha}\trefs/heads/ci/${oldSha.slice(0, 12)}`,
    `${newSha}\trefs/heads/ci/${newSha.slice(0, 12)}`,
    `${elsewhere}\trefs/heads/ci/${elsewhere.slice(0, 12)}`,
    `${oldSha}\trefs/heads/ci/drop-trunk-gating`,
  ].join("\n");
  const cwd = process.cwd();
  process.chdir(repo);
  try {
    assert.deepEqual(staleSnapshots(listing), [`ci/${oldSha.slice(0, 12)}`]);
  } finally {
    process.chdir(cwd);
  }
});

test("a snapshot holding machine-local state is never pushed", async () => {
  const repo = mkdtempSync(join(tmpdir(), "publish-test-"));
  const git = (...args) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8" }).trim();
  git("init", "-q", "-b", "main");
  git("config", "user.email", "t@example.com");
  git("config", "user.name", "t");
  execFileSync("mkdir", ["-p", join(repo, ".claude"), join(repo, "sub/.agentworkforce")]);
  writeFileSync(join(repo, ".claude/settings.json"), "{}\n");
  writeFileSync(join(repo, "sub/.agentworkforce/key"), "secret\n");
  writeFileSync(join(repo, "a.txt"), "one\n");
  git("add", "-A");
  git("commit", "-qm", "base");
  const cwd = process.cwd();
  process.chdir(repo);
  try {
    const why = await refuseToPublish(git("rev-parse", "HEAD"), undefined, repo);
    assert.match(why, /machine-local state/);
    assert.match(why, /\.claude\/settings\.json/);
    assert.match(why, /sub\/\.agentworkforce\/key/);
  } finally {
    process.chdir(cwd);
  }
});

test("a snapshot holding a secret-like file is never pushed, and a clean one is", async () => {
  const repo = mkdtempSync(join(tmpdir(), "publish-secret-"));
  const git = (...args) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8" }).trim();
  git("init", "-q", "-b", "main");
  git("config", "user.email", "t@example.com");
  git("config", "user.name", "t");
  writeFileSync(join(repo, "a.txt"), "one\n");
  git("add", "-A");
  git("commit", "-qm", "base");
  const base = git("rev-parse", "HEAD");
  assert.equal(await refuseToPublish(base, base, repo), "");
  writeFileSync(join(repo, ".env.local"), "X=1\n");
  git("add", "-A");
  git("commit", "-qm", "oops");
  assert.match(await refuseToPublish(git("rev-parse", "HEAD"), base, repo), /secret-like files \(\.env\.local\)/);
});

test("only the exact reviewed agent/.npmrc blob may publish; any other content, mode, type or path refuses", async () => {
  const blob = "5b0a9766e5c5cf8dcf786b235f69fea7d6920187";
  assert.ok(reviewedNpmrc(`100644 blob ${blob}\tagent/.npmrc`));
  assert.ok(!reviewedNpmrc(`100755 blob ${blob}\tagent/.npmrc`), "mode change");
  assert.ok(!reviewedNpmrc(`120000 blob ${blob}\tagent/.npmrc`), "symlink");
  assert.ok(!reviewedNpmrc(`100644 blob ${"0".repeat(40)}\tagent/.npmrc`), "other content");
  assert.ok(!reviewedNpmrc(`100644 blob ${blob}\tother/.npmrc`), "other directory");
  assert.ok(!reviewedNpmrc(""), "absent");

  const repo = mkdtempSync(join(tmpdir(), "publish-npmrc-"));
  const git = (...args) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8" }).trim();
  git("init", "-q", "-b", "main");
  git("config", "user.email", "t@example.com");
  git("config", "user.name", "t");
  execFileSync("mkdir", ["-p", join(repo, "agent")]);
  const reviewed = readFileSync(new URL("../../agent/.npmrc", import.meta.url));
  writeFileSync(join(repo, "agent", ".npmrc"), reviewed);
  git("add", "-A");
  git("commit", "-qm", "reviewed");
  const base = git("rev-parse", "HEAD");
  assert.equal(git("ls-tree", base, "--", "agent/.npmrc").split(" ")[2].slice(0, 40), blob, "fixture is the reviewed blob");
  assert.equal(await refuseToPublish(base, base, repo), "");
  // Worktree disagreement does not matter: the snapshot sha is what is checked.
  writeFileSync(join(repo, "agent", ".npmrc"), "@other:registry=https://example.com\n");
  assert.equal(await refuseToPublish(base, base, repo), "");
  for (const [label, content] of [["harmless other registry", "@other:registry=https://example.com\n"], ["token", reviewed + "//npm.pkg.github.com/:_authToken=abc\n"]]) {
    writeFileSync(join(repo, "agent", ".npmrc"), content);
    git("add", "-A");
    git("commit", "-qm", label);
    assert.match(await refuseToPublish(git("rev-parse", "HEAD"), base, repo), /secret-like files \(agent\/\.npmrc\)/, label);
  }
  writeFileSync(join(repo, "agent", ".npmrc"), reviewed);
  git("add", "-A");
  git("commit", "-qm", "back");
  execFileSync("chmod", ["755", join(repo, "agent", ".npmrc")]);
  git("add", "-A");
  git("commit", "-qm", "mode");
  assert.match(await refuseToPublish(git("rev-parse", "HEAD"), base, repo), /secret-like files \(agent\/\.npmrc\)/, "mode 100755");
  execFileSync("chmod", ["644", join(repo, "agent", ".npmrc")]);
  execFileSync("rm", [join(repo, "agent", ".npmrc")]);
  writeFileSync(join(repo, "agent", "target"), reviewed);
  execFileSync("ln", ["-s", "target", join(repo, "agent", ".npmrc")]);
  git("add", "-A");
  git("commit", "-qm", "symlink");
  assert.match(await refuseToPublish(git("rev-parse", "HEAD"), base, repo), /secret-like files \(agent\/\.npmrc\)/, "symlink");
  execFileSync("rm", [join(repo, "agent", ".npmrc"), join(repo, "agent", "target")]);
  writeFileSync(join(repo, "agent", ".npmrc"), reviewed);
  execFileSync("mkdir", ["-p", join(repo, "other")]);
  writeFileSync(join(repo, "other", ".npmrc"), reviewed);
  git("add", "-A");
  git("commit", "-qm", "other dir");
  assert.match(await refuseToPublish(git("rev-parse", "HEAD"), base, repo), /secret-like files \(other\/\.npmrc\)/, "other directory");
});
