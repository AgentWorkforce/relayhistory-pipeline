/**
 * scripts/ops/direct-s3-empty-cohort.sh, offline: the real script under bash with a stateful fake `gh` on PATH
 * (fixtures/direct-s3-fake-gh.sh). Covers the reviews of 59b6e86a, a9056cdd and ad2ddc24: multi-org parsing and the
 * scope id; the single designated executor and its one open cohort (shared across state roots); the stop list's
 * read / pre-write re-check / write / read-back, and fail-closed membership; dispatch binding and attempt-bound
 * recovery (only the run that attempt created; 'none' only when none exists); intent before every side effect; closed
 * chains; canonical receipt envelopes; the quiet receipt bound to this chain's stop run, in force and fresh; any later
 * ingest deploy run disqualifying the stop; partial scope and lost-response cleanup recovery.
 */
import { afterEach, beforeEach, expect, setDefaultTimeout, test } from "bun:test";
import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const SCRIPT_SRC = join(ROOT, "scripts/ops/direct-s3-empty-cohort.sh");
let SCRIPT = "";   // the tests' own copy, with its one fixed HOSTDIR line rewritten to a per-test directory
const HOSTDIR_LINE = "HOSTDIR=/var/tmp/relayhistory-direct-s3-executor";
function copyScript() {
  const src = readFileSync(SCRIPT_SRC, "utf8");
  if (src.split(HOSTDIR_LINE).length !== 2) throw new Error("the script's fixed HOSTDIR line moved");
  writeFileSync(SCRIPT, src.replace(HOSTDIR_LINE, `HOSTDIR=${join(dir, "executor")}`)); chmodSync(SCRIPT, 0o755);
}
const FAKE_GH = readFileSync(join(ROOT, "src/session-ingest/__tests__/fixtures/direct-s3-fake-gh.sh"), "utf8");
const SHA = "a".repeat(40);
const ORGS = [
  "33333333-3333-4333-8333-333333333333",
  "11111111-1111-4111-8111-111111111111",
  "22222222-2222-4222-8222-222222222222",
];
const SCOPE = "orgs_" + createHash("sha256").update([...ORGS].sort().join(",")).digest("hex").slice(0, 32);
const OTHER = "99999999-9999-4999-8999-999999999999"; // an org already on the live stop list
const STOP_AT = Date.parse("2026-12-12T10:00:30.000Z"); // the fake stop deploy's live readback createdOn
const STOP = "PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS";
const HOST = Bun.spawnSync(["hostname", "-s"]).stdout.toString().trim();

setDefaultTimeout(60_000); // each phase runs the real script and a fake gh several times

let dir = "", fake = "", state = "", cohort = "";

let host = "";
function shAt(stateRoot: string, ...a: string[]) {
  const r = Bun.spawnSync(["bash", SCRIPT, ...a], {
    env: { PATH: `${join(dir, "bin")}:/usr/bin:/bin:/opt/homebrew/bin`, FAKE: fake, HOME: dir,
      DIRECT_S3_STATE: stateRoot, DIRECT_S3_POLL_SECONDS: "0", DIRECT_S3_EXECUTOR_HOST: host },
  });
  return { code: r.exitCode, out: r.stdout.toString(), err: r.stderr.toString() };
}
const sh = (...a: string[]) => shAt(state, ...a);
const run = (phase: string, ...a: string[]) => sh(phase, cohort, SHA, ...a);
const put = (name: string, body: string) => writeFileSync(join(fake, name), body);
const read = (name: string) => readFileSync(join(fake, name), "utf8");
const lastRun = () => String(Number(read("next")) - 1);
const dispatches = () => (existsSync(join(fake, "dispatches")) ? read("dispatches").trim().split("\n").length : 0);
const cohortDir = (_file: string) => ["orgs_" + createHash("sha256").update(OTHER).digest("hex").slice(0, 32), SHA];
const chain = () => readFileSync(join(state, SCOPE, SHA, "chain"), "utf8");

// Canonical backlog-ops-receipt/v1 envelopes (backlog-ops.ts backlogOpsReceipt); __RUN__/__SHA__ filled by the fake.
const envelope = (mode: string, summary: Record<string, unknown>, o: Record<string, unknown> = {}) =>
  JSON.stringify({ contract: "backlog-ops-receipt/v1", mode, sha: "__SHA__", run: "__RUN__", scope: SCOPE,
    ledger: "none", exitCode: 0, summary, ...o });
const markerSummary = (mode: "dry_run" | "execute", o: Record<string, unknown> = {}) => ({ mode, orgs: 3,
  orgs_ready: mode === "dry_run" ? 3 : 0, orgs_present: 0, orgs_written: mode === "execute" ? 3 : 0, orgs_refused: 0,
  sql: "empty", stop: "absent", ...o });
const quietSummary = (o: Record<string, unknown> = {}) =>
  ({ mode: "dry_run", gate: "quiet_observation", verdict: "pass", guarantee: "observed_quiet", stop_at: STOP_AT, orgs: 3, read3_end: "__NOWMS__", ...o });
// Org rows as admission-quiet writes them: org_1..org_N by position, each with its own guarantee (direct_waiting iff a
// direct count is positive) and its three direct counts.
const ZERO = { inbox_direct_r1: 0, inbox_direct_r2: 0, inbox_direct_r3: 0 };
const directRows = (over: Record<string, Record<string, unknown>> = {}, n = ORGS.length) => Object.fromEntries(Array.from({ length: n }, (_, i) =>
  [`org_${i + 1}`, { guarantee: "observed_quiet", ...ZERO, ...over[`org_${i + 1}`] }]));
// A summary that credited one direct-path attempt in round 1 (org_1), per org and in total (the counts agree).
const DIRECT_COUNTED = { org_results: directRows({ org_1: { guarantee: "observed_quiet_direct_waiting", inbox_direct_r1: 1 } }), totals: { ...ZERO, inbox_direct_r1: 1 } };
const quietEnvelope = (summary: Record<string, unknown> = {}, o: Record<string, unknown> = {}) =>
  envelope("admission-quiet-dry", quietSummary(summary), { stop_deploy_run: "__STOP__", stop_in_force: true,
    gate: "quiet_observation", ...o });
const ageIntent = (key: string) => writeFileSync(join(state, SCOPE, SHA, "chain"),
  chain().replace(new RegExp(`^${key}_intent=.*$`, "m"), `${key}_intent=2026-01-01T00:00:00Z`));

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "ds3-runner-"));
  fake = join(dir, "fake"); state = join(dir, "state"); host = HOST;
  for (const d of ["bin", "fake/vars", "fake/secrets", "fake/runs"]) mkdirSync(join(dir, d), { recursive: true });
  writeFileSync(join(dir, "bin/gh"), FAKE_GH); chmodSync(join(dir, "bin/gh"), 0o755);
  mkdirSync(join(dir, "runner")); SCRIPT = join(dir, "runner", "direct-s3-empty-cohort.sh");
  copyScript();
  put("login", "AgentRelayBot"); put("main", SHA); put("next", "1000");
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR", "on");
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR.at", "2026-11-14T15:37:55Z");
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "true");
  put(`vars/${STOP}`, OTHER);
  put("receipt_admission-quiet-dry", quietEnvelope());
  put("receipt_marker-dry", envelope("marker-dry", markerSummary("dry_run")));
  put("receipt_marker-execute", envelope("marker-execute", markerSummary("execute"),
    { stop_deploy_run: "__STOP__", quiet_run: "__QUIET__", stop_in_force: true }));
  cohort = join(dir, "cohort.txt");
  writeFileSync(cohort, ORGS.join("\n") + "\n\n"); chmodSync(cohort, 0o600);
});
afterEach(() => rmSync(dir, { recursive: true, force: true }));

function ok(r: { code: number; err: string }) { if (r.code !== 0) throw new Error(r.err); }
function throughMarkerDry() {
  ok(run("preflight")); ok(run("scope"));
  ok(run("stop-plan")); const plan = lastRun();
  ok(run("stop-deploy", plan)); const deploy = lastRun();
  ok(run("quiet", deploy)); const quiet = lastRun();
  ok(run("marker-dry"));
  return { plan, deploy, quiet, dry: lastRun() };
}

test("a multi-org cohort keeps one org per line and computes backlogOpsScope's id", () => {
  const r = run("preflight");
  expect(r.code).toBe(0);
  expect(r.out).toContain("orgs=3");
  expect(existsSync(join(state, SCOPE, SHA))).toBe(true);
});

test("a full chain: claim, stop, quiet bound to the stop, marker, unstop, release; other stopped orgs kept", () => {
  const { dry, deploy, quiet } = throughMarkerDry();
  expect(read(`vars/${STOP}`).split(",").sort()).toEqual([...ORGS, OTHER].sort());
  ok(run("marker-execute", dry));
  const d = read("dispatches");
  expect(d).toContain(`-f stop_deploy_run=${deploy} -f quiet_run=${quiet}`);
  expect(d).toContain(`MARKER-EXECUTE ${SHA} DRY ${dry} EMPTY-LEDGER STOP ${deploy} QUIET ${quiet} ATTEST ${SCOPE} worker_http_admission_off,control_mirror_on`);
  ok(run("unstop-plan"));
  expect(read(`vars/${STOP}`)).toBe(OTHER);
  ok(run("unstop-deploy", lastRun()));
  const r = run("cleanup"); ok(r);
  expect(r.out).toContain("cohort complete");
  expect(existsSync(join(dir, "executor/open-cohort"))).toBe(false);
  expect(existsSync(join(fake, "secrets/session-schema-production__BACKLOG_OPS_ORGS"))).toBe(false);
  expect(readFileSync(join(state, SCOPE, SHA, "journal.txt"), "utf8")).not.toContain(ORGS[0]);
});

test("stop list: a failed read stops before any write (never read as empty)", () => {
  ok(run("scope"));
  put("fail_var_read", "");
  expect(run("stop-plan").code).not.toBe(0);
  expect(read(`vars/${STOP}`)).toBe(OTHER);
});

test("stop list: an edit between the read and the write is caught before overwriting it", () => {
  ok(run("scope"));
  put("edit_before_write", "");
  const r = run("stop-plan");
  expect(r.err).toContain("was edited since it was read");
  expect(read(`vars/${STOP}`)).toBe(OTHER);
  expect(dispatches()).toBe(0);
});

test("stop list: a write overtaken by another writer is caught by the read-back", () => {
  ok(run("scope"));
  put("concurrent_writer", "");
  expect(run("stop-plan").err).toContain("does not read back as written");
  expect(dispatches()).toBe(0);
});

test("executor: only the designated host runs, and one cohort is open across every state root", () => {
  host = "not-this-host";
  expect(run("preflight").err).toContain("not the designated executor");
  host = HOST;
  ok(run("scope"));
  const other = join(dir, "state-2"), cohort2 = join(dir, "c2.txt");
  writeFileSync(cohort2, OTHER + "\n"); chmodSync(cohort2, 0o600);
  expect(shAt(other, "scope", cohort2, SHA).err).toContain("is open on this executor");
  expect(shAt(other, "stop-plan", cohort, SHA).err).toContain("chain has no scope_set"); // another root's chain
  expect(shAt(state, "stop-plan", cohort2, SHA).code).not.toBe(0);
  expect(read(`vars/${STOP}`)).toBe(OTHER);
  // A chain that once ran scope but is not the open cohort (e.g. an older root) cannot mutate anything.
  const otherChain = join(other, ...cohortDir(cohort2));
  mkdirSync(otherChain, { recursive: true }); writeFileSync(join(otherChain, "chain"), "scope_set=1\n");
  expect(shAt(other, "stop-plan", cohort2, SHA).err).toContain("not the open cohort");
  expect(shAt(other, "cleanup", cohort2, SHA).err).toContain("not the open cohort");
  expect(read(`vars/${STOP}`)).toBe(OTHER);
  ok(run("cleanup"));                                                    // closing frees the slot
  rmSync(join(other), { recursive: true, force: true });
  ok(shAt(other, "scope", cohort2, SHA));
});

test("recovery: a dispatch that may have created a run is held: never replayed, adopted or dropped", () => {
  ok(run("scope"));
  put("dispatch_fail_after_create", "");                                 // a 5xx after GitHub created the run
  expect(run("stop-plan").err).toContain("dispatch of deploy-private-ingest-worker.yml plan failed");
  rmSync(join(fake, "dispatch_fail_after_create"));
  const created = lastRun(), before = dispatches();
  expect(run("stop-plan").err).toContain("may have acted");
  expect(dispatches()).toBe(before);                                    // the replay dispatched nothing
  expect(run("record", "stop_plan", created).err).toContain("cannot be adopted by inference");
  ageIntent("stop_plan");
  expect(run("record", "stop_plan", "none").err).toContain("definitive 4xx");
  const r = run("cleanup"); ok(r);                                       // the way out: abort, restart at a new sha
  expect(r.out).toContain("ABORTED");
});

test("recovery: a reported run id is the only thing that can be recorded", () => {
  ok(run("scope"));
  put("conclusion_plan", "failure");
  expect(run("stop-plan").err).toContain("concluded failure");
  rmSync(join(fake, "conclusion_plan"));
  const created = lastRun();
  expect(run("record", "stop_plan", "424242").err).toContain("only it can be recorded");
  expect(run("record", "stop_plan", "none").err).toContain("only it can be recorded");
  expect(run("record", "stop_plan", created).err).toContain("concluded failure");   // verified, still refused
});

test("dispatch: no reported run is never guessed; the attempt is held", () => {
  ok(run("scope"));
  put("no_url", "");
  expect(run("stop-plan").err).toContain("did not report the created run");
  rmSync(join(fake, "no_url"));
  ageIntent("stop_plan");
  expect(run("record", "stop_plan", "none").err).toContain("definitive 4xx");
  expect(run("record", "stop_plan", lastRun()).err).toContain("cannot be adopted by inference");
});

test("recovery: 'none' needs a 4xx refusal, the settle time and no same-title run since the intent", () => {
  ok(run("scope"));
  put("dispatch_fail", "");                                              // HTTP 422: no run was created
  expect(run("stop-plan").code).not.toBe(0);
  rmSync(join(fake, "dispatch_fail"));
  expect(run("record", "stop_plan", "none").err).toContain("before 'record stop_plan none'");
  ageIntent("stop_plan");
  put("extra_runs.json", JSON.stringify([{ databaseId: 5000, displayTitle: `private-ingest plan ${SHA}`,
    createdAt: new Date().toISOString().slice(0, 19) + "Z" }]));          // someone else's plan (e.g. an unstop)
  expect(run("record", "stop_plan", "none").err).toContain("ambiguous");
  rmSync(join(fake, "extra_runs.json"));
  ok(run("record", "stop_plan", "none"));
  ok(run("stop-plan"));
});

test("dispatch: a run triggered by someone else is not bound", () => {
  ok(run("scope"));
  put("foreign_actor", "");
  expect(run("stop-plan").err).toContain("is not this dispatch");
});

test("replay: a recorded phase refuses before dispatching again", () => {
  const { plan, deploy, dry } = throughMarkerDry();
  const before = dispatches();
  expect(run("stop-deploy", plan).err).toContain("already done");
  expect(run("marker-dry").err).toContain("already done");
  expect(run("scope").err).toContain("already done");
  expect(dispatches()).toBe(before);
  ok(run("quiet", deploy));                                             // quiet alone re-runs (a fresh live check)
  expect(dispatches()).toBe(before + 1);
  expect(run("marker-execute", deploy).err).toContain("must bind this chain's marker_dry");
  expect(sh("marker-execute", cohort, "b".repeat(40), dry).code).not.toBe(0); // another sha's chain
});

test("closed chain: after cleanup (complete or aborted) nothing can write or dispatch", () => {
  ok(run("scope")); ok(run("stop-plan"));
  const r = run("cleanup"); ok(r);
  expect(r.out).toContain("ABORTED before unstop");
  const before = dispatches(); const list = read(`vars/${STOP}`);
  for (const p of ["stop-plan", "scope", "marker-dry", "unstop-plan", "cleanup"]) expect(run(p).err).toContain("is closed");
  expect(dispatches()).toBe(before);
  expect(read(`vars/${STOP}`)).toBe(list);
});

test("receipts: the canonical envelope passes; refused, foreign-scope, wrong-run and non-empty receipts stop", () => {
  ok(run("preflight")); ok(run("scope")); ok(run("stop-plan")); ok(run("stop-deploy", lastRun())); ok(run("quiet", lastRun()));
  const tryDry = (receipt: string) => { put("receipt_marker-dry", receipt); const r = run("marker-dry");
    // A refused receipt leaves the attempt open with a known run: reset the chain's attempt for the next case.
    writeFileSync(join(state, SCOPE, SHA, "chain"), chain().split("\n").filter((l) => l && !l.startsWith("marker_dry")).join("\n") + "\n");
    return r; };
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run", { orgs_refused: 1, orgs_ready: 2 }))).err).toContain("refused 1 orgs");
  // A receipt of another scope or run is not this dispatch's evidence at all: it is never accepted.
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"), { scope: "orgs_" + "0".repeat(32) })).err).toContain("missing receipt");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"), { run: "1" })).err).toContain("missing receipt");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run", { sql: "not_empty" }))).err).toContain("not an empty-ledger");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"), { exitCode: 1 })).err).toContain("exit code");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"))).code).toBe(0);
});

test("quiet: must name this chain's stop run, find it in force, observe its stop_at, and pass", () => {
  ok(run("scope")); ok(run("stop-plan")); ok(run("stop-deploy", lastRun())); const deploy = lastRun();
  const tryQuiet = (receipt: string) => { put("receipt_admission-quiet-dry", receipt); const r = run("quiet", deploy);
    writeFileSync(join(state, SCOPE, SHA, "chain"), chain().split("\n").filter((l) => !l.startsWith("quiet.")).join("\n"));
    return r; };
  expect(tryQuiet(quietEnvelope({}, { stop_deploy_run: "999" })).err).toContain("not this chain's");
  expect(tryQuiet(quietEnvelope({}, { stop_in_force: false })).err).toContain("stop in force");
  expect(tryQuiet(quietEnvelope({ stop_at: STOP_AT - 60_000 })).err).toContain("not this chain's stop deploy");
  expect(tryQuiet(quietEnvelope({ verdict: "fail" })).err).toContain("quiet verdict");
  expect(tryQuiet(quietEnvelope()).code).toBe(0);
});

test("marker-execute: any later ingest deploy run, a changed mirror or a stale quiet stops it; re-running quiet heals staleness", () => {
  const { dry, deploy } = throughMarkerDry();
  put("extra_runs.json", JSON.stringify([{ databaseId: Number(dry) + 100, displayTitle: `private-ingest deploy ${SHA}`,
    createdAt: "2026-12-12T12:00:00Z" }]));                                // a later (even failed) deploy
  expect(run("marker-execute", dry).err).toContain("came after this chain's stop deploy");
  rmSync(join(fake, "extra_runs.json"));
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR.at", "2026-12-12T11:00:00Z");
  expect(run("marker-execute", dry).err).toContain("changed after the stop deploy");
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR.at", "2026-11-14T15:37:55Z");
  put("stale_quiet", ""); ok(run("quiet", deploy)); rmSync(join(fake, "stale_quiet"));   // an old OBSERVATION, fresh run
  expect(run("marker-execute", dry).err).toContain("run 'quiet");
  ok(run("quiet", deploy));                                              // a fresh live check
  put("env_gate", "");                                                  // environment protections are left alone
  ok(run("marker-execute", dry));
});

test("quiet: the guarantee is a closed set; observed_quiet_direct_waiting needs a direct-fence attestation in the summary", () => {
  ok(run("preflight")); ok(run("scope")); ok(run("stop-plan")); ok(run("stop-deploy", lastRun())); const deploy = lastRun();
  const tryQuiet = (receipt: string) => { put("receipt_admission-quiet-dry", receipt); const r = run("quiet", deploy);
    writeFileSync(join(state, SCOPE, SHA, "chain"), chain().split("\n").filter((l) => !l.startsWith("quiet.")).join("\n")); return r; };
  const fence = { attested: true, deployment_id: "hosted_upload_admission", deployment_digest_a: "d" + "e".repeat(32), deployment_digest_b: "d" + "f".repeat(32) };
  expect(tryQuiet(quietEnvelope({ guarantee: "observed_quiet_direct_waiting", ...DIRECT_COUNTED })).err).toContain("without a direct-fence attestation");
  expect(tryQuiet(quietEnvelope({ guarantee: "observed_quiet_direct_waiting", ...DIRECT_COUNTED, direct_fence: { ...fence, attested: false } })).err).toContain("without a direct-fence attestation");
  // attested must be the JSON boolean true, as backlog-ops requires: never the string "True" or "true", or the number 1.
  for (const attested of ["True", "true", 1, null]) expect(tryQuiet(quietEnvelope({ guarantee: "observed_quiet_direct_waiting", ...DIRECT_COUNTED,
    direct_fence: { ...fence, attested } })).err).toContain("without a direct-fence attestation");
  // The digests and deployment id typed too: a number id, or a digest with a trailing newline, refuses.
  expect(tryQuiet(quietEnvelope({ guarantee: "observed_quiet_direct_waiting", ...DIRECT_COUNTED, direct_fence: { ...fence, deployment_id: 7 } })).err)
    .toContain("without a direct-fence attestation");
  expect(tryQuiet(quietEnvelope({ guarantee: "observed_quiet_direct_waiting", ...DIRECT_COUNTED, direct_fence: { ...fence, deployment_digest_a: fence.deployment_digest_a + "\n" } })).err)
    .toContain("without a direct-fence attestation");
  expect(tryQuiet(quietEnvelope({ guarantee: "observed_something_new" })).err).toContain("backlog_ops_bound_quiet_guarantee_unknown");
  for (const g of ["observed_quiet", "observed_quiet_settle", "observed_quiet_with_stale"]) expect(tryQuiet(quietEnvelope({ guarantee: g })).code).toBe(0);
  expect(tryQuiet(quietEnvelope({ guarantee: "observed_quiet_direct_waiting", ...DIRECT_COUNTED, direct_fence: fence })).code).toBe(0);
  // The guarantee against the counts, mirrored from backlog-ops checkQuietGuarantee: each its own closed code.
  const org = (o: Record<string, number>) => directRows({ org_1: { ...o, ...(Object.values(o).some((v) => v > 0) ? { guarantee: "observed_quiet_direct_waiting" } : {}) } });
  const tot = (o: Record<string, number>) => ({ inbox_direct_r1: 0, inbox_direct_r2: 0, inbox_direct_r3: 0, ...o });
  for (const [summary, code] of [
    [{ guarantee: "observed_quiet", org_results: org({ inbox_direct_r1: 1 }), totals: tot({}) }, "direct_downgraded"],
    [{ guarantee: "observed_quiet", org_results: org({}), totals: tot({ inbox_direct_r2: 1 }) }, "direct_downgraded"],
    [{ guarantee: "observed_quiet_direct_waiting", direct_fence: fence, org_results: org({}), totals: tot({}) }, "direct_empty"],
    [{ guarantee: "observed_quiet", totals: tot({ inbox_direct_r1: -1 }) }, "direct_counts"],
    [{ guarantee: "observed_quiet_direct_waiting", direct_fence: fence, org_results: org({ inbox_direct_r1: 1 }) }, "direct_total_missing"],
    [{ guarantee: "observed_quiet_direct_waiting", direct_fence: fence, org_results: org({ inbox_direct_r1: 1 }), totals: tot({}) }, "direct_sum"],
    [{ guarantee: undefined }, "guarantee_missing"],
  ] as Array<[Record<string, unknown>, string]>) expect(tryQuiet(quietEnvelope(summary)).err).toContain(`backlog_ops_bound_quiet_${code}`);
  expect(tryQuiet(quietEnvelope({ guarantee: "observed_quiet", org_results: org({}), totals: tot({}) })).code).toBe(0);
  // As JSON.parse reads them: 1.0 is the integer 1 (passes), true is not a count (refused).
  const asText = (summary: Record<string, unknown>, from: string, to: string) => quietEnvelope(summary).split(from).join(to);
  expect(tryQuiet(asText({ guarantee: "observed_quiet_direct_waiting", direct_fence: fence, ...DIRECT_COUNTED }, '"inbox_direct_r1":1', '"inbox_direct_r1":1.0')).code).toBe(0);
  expect(tryQuiet(asText({ guarantee: "observed_quiet_direct_waiting", direct_fence: fence, ...DIRECT_COUNTED }, '"inbox_direct_r2":0', '"inbox_direct_r2":true')).err)
    .toContain("backlog_ops_bound_quiet_direct_counts");
});

test("marker-execute: a pinned quiet whose counts, rows or row guarantees contradict its guarantee refuses before any intent or dispatch", () => {
  const W = "observed_quiet_direct_waiting";
  for (const [downgrade, code] of [
    // Downgrades: a positive count per org, or in total, under a plain guarantee.
    [{ org_results: directRows({ org_1: { inbox_direct_r1: 1 } }), totals: ZERO }, "direct_downgraded"],
    [{ totals: { ...ZERO, inbox_direct_r2: 1 } }, "direct_downgraded"],
    // The lander's counterexample: orgs=2, plain, zero totals, only org_1, a zero direct_waiting row.
    [{ orgs: 2, totals: ZERO, org_results: { org_1: { guarantee: W, ...ZERO } } }, "direct_rows"],
    // The same with the cohort's own count (3): rows org_1 only.
    [{ totals: ZERO, org_results: { org_1: { guarantee: W, ...ZERO } } }, "direct_rows"],
    // An extra row, and an out-of-range one (a gap) in place of org_3.
    [{ totals: ZERO, org_results: { ...directRows(), org_4: { guarantee: "observed_quiet", ...ZERO } } }, "direct_rows"],
    [{ totals: ZERO, org_results: { org_1: directRows().org_1, org_2: directRows().org_2, org_7: directRows().org_3 } }, "direct_rows"],
    // Every row present, one direct_waiting with zero counts.
    [{ totals: ZERO, org_results: directRows({ org_2: { guarantee: W } }) }, "row_guarantee"],
    // Every row consistent, the run's guarantee not their weakest.
    [{ totals: ZERO, org_results: directRows({ org_3: { guarantee: "observed_quiet_settle" } }) }, "row_combination"],
  ] as Array<[Record<string, unknown>, string]>) {
    rmSync(state, { recursive: true, force: true }); rmSync(join(fake, "dispatches"), { force: true });
    put("receipt_admission-quiet-dry", quietEnvelope({ guarantee: "observed_quiet" }));
    const { dry, quiet } = throughMarkerDry();
    // The pinned receipt carries the downgrade (as one an older runner pinned would): marker-execute re-verifies it.
    const pinned = join(state, SCOPE, SHA, `quiet-${quiet}.json`), j = JSON.parse(readFileSync(pinned, "utf8"));
    j.summary = { ...j.summary, ...downgrade }; writeFileSync(pinned, JSON.stringify(j));
    const before = dispatches();
    const r = run("marker-execute", dry);
    expect(r.code).not.toBe(0);
    expect(r.err).toContain(`backlog_ops_bound_quiet_${code}`);
    expect(chain()).not.toContain("marker_execute_intent");
    expect(dispatches()).toBe(before);
  }
  // Legacy: a plain pinned receipt with no direct field still reaches the write (intent and dispatch).
  rmSync(state, { recursive: true, force: true }); rmSync(join(fake, "dispatches"), { force: true });
  put("receipt_admission-quiet-dry", quietEnvelope({ guarantee: "observed_quiet" }));
  const { dry } = throughMarkerDry(), before = dispatches();
  ok(run("marker-execute", dry));
  expect(chain()).toContain("marker_execute_intent");
  expect(dispatches()).toBe(before + 1);
});

test("marker-execute: a quiet that credited direct-path attempts refuses before any intent (the attested deployment cannot be re-verified); a plain quiet proceeds", () => {
  const fence = { attested: true, deployment_id: "hosted_upload_admission", deployment_digest_a: "d" + "e".repeat(32), deployment_digest_b: "d" + "f".repeat(32) };
  put("receipt_admission-quiet-dry", quietEnvelope({ guarantee: "observed_quiet_direct_waiting", ...DIRECT_COUNTED, direct_fence: fence }));
  const { dry, deploy } = throughMarkerDry();
  const r = run("marker-execute", dry);
  expect(r.err).toContain("cannot be re-verified before the write");
  expect(chain()).not.toContain("marker_execute_intent");
  put("receipt_admission-quiet-dry", quietEnvelope({ guarantee: "observed_quiet" }));
  ok(run("quiet", deploy));
  ok(run("marker-execute", dry));
});

test("marker-execute: the receipt must bind the dispatched stop and quiet runs, stop in force, no reconcile flag", () => {
  const base = { stop_deploy_run: "__STOP__", quiet_run: "__QUIET__", stop_in_force: true };
  for (const [o, want] of [[{ stop_deploy_run: "1" }, "no receipt bound to this exact dispatch"], [{ quiet_run: "1" }, "no receipt bound to this exact dispatch"],
    [{ stop_in_force: false, stop_refused: "backlog_ops_stop_mirror" }, "did not find the stop in force"],
    [{ reconcile_required: true }, "reconcile_required"]] as Array<[Record<string, unknown>, string]>) {
    rmSync(dir, { recursive: true, force: true }); mkdirSync(dir);                  // a fresh world per case
    for (const d of ["bin", "fake/vars", "fake/secrets", "fake/runs", "runner"]) mkdirSync(join(dir, d), { recursive: true });
    writeFileSync(join(dir, "bin/gh"), FAKE_GH); chmodSync(join(dir, "bin/gh"), 0o755);
    copyScript();
    put("login", "AgentRelayBot"); put("main", SHA); put("next", "1000");
    put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR", "on"); put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR.at", "2026-11-14T15:37:55Z");
    put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "true"); put(`vars/${STOP}`, OTHER);
    put("receipt_admission-quiet-dry", quietEnvelope());
    put("receipt_marker-dry", envelope("marker-dry", markerSummary("dry_run")));
    put("receipt_marker-execute", envelope("marker-execute", markerSummary("execute"), { ...base, ...o }));
    writeFileSync(cohort, ORGS.join("\n")); chmodSync(cohort, 0o600);
    const { dry } = throughMarkerDry();
    const r = run("marker-execute", dry);
    expect(r.err).toContain("RECONCILE");
    expect(r.err).toContain(want);
    expect(chain()).not.toContain("marker_execute=");
    // Evidence kept: the run log (holding the receipt line) stays for inspection; an unbound receipt is never used.
    expect(existsSync(join(state, SCOPE, SHA, `marker-execute-${lastRun()}.log`))).toBe(true);
  }
}, 240_000);   // four full chains in one test

test("idle: an old pending run in either workflow, or an unreadable count, blocks every dispatch into the shared group", () => {
  ok(run("scope"));
  put("busy_deploy-private-ingest-worker.yml_pending", "1");            // an old pending recovery deploy
  expect(run("stop-plan").err).toContain("deploy-private-ingest-worker.yml has 1 run(s) pending");
  rmSync(join(fake, "busy_deploy-private-ingest-worker.yml_pending"));
  put("busy_backlog-ops.yml_waiting", "1");                             // the other workflow of the group
  expect(run("stop-plan").err).toContain("backlog-ops.yml has 1 run(s) waiting");
  rmSync(join(fake, "busy_backlog-ops.yml_waiting"));
  put("fail_idle_read", "");
  expect(run("stop-plan").err).toContain("cannot list");
  rmSync(join(fake, "fail_idle_read"));
  expect(dispatches()).toBe(0);
  expect(read(`vars/${STOP}`)).toBe(OTHER);
  ok(run("stop-plan"));
});

test("the shipped script's executor directory is fixed: no environment or neighbouring file can move it", () => {
  const src = readFileSync(SCRIPT_SRC, "utf8");
  expect(src).toContain(`\n${HOSTDIR_LINE}\n`);
  expect(src).not.toMatch(/DIRECT_S3_EXECUTOR_DIR|offline-test-executor-dir|HOSTDIR=\$\{/u);
});

test("idle is re-checked right before each dispatch: a run queued during the stop-list write blocks the plan", () => {
  ok(run("scope"));
  put("queue_during_write", "");
  const r = run("stop-plan");
  expect(r.err).toContain("deploy-private-ingest-worker.yml has 1 run(s) pending");
  expect(dispatches()).toBe(0);
  // Nothing was sent, so once the queue clears the attempt is cleared without a 4xx and the phase reruns (the
  // stop-list write is idempotent).
  rmSync(join(fake, "queue_during_write")); rmSync(join(fake, "busy_deploy-private-ingest-worker.yml_pending"));
  expect(run("stop-plan").err).toContain("may have acted");
  ok(run("record", "stop_plan", "none"));
  ok(run("stop-plan"));
  expect(dispatches()).toBe(1);
});

test("failed marker-execute evidence: kept across an unavailable refetch; a malformed or foreign log line never beats a valid artifact", () => {
  const reconcile = () => envelope("marker-execute", markerSummary("execute"), { stop_deploy_run: "__STOP__", quiet_run: "__QUIET__",
    stop_in_force: false, stop_refused: "backlog_ops_stop_mirror", reconcile_required: true, exitCode: 1 });
  // (a) a valid receipt is saved; a later record retry during an outage (no log, no artifact) keeps it.
  const { dry } = throughMarkerDry();
  put("conclusion_marker-execute", "failure"); put("receipt_marker-execute", reconcile());
  expect(run("marker-execute", dry).err).toContain("reconcile_required");
  const id = lastRun();
  put("no_logs", ""); put("no_artifact", "");
  const rec = run("record", "marker_execute", id);
  expect(rec.err).toContain("reconcile_required");                      // the held evidence was not erased
  expect(existsSync(join(state, SCOPE, SHA, `marker-execute-${id}.json`))).toBe(true);
  expect(existsSync(join(state, SCOPE, SHA, `marker-execute-${id}.log`))).toBe(true);   // nor the old log
  expect(chain()).not.toContain("marker_execute=");
});

test("failed marker-execute evidence: a held receipt of another run (same stop/quiet ids) is set aside, never counted", () => {
  const { dry } = throughMarkerDry();
  put("conclusion_marker-execute", "failure"); put("no_logs", ""); put("no_artifact", "");
  expect(run("marker-execute", dry).err).toContain("no receipt bound to this exact dispatch");
  const id = lastRun(), held = join(state, SCOPE, SHA, `marker-execute-${id}.json`);
  // A legacy/foreign receipt sits where this run's would be: other run id, same stop and quiet ids, made-up counts.
  const c = chain(), stop = /^stop_deploy=(\d+)$/m.exec(c)![1], quiet = /^marker_execute_quiet=(\d+)$/m.exec(c)![1];
  const legacy = envelope("marker-execute", markerSummary("execute", { orgs_written: 99 }), { stop_deploy_run: stop, quiet_run: quiet,
    stop_in_force: false, reconcile_required: true, exitCode: 1 }).replace(/__RUN__/g, "1").replace(/__SHA__/g, SHA);
  writeFileSync(held, legacy);
  const r = run("record", "marker_execute", id);
  expect(r.err).toContain("no receipt bound to this exact dispatch");
  expect(r.err).not.toContain("written=99");
  expect(existsSync(held)).toBe(false);                                   // set aside, kept for inspection
  const aside = readdirSync(join(state, SCOPE, SHA)).filter((n) => n.startsWith(`marker-execute-${id}.json.rejected.`));
  expect(aside.length).toBe(1);
  expect(readFileSync(join(state, SCOPE, SHA, aside[0]!), "utf8")).toBe(legacy);   // the exact bytes are retained
  expect(readFileSync(join(state, SCOPE, SHA, "journal.txt"), "utf8")).toContain("marker-execute run");
});

test("failed marker-execute evidence: an envelope-matching log line with the wrong stop binding never beats the bound artifact", () => {
  const { dry } = throughMarkerDry();
  put("conclusion_marker-execute", "failure"); put("wrong_binding_log", "");
  put("receipt_marker-execute", envelope("marker-execute", markerSummary("execute"), { stop_deploy_run: "__STOP__", quiet_run: "__QUIET__",
    stop_in_force: false, stop_refused: "backlog_ops_stop_scope", reconcile_required: true, exitCode: 1 }));
  for (const r of [run("marker-execute", dry), run("record", "marker_execute", lastRun())]) {
    expect(r.err).toContain("reconcile_required");                      // from the correctly bound artifact
    expect(r.err).toContain("backlog_ops_stop_scope");
  }
});

test("failed marker-execute evidence: the log's malformed and foreign receipt lines are skipped for the run's own artifact", () => {
  const { dry } = throughMarkerDry();
  put("conclusion_marker-execute", "failure"); put("foreign_log_receipt", "");
  put("receipt_marker-execute", envelope("marker-execute", markerSummary("execute"), { stop_deploy_run: "__STOP__", quiet_run: "__QUIET__",
    stop_in_force: false, stop_refused: "backlog_ops_stop_superseded", reconcile_required: true, exitCode: 1 }));
  const r = run("marker-execute", dry);
  expect(r.err).toContain("reconcile_required");                        // classified from the artifact
  expect(r.err).toContain("backlog_ops_stop_superseded");
  const rec = run("record", "marker_execute", lastRun());
  expect(rec.err).toContain("reconcile_required");
  // A receipt naming other stop/quiet runs is unusable evidence: an explicit hold, never counts from it.
  rmSync(join(state, SCOPE, SHA, `marker-execute-${lastRun()}.json`));
  rmSync(join(fake, "foreign_log_receipt"));
  put(`runs/${lastRun()}.receipt`, envelope("marker-execute", markerSummary("execute"), { stop_deploy_run: "1", quiet_run: "2",
    stop_in_force: false, reconcile_required: true, exitCode: 1 }).replace(/__RUN__/g, lastRun()).replace(/__SHA__/g, SHA));
  writeFileSync(join(fake, "runs", `${lastRun()}.log`), "");
  expect(run("record", "marker_execute", lastRun()).err).toContain("no receipt bound to this exact dispatch");
});

test("a failed marker-execute is classified from its evidence before the failure: reconcile, artifact fallback, missing evidence", () => {
  const cases: Array<[string, () => void, string]> = [
    ["reconcile receipt", () => { put("conclusion_marker-execute", "failure"); put("receipt_marker-execute", envelope("marker-execute",
      markerSummary("execute"), { stop_deploy_run: "__STOP__", quiet_run: "__QUIET__", stop_in_force: false,
        stop_refused: "backlog_ops_stop_mirror", reconcile_required: true, exitCode: 1 })); }, "reconcile_required"],
    ["logs unavailable, artifact read", () => { put("conclusion_marker-execute", "failure"); put("no_logs", ""); put("receipt_marker-execute",
      envelope("marker-execute", markerSummary("execute"), { stop_deploy_run: "__STOP__", quiet_run: "__QUIET__", stop_in_force: false,
        stop_refused: "backlog_ops_stop_superseded", reconcile_required: true, exitCode: 1 })); }, "reconcile_required"],
    ["no evidence at all", () => { put("conclusion_marker-execute", "failure"); put("no_logs", ""); put("no_artifact", ""); }, "no receipt bound to this exact dispatch"],
  ];
  for (const [, arrange, want] of cases) {
    rmSync(dir, { recursive: true, force: true }); mkdirSync(dir);
    for (const d of ["bin", "fake/vars", "fake/secrets", "fake/runs", "runner"]) mkdirSync(join(dir, d), { recursive: true });
    writeFileSync(join(dir, "bin/gh"), FAKE_GH); chmodSync(join(dir, "bin/gh"), 0o755); copyScript();
    put("login", "AgentRelayBot"); put("main", SHA); put("next", "1000");
    put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR", "on"); put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR.at", "2026-11-14T15:37:55Z");
    put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "true"); put(`vars/${STOP}`, OTHER);
    put("receipt_admission-quiet-dry", quietEnvelope()); put("receipt_marker-dry", envelope("marker-dry", markerSummary("dry_run")));
    writeFileSync(cohort, ORGS.join("\n")); chmodSync(cohort, 0o600);
    const { dry } = throughMarkerDry();
    arrange();
    const r = run("marker-execute", dry);
    expect(r.err).toContain("RECONCILE");
    expect(r.err).toContain(want);
    expect(chain()).not.toContain("marker_execute=");
    // The record path classifies the same way and never records success.
    const rec = run("record", "marker_execute", lastRun());
    expect(rec.err).toContain("RECONCILE");
    expect(chain()).not.toContain("marker_execute=");
    expect(run("unstop-plan").err).toContain("chain has no marker_execute");
  }
});

test("unstop: needs a verified marker receipt, STOPPED_BY_MARKER=true and a readable stop list", () => {
  const { dry } = throughMarkerDry();
  expect(run("unstop-plan").err).toContain("chain has no marker_execute");
  ok(run("marker-execute", dry));
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "false");
  expect(run("unstop-plan").err).toContain("is not true");
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "true");
  ok(run("unstop-plan")); const plan = lastRun();
  put("fail_stop_read", "");                                             // by-marker reads fine, the stop list fails
  const r = run("unstop-deploy", plan);
  expect(r.err).toContain("cannot read");
  expect(dispatches()).toBe(Number(plan) - 999);
  expect(read(`vars/${STOP}`)).toBe(OTHER);
});

test("m1: every pre-send stop-list failure after the intent is cleared by 'record <key> none' (no 4xx needed)", () => {
  for (const sw of ["edit_before_write", "concurrent_writer", "fail_stop_read"]) {
    ok(run("scope"));
    put(sw, "");
    expect(run("stop-plan").code).not.toBe(0);
    expect(dispatches()).toBe(0);
    expect(chain()).toMatch(/^stop_plan_intent=/m);
    expect(chain()).toMatch(/^stop_plan_not_sent=1$/m);
    rmSync(join(fake, sw)); rmSync(join(fake, "ubw"), { force: true });
    put(`vars/${STOP}`, OTHER);                                            // undo the concurrent writer's overwrite
    expect(run("stop-plan").err).toContain("may have acted");
    ok(run("record", "stop_plan", "none"));
    expect(chain()).not.toMatch(/^stop_plan_(intent|not_sent)=/m);
    ok(run("stop-plan"));
    expect(dispatches()).toBe(1);
    expect(chain()).not.toMatch(/^stop_plan_not_sent=/m);                 // dispatch removed it before sending
    ok(run("cleanup"));
    rmSync(state, { recursive: true, force: true }); rmSync(join(fake, "dispatches"), { force: true });
  }
});

test("m2: an unstop that would empty the stop list refuses before its intent; nothing is written or dispatched", () => {
  rmSync(join(fake, `vars/${STOP}`));                                      // the cohort is the only stopped set
  const { dry } = throughMarkerDry();
  expect(read(`vars/${STOP}`).split(",").sort()).toEqual([...ORGS].sort());
  ok(run("marker-execute", dry));
  const before = dispatches();
  const r = run("unstop-plan");
  expect(r.err).toContain("unstop would empty");
  expect(r.err).toContain("no unbind");
  expect(read(`vars/${STOP}`).split(",").sort()).toEqual([...ORGS].sort()); // unchanged
  expect(dispatches()).toBe(before);
  expect(chain()).not.toMatch(/^unstop_plan/m);                            // no intent recorded: nothing to reconcile
  const c = run("cleanup"); ok(c);
  expect(c.out).toContain("ABORTED before unstop");
});

test("n1: the marker-execute log reports the receipt's summary counts", () => {
  const { dry } = throughMarkerDry();
  const r = run("marker-execute", dry); ok(r);
  expect(r.out).toContain("markers written=3 present=0");
});

test("scope: a partial scope (second secret failed) recovers; an unfinished cohort can be aborted", () => {
  put("secret_set_fail_session-backlog-execute", "");
  expect(run("scope").err).toContain("setting BACKLOG_OPS_ORGS on session-backlog-execute failed");
  rmSync(join(fake, "secret_set_fail_session-backlog-execute"));
  expect(run("scope").err).toContain("may have acted");
  ok(run("record", "scope_set", "none"));
  ok(run("scope"));
  const r = run("cleanup"); ok(r);
  expect(r.out).toContain("ABORTED");
});

test("cleanup: a lost response after both deletes recovers, and a successor's cohort is never touched", () => {
  ok(run("scope"));
  put("secret_delete_fail", "");
  expect(run("cleanup").err).toContain("deleting BACKLOG_OPS_ORGS");
  rmSync(join(fake, "secret_delete_fail"));
  rmSync(join(fake, "secrets/session-schema-production__BACKLOG_OPS_ORGS"));  // both deletes happened,
  rmSync(join(fake, "secrets/session-backlog-execute__BACKLOG_OPS_ORGS"));    // the response was lost
  expect(run("cleanup").err).toContain("may have acted");
  ok(run("record", "cleanup", "none"));
  ok(run("cleanup"));
  expect(chain()).toContain("cleanup=1");
  const other = join(dir, "state-2"), cohort2 = join(dir, "c2.txt");
  writeFileSync(cohort2, OTHER + "\n"); chmodSync(cohort2, 0o600);
  ok(shAt(other, "scope", cohort2, SHA));                                 // the successor opens
  expect(run("cleanup").err).toContain("is closed");                      // the old chain cannot touch it
  expect(existsSync(join(fake, "secrets/session-schema-production__BACKLOG_OPS_ORGS"))).toBe(true);
});

test("input refusals: mode, non-UUID lines, duplicates, more than 64, unpinned dispatcher, moved main", () => {
  chmodSync(cohort, 0o644); expect(run("preflight").err).toContain("0600"); chmodSync(cohort, 0o600);
  writeFileSync(cohort, ORGS[0] + ORGS[1] + "\n"); expect(run("preflight").err).toContain("non-UUID");
  writeFileSync(cohort, `${ORGS[0]}\n${ORGS[0]}\n`); expect(run("preflight").err).toContain("duplicates");
  writeFileSync(cohort, Array.from({ length: 65 }, (_, i) =>
    `${String(i).padStart(8, "0")}-0000-4000-8000-000000000000`).join("\n")); expect(run("preflight").err).toContain("1-64");
  writeFileSync(cohort, ORGS.join("\n"));
  put("login", "miyaontherelay"); expect(run("preflight").err).toContain("not a pinned dispatcher");
  put("login", "AgentRelayBot"); put("main", "c".repeat(40)); expect(run("preflight").err).toContain("main moved");
});
