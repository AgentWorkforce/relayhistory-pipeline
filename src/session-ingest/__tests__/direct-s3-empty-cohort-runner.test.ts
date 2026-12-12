/**
 * scripts/ops/direct-s3-empty-cohort.sh, offline: the real script under bash with a stateful fake `gh` on PATH
 * (fixtures/direct-s3-fake-gh.sh). Covers the reviews of 59b6e86a and a9056cdd:
 *   multi-org parsing and the scope id; the stop list's read / pre-write re-check / write / read-back; the GitHub-side
 *   claim across state roots; dispatch binding (no guessing, no foreign runs) and ambiguous-dispatch recovery; intent
 *   before every side effect (replay refused before acting); closed chains; canonical receipt envelopes
 *   (top-level mode is the workflow mode, summary.mode the tool's); the quiet receipt bound to this chain's stop
 *   deploy; the deployed stop still in force at marker-execute; unmarked unstop and a failed unstop read; partial
 *   cleanup.
 */
import { afterEach, beforeEach, expect, setDefaultTimeout, test } from "bun:test";
import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const SCRIPT = join(ROOT, "scripts/ops/direct-s3-empty-cohort.sh");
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
const CLAIM = "DIRECT_S3_COHORT_CLAIM";

setDefaultTimeout(60_000); // each phase runs the real script and a fake gh several times

let dir = "", fake = "", state = "", cohort = "";

function shAt(stateRoot: string, ...a: string[]) {
  const r = Bun.spawnSync(["bash", SCRIPT, ...a], {
    env: { PATH: `${join(dir, "bin")}:/usr/bin:/bin:/opt/homebrew/bin`, FAKE: fake, HOME: dir,
      DIRECT_S3_STATE: stateRoot, DIRECT_S3_POLL_SECONDS: "0", DIRECT_S3_CLAIM_SETTLE_SECONDS: "0" },
  });
  return { code: r.exitCode, out: r.stdout.toString(), err: r.stderr.toString() };
}
const sh = (...a: string[]) => shAt(state, ...a);
const run = (phase: string, ...a: string[]) => sh(phase, cohort, SHA, ...a);
const put = (name: string, body: string) => writeFileSync(join(fake, name), body);
const read = (name: string) => readFileSync(join(fake, name), "utf8");
const lastRun = () => String(Number(read("next")) - 1);
const dispatches = () => (existsSync(join(fake, "dispatches")) ? read("dispatches").trim().split("\n").length : 0);
const chain = () => readFileSync(join(state, SCOPE, SHA, "chain"), "utf8");

// Canonical backlog-ops-receipt/v1 envelopes (backlog-ops.ts backlogOpsReceipt); __RUN__/__SHA__ filled by the fake.
const envelope = (mode: string, summary: Record<string, unknown>, o: Record<string, unknown> = {}) =>
  JSON.stringify({ contract: "backlog-ops-receipt/v1", mode, sha: "__SHA__", run: "__RUN__", scope: SCOPE,
    ledger: "none", exitCode: 0, summary, ...o });
const markerSummary = (mode: "dry_run" | "execute", o: Record<string, unknown> = {}) => ({ mode, orgs: 3,
  orgs_ready: mode === "dry_run" ? 3 : 0, orgs_present: 0, orgs_written: mode === "execute" ? 3 : 0, orgs_refused: 0,
  sql: "empty", stop: "absent", ...o });
const quietSummary = (o: Record<string, unknown> = {}) =>
  ({ mode: "dry_run", gate: "quiet_observation", verdict: "pass", stop_at: STOP_AT, orgs: 3, ...o });

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "ds3-runner-"));
  fake = join(dir, "fake"); state = join(dir, "state");
  for (const d of ["bin", "fake/vars", "fake/secrets", "fake/runs"]) mkdirSync(join(dir, d), { recursive: true });
  writeFileSync(join(dir, "bin/gh"), FAKE_GH); chmodSync(join(dir, "bin/gh"), 0o755);
  put("login", "AgentRelayBot"); put("main", SHA); put("next", "1000");
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR", "on");
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR.at", "2026-11-14T15:37:55Z");
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "true");
  put(`vars/${STOP}`, OTHER);
  put("receipt_admission-quiet-dry", envelope("admission-quiet-dry", quietSummary()));
  put("receipt_marker-dry", envelope("marker-dry", markerSummary("dry_run")));
  put("receipt_marker-execute", envelope("marker-execute", markerSummary("execute")));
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
  const { dry } = throughMarkerDry();
  expect(read(`vars/${STOP}`).split(",").sort()).toEqual([...ORGS, OTHER].sort());
  expect(read(`vars/${CLAIM}`)).toStartWith(`${SCOPE}/${SHA}/`);
  ok(run("marker-execute", dry));
  expect(read("dispatches")).toContain(`MARKER-EXECUTE ${SHA} DRY ${dry} EMPTY-LEDGER ATTEST ${SCOPE} worker_http_admission_off,control_mirror_on`);
  ok(run("unstop-plan"));
  expect(read(`vars/${STOP}`)).toBe(OTHER);
  ok(run("unstop-deploy", lastRun()));
  const r = run("cleanup"); ok(r);
  expect(r.out).toContain("cohort complete");
  expect(read(`vars/${CLAIM}`)).toBe("");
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

test("claim: a second state root (another host) cannot take or mutate an open cohort", () => {
  ok(run("scope"));
  const other = join(dir, "state-2");
  expect(shAt(other, "scope", cohort, SHA).err).toContain("claim is held by");
  // Even with a forged local chain, the GitHub-side claim stops every mutation.
  mkdirSync(join(other, SCOPE, SHA), { recursive: true });
  writeFileSync(join(other, SCOPE, SHA, "chain"), "claim=orgs_x/y/z\nscope_set=1\n");
  expect(shAt(other, "stop-plan", cohort, SHA).err).toContain("another runner owns the shared settings");
  expect(read(`vars/${STOP}`)).toBe(OTHER);
});

test("claim: losing a racing claim stops before any secret is written", () => {
  put("claim_thief", "");
  expect(run("scope").err).toContain("lost the cohort claim");
  expect(existsSync(join(fake, "secrets/session-schema-production__BACKLOG_OPS_ORGS"))).toBe(false);
});

test("dispatch: a failed dispatch stops; one that may have created a run blocks the replay until reconciled", () => {
  ok(run("scope"));
  put("dispatch_fail_after_create", "");
  expect(run("stop-plan").err).toContain("dispatch of deploy-private-ingest-worker.yml plan failed");
  rmSync(join(fake, "dispatch_fail_after_create"));
  const created = lastRun();
  const before = dispatches();
  expect(run("stop-plan").err).toContain("may have acted");
  expect(dispatches()).toBe(before);                                    // the replay dispatched nothing
  expect(run("record", "stop_plan", "424242").code).not.toBe(0);        // not a run of this chain
  ok(run("record", "stop_plan", created));                              // the run it did create, verified
  ok(run("stop-deploy", created));
});

test("dispatch: no reported run is never guessed; 'record ... none' clears an attempt with no effect", () => {
  ok(run("scope"));
  put("no_url", "");
  expect(run("stop-plan").err).toContain("did not report the created run");
  rmSync(join(fake, "no_url"));
  expect(run("stop-plan").err).toContain("may have acted");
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
  expect(run("quiet", deploy).err).toContain("already done");
  expect(run("marker-dry").err).toContain("already done");
  expect(dispatches()).toBe(before);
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
    if (r.code !== 0) ok(run("record", "marker_dry", "none")); return r; };
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run", { orgs_refused: 1, orgs_ready: 2 }))).err).toContain("refused 1 orgs");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"), { scope: "orgs_" + "0".repeat(32) })).err).toContain("receipt scope");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"), { run: "1" })).err).toContain("expected");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run", { sql: "not_empty" }))).err).toContain("not an empty-ledger");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"), { exitCode: 1 })).err).toContain("exit code");
  expect(tryDry(envelope("marker-dry", markerSummary("dry_run"))).code).toBe(0);
});

test("quiet: a pass must observe this chain's stop deploy (stop_at = its live readback)", () => {
  ok(run("scope")); ok(run("stop-plan")); ok(run("stop-deploy", lastRun())); const deploy = lastRun();
  put("receipt_admission-quiet-dry", envelope("admission-quiet-dry", quietSummary({ stop_at: STOP_AT - 60_000 })));
  expect(run("quiet", deploy).err).toContain("not this chain's stop deploy");
  ok(run("record", "quiet", "none"));
  put("receipt_admission-quiet-dry", envelope("admission-quiet-dry", quietSummary({ verdict: "fail" })));
  expect(run("quiet", deploy).err).toContain("quiet verdict");
});

test("marker-execute: the stop deploy must still serve and the mirror be unchanged since it", () => {
  const { dry, deploy } = throughMarkerDry();
  put("latest_deploy", "777");
  expect(run("marker-execute", dry).err).toContain("replaced this chain's stop deploy");
  put("latest_deploy", deploy);
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR.at", "2026-12-12T11:00:00Z");
  expect(run("marker-execute", dry).err).toContain("changed after the stop deploy");
});

test("unstop: needs a verified marker receipt, STOPPED_BY_MARKER=true and a readable stop list", () => {
  const { dry } = throughMarkerDry();
  expect(run("unstop-plan").err).toContain("chain has no marker_execute");
  ok(run("marker-execute", dry));
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "false");
  expect(run("unstop-plan").err).toContain("is not true");
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "true");
  ok(run("unstop-plan")); const plan = lastRun();
  put("fail_var_read", "");
  const r = run("unstop-deploy", plan);
  expect(r.err).toContain("cannot read");
  expect(read(`vars/${STOP}`)).toBe(OTHER);
});

test("cleanup: a partial earlier cleanup can be finished; another delete failure stops", () => {
  ok(run("scope"));
  put("secret_delete_fail", "");
  expect(run("cleanup").err).toContain("deleting BACKLOG_OPS_ORGS");
  rmSync(join(fake, "secret_delete_fail"));
  rmSync(join(fake, "secrets/session-schema-production__BACKLOG_OPS_ORGS")); // half done before
  ok(run("record", "cleanup", "none"));
  ok(run("cleanup"));
  expect(existsSync(join(fake, "secrets/session-backlog-execute__BACKLOG_OPS_ORGS"))).toBe(false);
  expect(chain()).toContain("cleanup=1");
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
