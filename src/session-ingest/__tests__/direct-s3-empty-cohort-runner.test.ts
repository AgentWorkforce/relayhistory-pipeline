/**
 * scripts/ops/direct-s3-empty-cohort.sh, offline: the real script under bash with a stateful fake `gh` on PATH.
 * Covers the review of 59b6e86a: multi-org parsing and the scope id, the stop list's read/write/read-back, dispatch
 * binding (no guessing, no foreign runs), the per-(scope, sha) chain (stale and cross-cohort run ids), receipts with
 * scope at the top level, unmarked unstop, and shared-secret ownership with partial cleanup.
 */
import { afterEach, beforeEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const SCRIPT = join(ROOT, "scripts/ops/direct-s3-empty-cohort.sh");
const REPO = "AgentWorkforce/relayhistory-pipeline";
const SHA = "a".repeat(40);
const ORGS = [
  "33333333-3333-4333-8333-333333333333",
  "11111111-1111-4111-8111-111111111111",
  "22222222-2222-4222-8222-222222222222",
];
const SCOPE = "orgs_" + createHash("sha256").update([...ORGS].sort().join(",")).digest("hex").slice(0, 32);
const OTHER = "99999999-9999-4999-8999-999999999999"; // an org already on the live stop list

// The fake gh: state under $FAKE. Files: login, main, vars/<NAME>, secrets/<env>__<NAME>, runs/<id>.{title,conclusion,
// receipt,actor}, next. Switches: fail_var_read, concurrent_writer, dispatch_fail, no_url, foreign_actor, busy,
// receipt_<mode>, conclusion_<mode>, secret_delete_fail.
const FAKE_GH = readFileSync(join(ROOT, "src/session-ingest/__tests__/fixtures/direct-s3-fake-gh.sh"), "utf8");

let dir = "";
let fake = "";
let state = "";
let cohort = "";

function sh(...a: string[]) {
  const r = Bun.spawnSync(["bash", SCRIPT, ...a], {
    env: { PATH: `${join(dir, "bin")}:/usr/bin:/bin:/opt/homebrew/bin`, FAKE: fake, HOME: dir,
      DIRECT_S3_STATE: state, DIRECT_S3_POLL_SECONDS: "0" },
  });
  return { code: r.exitCode, out: r.stdout.toString(), err: r.stderr.toString() };
}
const run = (phase: string, arg?: string) => sh(phase, cohort, SHA, ...(arg ? [arg] : []));
const put = (name: string, body: string) => writeFileSync(join(fake, name), body);
const markerReceipt = (mode: "dry_run" | "execute", o: Partial<Record<string, unknown>> = {}) =>
  JSON.stringify({ scope: SCOPE, exitCode: 0, summary: { mode, orgs: 3, orgs_ready: mode === "dry_run" ? 3 : 0,
    orgs_present: 0, orgs_written: mode === "execute" ? 3 : 0, orgs_refused: 0, sql: "empty", stop: "absent", ...o } });
const lastRun = () => String(Number(readFileSync(join(fake, "next"), "utf8")) - 1);
const stopList = () => readFileSync(join(fake, "vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS"), "utf8");

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "ds3-runner-"));
  fake = join(dir, "fake"); state = join(dir, "state");
  for (const d of ["bin", "fake/vars", "fake/secrets", "fake/runs"]) mkdirSync(join(dir, d), { recursive: true });
  writeFileSync(join(dir, "bin/gh"), FAKE_GH); chmodSync(join(dir, "bin/gh"), 0o755);
  put("login", "AgentRelayBot"); put("main", SHA); put("next", "1000");
  put("vars/PRIVATE_INGEST_S3_FENCE_MIRROR", "on");
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "true");
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS", OTHER);
  put("receipt_admission-quiet-dry", JSON.stringify({ scope: SCOPE, summary: { gate: "quiet_observation" } }));
  put("receipt_marker-dry", markerReceipt("dry_run"));
  put("receipt_marker-execute", markerReceipt("execute"));
  cohort = join(dir, "cohort.txt");
  writeFileSync(cohort, ORGS.join("\n") + "\n\n"); chmodSync(cohort, 0o600);
});
afterEach(() => rmSync(dir, { recursive: true, force: true }));

function throughMarkerDry() {
  expect(run("preflight").code).toBe(0);
  expect(run("scope").code).toBe(0);
  expect(run("stop-plan").code).toBe(0); const plan = lastRun();
  expect(run("stop-deploy", plan).code).toBe(0); const deploy = lastRun();
  expect(run("quiet", deploy).code).toBe(0);
  expect(run("marker-dry").code).toBe(0);
  return { plan, deploy, dry: lastRun() };
}

test("a multi-org cohort keeps one org per line and computes backlogOpsScope's id", () => {
  const r = run("preflight");
  expect(r.code).toBe(0);
  expect(r.out).toContain("orgs=3");
  expect(existsSync(join(state, SCOPE, SHA))).toBe(true);
});

test("a full chain moves the cohort on and off the stop list, keeping other stopped orgs", () => {
  const { dry } = throughMarkerDry();
  expect(stopList().split(",").sort()).toEqual([...ORGS, OTHER].sort());
  expect(run("marker-execute", dry).code).toBe(0);
  const dispatches = readFileSync(join(fake, "dispatches"), "utf8");
  expect(dispatches).toContain(`MARKER-EXECUTE ${SHA} DRY ${dry} EMPTY-LEDGER ATTEST ${SCOPE} worker_http_admission_off,control_mirror_on`);
  expect(run("unstop-plan").code).toBe(0);
  expect(stopList()).toBe(OTHER);
  expect(run("unstop-deploy", lastRun()).code).toBe(0);
  expect(run("cleanup").code).toBe(0);
  expect(existsSync(join(fake, "secrets/session-schema-production__BACKLOG_OPS_ORGS"))).toBe(false);
  expect(readFileSync(join(state, SCOPE, SHA, "journal.txt"), "utf8")).not.toContain(ORGS[0]);
});

test("a failed stop-list read stops before any write (never read as empty)", () => {
  run("scope");
  put("fail_var_read", "");
  const r = run("stop-plan");
  expect(r.code).not.toBe(0);
  expect(stopList()).toBe(OTHER);
});

test("a concurrent stop-list writer is caught by the read-back against what was written", () => {
  run("scope");
  put("concurrent_writer", "");
  const r = run("stop-plan");
  expect(r.code).not.toBe(0);
  expect(r.err).toContain("does not read back as written");
});

test("a failed dispatch stops at once; a dispatch without a reported run is not guessed", () => {
  run("scope");
  put("dispatch_fail", "");
  let r = run("stop-plan");
  expect(r.code).not.toBe(0);
  expect(r.err).toContain("dispatch of deploy-private-ingest-worker.yml plan failed");
  rmSync(join(fake, "dispatch_fail"));
  rmSync(join(state, SCOPE, SHA, "chain")); writeFileSync(join(state, SCOPE, SHA, "chain"), "scope_set=1\n");
  put("no_url", "");
  r = run("stop-plan");
  expect(r.code).not.toBe(0);
  expect(r.err).toContain("did not report the created run");
});

test("a run triggered by someone else is not bound", () => {
  run("scope");
  put("foreign_actor", "");
  const r = run("stop-plan");
  expect(r.code).not.toBe(0);
  expect(r.err).toContain("is not this dispatch");
});

test("stale and cross-chain run ids are refused", () => {
  const { plan, deploy } = throughMarkerDry();
  expect(run("stop-deploy", plan).code).not.toBe(0);            // already recorded
  expect(run("marker-execute", deploy).code).not.toBe(0);       // not this chain's marker-dry
  expect(run("marker-execute", "424242").err).toContain("must bind this chain's marker_dry");
  // Another sha's chain does not carry over.
  const other = sh("marker-execute", cohort, "b".repeat(40), plan);
  expect(other.code).not.toBe(0);
});

test("receipts: scope is read at the top level; a refused org or another scope stops", () => {
  run("preflight"); run("scope"); run("stop-plan"); run("stop-deploy", lastRun()); run("quiet", lastRun());
  put("receipt_marker-dry", markerReceipt("dry_run", { orgs_refused: 1, orgs_ready: 2 }));
  expect(run("marker-dry").err).toContain("marker refused 1 orgs");
  put("receipt_marker-dry", JSON.stringify({ scope: "orgs_" + "0".repeat(32), summary: JSON.parse(markerReceipt("dry_run")).summary }));
  expect(run("marker-dry").err).toContain("marker receipt scope");
  put("receipt_marker-dry", markerReceipt("dry_run", { sql: "not_empty" }));
  expect(run("marker-dry").err).toContain("not an empty-ledger cohort");
});

test("unstop needs a verified marker-execute receipt and STOPPED_BY_MARKER=true", () => {
  const { dry } = throughMarkerDry();
  expect(run("unstop-plan").err).toContain("chain has no marker_execute");
  expect(run("marker-execute", dry).code).toBe(0);
  put("vars/PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", "false");
  expect(run("unstop-plan").err).toContain("is not true");
  expect(stopList().split(",")).toContain(ORGS[0]);              // the cohort stays stopped
});

test("the shared BACKLOG_OPS_ORGS secret has one owner; partial cleanup can be rerun", () => {
  expect(run("scope").code).toBe(0);
  const other = join(dir, "other.txt"); writeFileSync(other, OTHER + "\n"); chmodSync(other, 0o600);
  expect(sh("scope", other, SHA).err).toContain("is held by");
  expect(sh("cleanup", other, SHA).err).toContain("not held by this scope");
  rmSync(join(fake, "secrets/session-schema-production__BACKLOG_OPS_ORGS")); // a partial earlier cleanup
  const r = run("cleanup");
  expect(r.code).toBe(0);
  expect(r.out).toContain("ABORTED before unstop");
  expect(existsSync(join(fake, "secrets/session-backlog-execute__BACKLOG_OPS_ORGS"))).toBe(false);
});

test("a secret delete that fails for another reason stops cleanup", () => {
  run("scope");
  put("secret_delete_fail", "");
  expect(run("cleanup").err).toContain("deleting BACKLOG_OPS_ORGS");
});

test("input refusals: bad mode, bad lines, duplicates, more than 64, unpinned dispatcher, moved main", () => {
  chmodSync(cohort, 0o644); expect(run("preflight").err).toContain("0600"); chmodSync(cohort, 0o600);
  writeFileSync(cohort, ORGS[0] + ORGS[1] + "\n"); expect(run("preflight").err).toContain("non-UUID");
  writeFileSync(cohort, `${ORGS[0]}\n${ORGS[0]}\n`); expect(run("preflight").err).toContain("duplicates");
  writeFileSync(cohort, Array.from({ length: 65 }, (_, i) =>
    `${String(i).padStart(8, "0")}-0000-4000-8000-000000000000`).join("\n")); expect(run("preflight").err).toContain("1-64");
  writeFileSync(cohort, ORGS.join("\n"));
  put("login", "miyaontherelay"); expect(run("preflight").err).toContain("not a pinned dispatcher");
  put("login", "AgentRelayBot"); put("main", "c".repeat(40)); expect(run("preflight").err).toContain("main moved");
});
