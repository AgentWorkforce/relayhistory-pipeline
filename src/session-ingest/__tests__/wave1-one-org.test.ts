/**
 * Wave 1, ONE org at a time (wave-sequence.ts; Pipeline 3d02ce5dc0d9 / ce7f873b26d6). A SYNTHETIC ordered three-org
 * sequence (A, B, C: never real orgs) exercises every position:
 *   - the dispatch: wave_org names one org of the sequence; an execute past position 0 binds PREDECESSOR (org k - 1's
 *     wave-complete-dry), a rollback never needs one, position 0 never takes one;
 *   - the gate: a completion's steps at this commit, in the chain's order; the predecessor a successful
 *     wave-complete-dry on main (any commit), its receipt unexpired and under 30 days old;
 *   - wave-complete-dry end to end: every required step present, complete, one-org, for this org, with the predecessor
 *     its position needs; each one missing, partial, failed, for another org or mode, or dispatched out of sequence
 *     refuses, and nothing is written; it reads no credential;
 *   - the credential step: org k's execute refuses before any credential unless its predecessor receipt is org k - 1's
 *     completion under this sequence (absent, partial, other org, other position, other sequence or failed: refused);
 *   - untouched controls: a one-org hold install (real 062320 on PGlite) and a one-org marker publication change
 *     nothing of the other two orgs.
 */
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { evidenceHash } from "../authority-evidence.ts";
import { BACKLOG_OPS_WORKFLOW, backlogOpsBindings, backlogOpsConfirmation, backlogOpsDispatch, backlogOpsScope, backlogOpsToolArgs, needsPredecessor, requireWaveFence, type BacklogOpsMode } from "../backlog-ops.ts";
import {
  WAVE_COMPLETION_STEPS, checkCompletionStep, checkPredecessor, completionRunsInput, completionSummary, parseCompletionRuns, waveSequenceId,
  type WaveCompletionKind,
} from "../wave-sequence.ts";
import { backlogOpsRun, backlogOpsScopeCheck, checkCompletionEdges } from "../../../scripts/backlog-ops.ts";
import { toReceiptShape } from "../backlog-authority.ts";
import { backlogOpsHomeId, backlogOpsReceipt } from "../backlog-ops.ts";
import { backlogOpsGithubGate } from "../../../scripts/backlog-ops-github.ts";
import { SCHEMA_RELEASE as P } from "../../hoopdb/schema-release-contract.ts";
import { PRIVATE_INGEST_RELEASE } from "../private-ingest-release.ts";

setDefaultTimeout(240_000);
const cleanups: (() => unknown)[] = [];
afterEach(async () => { for (const c of cleanups.splice(0).reverse()) await c(); });
const code = (fn: () => unknown) => { try { fn(); return null; } catch (e) { return (e as { code?: string }).code ?? String(e); } };
const acode = async (fn: () => Promise<unknown>) => { try { await fn(); return null; } catch (e) { return (e as { code?: string }).code ?? String(e); } };
const SHA = "1".repeat(40), OTHER_SHA = "2".repeat(40);
const A = "5e5e5e5e-0000-4000-8000-00000000000a", B = "5e5e5e5e-0000-4000-8000-00000000000b", C = "5e5e5e5e-0000-4000-8000-00000000000c";
const D = "5e5e5e5e-0000-4000-8000-00000000000d"; // outside the sequence
const ORG = [A, B, C];
const H = (o: string) => evidenceHash("org", o);
const SEQ = ORG.map(H);
const LISTS = { marker: SEQ, hold: SEQ }; // SYNTHETIC, tests only (the shipped sequences are empty)
const on = (env: Record<string, string>) => backlogOpsDispatch(env, true, false, false, false, false, LISTS);
const scopeOf = (o: string) => backlogOpsScope({ BACKLOG_OPS_ORGS: o }).id;
const target = {
  BACKLOG_OPS_BUCKET: "96bulls-aws-sessions-prod-transcripts-000000000000", BACKLOG_OPS_REGION: "us-east-1",
  BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000",
  BACKLOG_OPS_DRY_ROLE_ARN: "arn:aws:iam::000000000000:role/dry", BACKLOG_OPS_EXECUTE_ROLE_ARN: "arn:aws:iam::000000000000:role/exec",
};
/** One org's chain: the run id of each step (distinct per org). */
const runsOf = (k: number) => new Map(WAVE_COMPLETION_STEPS.map((s, i) => [s.kind, String(1000 * (k + 1) + i + 1)] as [WaveCompletionKind, string]));
/** The completion (wave-complete-dry) run of the org at position k, and the predecessor every later step binds. */
const completionRun = (k: number) => String(9000 + k);
const install = (k: number, pred: string | null = k > 0 ? completionRun(k - 1) : null, over: Record<string, string> = {}) => ({
  BACKLOG_OPS_MODE: "hold-install-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "801", BACKLOG_OPS_WAVE_ORG: SEQ[k]!,
  ...(pred ? { BACKLOG_OPS_PREDECESSOR_RUN: pred } : {}),
  BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801 ORG ${SEQ[k]}${pred ? ` PREDECESSOR ${pred}` : ""}`, ...over });
const completeEnv = (k: number, over: Record<string, string> = {}) => ({
  BACKLOG_OPS_MODE: "wave-complete-dry", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_WAVE_ORG: SEQ[k]!, BACKLOG_OPS_COMPLETION_RUNS: completionRunsInput(runsOf(k)), ...over });
/** Each step's COMPLETE summary for one org, in its own tool's shape (wave-sequence.ts stepComplete; backlog-authority.ts). */
const completeSummary = (k: number, kind: WaveCompletionKind): Record<string, unknown> => {
  switch (kind) {
    case "install": case "seal": return { mode: "execute", tool: "hold_lifecycle", org_count: 1, done_count: 1, complete: true };
    case "full": case "catchup": return { mode: "execute", sections: { fences: "complete", ownership: "complete", revisions: "complete" } };
    case "authority": return { mode: "dry_run", evidence: toReceiptShape({ status: "authority_evidence_unbound", orgCount: 1, orgs: [{ orgHash: SEQ[k], refusals: ["sql_unbound"] }] }) };
    case "reshard": case "verify": return { mode: "dry_run", verify_passed: true, org_count: 1, per_org: [{ org_hash: SEQ[k], verify_passed: true, missing: 0, invalid: 0, failed: 0 }] };
    case "marker": return { mode: "execute", status: "marker_wave_published", counts: { ready: 0, refused: 0, published: 1, adopted: 0, incomplete: 0, not_in_wave: 0 } };
    case "export": return { mode: "execute", orgs: { complete: 1, would_complete: 0, already_complete: 0, incomplete: 0 } };
    case "drain": return { mode: "execute", stopped: "complete", hold_failures: 0, orgs_without_authority: 0, write_failures: {} };
  }
};
/** A step's receipt as the producing run writes it: one-org scope, wave_org, the predecessor its position needs. */
const stepReceipt = (k: number, kind: WaveCompletionKind, over: Record<string, unknown> = {}, summary: Record<string, unknown> = {}) => {
  const st = WAVE_COMPLETION_STEPS.find((s) => s.kind === kind)!;
  return JSON.stringify({ contract: "backlog-ops-receipt/v1", mode: st.mode, sha: SHA, run: runsOf(k).get(kind)!, scope: scopeOf(ORG[k]!), ledger: "none",
    ...(kind === "reshard" || kind === "verify" ? { after_run: runsOf(k).get("catchup")! } : {}),
    // The edges each producing run persists (backlog-ops.ts backlogOpsReceipt): this chain's runs.
    ...(kind === "marker" ? { authority_run: runsOf(k).get("authority")!, full_run: runsOf(k).get("full")!, after_run: runsOf(k).get("catchup")!,
      reshard_run: runsOf(k).get("reshard")! } : {}),
    ...(kind === "catchup" ? { authority_run: runsOf(k).get("authority")!, full_run: runsOf(k).get("full")! } : {}),
    // A wave org's export and drain executes persist their bindings: the export binds the FULL; this drain binds a
    // refresh as its BACKFILL beside the FULL, and the export.
    ...(kind === "export" ? { bindings: { dry: "1", backfill: runsOf(k).get("full")! } } : {}),
    ...(kind === "seal" ? { bindings: { dry: "1", full: runsOf(k).get("full")! } } : {}),
    ...(kind === "drain" ? { bindings: { dry: "1", backfill: "777", full: runsOf(k).get("full")!, export: runsOf(k).get("export")! } } : {}),
    wave_org: SEQ[k], ...(needsPredecessor(st.mode as BacklogOpsMode, k) ? { predecessor_run: completionRun(k - 1) } : {}), exitCode: 0,
    summary: { ...completeSummary(k, kind), ...summary }, ...over });
};
const writeSteps = (dir: string, k: number, mutate: Partial<Record<WaveCompletionKind, string | null>> = {}) => {
  for (const st of WAVE_COMPLETION_STEPS) {
    const v = st.kind in mutate ? mutate[st.kind]! : stepReceipt(k, st.kind);
    if (v === null) continue;
    mkdirSync(join(dir, "backlog-ops-bound", `completion_${st.kind}`), { recursive: true });
    writeFileSync(join(dir, "backlog-ops-bound", `completion_${st.kind}`, "backlog-ops-receipt.json"), v);
  }
};
const tempDir = () => { const t = mkdtempSync(join(tmpdir(), "wave1-one-org-")); cleanups.push(() => rmSync(t, { recursive: true, force: true })); return t; };
let fetched = 0;
const fetcher = (async (url: string) => {
  fetched++;
  if (url.startsWith("https://token.example/")) return new Response(JSON.stringify({ value: "a.b.c" }));
  return new Response(`<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>s</SecretAccessKey>
    <SessionToken>t</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`);
}) as unknown as typeof fetch;
const runEnv = (dir: string, org: string) => ({ ...target, BACKLOG_OPS_ORGS: org, GITHUB_SHA: SHA, GITHUB_RUN_ID: "950", RUNNER_TEMP: dir,
  ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "bearer" });
/** wave-complete-dry for the org at k: exit code, the receipt written (or null) and whether any credential was fetched. */
async function completeDry(k: number, dir: string, orgScope = ORG[k]!) {
  const before = fetched, log = console.log;
  console.log = () => {};
  try {
    const exit = await backlogOpsRun({ ...runEnv(dir, orgScope), ...completeEnv(k) }, { fetcher, enabledOrgHashes: LISTS });
    const p = join(dir, "backlog-ops-out", "backlog-ops-receipt.json");
    return { exit, receipt: existsSync(p) ? readFileSync(p, "utf8") : null, fetched: fetched - before };
  } finally { console.log = log; }
}

test("the pure checks: completion_runs is every step once, in order; a step is complete, one-org, this org, in sequence; a predecessor is org k - 1's completion", () => {
  const runs = runsOf(0), input = completionRunsInput(runs);
  expect(parseCompletionRuns(input)).toEqual(runs);
  const parts = input.split(" ");
  for (const bad of ["", parts.slice(1).join(" "), [...parts.slice(1), parts[0]].join(" "), [...parts, "extra=1"].join(" "), parts.map((p, i) => i === 1 ? p.replace(/=.*/u, "=1001") : p).join(" "),
    parts.join("  "), input.replace("install=", "Install="), input.replace("=1001", "=01001")])
    expect([bad, code(() => parseCompletionRuns(bad))]).toEqual([bad, "backlog_ops_completion_runs"]);
  // A step: position 1 needs a predecessor on executes only (authority-dry and both reshard-dry runs carry none).
  const ctx = (k: number, kind: WaveCompletionKind) => {
    const st = WAVE_COMPLETION_STEPS.find((s) => s.kind === kind)!;
    return { sha: SHA, run: runsOf(k).get(kind)!, mode: st.mode, scopeId: scopeOf(ORG[k]!), waveOrg: SEQ[k]!, predecessorRequired: needsPredecessor(st.mode as BacklogOpsMode, k) };
  };
  for (const k of [0, 1, 2]) for (const st of WAVE_COMPLETION_STEPS) expect(typeof checkCompletionStep(st.kind, stepReceipt(k, st.kind), ctx(k, st.kind))).toBe("string");
  const bads: [string, string][] = [
    ["failed", stepReceipt(1, "full", { exitCode: 1 })], ["refused", stepReceipt(1, "full", {}, { refused: "x" })], ["incomplete", stepReceipt(1, "install", {}, { complete: false })],
    ["partial wave", stepReceipt(1, "full", {}, { kind: "wave", org_count: 1, ok_count: 0 })], ["two-org wave", stepReceipt(1, "full", {}, { kind: "wave", org_count: 2, ok_count: 2 })],
    ["other org", stepReceipt(1, "full", { wave_org: SEQ[2] })], ["no wave_org", stepReceipt(1, "full", { wave_org: undefined })],
    ["two-org scope", stepReceipt(1, "full", { scope: backlogOpsScope({ BACKLOG_OPS_ORGS: [A, B].join(",") }).id })], ["unscoped", stepReceipt(1, "full", { scope: "all" })],
    ["other mode", stepReceipt(1, "full", { mode: "backfill-refresh-execute" })], ["other sha", stepReceipt(1, "full", { sha: OTHER_SHA })], ["other run", stepReceipt(1, "full", { run: "7" })],
    ["no predecessor", stepReceipt(1, "full", { predecessor_run: undefined })], ["bad json", "{"], ["other contract", stepReceipt(1, "full", { contract: "x" })],
  ];
  for (const [name, raw] of bads) expect([name, code(() => checkCompletionStep("full", raw, ctx(1, name === "incomplete" ? "install" : "full")))])
    .toEqual([name, name === "incomplete" ? "backlog_ops_completion_full" : "backlog_ops_completion_full"]);
  // checkCompletionEdges never lets a missing EXPECTED run pass (d5 M1): with a run absent from the selection, a receipt
  // whose edge is also absent refuses (no undefined === undefined), and so does any edge for it.
  const partial = new Map([...runsOf(1)].filter(([kind]) => kind !== "full"));
  for (const [kind, over] of [["marker", { full_run: undefined }], ["catchup", { full_run: undefined }], ["export", { bindings: { dry: "1" } }],
    ["seal", { bindings: { dry: "1" } }], ["drain", { bindings: { dry: "1", export: runsOf(1).get("export")! } }]] as const)
    expect([kind, code(() => checkCompletionEdges(kind, stepReceipt(1, kind, over), partial as never))]).toEqual([kind, "Error: edge"]);
  expect(code(() => checkCompletionEdges("marker", stepReceipt(1, "marker"), runsOf(1) as never))).toBeNull(); // the full selection: passes
  // A dry step must NOT carry a predecessor (it was not an execute bound to one).
  expect(code(() => checkCompletionStep("reshard", stepReceipt(1, "reshard", { predecessor_run: "9000" }), ctx(1, "reshard")))).toBe("backlog_ops_completion_reshard");
  // The predecessor: org k - 1's completion under THIS sequence, every step present once in order.
  const steps = WAVE_COMPLETION_STEPS.map((s) => ({ kind: s.kind, run: runsOf(0).get(s.kind)!, receipt_sha256: "a".repeat(64) }));
  const pre = (over: Record<string, unknown> = {}, sum: Record<string, unknown> = {}) => JSON.stringify({ contract: "backlog-ops-receipt/v1", mode: "wave-complete-dry", sha: OTHER_SHA,
    run: completionRun(0), scope: scopeOf(A), wave_org: SEQ[0], exitCode: 0, summary: { ...completionSummary(SEQ, 0, steps), ...sum }, ...over });
  expect(code(() => checkPredecessor(pre(), SEQ, 1, completionRun(0)))).toBeNull();
  for (const [name, raw, k] of [["position 0 takes none", pre(), 0], ["C needs B, not A", pre(), 2], ["failed", pre({ exitCode: 1 }), 1], ["other run", pre({ run: "1" }), 1],
    ["other mode", pre({ mode: "marker-execute" }), 1], ["other sequence", pre({}, { sequence: waveSequenceId([SEQ[0]!, SEQ[2]!, SEQ[1]!]) }), 1],
    ["other org", pre({ wave_org: SEQ[1] }, { org_hash: SEQ[1] }), 1], ["other position", pre({}, { position: 1 }), 1], ["incomplete", pre({}, { complete: false }), 1],
    ["missing step", pre({}, { steps: steps.slice(0, -1) }), 1], ["reordered", pre({}, { steps: [steps[1], steps[0], ...steps.slice(2)] }), 1],
    ["bad digest", pre({}, { steps: steps.map((s, i) => i === 3 ? { ...s, receipt_sha256: "x" } : s) }), 1], ["bad json", "[", 1]] as const)
    expect([name, code(() => checkPredecessor(raw, SEQ, k, completionRun(0)))]).toEqual([name, "backlog_ops_predecessor_incomplete"]);
});

test("dispatch, every position: A takes no predecessor; B and C need the previous org's completion on every execute but a rollback; wave_org is one org of the sequence, confirmed", () => {
  expect(code(() => on(install(0)))).toBeNull();
  expect(code(() => on(install(0, "9999")))).toBe("backlog_ops_predecessor_run"); // position 0 binds none
  for (const k of [1, 2]) {
    expect(code(() => on(install(k)))).toBeNull();
    expect(code(() => on(install(k, null)))).toBe("backlog_ops_predecessor_run");
    expect(code(() => on({ ...install(k), BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801 ORG ${SEQ[k]}` }))).toBe("backlog_ops_confirmation"); // unconfirmed
    expect(code(() => on(install(k, "801")))).toBe("backlog_ops_bindings"); // the predecessor is not another binding
  }
  // A wave org's other executes (its FULL) also need the predecessor; a rollback never does; a dry never does.
  const full = (k: number, pred: string | null) => ({ BACKLOG_OPS_MODE: "backfill-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "811", BACKLOG_OPS_WAVE_ORG: SEQ[k]!,
    ...(pred ? { BACKLOG_OPS_PREDECESSOR_RUN: pred } : {}), BACKLOG_OPS_CONFIRMATION: `BACKFILL-EXECUTE ${SHA} DRY 811 ORG ${SEQ[k]}${pred ? ` PREDECESSOR ${pred}` : ""}` });
  expect(code(() => on(full(1, null)))).toBe("backlog_ops_predecessor_run");
  expect(code(() => on(full(1, completionRun(0))))).toBeNull();
  const W = "h_" + "7".repeat(32);
  const rollback = (k: number, pred: string | null) => ({ BACKLOG_OPS_MODE: "hold-rollback-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "804", BACKLOG_OPS_WAVE_ID: W,
    BACKLOG_OPS_WAVE_ORG: SEQ[k]!, ...(pred ? { BACKLOG_OPS_PREDECESSOR_RUN: pred } : {}),
    BACKLOG_OPS_CONFIRMATION: `HOLD-ROLLBACK-EXECUTE ${SHA} DRY 804 WAVE ${W} ORG ${SEQ[k]}${pred ? ` PREDECESSOR ${pred}` : ""}` });
  expect(code(() => on(rollback(2, null)))).toBeNull();
  expect(code(() => on(rollback(2, completionRun(1))))).toBe("backlog_ops_predecessor_run");
  expect(code(() => on({ BACKLOG_OPS_MODE: "hold-dry", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_WAVE_ORG: SEQ[2]! }))).toBeNull();
  expect(code(() => on({ BACKLOG_OPS_MODE: "hold-dry", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_WAVE_ORG: SEQ[2]!, BACKLOG_OPS_PREDECESSOR_RUN: "9001" }))).toBe("backlog_ops_predecessor_run");
  // wave_org: required on the wave modes, one org of the sequence, a hash; never on presence-dry; refused while held.
  expect(code(() => on({ ...install(0), BACKLOG_OPS_WAVE_ORG: H(D) }))).toBe("backlog_ops_wave_org");
  expect(code(() => on({ BACKLOG_OPS_MODE: "presence-dry", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_WAVE_ORG: SEQ[0]! }))).toBe("backlog_ops_wave_org");
  expect(code(() => backlogOpsDispatch({ BACKLOG_OPS_MODE: "backfill-dry", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_WAVE_ORG: SEQ[0]! }))).toBe("backlog_ops_wave_org"); // shipped: empty
  // wave-complete-dry: held while the sequence is empty; needs wave_org and every step; binds them at this commit.
  expect(code(() => backlogOpsDispatch(completeEnv(0)))).toBe("backlog_ops_wave_held");
  expect(code(() => on({ ...completeEnv(0), BACKLOG_OPS_WAVE_ORG: "" }))).toBe("backlog_ops_wave_org");
  expect(code(() => on({ ...completeEnv(0), BACKLOG_OPS_COMPLETION_RUNS: "" }))).toBe("backlog_ops_completion_runs");
  expect(code(() => on({ ...completeEnv(1), BACKLOG_OPS_PREDECESSOR_RUN: completionRun(0) }))).toBe("backlog_ops_predecessor_run"); // a dry: none
  expect(code(() => on({ ...install(0), BACKLOG_OPS_COMPLETION_RUNS: completionRunsInput(runsOf(0)) }))).toBe("backlog_ops_completion_runs");
  expect(code(() => on({ ...completeEnv(0), BACKLOG_OPS_DRY_RUN: "1001" }))).toBe("backlog_ops_dry_run");
  expect(backlogOpsBindings(on(completeEnv(2))).map((b) => [b.kind, b.mode, b.run])).toEqual(WAVE_COMPLETION_STEPS.map((s) => [`completion_${s.kind}`, s.mode, runsOf(2).get(s.kind)]));
});

// ---- the gate -----------------------------------------------------------------------------------------------------
const hoursAgo = (h: number) => new Date(Date.now() - h * 3600_000).toISOString();
function gateFixture(mode: BacklogOpsMode, k: number) {
  const actor = { id: P.dispatcher.id, login: P.dispatcher.login, type: "User" };
  const run = (id: string, m: string, h: number, sha = SHA) => ({ id: Number(id), head_sha: sha, head_branch: "main", event: "workflow_dispatch", path: BACKLOG_OPS_WORKFLOW,
    run_attempt: 1, status: "completed", conclusion: "success", actor: { ...actor }, triggering_actor: { ...actor }, display_title: `backlog ops ${m} ${sha}`, created_at: hoursAgo(h) });
  const bound: Record<string, any> = {};
  if (mode === "wave-complete-dry") WAVE_COMPLETION_STEPS.forEach((s, i) => { bound[runsOf(k).get(s.kind)!] = run(runsOf(k).get(s.kind)!, s.mode, 60 - i * 5); });
  else {
    bound["801"] = run("801", "hold-dry", 1);
    if (k > 0) bound[completionRun(k - 1)] = run(completionRun(k - 1), "wave-complete-dry", 48, OTHER_SHA); // main moved since: another commit
  }
  // The drain's jobs (its completion time): finished 2 h after it was created, before the verify (created 15 h ago).
  const drainRun = Number(runsOf(k).get("drain"));
  const drainJobs = mode === "wave-complete-dry" ? [
    { name: "prerequisite-gate", run_id: drainRun, run_attempt: 1, status: "completed", conclusion: "success", completed_at: hoursAgo(19.9) },
    { name: "operate", run_id: drainRun, run_attempt: 1, status: "completed", conclusion: "success", completed_at: hoursAgo(18) }] as Record<string, any>[] : [];
  // What the LATEST-attempt jobs endpoint would answer after a rerun (attempt 2, still running): never consulted.
  const latestJobs = drainJobs.map((j) => ({ ...j, run_attempt: 2, status: "in_progress", conclusion: null, completed_at: null }));
  return {
    main: SHA, bound, expired: new Set<string>(), drainJobs, latestJobs, drainTotal: null as number | null, consulted: [] as string[],
    run: { id: 100, head_sha: SHA, head_branch: "main", event: "workflow_dispatch", path: BACKLOG_OPS_WORKFLOW, run_attempt: 1, actor, triggering_actor: { ...actor },
      display_title: `backlog ops ${mode} ${SHA}` },
    environment: { id: 7, name: mode.endsWith("-execute") ? "session-backlog-execute" : "session-schema-production", protection_rules: [{ type: "branch_policy" }],
      deployment_branch_policy: { protected_branches: false, custom_branch_policies: true } },
  };
}
type GateFx = ReturnType<typeof gateFixture>;
const gateGet = (f: GateFx) => async (p: string): Promise<any> => {
  if (p.endsWith("/git/ref/heads/main")) return { object: { sha: f.main } };
  if (p.endsWith("/actions/runs/100")) return f.run;
  for (const id of Object.keys(f.bound)) {
    if (p.endsWith(`/actions/runs/${id}/attempts/1/jobs?per_page=100`)) { f.consulted.push(p); return { total_count: f.drainTotal ?? f.drainJobs.length, jobs: f.drainJobs }; }
    if (p.endsWith(`/actions/runs/${id}/jobs?per_page=100`)) { f.consulted.push(p); return { total_count: f.latestJobs.length, jobs: f.latestJobs }; }
    if (p.endsWith(`/actions/runs/${id}`)) return f.bound[id];
    if (p.endsWith(`/actions/runs/${id}/artifacts?per_page=100`)) return { total_count: 1, artifacts: [{ name: "backlog-ops-receipt", expired: f.expired.has(id) }] };
  }
  if (p.endsWith("/environments/" + f.environment.name)) return f.environment;
  if (p.includes("deployment-branch-policies")) return { total_count: 1, branch_policies: [{ name: "main", type: "branch" }] };
  if (p.includes("/actions/workflows/")) return { workflow_runs: [{ id: 10, head_sha: SHA, head_branch: "main", event: "push", status: "completed", conclusion: "success", run_attempt: 1 }] };
  if (p.includes("/runs/10/")) return { total_count: 5, jobs: ["checks", "session-read-worker / worker", "real PostgreSQL 15", "real PostgreSQL 16", "real PostgreSQL 17"]
    .map((name) => ({ name, head_sha: SHA, status: "completed", conclusion: "success" })) };
  throw new Error("unexpected " + p);
};
const gateContext = { GITHUB_REPOSITORY: P.repository, GITHUB_REPOSITORY_ID: PRIVATE_INGEST_RELEASE.repositoryId, GITHUB_EVENT_NAME: "workflow_dispatch",
  GITHUB_REF: "refs/heads/main", GITHUB_SHA: SHA, GITHUB_RUN_ATTEMPT: "1", GITHUB_RUN_ID: "100" };
const gate = (env: Record<string, string>, mode: BacklogOpsMode, k: number, mutate: (f: GateFx) => void = () => {}) => {
  const f = gateFixture(mode, k);
  mutate(f);
  return acode(() => backlogOpsGithubGate({ ...gateContext, ...env }, gateGet(f), false, { enabled: true, enabledOrgHashes: LISTS }));
};

test("gate: a completion's steps at this commit in the chain's order (under 7 days); the predecessor a successful wave-complete-dry on main, any commit, unexpired, under 30 days", async () => {
  for (const k of [0, 1, 2]) expect(await gate(completeEnv(k), "wave-complete-dry", k)).toBeNull();
  const r = runsOf(1);
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.bound[r.get("seal")!].created_at = hoursAgo(70); })).toBe("backlog_ops_gate_completion_order"); // seal before FULL
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.bound[r.get("verify")!].created_at = hoursAgo(20); })).toBe("backlog_ops_gate_completion_order"); // verify before the drain
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.bound[r.get("install")!].created_at = hoursAgo(24 * 8); })).toBe("backlog_ops_gate_completion_install_run");
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.bound[r.get("drain")!].conclusion = "failure"; })).toBe("backlog_ops_gate_completion_drain_run");
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.bound[r.get("marker")!].head_sha = OTHER_SHA; })).toBe("backlog_ops_gate_completion_marker_run");
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.bound[r.get("export")!].display_title = `backlog ops export-dry ${SHA}`; })).toBe("backlog_ops_gate_completion_export_run");
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.expired.add(r.get("full")!); })).toBe("backlog_ops_gate_completion_full_artifact");
  // Overlapping runs: the verify was created while the drain was still running (its last job finished after) -> refused,
  // though creation order holds. Finishing just before the verify's creation passes; equal times refuse (strictly after).
  const verifyAt = (f: GateFx) => Date.parse(f.bound[r.get("verify")!].created_at);
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.drainJobs[1]!.completed_at = hoursAgo(10); })).toBe("backlog_ops_gate_completion_verify_overlap");
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.drainJobs[1]!.completed_at = new Date(verifyAt(f)).toISOString(); })).toBe("backlog_ops_gate_completion_verify_overlap");
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.drainJobs[1]!.completed_at = new Date(verifyAt(f) - 1000).toISOString(); })).toBeNull();
  // The drain's completion must be provable: every job completed (success or skipped), all listed, each with a time.
  for (const [name, m] of [
    ["a job still running", (f: GateFx) => { f.drainJobs[1]!.status = "in_progress"; f.drainJobs[1]!.completed_at = null; }],
    ["a job failed", (f: GateFx) => { f.drainJobs[1]!.conclusion = "failure"; }], ["no jobs", (f: GateFx) => { f.drainJobs.length = 0; }],
    ["no completion time", (f: GateFx) => { f.drainJobs[0]!.completed_at = null; }],
  ] as const) expect([name, await gate(completeEnv(1), "wave-complete-dry", 1, m)]).toEqual([name, "backlog_ops_gate_completion_drain_jobs"]);
  // Only the BOUND attempt's jobs are read: with the latest attempt (a rerun, still running) differing, the gate passes on
  // attempt 1's completed jobs and never asks for "latest"; a job reporting another attempt or run is refused.
  {
    const f = gateFixture("wave-complete-dry", 1);
    expect(await acode(() => backlogOpsGithubGate({ ...gateContext, ...completeEnv(1) }, gateGet(f), false, { enabled: true, enabledOrgHashes: LISTS }))).toBeNull();
    expect(f.consulted).toEqual([`/repos/${P.repository}/actions/runs/${r.get("drain")}/attempts/1/jobs?per_page=100`]);
  }
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.drainJobs[1]!.run_attempt = 2; })).toBe("backlog_ops_gate_completion_drain_jobs");
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.drainJobs[0]!.run_id = 1; })).toBe("backlog_ops_gate_completion_drain_jobs");
  // A truncated job list (more jobs than listed) proves nothing: refused.
  expect(await gate(completeEnv(1), "wave-complete-dry", 1, (f) => { f.drainTotal = 3; })).toBe("backlog_ops_gate_completion_drain_jobs");
  // The predecessor of B (A's completion) and of C (B's completion), at another commit.
  for (const k of [1, 2]) expect(await gate(install(k), "hold-install-execute", k)).toBeNull();
  const pre = completionRun(0);
  for (const [name, m] of [
    ["failed", (f: GateFx) => { f.bound[pre].conclusion = "failure"; }], ["running", (f: GateFx) => { f.bound[pre].status = "in_progress"; }],
    ["another mode", (f: GateFx) => { f.bound[pre].display_title = `backlog ops marker-execute ${OTHER_SHA}`; }],
    ["title for another commit", (f: GateFx) => { f.bound[pre].display_title = `backlog ops wave-complete-dry ${SHA}`; }],
    ["another branch", (f: GateFx) => { f.bound[pre].head_branch = "feature"; }], ["a rerun", (f: GateFx) => { f.bound[pre].run_attempt = 2; }],
    ["31 days old", (f: GateFx) => { f.bound[pre].created_at = hoursAgo(24 * 31); }], ["another workflow", (f: GateFx) => { f.bound[pre].path = ".github/workflows/x.yml"; }],
  ] as const) expect([name, await gate(install(1), "hold-install-execute", 1, m)]).toEqual([name, "backlog_ops_gate_predecessor_run"]);
  expect(await gate(install(1), "hold-install-execute", 1, (f) => { f.expired.add(pre); })).toBe("backlog_ops_gate_predecessor_artifact");
});

// ---- the credential step ----------------------------------------------------------------------------------------

test("wave-complete-dry end to end, every position: all steps complete -> the completion (no credential); any step missing, partial, failed, another org's or out of sequence -> refused, nothing written", async () => {
  for (const k of [0, 1, 2]) {
    const dir = tempDir();
    writeSteps(dir, k);
    const ok = await completeDry(k, dir);
    expect([k, ok.exit, ok.fetched]).toEqual([k, 0, 0]);
    const r = JSON.parse(ok.receipt!);
    expect(r).toMatchObject({ contract: "backlog-ops-receipt/v1", mode: "wave-complete-dry", sha: SHA, run: "950", scope: scopeOf(ORG[k]!), wave_org: SEQ[k], exitCode: 0 });
    expect(r.summary).toMatchObject({ kind: "wave_completion", sequence: waveSequenceId(SEQ), position: k, org_hash: SEQ[k], complete: true });
    expect(r.summary.steps.map((s: { kind: string; run: string }) => [s.kind, s.run])).toEqual(WAVE_COMPLETION_STEPS.map((s) => [s.kind, runsOf(k).get(s.kind)]));
    // Hashes and run ids only: never an org id.
    for (const o of [A, B, C]) expect(ok.receipt!).not.toContain(o);
  }
  // A per-org (per_org) receipt counts when it is one org, ok, and its slice is complete.
  {
    const dir = tempDir();
    const wrap = (kind: WaveCompletionKind, slice: Record<string, unknown>) => {
      const r = JSON.parse(stepReceipt(1, kind));
      return JSON.stringify({ ...r, summary: { kind: "wave", org_count: 1, ok_count: 1, per_org: [{ org_hash: SEQ[1], exit_code: 0, summary: slice }] } });
    };
    writeSteps(dir, 1, { drain: wrap("drain", completeSummary(1, "drain")) });
    expect((await completeDry(1, dir)).exit).toBe(0);
    const dir2 = tempDir();
    writeSteps(dir2, 1, { drain: wrap("drain", { ...completeSummary(1, "drain"), stopped: "max_objects" }) });
    expect(await acode(() => completeDry(1, dir2))).toBe("backlog_ops_completion_drain");
  }
  // Mixed chains (Pipeline 1d1881db475e): each step valid on its own, same org and commit, but its persisted edges name
  // another chain's run, or are missing. Refused `backlog_ops_completion_<kind>_chain`, nothing written.
  const other = (kind: WaveCompletionKind) => String(Number(runsOf(1).get(kind)) + 500); // a run of another chain
  const edgeCases: [string, WaveCompletionKind, Record<string, unknown>][] = [
    ["marker: another authority-dry", "marker", { authority_run: other("authority") }], ["marker: another FULL", "marker", { full_run: other("full") }],
    ["marker: another catch-up", "marker", { after_run: other("catchup") }], ["marker: another reshard", "marker", { reshard_run: other("reshard") }],
    ["marker: edges missing", "marker", { authority_run: undefined, full_run: undefined, after_run: undefined, reshard_run: undefined }],
    ["catch-up: another authority-dry", "catchup", { authority_run: other("authority") }], ["catch-up: another FULL", "catchup", { full_run: other("full") }],
    ["catch-up: not bound to the authority-dry", "catchup", { authority_run: undefined, full_run: undefined }],
    ["export: another FULL", "export", { bindings: { dry: "1", backfill: other("full") } }],
    ["drain: another export", "drain", { bindings: { dry: "1", backfill: "2", full: runsOf(1).get("full")!, export: other("export") } }],
    ["drain: another FULL", "drain", { bindings: { dry: "1", backfill: "2", export: runsOf(1).get("export")!, full: other("full") } }],
    ["drain without FULL: its BACKFILL not this FULL", "drain", { bindings: { dry: "1", backfill: other("full"), export: runsOf(1).get("export")! } }],
    ["bindings not an object", "drain", { bindings: ["x"] }],
    // The seal's recorded FULL is the selected FULL (d5 M1).
    ["seal: another FULL", "seal", { bindings: { dry: "1", full: other("full") } }], ["seal: no bindings", "seal", { bindings: undefined }],
    ["seal: no full key", "seal", { bindings: { dry: "1" } }],
    // Missing map or key: refused, never skipped (Pipeline 441d94638ee9).
    ["export: no bindings (a legacy plain receipt)", "export", { bindings: undefined }],
    ["drain: no bindings (a legacy plain receipt)", "drain", { bindings: undefined }],
    ["export: empty bindings", "export", { bindings: {} }], ["drain: empty bindings", "drain", { bindings: {} }],
    ["export: no backfill key", "export", { bindings: { dry: "1" } }],
    ["drain: no export key", "drain", { bindings: { dry: "1", backfill: "2", full: runsOf(1).get("full")! } }],
    ["drain: an export edge that is not a string", "drain", { bindings: { dry: "1", backfill: "2", full: runsOf(1).get("full")!, export: Number(runsOf(1).get("export")) } }],
  ];
  for (const [name, kind, over] of edgeCases) {
    const dir = tempDir();
    writeSteps(dir, 1, { [kind]: stepReceipt(1, kind, over) });
    expect([name, await acode(() => completeDry(1, dir))]).toEqual([name, `backlog_ops_completion_${kind}_chain`]);
    expect([name, existsSync(join(dir, "backlog-ops-out", "backlog-ops-receipt.json"))]).toEqual([name, false]);
  }
  // A drain WITHOUT a FULL binding (its BACKFILL is the FULL itself) passes when that BACKFILL is this chain's FULL.
  {
    const dir = tempDir();
    writeSteps(dir, 1, { drain: stepReceipt(1, "drain", { bindings: { dry: "1", backfill: runsOf(1).get("full")!, export: runsOf(1).get("export")! } }) });
    expect((await completeDry(1, dir)).exit).toBe(0);
  }
  // Every step's failure modes, for B (position 1).
  const cases: [string, WaveCompletionKind, string | null][] = [];
  for (const st of WAVE_COMPLETION_STEPS) {
    cases.push([`${st.kind} missing`, st.kind, null], [`${st.kind} failed`, st.kind, stepReceipt(1, st.kind, { exitCode: 1 })],
      [`${st.kind} another org's`, st.kind, stepReceipt(1, st.kind, { wave_org: SEQ[2], scope: scopeOf(C) })],
      [`${st.kind} partial`, st.kind, stepReceipt(1, st.kind, {}, { kind: "wave", org_count: 1, ok_count: 0 })]);
  }
  cases.push(["install incomplete", "install", stepReceipt(1, "install", {}, { complete: false })],
    ["seal two orgs", "seal", stepReceipt(1, "seal", {}, { org_count: 2, done_count: 2 })],
    ["FULL revisions section incomplete", "full", stepReceipt(1, "full", {}, { sections: { fences: "complete", ownership: "complete", revisions: "partial" } })],
    ["catch-up without sections", "catchup", stepReceipt(1, "catchup", {}, { sections: {} })],
    ["authority bound (not the unbound evidence)", "authority", stepReceipt(1, "authority", {}, { evidence: toReceiptShape({ status: "authority_evidence_corroborated", orgCount: 1, orgs: [{ orgHash: SEQ[1], refusals: [] }] }) })],
    ["authority over another org", "authority", stepReceipt(1, "authority", {}, { evidence: toReceiptShape({ status: "authority_evidence_unbound", orgCount: 1, orgs: [{ orgHash: SEQ[2], refusals: ["sql_unbound"] }] }) })],
    ["reshard not verified", "reshard", stepReceipt(1, "reshard", {}, { verify_passed: false })],
    ["verify with a missing revision", "verify", stepReceipt(1, "verify", {}, { per_org: [{ org_hash: SEQ[1], verify_passed: true, missing: 1, invalid: 0, failed: 0 }] })],
    ["verify not after the catch-up", "verify", stepReceipt(1, "verify", { after_run: "7" })],
    ["marker incomplete", "marker", stepReceipt(1, "marker", {}, { status: "marker_wave_incomplete", counts: { ready: 0, refused: 0, published: 0, adopted: 0, incomplete: 1, not_in_wave: 0 } })],
    ["export org incomplete", "export", stepReceipt(1, "export", {}, { orgs: { complete: 0, would_complete: 0, already_complete: 0, incomplete: 1 } })],
    ["drain stopped by its object budget (exit 0)", "drain", stepReceipt(1, "drain", {}, { stopped: "max_objects" })],
    ["drain with a hold failure", "drain", stepReceipt(1, "drain", {}, { hold_failures: 1 })],
    ["drain with a write failure", "drain", stepReceipt(1, "drain", {}, { write_failures: { storage: 2 } })],
    ["drain with an org lacking its authority", "drain", stepReceipt(1, "drain", {}, { orgs_without_authority: 1 })],
    ["FULL out of sequence (no predecessor)", "full", stepReceipt(1, "full", { predecessor_run: undefined })],
    ["drain out of sequence (no predecessor)", "drain", stepReceipt(1, "drain", { predecessor_run: undefined })]);
  for (const [name, kind, raw] of cases) {
    const dir = tempDir();
    writeSteps(dir, 1, { [kind]: raw });
    expect([name, await acode(() => completeDry(1, dir))]).toEqual([name, `backlog_ops_completion_${kind}`]);
    expect([name, existsSync(join(dir, "backlog-ops-out", "backlog-ops-receipt.json"))]).toEqual([name, false]);
  }
  // The scope must be exactly the wave org, before reading anything.
  for (const scope of [[A, B].join(","), C, D, ""]) {
    const dir = tempDir();
    writeSteps(dir, 1);
    expect([scope.length, await acode(() => completeDry(1, dir, scope))]).toEqual([scope.length, "backlog_ops_wave_scope_not_enabled"]);
  }
});

test("the credential step: org k's execute refuses BEFORE any credential unless its predecessor receipt is org k - 1's completion under this sequence", async () => {
  // A's real completion (written by wave-complete-dry above's path), then B's install binding it.
  const completionOf = async (k: number) => {
    const dir = tempDir();
    writeSteps(dir, k);
    const r = JSON.parse((await completeDry(k, dir)).receipt!);
    return JSON.stringify({ ...r, run: completionRun(k) });
  };
  const installRun = async (k: number, predecessor: string | null, scope = ORG[k]!) => {
    const dir = tempDir();
    if (predecessor !== null) {
      mkdirSync(join(dir, "backlog-ops-bound", "predecessor"), { recursive: true });
      writeFileSync(join(dir, "backlog-ops-bound", "predecessor", "backlog-ops-receipt.json"), predecessor);
    }
    const before = fetched, log = console.log;
    console.log = () => {};
    try {
      const c = await acode(() => backlogOpsRun({ ...runEnv(dir, scope), ...install(k), SUPABASE_MIGRATION_OWNER_URL: "postgresql://x" }, { fetcher, enabledOrgHashes: LISTS }));
      return { code: c, fetched: fetched - before };
    } finally { console.log = log; }
  };
  const doneA = await completionOf(0), doneB = await completionOf(1);
  // B with A's completion passes the predecessor check: the next refusal is its own bound hold-dry (not downloaded here).
  const b = await installRun(1, doneA);
  expect(b.code).toMatch(/^backlog_ops_bound_/u);
  expect(b.fetched).toBe(0);
  // C needs B's completion: A's (one position too early) is refused; B's passes.
  expect((await installRun(2, doneA)).code).toBe("backlog_ops_predecessor_incomplete");
  expect((await installRun(2, doneB)).code).toMatch(/^backlog_ops_bound_/u);
  const a = JSON.parse(doneA);
  for (const [name, raw] of [
    ["absent", null], ["partial", JSON.stringify({ ...a, summary: { ...a.summary, steps: a.summary.steps.slice(0, 9) } })],
    ["failed", JSON.stringify({ ...a, exitCode: 1 })], ["another org", JSON.stringify({ ...a, wave_org: SEQ[2], summary: { ...a.summary, org_hash: SEQ[2] } })],
    ["another sequence", JSON.stringify({ ...a, summary: { ...a.summary, sequence: waveSequenceId([SEQ[0]!, SEQ[2]!, SEQ[1]!]) } })],
    ["another run", JSON.stringify({ ...a, run: "1" })], ["not complete", JSON.stringify({ ...a, summary: { ...a.summary, complete: false } })],
  ] as const) {
    const r = await installRun(1, raw);
    expect([name, r.code, r.fetched]).toEqual([name, raw === null ? "backlog_ops_predecessor_missing" : "backlog_ops_predecessor_incomplete", 0]);
  }
  // The one-org scope is checked first: B's dispatch with A's (or two orgs') secret scope refuses before the predecessor.
  for (const scope of [A, [A, B].join(","), D]) expect((await installRun(1, doneA, scope)).code).toBe("backlog_ops_hold_scope_not_enabled");
  // A (position 0) needs none; the scope-check step (inputs + scope secret only) applies the same one-org rule.
  expect((await installRun(0, null)).code).toMatch(/^backlog_ops_bound_/u);
  expect(backlogOpsScopeCheck({ ...install(1), BACKLOG_OPS_ORGS: B }, LISTS)).toBe("checked");
  expect(code(() => backlogOpsScopeCheck({ ...install(1), BACKLOG_OPS_ORGS: A }, LISTS))).toBe("backlog_ops_hold_scope_not_enabled");
  expect(code(() => backlogOpsScopeCheck({ ...completeEnv(1), BACKLOG_OPS_ORGS: [A, B].join(",") }, LISTS))).toBe("backlog_ops_wave_scope_not_enabled");
});

test("producer: a wave org's export and drain executes persist their bindings; the same executes without wave_org, and every other mode, are unchanged", () => {
  const exp = { BACKLOG_OPS_MODE: "export-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "811", BACKLOG_OPS_BACKFILL_RUN: "812" };
  const drn = { BACKLOG_OPS_MODE: "drain-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "821", BACKLOG_OPS_BACKFILL_RUN: "822", BACKLOG_OPS_EXPORT_RUN: "823",
    BACKLOG_OPS_FULL_BACKFILL_RUN: "824" };
  const conf = (e: Record<string, string>, org: string | null) => backlogOpsConfirmation({ mode: e.BACKLOG_OPS_MODE as BacklogOpsMode, sha: SHA, dryRun: e.BACKLOG_OPS_DRY_RUN!,
    backfillRun: e.BACKLOG_OPS_BACKFILL_RUN ?? null, exportRun: e.BACKLOG_OPS_EXPORT_RUN ?? null, fullBackfillRun: e.BACKLOG_OPS_FULL_BACKFILL_RUN ?? null, waveOrg: org } as never);
  const receipt = (e: Record<string, string>, org: string | null) => backlogOpsReceipt(on({ ...e, ...(org ? { BACKLOG_OPS_WAVE_ORG: org } : {}), BACKLOG_OPS_CONFIRMATION: conf(e, org) }),
    "9", 0, "{}", scopeOf(A)) as unknown as Record<string, unknown>;
  expect(receipt(exp, H(A)).bindings).toEqual({ dry: "811", backfill: "812" });
  expect(receipt(drn, H(A)).bindings).toEqual({ dry: "821", backfill: "822", full: "824", export: "823" });
  const seal = { BACKLOG_OPS_MODE: "hold-seal-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "831", BACKLOG_OPS_FULL_BACKFILL_RUN: "832", BACKLOG_OPS_WAVE_ID: "h_" + "7".repeat(32) };
  const sealConf = (org: string | null) => backlogOpsConfirmation({ mode: "hold-seal-execute", sha: SHA, dryRun: "831", backfillRun: null, exportRun: null,
    fullBackfillRun: "832", waveId: "h_" + "7".repeat(32), waveOrg: org } as never);
  const home = backlogOpsHomeId({ bucket: "transcripts", region: "us-east-1" }, null); // a hold receipt names its store home
  expect((backlogOpsReceipt(on({ ...seal, BACKLOG_OPS_WAVE_ORG: H(A), BACKLOG_OPS_CONFIRMATION: sealConf(H(A)) }), "9", 0, "{}", scopeOf(A), "none", "none", home) as any).bindings)
    .toEqual({ dry: "831", full: "832" });
  expect("bindings" in receipt(exp, null)).toBe(false);
  expect("bindings" in receipt(drn, null)).toBe(false);
});

test("the whole three-org sequence, in order: A completes, then B (binding A), then C (binding B); each completion is the next org's only valid predecessor", async () => {
  const dones: string[] = [];
  for (const k of [0, 1, 2]) {
    if (k > 0) expect(code(() => checkPredecessor(dones[k - 1]!, SEQ, k, completionRun(k - 1)))).toBeNull();
    for (let j = 0; j < k - 1; j++) expect(code(() => checkPredecessor(dones[j]!, SEQ, k, completionRun(j)))).toBe("backlog_ops_predecessor_incomplete");
    const dir = tempDir();
    writeSteps(dir, k);
    const r = await completeDry(k, dir);
    expect(r.exit).toBe(0);
    dones.push(JSON.stringify({ ...JSON.parse(r.receipt!), run: completionRun(k) }));
  }
  // C's completion is the last: no position 3 exists, so it never serves as a predecessor.
  expect(code(() => checkPredecessor(dones[2]!, SEQ, 3, completionRun(2)))).toBe("backlog_ops_predecessor_incomplete");
});

// ---- untouched controls -------------------------------------------------------------------------------------------

test("untouched controls (real 062320 on PGlite): B's one-org install leaves A's released history and C's empty history byte-identical", async () => {
  const { authorityFixture } = await import("./privacy-authority-support.ts");
  const { holdRun } = await import("../hold-lifecycle.ts");
  const { pgHoldSession } = await import("../../../scripts/backlog-hold.ts");
  const f = await authorityFixture();
  cleanups.push(f.close);
  await f.seal();
  await f.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const slot of ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"])
    await f.db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [slot]);
  const session = pgHoldSession(f.db as never);
  // SYNTHETIC fan-out proof (production has none, so every install refuses before _install).
  const run = (org: string) => holdRun({ step: "install", orgs: [org], sha: SHA, dryRun: "801", approved: [{ orgHash: H(org), epochHash: null }],
    withSession: (fn) => fn(session), now: () => Date.now(), concurrency: 1, fanoutProof: async () => true,
    preflight: async () => ({ ok: true as const, counts: { acknowledged: 0, drained: 0, undrained: 0 } }) }); // SYNTHETIC pass
  // A already went through a hold and its release (its history exists); C never had one.
  expect((await run(A)).per_org[0]!.verdict).toBe("installed");
  const e = (await f.db.query<{ e: string }>("SELECT epoch::text e FROM sessions.ingest_org_admission_holds WHERE held_org=$1", [A])).rows[0]!.e;
  // Its release, through the tool's own verified rollback.
  const { epochHash } = await import("../erasure-window.ts");
  const rb = await holdRun({ step: "rollback", orgs: [A], sha: SHA, dryRun: "804", evidence: "d".repeat(64), approved: [{ orgHash: H(A), epochHash: epochHash(e) }],
    withSession: (fn) => fn(session), now: () => Date.now(), concurrency: 1 });
  expect(rb.per_org[0]!.verdict).toBe("rolled_back");
  const snap = async (org: string) => JSON.stringify({
    holds: (await f.db.query("SELECT * FROM sessions.ingest_org_admission_holds WHERE held_org=$1 ORDER BY epoch", [org])).rows,
    events: (await f.db.query("SELECT e.* FROM sessions.ingest_org_admission_hold_events e JOIN sessions.ingest_org_admission_holds h USING (epoch) WHERE h.held_org=$1 ORDER BY e.at, e.kind", [org])).rows,
    status: (await f.db.query("SELECT sessions.ingest_org_admission_hold_status($1) s", [org])).rows,
  });
  const before = { a: await snap(A), c: await snap(C) };
  expect(JSON.parse(before.a).holds.length).toBe(1);
  expect(JSON.parse(before.c).holds.length).toBe(0);
  expect((await run(B)).per_org[0]!.verdict).toBe("installed");
  expect(JSON.parse(await snap(B)).holds.length).toBe(1);
  expect({ a: await snap(A), c: await snap(C) }).toEqual(before);
});

test("untouched controls (marker publication): B's one-org marker execute publishes B's marker only; A's and C's holds stay sealed and their markers absent", async () => {
  const { markerRun } = await import("../marker-publication.ts");
  const { FakeHolds, NOW, ORGS: MORGS, ROOT, RUNS, SHA: MSHA, baseline, bound, evidenceReport, scopeIdOf, seedSweeper } = await import("./marker-support.ts");
  const { scratchStore } = await import("./support.ts");
  const { orgFenceAuthorityKey } = await import("../ledger-s3.ts");
  const { objectKey, readAll } = await import("../../shared/vendor.ts");
  const s = scratchStore(); cleanups.push(s.done);
  const store = s.store, holds = new FakeHolds();
  await seedSweeper(store, MORGS);
  for (const o of MORGS) holds.ready(o);
  const [a, b, c] = MORGS as unknown as [string, string, string];
  const marker = async (o: string) => { try { return new TextDecoder().decode(await readAll((await store.getObject(objectKey(orgFenceAuthorityKey(ROOT, o)))).body)); } catch { return null; } };
  const deps = (mode: "dry_run" | "execute", over = {}) => ({ mode, orgs: [b], sha: MSHA, scopeId: scopeIdOf([b]), runs: RUNS, sources: {} as never, baseline: baseline(MORGS),
    bound: bound({}, MORGS), store, keyRoot: ROOT, bucket: "transcripts", ledgerBucket: null, withSession: (fn: any) => fn(holds.session()), now: () => NOW,
    evidence: (async () => evidenceReport(MORGS)) as never, concurrency: 1, ...over });
  const dry = await markerRun(deps("dry_run") as never);
  expect(dry.per_org.map((p) => p.verdict)).toEqual(["ready"]);
  const w = { id: dry.wave_id!, orgs: dry.per_org.map((p) => ({ orgHash: p.org_hash, epochHash: p.epoch_hash! })) };
  const before = { a: [holds.live(a), await marker(a)], c: [holds.live(c), await marker(c)] };
  const e = await markerRun(deps("execute", { wave: w }) as never);
  expect(e.counts.published).toBe(1);
  expect(await marker(b)).not.toBeNull();
  expect({ a: [holds.live(a), await marker(a)], c: [holds.live(c), await marker(c)] }).toEqual(before);
  expect(before.a[1]).toBeNull();
  expect(before.c[1]).toBeNull();
  expect((before.a[0] as { state: string }).state).toBe("sealed");
});

// ---- the wave fence: every execute, every entry point (Pipeline a7c0b2c059d2) ------------------------------------

const EXECUTES = ["backfill-execute", "backfill-refresh-execute", "backfill-catchup-execute", "export-execute", "drain-execute", "authority-execute", "bridge-execute",
  "marker-execute", "hold-install-execute", "hold-seal-execute", "hold-rollback-execute"] as const;
/** A dispatch for each execute mode that passes the dispatch (an org at position 0, so no predecessor). */
function execEnv(mode: (typeof EXECUTES)[number], waveOrg: string | null): Record<string, string> {
  const W = "h_" + "7".repeat(32);
  const runs: Record<string, string> = { BACKLOG_OPS_DRY_RUN: "701" };
  if (["export-execute", "drain-execute", "authority-execute", "marker-execute"].includes(mode)) runs.BACKLOG_OPS_BACKFILL_RUN = "702";
  if (mode === "drain-execute") runs.BACKLOG_OPS_EXPORT_RUN = "703";
  if (["backfill-catchup-execute", "authority-execute", "bridge-execute", "marker-execute", "hold-seal-execute"].includes(mode)) runs.BACKLOG_OPS_FULL_BACKFILL_RUN = "704";
  if (mode === "authority-execute" || mode === "marker-execute") runs.BACKLOG_OPS_RESHARD_RUN = "705";
  if (mode === "marker-execute") runs.BACKLOG_OPS_AUTHORITY_RUN = "706";
  if (["marker-execute", "hold-seal-execute", "hold-rollback-execute"].includes(mode)) runs.BACKLOG_OPS_WAVE_ID = W;
  const d = { mode, sha: SHA, dryRun: "701", backfillRun: runs.BACKLOG_OPS_BACKFILL_RUN ?? null, exportRun: runs.BACKLOG_OPS_EXPORT_RUN ?? null,
    fullBackfillRun: runs.BACKLOG_OPS_FULL_BACKFILL_RUN ?? null, reshardRun: runs.BACKLOG_OPS_RESHARD_RUN ?? null, authorityRun: runs.BACKLOG_OPS_AUTHORITY_RUN ?? null,
    waveId: runs.BACKLOG_OPS_WAVE_ID ?? null, waveOrg };
  return { BACKLOG_OPS_MODE: mode, BACKLOG_OPS_SHA: SHA, ...runs, ...(waveOrg ? { BACKLOG_OPS_WAVE_ORG: waveOrg } : {}),
    BACKLOG_OPS_CONFIRMATION: backlogOpsConfirmation(d as never) };
}
const HELD_IN_CODE: Record<string, string> = { "authority-execute": "backlog_ops_authority_held", "bridge-execute": "backlog_ops_bridge_held" };
const isWave = (m: string) => m === "marker-execute" || m.startsWith("hold-");

test("the fence (pure): inert while both sequences are empty; with a sequence, unscoped or touching it other than as exactly wave_org refuses; outside-only passes; a malformed sequence fences all", () => {
  const off = { marker: [], hold: [] };
  for (const [s, w] of [[null, null], [[H(A)], null], [[H(A), H(B)], null], [[H(D)], null]] as const) expect(code(() => requireWaveFence(s as never, w, off, "x"))).toBeNull();
  expect(code(() => requireWaveFence([H(A)], H(A), LISTS, "x"))).toBeNull();
  expect(code(() => requireWaveFence([H(C)], H(C), LISTS, "x"))).toBeNull();
  expect(code(() => requireWaveFence([H(D)], null, LISTS, "x"))).toBeNull(); // wholly outside, no intent
  // An intent must be exactly the scope: a named wave org with a different, outside-only scope never passes, and an
  // intent while no sequence is active (or naming an org outside it) is refused too.
  for (const [name, s, w, l] of [["intent A, outside scope D", [H(D)], H(A), LISTS], ["intent A, scope D and E", [H(D), "h_" + "e".repeat(32)], H(A), LISTS],
    ["intent A, unscoped", null, H(A), LISTS], ["intent outside the sequence", [H(D)], H(D), LISTS], ["intent while the sequence is empty", [H(A)], H(A), off],
    ["intent while the sequence is empty, outside scope", [H(D)], H(A), off]] as const)
    expect([name, code(() => requireWaveFence(s as never, w, l as never, "x"))]).toEqual([name, "x"]);
  expect(code(() => requireWaveFence([H(D), "h_" + "e".repeat(32)], null, LISTS, "x"))).toBeNull();
  for (const [name, s, w] of [["unscoped", null, null], ["empty", [], null], ["no wave_org", [H(A)], null], ["other wave_org", [H(A)], H(B)],
    ["extra outside org", [H(A), H(D)], H(A)], ["two sequence orgs", [H(A), H(B)], H(A)], ["repeated", [H(A), H(A)], H(A)], ["all three", SEQ, H(A)]] as const)
    expect([name, code(() => requireWaveFence(s as never, w, LISTS, "x"))]).toEqual([name, "x"]);
  for (const bad of [{ marker: SEQ, hold: [] }, { marker: [H(A), H(B)], hold: [H(A), H(B)] }, { marker: SEQ, hold: [SEQ[1]!, SEQ[0]!, SEQ[2]!] }])
    expect(code(() => requireWaveFence([H(D)], null, bad, "x"))).toBe("x"); // fail closed
});

test("the fence, workflow entry (the scope-check step, inputs and the scope secret only): all eleven executes refuse a missing or mismatched scope; the matching singleton and outside-only scopes pass", () => {
  const check = (env: Record<string, string>, orgs: string, lists = LISTS) => code(() => backlogOpsScopeCheck({ ...env, BACKLOG_OPS_ORGS: orgs }, lists));
  for (const mode of EXECUTES) {
    const held = HELD_IN_CODE[mode];
    const refused = (c: string | null) => c !== null && c !== "checked";
    // Missing or mismatched: refused, before any credential (this step holds none).
    for (const [name, orgs, w] of [["unscoped", "", H(A)], ["singleton without wave_org", A, null], ["wave_org of another org", A, H(B)],
      ["extra outside org", [A, D].join(","), H(A)], ["two sequence orgs", [A, B].join(","), H(A)], ["unscoped, no wave_org", "", null]] as const)
      expect([mode, name, refused(check(execEnv(mode, w), orgs))]).toEqual([mode, name, true]);
    // The matching singleton (A at position 0) passes; outside-only passes for the non-wave modes.
    expect([mode, check(execEnv(mode, H(A)), A)]).toEqual([mode, held ?? null]);
    if (!isWave(mode)) expect([mode, "outside", check(execEnv(mode, null), D)]).toEqual([mode, "outside", held ?? null]);
    // A named intent with a different, outside-only scope: refused.
    expect([mode, "intent A, scope D", refused(check(execEnv(mode, H(A)), D))]).toEqual([mode, "intent A, scope D", true]);
    // A malformed sequence fences everything (or the dispatch holds it).
    expect([mode, refused(check(execEnv(mode, null), D, { marker: SEQ, hold: [] }))]).toEqual([mode, true]);
    // The shipped (empty) sequences: no fence (a non-wave execute behaves exactly as before; wave modes stay held).
    if (!isWave(mode)) expect([mode, "shipped", code(() => backlogOpsScopeCheck({ ...execEnv(mode, null), BACKLOG_OPS_ORGS: "" }))]).toEqual([mode, "shipped", held ?? null]);
  }
});

/** The gate's t, only where the mode takes it (a catch-up). */
const since = (mode: string): Record<string, string> => mode.startsWith("backfill-catchup-") ? { BACKLOG_OPS_REVISIONS_SINCE_MS: "1700000000000" } : {};
test("the fence, credential step: a non-wave execute touching the sequence refuses backlog_ops_wave_fence BEFORE any credential; the singleton reaches its bindings", async () => {
  for (const mode of ["backfill-execute", "export-execute", "drain-execute", "backfill-catchup-execute"] as const) {
    for (const [orgs, w] of [["", null], [A, null], [[A, D].join(","), H(A)]] as const) {
      const dir = tempDir(), before = fetched;
      const c = await acode(() => backlogOpsRun({ ...runEnv(dir, orgs), ...execEnv(mode, w), SUPABASE_MIGRATION_OWNER_URL: "postgresql://x",
        ...since(mode) }, { fetcher, enabledOrgHashes: LISTS }));
      // No wave_org: the fence. A wave_org with a wider scope: the one-org rule, which runs first.
      expect([mode, orgs.length, c, fetched - before]).toEqual([mode, orgs.length, w === null ? "backlog_ops_wave_fence" : "backlog_ops_wave_scope_not_enabled", 0]);
    }
    const dir = tempDir(), before = fetched;
    const c = await acode(() => backlogOpsRun({ ...runEnv(dir, A), ...execEnv(mode, H(A)), SUPABASE_MIGRATION_OWNER_URL: "postgresql://x",
      ...since(mode) }, { fetcher, enabledOrgHashes: LISTS }));
    expect([mode, c, fetched - before]).toEqual([mode, expect.stringMatching(/^backlog_ops_bound_/u), 0]); // past the fence, at its bound receipts
  }
});

test("the fence, direct CLI (the four tools and backlog-authority's two writers): the intended org comes only from --wave-org; missing, mismatched and unscoped refuse before anything; the singleton and outside orgs pass", async () => {
  const { parseBackfillArgs } = await import("../../../scripts/upload-fence-backfill.ts");
  const { parseExportArgs } = await import("../../../scripts/accepted-stage-export.ts");
  const { parseDrainArgs } = await import("../../../scripts/buffered-drain.ts");
  const { parseAuthorityArgs } = await import("../../../scripts/backlog-authority.ts");
  const KMS = "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000";
  const base = ["--execute", "--bucket", "transcripts", "--region", "us-east-1", "--kms-key-arn", KMS];
  const tools: [string, (argv: string[], l?: never) => unknown, string[]][] = [
    ["backfill", parseBackfillArgs as never, base], ["export", parseExportArgs as never, base], ["drain", parseDrainArgs as never, base],
    ["authority execute", parseAuthorityArgs as never, ["execute", "--bucket", "transcripts", "--region", "us-east-1", "--kms-key-arn", KMS]],
    ["bridge-release", parseAuthorityArgs as never, ["bridge-release", "--cutoff-ms", "1700000000000", "--full-run", "704"]],
  ];
  const run = (fn: (argv: string[], l?: never) => unknown, argv: string[], l: unknown = LISTS) => {
    try { fn(argv, l as never); return null; } catch (e) { return (e as { code?: string }).code ?? (e as Error).message; } };
  const orgsArg = (os: string[]) => os.flatMap((o) => ["--org", o]);
  for (const [name, fn, head] of tools) {
    const needsOrg = name === "authority execute" || name === "bridge-release"; // those two refuse an unscoped run in their own parser
    for (const [why, os, w] of [["unscoped", [], null], ["no --wave-org", [A], null], ["another org's --wave-org", [A], H(B)], ["extra outside org", [A, D], H(A)],
      ["two sequence orgs", [A, B], H(A)], ["malformed --wave-org", [A], "h_xyz"], ["a raw id as --wave-org", [A], A]] as const) {
      const c = run(fn, [...head, ...orgsArg([...os]), ...(w ? ["--wave-org", w] : [])]);
      expect([name, why, c === "wave_fence" || (needsOrg && os.length === 0 && c !== null)]).toEqual([name, why, true]);
    }
    expect([name, run(fn, [...head, ...orgsArg([A]), "--wave-org", H(A)])]).toEqual([name, null]); // the matching singleton
    expect([name, run(fn, [...head, ...orgsArg([C]), "--wave-org", H(C)])]).toEqual([name, null]);
    expect([name, run(fn, [...head, ...orgsArg([D])])]).toEqual([name, null]); // wholly outside, no intent: unaffected
    // A named intent with a different, outside-only actual scope: refused (Pipeline 0330e5d7fa1e), and an outside intent.
    expect([name, run(fn, [...head, ...orgsArg([D]), "--wave-org", H(A)])]).toEqual([name, "wave_fence"]);
    expect([name, run(fn, [...head, ...orgsArg([D]), "--wave-org", H(D)])]).toEqual([name, "wave_fence"]);
    // With the shipped (empty) sequences an intent is refused too (nothing it could match); none given: inert.
    expect([name, run(fn, [...head, ...orgsArg([A]), "--wave-org", H(A)], { marker: [], hold: [] })]).toEqual([name, "wave_fence"]);
    // The shipped sequences: inert (an unscoped tool run behaves exactly as before).
    if (!needsOrg) expect([name, run(fn, head, { marker: [], hold: [] })]).toEqual([name, null]);
  }
  // A dry run never takes --wave-org.
  expect(run(parseBackfillArgs as never, ["--dry-run", "--bucket", "transcripts", "--wave-org", H(A)])).toBe("--wave-org is only for --execute");
  expect(run(parseAuthorityArgs as never, ["reshard-verify", "--bucket", "transcripts", "--region", "us-east-1", "--org", A, "--wave-org", H(A)])).toBe("usage");
});

test("the fence, untouched controls at the hand-off: a singleton execute hands its tool exactly that one org and its --wave-org, never another org", () => {
  const scope = backlogOpsScope({ BACKLOG_OPS_ORGS: A }), t = { bucket: "transcripts", region: "us-east-1", kmsKeyArn: "arn:aws:kms:us-east-1:000000000000:key/x",
    dryRoleArn: "a", executeRoleArn: "b" };
  for (const mode of ["backfill-execute", "export-execute", "drain-execute", "hold-install-execute"] as const) {
    const d = on(execEnv(mode, H(A)));
    const args = backlogOpsToolArgs(d, t as never, scope, null, null).args;
    const orgs = args.flatMap((a, i) => a === "--org" ? [args[i + 1]] : []);
    expect([mode, orgs, args[args.indexOf("--wave-org") + 1]]).toEqual([mode, [A], H(A)]);
    for (const o of [B, C]) expect(args).not.toContain(o);
  }
});
