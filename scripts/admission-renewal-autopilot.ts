/**
 * Admission renewal autopilot: keeps buffered-ingest admission from lapsing again (it lapsed on 2026-12-05 because
 * the cutover set a fixed 30-day valid_until and nothing renewed it).
 *
 * One tick, run from a timer on an always-on host with a gh login of a pinned dispatcher:
 *   1. read back: dispatch ingest-admission-renewal.yml mode=readback on the current main head and read its receipt;
 *   2. decide (pure, `decideRenewal`): more than RENEW_BEFORE_MS left -> noop; less -> renew; drift (mixed or
 *      expired roster, identity drift, ...) -> alert and stop, because an expired roster needs the reviewed
 *      RECOVER-ADMISSION path, never an unattended one;
 *   3. renew: dispatch plan, check the plan against the read-back (pure, `checkRenewalPlan`), then dispatch renew
 *      with the exact RENEW-ADMISSION phrase and confirm with a second read-back. Any failed check stops before
 *      renew. The workflow's own gates (exact main, green CI, pinned dispatcher, plan age, roster digest, ...) still
 *      apply to every dispatch; the autopilot only removes the human from typing the phrase.
 *
 * Alerts go to Agent Relay through `agent-relay-probe send` (AUTOPILOT_ALERT_TO, comma-separated names). Each tick
 * writes a heartbeat to AUTOPILOT_STATE_DIR/state.json; a tick that cannot read back for more than
 * READBACK_STALE_MS alerts. The timer cannot detect its own death: that needs an external watcher (follow-up).
 */
import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync, renameSync, mkdtempSync, rmSync, readdirSync, statSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { SCHEMA_RELEASE as S } from "../src/hoopdb/schema-release-contract.ts";
import {
  admissionRenewalConfirmation,
  admissionRenewalIsRecovery,
  type AdmissionRenewalPlan,
} from "../src/hoopdb/ingest-admission-renewal-operator.ts";
import {
  ADMISSION_RENEWAL_HORIZON_MS,
  ADMISSION_RENEWAL_PLAN_ARTIFACT,
  ADMISSION_RENEWAL_WORKFLOW,
} from "../src/hoopdb/admission-renewal-contract.ts";

const DAY = 24 * 60 * 60 * 1000;
/** Renew once less than this is left: with a 30-day horizon that is a renewal about every 16 days. */
export const RENEW_BEFORE_MS = 14 * DAY;
/** Below this, every tick also alerts (renewal is overdue and has not succeeded). */
export const URGENT_BEFORE_MS = 7 * DAY;
/** A plan is checked against a read-back taken in the same tick; its capture must be this fresh. */
export const PLAN_FRESH_MS = 2 * 60 * 60 * 1000;
/** No successful read-back for this long alerts (main CI red for days, gh login gone, workflow broken). */
export const READBACK_STALE_MS = 2 * DAY;
export const RECEIPT_ARTIFACT = "ingest-admission-renewal";
/** Watchdog (a separate unit, outside the tick): no good read-back for this long, or no tick at all, alerts. */
export const WATCHDOG_READBACK_MS = 2 * DAY;
export const WATCHDOG_TICK_MS = 12 * 60 * 60 * 1000;

/** The fields of the workflow's sanitized receipt the autopilot reads. */
export interface RenewalReceipt {
  status: string;
  mode: string;
  sha: string;
  policyValidUntilBefore: string | null;
  policyValidUntilAfter: string | null;
  admissionRows: number;
  admissionMinValidUntil: string | null;
  admissionMaxValidUntil: string | null;
  orgsSha256: string;
  drift: string | null;
  committed: boolean | null;
}

export type Decision =
  | { action: "noop"; remainingMs: number; expiresAt: string }
  | { action: "renew"; remainingMs: number; expiresAt: string; urgent: boolean }
  | { action: "alert"; reason: string };

const ms = (v: string | null | undefined) => (typeof v === "string" ? Date.parse(v) : Number.NaN);

/** Pure: what to do with one read-back receipt at `now`. */
export function decideRenewal(r: RenewalReceipt, now: number): Decision {
  if (r.status !== "ADMISSION_RENEWAL_READBACK" || r.mode !== "readback") return { action: "alert", reason: "readback_receipt_unexpected" };
  if (r.drift !== null) return { action: "alert", reason: `readback_drift:${r.drift}` };
  const policy = ms(r.policyValidUntilBefore ?? r.policyValidUntilAfter);
  const min = ms(r.admissionMinValidUntil), max = ms(r.admissionMaxValidUntil);
  if (!(r.admissionRows > 0) || !Number.isFinite(policy) || !Number.isFinite(min) || !Number.isFinite(max))
    return { action: "alert", reason: "readback_incomplete" };
  if (min !== max || min !== policy) return { action: "alert", reason: "readback_mixed_expiry" };
  const remainingMs = min - now;
  const expiresAt = new Date(min).toISOString();
  if (remainingMs <= 0) return { action: "alert", reason: "admission_expired_needs_recover" };
  if (remainingMs > RENEW_BEFORE_MS) return { action: "noop", remainingMs, expiresAt };
  return { action: "renew", remainingMs, expiresAt, urgent: remainingMs < URGENT_BEFORE_MS };
}

/** Pure: every reason the plan must not be renewed (empty = renew). */
export function checkRenewalPlan(plan: AdmissionRenewalPlan, before: RenewalReceipt, sha: string, planRun: string, now: number): string[] {
  const bad: string[] = [];
  if (plan.sha !== sha) bad.push("plan_sha");
  if (plan.planRun !== planRun) bad.push("plan_run");
  if (plan.oldValidUntil !== before.admissionMinValidUntil) bad.push("plan_old_expiry");
  if (plan.admissionCount !== before.admissionRows) bad.push("plan_rows");
  if (plan.orgsSha256 !== before.orgsSha256) bad.push("plan_orgs");
  const captured = ms(plan.capturedAt), renewTo = ms(plan.renewTo), old = ms(plan.oldValidUntil);
  if (!Number.isFinite(captured) || captured > now || now - captured > PLAN_FRESH_MS) bad.push("plan_stale");
  if (!Number.isFinite(renewTo) || renewTo !== captured + ADMISSION_RENEWAL_HORIZON_MS) bad.push("plan_horizon");
  if (!Number.isFinite(old) || !(renewTo > old)) bad.push("plan_not_extending");
  // The autopilot renews only an unexpired roster; a recovery plan is a reviewed human-path operation.
  if (admissionRenewalIsRecovery(plan)) bad.push("plan_is_recovery");
  return bad;
}

/** Everything with a side effect, injectable for tests. */
export interface AutopilotDeps {
  now(): number;
  mainHead(): Promise<string>;
  /** Dispatch the renewal workflow and wait for it; returns the run id and its conclusion. */
  dispatch(inputs: Record<string, string>): Promise<{ runId: string; conclusion: string }>;
  /** Read one JSON file out of a named artifact of a run. */
  artifactJson(runId: string, artifact: string): Promise<unknown>;
  alert(text: string): Promise<void>;
  loadState(): AutopilotState;
  saveState(s: AutopilotState): void;
  log(line: string): void;
}

export interface AutopilotState {
  lastTickAt?: string;
  lastReadbackAt?: string;
  lastExpiry?: string;
  lastRenewedAt?: string;
  lastOutcome?: string;
}

export type TickOutcome =
  | "noop" | "renewed" | "alerted" | "readback_failed" | "plan_failed" | "plan_rejected" | "renew_failed" | "verify_failed";

/** A run that is parked for an environment approval or passed its deadline: reported at once, in every phase. */
export const isStuck = (conclusion: string) => conclusion === "waiting_for_approval" || conclusion === "deadline_exceeded";

type Readback = { ok: true; runId: string; receipt: RenewalReceipt } | { ok: false; runId: string; conclusion: string };

async function readback(d: AutopilotDeps, sha: string): Promise<Readback> {
  const run = await d.dispatch({ mode: "readback", sha });
  if (run.conclusion !== "success") return { ok: false, runId: run.runId, conclusion: run.conclusion };
  const receipt = (await d.artifactJson(run.runId, RECEIPT_ARTIFACT)) as RenewalReceipt;
  // The receipt must be this dispatch's own read-back at this SHA, never another run's.
  if (receipt?.status !== "ADMISSION_RENEWAL_READBACK" || receipt.mode !== "readback" || receipt.sha !== sha)
    return { ok: false, runId: run.runId, conclusion: "receipt_unbound" };
  return { ok: true, runId: run.runId, receipt };
}

/** One tick. Never throws for an expected refusal; returns what happened and records it in the state. */
export async function autopilotTick(d: AutopilotDeps, project: string = S.project): Promise<TickOutcome> {
  const state = d.loadState();
  const at = () => new Date(d.now()).toISOString();
  const finish = (outcome: TickOutcome, extra: Partial<AutopilotState> = {}) => {
    d.saveState({ ...state, ...extra, lastTickAt: at(), lastOutcome: outcome });
    d.log(`admission_renewal_autopilot ${outcome}`);
    return outcome;
  };
  // Alert delivery is best effort and independent of the guarded renewal: a failed send is logged, never fatal.
  const say = async (text: string) => {
    try { await d.alert(text); } catch (error) { d.log(`admission_renewal_autopilot alert_failed ${error instanceof Error ? error.message : String(error)}`); }
  };
  const sha = await d.mainHead();
  const before = await readback(d, sha);
  if (!before.ok) {
    const last = ms(state.lastReadbackAt);
    if (isStuck(before.conclusion))
      await say(`Admission renewal autopilot: read-back run ${before.runId} is ${before.conclusion}; nothing bypassed. Check the renewal workflow.`);
    else if (!Number.isFinite(last) || d.now() - last > READBACK_STALE_MS)
      await say(`Admission renewal autopilot: no successful read-back since ${state.lastReadbackAt ?? "never"} ` +
        `(main ${sha.slice(0, 12)}, run ${before.runId}: ${before.conclusion}). Check main CI, the gh login and the renewal workflow.`);
    return finish("readback_failed");
  }
  const decision = decideRenewal(before.receipt, d.now());
  if (decision.action === "alert") {
    // A refused read-back is not a validated one: the heartbeat keeps its last validated time.
    await say(`Admission renewal autopilot STOPPED: ${decision.reason} (read-back run ${before.runId}). ` +
      `No renewal attempted; an expired or drifted roster needs the reviewed path.`);
    return finish("alerted");
  }
  const seen = { lastReadbackAt: at(), lastExpiry: before.receipt.admissionMinValidUntil ?? undefined };
  if (decision.action === "noop") return finish("noop", seen);
  if (decision.urgent)
    await say(`Admission renewal autopilot: admission expires ${decision.expiresAt} (under 7 days); renewing now.`);
  const plan = await d.dispatch({ mode: "plan", sha });
  if (plan.conclusion !== "success") {
    await say(`Admission renewal autopilot: plan run ${plan.runId} concluded ${plan.conclusion}; not renewing. Expires ${decision.expiresAt}.`);
    return finish("plan_failed", seen);
  }
  const p = (await d.artifactJson(plan.runId, ADMISSION_RENEWAL_PLAN_ARTIFACT)) as AdmissionRenewalPlan;
  const bad = checkRenewalPlan(p, before.receipt, sha, plan.runId, d.now());
  if (bad.length) {
    await say(`Admission renewal autopilot: plan run ${plan.runId} rejected (${bad.join(", ")}); not renewing. Expires ${decision.expiresAt}.`);
    return finish("plan_rejected", seen);
  }
  const confirmation = admissionRenewalConfirmation("renew", project, p);
  const renew = await d.dispatch({ mode: "renew", sha, plan_run: plan.runId, confirmation });
  if (renew.conclusion !== "success") {
    await say(`Admission renewal autopilot: renew run ${renew.runId} concluded ${renew.conclusion} (plan ${plan.runId}). Expires ${decision.expiresAt}.`);
    return finish("renew_failed", seen);
  }
  // The gate reads back only at the live main head; main may have moved while plan and renew ran. readback() binds
  // the receipt to that head and to its own run; here it must also show the planned roster (digest and rows) renewed.
  const after = await readback(d, await d.mainHead());
  const r = after.ok ? after.receipt : undefined;
  if (!r || r.drift !== null || r.orgsSha256 !== p.orgsSha256 || r.admissionRows !== p.admissionCount ||
      r.admissionMinValidUntil !== p.renewTo || r.admissionMaxValidUntil !== p.renewTo ||
      (r.policyValidUntilAfter ?? r.policyValidUntilBefore) !== p.renewTo) {
    await say(`Admission renewal autopilot: renew run ${renew.runId} succeeded but the read-back ${after.runId}${after.ok ? "" : ` (${after.conclusion})`} ` +
      `does not show ${p.admissionCount} rows at ${p.renewTo}. Investigate.`);
    return finish("verify_failed", seen);
  }
  await say(`Admission renewal autopilot: renewed ${p.admissionCount} admissions from ${p.oldValidUntil} to ${p.renewTo} ` +
    `(plan ${plan.runId}, renew ${renew.runId}, read-back ${after.runId}).`);
  return finish("renewed", { lastReadbackAt: at(), lastExpiry: p.renewTo, lastRenewedAt: at() });
}

/** Pure: the watchdog's verdict on the tick's heartbeat (null = healthy). Runs outside the tick. */
export function watchdogVerdict(s: AutopilotState, now: number): string | null {
  const tick = ms(s.lastTickAt), good = ms(s.lastReadbackAt);
  if (!Number.isFinite(tick)) return "autopilot has never completed a tick";
  if (now - tick > WATCHDOG_TICK_MS) return `no autopilot tick since ${s.lastTickAt}`;
  if (!Number.isFinite(good) || now - good > WATCHDOG_READBACK_MS) return `no successful read-back since ${s.lastReadbackAt ?? "never"}`;
  return null;
}

// ---- Real dependencies: gh CLI, agent-relay-probe, a state file. ----

/** Every child call is bounded: a hung gh or relay send is killed and fails like any other error. */
export const CHILD_TIMEOUT_MS = 60_000;
export type Exec = (argv: string[], timeoutMs?: number) => string;
export const boundedExec: Exec = (argv, timeoutMs = CHILD_TIMEOUT_MS) => {
  const p = spawnSync(argv[0]!, argv.slice(1), { encoding: "utf8", timeout: Math.max(1, Math.min(CHILD_TIMEOUT_MS, timeoutMs)), killSignal: "SIGKILL", maxBuffer: 64 * 1024 * 1024 });
  if (p.error || p.status !== 0)
    throw new Error(`${argv[0]} ${argv[1] ?? ""} failed: ${p.error?.message ?? `exit ${p.status}: ${p.stderr?.slice(0, 400)}`}`);
  return p.stdout;
};
/** One dispatched run may take at most this long (the workflow's jobs time out well before). */
const RUN_DEADLINE_MS = 60 * 60 * 1000;
const sleep = (n: number) => new Promise((r) => setTimeout(r, n));
const WORKFLOW_FILE = ADMISSION_RENEWAL_WORKFLOW.split("/").pop()!;

export function realDeps(env: Record<string, string | undefined> = process.env, run: Exec = boundedExec,
  pause: (ms: number) => Promise<void> = sleep, clock: () => number = Date.now): AutopilotDeps {
  const repo = S.repository;
  const stateDir = env.AUTOPILOT_STATE_DIR ?? join(env.HOME ?? ".", ".local/state/admission-renewal-autopilot");
  const stateFile = join(stateDir, "state.json");
  const probe = env.AUTOPILOT_RELAY_PROBE ?? "agent-relay-probe";
  const socket = env.AUTOPILOT_RELAY_SOCKET;
  const to = (env.AUTOPILOT_ALERT_TO ?? "").split(",").map((s) => s.trim()).filter(Boolean);
  if (!to.length || to.some((n) => !/^[A-Za-z0-9][A-Za-z0-9._@-]{0,255}$/u.test(n)))
    throw new Error("AUTOPILOT_ALERT_TO must list at least one valid relay name");
  return {
    now: () => Date.now(),
    mainHead: async () => JSON.parse(run(["gh", "api", `repos/${repo}/git/ref/heads/main`])).object.sha,
    dispatch: async (inputs) => {
      // Bind the run to this dispatch: gh prints the created run's URL; never search runs by SHA or time.
      const out = run(["gh", "workflow", "run", WORKFLOW_FILE, "-R", repo, "--ref", "main",
        ...Object.entries(inputs).flatMap(([k, v]) => ["-f", `${k}=${v}`])]);
      const runId = out.match(new RegExp(`/${repo}/actions/runs/([0-9]+)`))?.[1];
      if (!runId) throw new Error("dispatch did not report its run id");
      const deadline = clock() + RUN_DEADLINE_MS;
      for (;;) {
        // The budget is checked before each poll, caps the poll's own timeout and the sleep, and is checked again
        // before a result is accepted: a run that completes after its deadline is deadline_exceeded, never success.
        const left = deadline - clock();
        if (left <= 0) return { runId, conclusion: "deadline_exceeded" };
        let r: { status?: string; conclusion?: string } | null = null;
        try { r = JSON.parse(run(["gh", "api", `repos/${repo}/actions/runs/${runId}`], left)); } catch { /* a failed or hung poll: poll again */ }
        if (clock() > deadline) return { runId, conclusion: "deadline_exceeded" };
        if (r?.status === "completed") return { runId, conclusion: String(r.conclusion) };
        // A protected environment that gains required reviewers parks the run; report it, never bypass it.
        if (r?.status === "waiting") return { runId, conclusion: "waiting_for_approval" };
        await pause(Math.min(15000, Math.max(0, deadline - clock())));
      }
    },
    artifactJson: async (runId, artifact) => {
      const dir = mkdtempSync(join(env.TMPDIR ?? tmpdir(), "renewal-autopilot-"));
      try {
        run(["gh", "run", "download", runId, "-R", repo, "-n", artifact, "-D", dir]);
        const files: string[] = [];
        const walk = (p: string) => { for (const f of readdirSync(p)) { const q = join(p, f); statSync(q).isDirectory() ? walk(q) : files.push(q); } };
        walk(dir);
        const json = files.filter((f) => f.endsWith(".json"));
        if (json.length !== 1) throw new Error(`artifact ${artifact} of run ${runId} holds ${json.length} json files`);
        return JSON.parse(readFileSync(json[0]!, "utf8"));
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    },
    alert: async (text) => {
      console.log(`alert: ${text}`);
      // Each recipient independently; report every failure after trying all of them.
      const failed: string[] = [];
      for (const name of to) {
        try { run([probe, "send", ...(socket ? ["--socket", socket] : []), "--to", name, "--body", text]); }
        catch (error) { failed.push(`${name}: ${error instanceof Error ? error.message : String(error)}`); }
      }
      if (failed.length) throw new Error(`alert not delivered to ${failed.join("; ")}`);
    },
    loadState: () => { try { return JSON.parse(readFileSync(stateFile, "utf8")); } catch { return {}; } },
    saveState: (s) => {
      mkdirSync(stateDir, { recursive: true });
      writeFileSync(stateFile + ".tmp", JSON.stringify(s, null, 2) + "\n");
      renameSync(stateFile + ".tmp", stateFile);
    },
    log: (line) => console.log(line),
  };
}

if (import.meta.main) {
  const d = realDeps();
  const mode = process.argv[2] ?? "tick";
  if (mode === "--test-alert") {
    // Install-time proof that the service identity can deliver to every recipient.
    d.alert("Admission renewal autopilot: test alert from the installed service (no action needed).")
      .then(() => console.log("test alert delivered to every recipient"))
      .catch((e) => { console.error(String(e)); process.exitCode = 1; });
  } else if (mode === "--watchdog") {
    const verdict = watchdogVerdict(d.loadState(), d.now());
    if (verdict === null) console.log("admission_renewal_autopilot watchdog ok");
    else d.alert(`Admission renewal autopilot WATCHDOG: ${verdict}. The renewal timer may be dead; check the service on its host.`)
      .catch((e) => console.error(String(e))).finally(() => { process.exitCode = 1; });
  } else {
    autopilotTick(d).then((o) => { if (o !== "noop" && o !== "renewed") process.exitCode = 1; }).catch(async (error) => {
      const msg = error instanceof Error ? error.message : String(error);
      console.error(`admission_renewal_autopilot crashed: ${msg}`);
      await d.alert(`Admission renewal autopilot crashed: ${msg.slice(0, 300)}`).catch(() => {});
      process.exitCode = 1;
    });
  }
}
