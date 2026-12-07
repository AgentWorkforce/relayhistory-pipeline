import { expect, test } from "bun:test";
import {
  autopilotTick,
  checkRenewalPlan,
  decideRenewal,
  READBACK_STALE_MS,
  WATCHDOG_READBACK_MS,
  WATCHDOG_TICK_MS,
  watchdogVerdict,
  RECEIPT_ARTIFACT,
  type AutopilotDeps,
  type AutopilotState,
  type RenewalReceipt,
} from "../../../scripts/admission-renewal-autopilot.ts";
import { admissionRenewalConfirmation, type AdmissionRenewalPlan } from "../ingest-admission-renewal-operator.ts";
import { ADMISSION_RENEWAL_HORIZON_MS, ADMISSION_RENEWAL_PLAN_ARTIFACT } from "../admission-renewal-contract.ts";

const DAY = 86_400_000;
const NOW = Date.parse("2027-01-01T00:00:00.000Z");
const SHA = "a".repeat(40);
const iso = (t: number) => new Date(t).toISOString();

const receipt = (expiry: number | string | null, over: Partial<RenewalReceipt> = {}): RenewalReceipt => {
  const v = typeof expiry === "number" ? iso(expiry) : expiry;
  return {
    status: "ADMISSION_RENEWAL_READBACK", mode: "readback", sha: SHA,
    policyValidUntilBefore: v, policyValidUntilAfter: v, admissionRows: 3,
    admissionMinValidUntil: v, admissionMaxValidUntil: v, orgsSha256: "d".repeat(64), drift: null, committed: false, ...over,
  };
};
const planFor = (r: RenewalReceipt, planRun: string, capturedAt = NOW - 60_000): AdmissionRenewalPlan => ({
  capturedAt: iso(capturedAt), oldValidUntil: r.admissionMinValidUntil!, renewTo: iso(capturedAt + ADMISSION_RENEWAL_HORIZON_MS),
  admissionCount: r.admissionRows, orgsSha256: r.orgsSha256, descriptorSha256: "e".repeat(64), generation: "f".repeat(64),
  ledgerTail: "upstream:20261105062010_x.sql", stepCount: 10, ledgerPrefixDigest: "1".repeat(64), sha: SHA, planRun,
});

test("decide: more than 14 days left is a noop; less renews; under 7 days is urgent", () => {
  expect(decideRenewal(receipt(NOW + 20 * DAY), NOW).action).toBe("noop");
  expect(decideRenewal(receipt(NOW + 14 * DAY + 1), NOW).action).toBe("noop");
  expect(decideRenewal(receipt(NOW + 14 * DAY), NOW)).toMatchObject({ action: "renew", urgent: false });
  expect(decideRenewal(receipt(NOW + 6 * DAY), NOW)).toMatchObject({ action: "renew", urgent: true });
});

test("decide: expired, mixed, drifted, incomplete or unexpected receipts alert and never renew", () => {
  expect(decideRenewal(receipt(NOW), NOW)).toEqual({ action: "alert", reason: "admission_expired_needs_recover" });
  expect(decideRenewal(receipt(NOW - DAY), NOW).action).toBe("alert");
  expect(decideRenewal(receipt(NOW + DAY, { admissionMaxValidUntil: iso(NOW + 2 * DAY) }), NOW))
    .toEqual({ action: "alert", reason: "readback_mixed_expiry" });
  expect(decideRenewal(receipt(NOW + DAY, { policyValidUntilBefore: iso(NOW + 2 * DAY), policyValidUntilAfter: iso(NOW + 2 * DAY) }), NOW))
    .toEqual({ action: "alert", reason: "readback_mixed_expiry" });
  expect(decideRenewal(receipt(NOW + DAY, { drift: "admission_renewal_expired" }), NOW))
    .toEqual({ action: "alert", reason: "readback_drift:admission_renewal_expired" });
  expect(decideRenewal(receipt(null), NOW)).toEqual({ action: "alert", reason: "readback_incomplete" });
  expect(decideRenewal(receipt(NOW + DAY, { admissionRows: 0 }), NOW)).toEqual({ action: "alert", reason: "readback_incomplete" });
  expect(decideRenewal(receipt(NOW + DAY, { status: "ADMISSION_RENEWED" }), NOW)).toEqual({ action: "alert", reason: "readback_receipt_unexpected" });
});

test("plan check: a fresh, matching, extending, non-recovery plan passes; each mismatch is named", () => {
  const r = receipt(NOW + 10 * DAY);
  const ok = planFor(r, "7");
  expect(checkRenewalPlan(ok, r, SHA, "7", NOW)).toEqual([]);
  expect(checkRenewalPlan({ ...ok, sha: "b".repeat(40) }, r, SHA, "7", NOW)).toEqual(["plan_sha"]);
  expect(checkRenewalPlan(ok, r, SHA, "8", NOW)).toEqual(["plan_run"]);
  expect(checkRenewalPlan({ ...ok, admissionCount: 4 }, r, SHA, "7", NOW)).toEqual(["plan_rows"]);
  expect(checkRenewalPlan({ ...ok, orgsSha256: "0".repeat(64) }, r, SHA, "7", NOW)).toEqual(["plan_orgs"]);
  expect(checkRenewalPlan({ ...ok, renewTo: iso(Date.parse(ok.renewTo) + 1) }, r, SHA, "7", NOW)).toEqual(["plan_horizon"]);
  expect(checkRenewalPlan(planFor(r, "7", NOW - 3 * 3600_000), r, SHA, "7", NOW)).toContain("plan_stale");
  expect(checkRenewalPlan(planFor(r, "7", NOW + 60_000), r, SHA, "7", NOW)).toContain("plan_stale");
  expect(checkRenewalPlan({ ...ok, oldValidUntil: iso(NOW + 11 * DAY) }, r, SHA, "7", NOW)).toContain("plan_old_expiry");
});

test("plan check: a recovery plan (captured at or after expiry) is never renewed unattended", () => {
  const r = receipt(NOW - 60_000);
  expect(checkRenewalPlan(planFor(r, "7"), r, SHA, "7", NOW)).toContain("plan_is_recovery");
});

/** A scripted fake of GitHub + the database: readback/plan/renew behave like the workflow. */
function fake(opts: { expiry: number; rows?: number; failMode?: string; planOver?: Partial<AdmissionRenewalPlan>; renewSkip?: boolean;
  state?: AutopilotState; readbackOver?: (n: number) => Partial<RenewalReceipt>; alertThrows?: boolean }) {
  let expiry = opts.expiry;
  let runSeq = 100;
  const runs = new Map<string, unknown>();
  const dispatched: Record<string, string>[] = [];
  const alerts: string[] = [];
  let state: AutopilotState = opts.state ?? {};
  let lastPlan: AdmissionRenewalPlan | null = null;
  let readbacks = 0;
  const d: AutopilotDeps = {
    now: () => NOW,
    mainHead: async () => SHA,
    dispatch: async (inputs) => {
      dispatched.push(inputs);
      const runId = String(++runSeq);
      if (inputs.mode === opts.failMode) return { runId, conclusion: "failure" };
      if (inputs.mode === "readback") {
        readbacks++;
        runs.set(runId, receipt(expiry, { admissionRows: opts.rows ?? 3, ...(opts.readbackOver?.(readbacks) ?? {}) }));
      }
      if (inputs.mode === "plan") {
        lastPlan = { ...planFor(receipt(expiry, { admissionRows: opts.rows ?? 3 }), runId), ...opts.planOver };
        runs.set(runId, lastPlan);
      }
      if (inputs.mode === "renew") {
        if (inputs.confirmation !== admissionRenewalConfirmation("renew", "proj", lastPlan)) return { runId, conclusion: "failure" };
        if (!opts.renewSkip) expiry = Date.parse(lastPlan!.renewTo);
      }
      return { runId, conclusion: "success" };
    },
    artifactJson: async (runId, artifact) => {
      const v = runs.get(runId);
      const isPlan = (v as AdmissionRenewalPlan).planRun !== undefined;
      if ((artifact === ADMISSION_RENEWAL_PLAN_ARTIFACT) !== isPlan || (artifact === RECEIPT_ARTIFACT) === isPlan) throw new Error("wrong artifact");
      return v;
    },
    alert: async (t) => { alerts.push(t); if (opts.alertThrows) throw new Error("relay down"); },
    loadState: () => state,
    saveState: (s) => { state = s; },
    log: () => {},
  };
  return { d, dispatched, alerts, state: () => state, expiry: () => expiry };
}

test("tick: plenty of time left reads back only and records the heartbeat", async () => {
  const f = fake({ expiry: NOW + 20 * DAY });
  expect(await autopilotTick(f.d, "proj")).toBe("noop");
  expect(f.dispatched.map((x) => x.mode)).toEqual(["readback"]);
  expect(f.alerts).toEqual([]);
  expect(f.state()).toMatchObject({ lastOutcome: "noop", lastTickAt: iso(NOW), lastReadbackAt: iso(NOW), lastExpiry: iso(NOW + 20 * DAY) });
});

test("tick: inside 14 days it plans, renews with the exact phrase, verifies and reports", async () => {
  const f = fake({ expiry: NOW + 10 * DAY });
  expect(await autopilotTick(f.d, "proj")).toBe("renewed");
  expect(f.dispatched.map((x) => x.mode)).toEqual(["readback", "plan", "renew", "readback"]);
  expect(f.dispatched[2]!.confirmation!.startsWith(`RENEW-ADMISSION proj ${SHA} GENERATION `)).toBe(true);
  expect(f.dispatched[2]!.plan_run).toBe("102");
  expect(f.expiry()).toBe(NOW - 60_000 + ADMISSION_RENEWAL_HORIZON_MS);
  expect(f.alerts).toHaveLength(1);
  expect(f.alerts[0]).toContain("renewed 3 admissions");
  expect(f.state()).toMatchObject({ lastOutcome: "renewed", lastRenewedAt: iso(NOW) });
});

test("tick: an expired roster alerts and dispatches nothing but the read-back", async () => {
  const f = fake({ expiry: NOW - DAY });
  expect(await autopilotTick(f.d, "proj")).toBe("alerted");
  expect(f.dispatched.map((x) => x.mode)).toEqual(["readback"]);
  expect(f.alerts[0]).toContain("admission_expired_needs_recover");
});

test("tick: a rejected plan never renews", async () => {
  const f = fake({ expiry: NOW + 10 * DAY, planOver: { orgsSha256: "0".repeat(64) } });
  expect(await autopilotTick(f.d, "proj")).toBe("plan_rejected");
  expect(f.dispatched.map((x) => x.mode)).toEqual(["readback", "plan"]);
  expect(f.alerts[0]).toContain("plan_orgs");
});

test("tick: failed plan or renew runs alert and stop", async () => {
  const p = fake({ expiry: NOW + 10 * DAY, failMode: "plan" });
  expect(await autopilotTick(p.d, "proj")).toBe("plan_failed");
  expect(p.dispatched.map((x) => x.mode)).toEqual(["readback", "plan"]);
  const r = fake({ expiry: NOW + 10 * DAY, failMode: "renew" });
  expect(await autopilotTick(r.d, "proj")).toBe("renew_failed");
  expect(r.alerts[0]).toContain("renew run");
});

test("tick: a renew that does not show in the read-back is a verify failure", async () => {
  const f = fake({ expiry: NOW + 10 * DAY, renewSkip: true });
  expect(await autopilotTick(f.d, "proj")).toBe("verify_failed");
  expect(f.alerts[0]).toContain("does not show");
});

test("tick: under 7 days it alerts urgently before renewing", async () => {
  const f = fake({ expiry: NOW + 3 * DAY });
  expect(await autopilotTick(f.d, "proj")).toBe("renewed");
  expect(f.alerts[0]).toContain("under 7 days");
});

test("tick: a failed read-back alerts only once the last good read-back is stale", async () => {
  const fresh = fake({ expiry: NOW + 20 * DAY, failMode: "readback", state: { lastReadbackAt: iso(NOW - DAY) } });
  expect(await autopilotTick(fresh.d, "proj")).toBe("readback_failed");
  expect(fresh.alerts).toEqual([]);
  const stale = fake({ expiry: NOW + 20 * DAY, failMode: "readback", state: { lastReadbackAt: iso(NOW - READBACK_STALE_MS - 1) } });
  expect(await autopilotTick(stale.d, "proj")).toBe("readback_failed");
  expect(stale.alerts[0]).toContain("no successful read-back");
  const never = fake({ expiry: NOW + 20 * DAY, failMode: "readback" });
  expect(await autopilotTick(never.d, "proj")).toBe("readback_failed");
  expect(never.alerts).toHaveLength(1);
  expect(never.state().lastReadbackAt).toBeUndefined();
});

test("binding: a read-back receipt from another SHA or mode is never used", async () => {
  const f = fake({ expiry: NOW + 20 * DAY, readbackOver: () => ({ sha: "b".repeat(40) }) });
  expect(await autopilotTick(f.d, "proj")).toBe("readback_failed");
  const g = fake({ expiry: NOW + 20 * DAY, readbackOver: () => ({ status: "ADMISSION_RENEWAL_PLANNED", mode: "plan" }) });
  expect(await autopilotTick(g.d, "proj")).toBe("readback_failed");
});

test("binding: a same-count replacement roster after renew is a verify failure, not a renewal", async () => {
  const f = fake({ expiry: NOW + 10 * DAY, readbackOver: (n) => (n === 2 ? { orgsSha256: "9".repeat(64) } : {}) });
  expect(await autopilotTick(f.d, "proj")).toBe("verify_failed");
  expect(f.state().lastRenewedAt).toBeUndefined();
});

test("alerts: a failing alert channel never blocks renewal or aborts the tick", async () => {
  const f = fake({ expiry: NOW + 3 * DAY, alertThrows: true });
  expect(await autopilotTick(f.d, "proj")).toBe("renewed");
  expect(f.dispatched.map((x) => x.mode)).toEqual(["readback", "plan", "renew", "readback"]);
  const g = fake({ expiry: NOW - DAY, alertThrows: true });
  expect(await autopilotTick(g.d, "proj")).toBe("alerted");
});

test("tick: a run parked for approval or past its deadline is reported and never bypassed", async () => {
  const f = fake({ expiry: NOW + 10 * DAY });
  const inner = f.d.dispatch;
  f.d.dispatch = async (i) => (i.mode === "renew" ? { runId: "999", conclusion: "waiting_for_approval" } : inner(i));
  expect(await autopilotTick(f.d, "proj")).toBe("renew_failed");
  expect(f.alerts.at(-1)).toContain("waiting_for_approval");
  expect(f.dispatched.filter((x) => x.mode === "renew")).toHaveLength(0);
});

test("watchdog: healthy, stale tick, stale read-back and never-ran are distinguished", () => {
  expect(watchdogVerdict({ lastTickAt: iso(NOW - 3600_000), lastReadbackAt: iso(NOW - DAY) }, NOW)).toBeNull();
  expect(watchdogVerdict({}, NOW)).toContain("never completed");
  expect(watchdogVerdict({ lastTickAt: iso(NOW - WATCHDOG_TICK_MS - 1), lastReadbackAt: iso(NOW - 3600_000) }, NOW)).toContain("no autopilot tick");
  expect(watchdogVerdict({ lastTickAt: iso(NOW - 3600_000), lastReadbackAt: iso(NOW - WATCHDOG_READBACK_MS - 1) }, NOW)).toContain("no successful read-back");
  expect(watchdogVerdict({ lastTickAt: iso(NOW - 3600_000) }, NOW)).toContain("no successful read-back");
});

import { offHostVerdict, validatedReadbackExpiry, type ObservedRun } from "../../../scripts/admission-renewal-offhost-watchdog.ts";
import { realDeps, type Exec } from "../../../scripts/admission-renewal-autopilot.ts";

test("off-host: only a validated successful read-back counts; plan and renew receipts never do", () => {
  const ok = receipt(NOW + 20 * DAY);
  expect(validatedReadbackExpiry(ok)).toBe(NOW + 20 * DAY);
  expect(validatedReadbackExpiry({ ...ok, status: "ADMISSION_RENEWED", mode: "renew", committed: true })).toBeNull();
  expect(validatedReadbackExpiry({ ...ok, status: "ADMISSION_RENEWAL_PLANNED", mode: "plan" })).toBeNull();
  expect(validatedReadbackExpiry({ ...ok, drift: "admission_renewal_mixed_expiry" })).toBeNull();
  expect(validatedReadbackExpiry({ ...ok, admissionMaxValidUntil: iso(NOW + 21 * DAY) })).toBeNull();
  expect(validatedReadbackExpiry({ ...ok, admissionRows: 0 })).toBeNull();
  expect(validatedReadbackExpiry({ ...ok, admissionMinValidUntil: "2027-01-01", admissionMaxValidUntil: "2027-01-01" })).toBeNull();
  expect(validatedReadbackExpiry(null)).toBeNull();
});

test("off-host: fresh read-back with time left is healthy; stale, near-expiry or missing read-backs fail", () => {
  const run = (hoursAgo: number, r: unknown, id = "1"): ObservedRun => ({ runId: id, createdAt: iso(NOW - hoursAgo * 3600_000), receipt: r,
    headBranch: "main", headSha: SHA, event: "workflow_dispatch", conclusion: "success" });
  expect(offHostVerdict([run(5, receipt(NOW + 20 * DAY))], NOW)).toBeNull();
  // A newer renew receipt is skipped; the older read-back still decides.
  expect(offHostVerdict([run(1, { ...receipt(NOW + 30 * DAY), status: "ADMISSION_RENEWED", mode: "renew" }, "2"), run(5, receipt(NOW + 20 * DAY))], NOW)).toBeNull();
  expect(offHostVerdict([run(49, receipt(NOW + 20 * DAY))], NOW)).toContain("older than 48 hours");
  expect(offHostVerdict([run(5, receipt(NOW + 6 * DAY))], NOW)).toContain("under 7 days");
  expect(offHostVerdict([run(5, null), run(6, { status: "ADMISSION_RENEWAL_PLANNED" })], NOW)).toContain("no validated");
  expect(offHostVerdict([], NOW)).toContain("no validated");
});


test("off-host provenance: only successful main dispatch runs whose receipt names the run's SHA count", () => {
  const good: ObservedRun = { runId: "1", createdAt: iso(NOW - 3600_000), receipt: receipt(NOW + 20 * DAY),
    headBranch: "main", headSha: SHA, event: "workflow_dispatch", conclusion: "success" };
  expect(offHostVerdict([good], NOW)).toBeNull();
  expect(offHostVerdict([{ ...good, headBranch: "ci/abc" }], NOW)).toContain("no validated");
  expect(offHostVerdict([{ ...good, event: "push" }], NOW)).toContain("no validated");
  expect(offHostVerdict([{ ...good, headSha: "b".repeat(40) }], NOW)).toContain("no validated");
  const { sha: _drop, ...noSha } = receipt(NOW + 20 * DAY);
  expect(offHostVerdict([{ ...good, receipt: noSha }], NOW)).toContain("no validated");
  expect(offHostVerdict([{ ...good, conclusion: "failure" }], NOW)).toContain("no validated");
});

test("heartbeat: a refused (drifted) read-back never refreshes the last validated read-back", async () => {
  const f = fake({ expiry: NOW + 20 * DAY, state: { lastReadbackAt: iso(NOW - 3 * DAY) }, readbackOver: () => ({ drift: "admission_renewal_mixed_expiry" }) });
  expect(await autopilotTick(f.d, "proj")).toBe("alerted");
  expect(f.state().lastReadbackAt).toBe(iso(NOW - 3 * DAY));
  expect(watchdogVerdict({ ...f.state() }, NOW)).toContain("no successful read-back");
});

test("stuck runs: a read-back parked for approval or past its deadline alerts at once, even with a fresh heartbeat", async () => {
  for (const conclusion of ["waiting_for_approval", "deadline_exceeded"]) {
    const f = fake({ expiry: NOW + 20 * DAY, state: { lastReadbackAt: iso(NOW - 3600_000) } });
    f.d.dispatch = async () => ({ runId: "77", conclusion });
    expect(await autopilotTick(f.d, "proj")).toBe("readback_failed");
    expect(f.alerts).toHaveLength(1);
    expect(f.alerts[0]).toContain(conclusion);
  }
});

test("bounded children: a stalled poll is retried, and a stalled relay send never blocks the other recipients", async () => {
  let polls = 0;
  const calls: string[][] = [];
  const exec: Exec = (argv) => {
    calls.push(argv);
    if (argv[1] === "workflow") return "https://github.com/AgentWorkforce/relayhistory-pipeline/actions/runs/4242\n";
    if (argv[1] === "api") { if (++polls === 1) throw new Error("gh api failed: spawnSync gh ETIMEDOUT"); return JSON.stringify({ status: "completed", conclusion: "success" }); }
    if (argv[1] === "send" && argv.includes("first")) throw new Error("probe failed: spawnSync ETIMEDOUT");
    return "";
  };
  const d = realDeps({ AUTOPILOT_ALERT_TO: "first,second", HOME: "/tmp" }, exec, async () => {});
  expect(await d.dispatch({ mode: "readback", sha: SHA })).toEqual({ runId: "4242", conclusion: "success" });
  expect(polls).toBe(2);
  await expect(d.alert("hello")).rejects.toThrow("first");
  expect(calls.filter((c) => c[1] === "send").map((c) => c[c.indexOf("--to") + 1])).toEqual(["first", "second"]);
});

test("dispatch refuses when gh does not report the created run (never searches by SHA or time)", async () => {
  const d = realDeps({ AUTOPILOT_ALERT_TO: "x", HOME: "/tmp" }, () => "", async () => {});
  await expect(d.dispatch({ mode: "readback", sha: SHA })).rejects.toThrow("did not report its run id");
});

test("run deadline: a success that arrives after the deadline is deadline_exceeded, and the budget caps poll and sleep", async () => {
  let t = 0;
  const timeouts: number[] = [];
  const sleeps: number[] = [];
  let polls = 0;
  const exec: Exec = (argv, timeoutMs) => {
    if (argv[1] === "workflow") return "https://github.com/AgentWorkforce/relayhistory-pipeline/actions/runs/99\n";
    timeouts.push(timeoutMs ?? -1);
    polls++;
    if (polls < 3) { t += 20 * 60_000; return JSON.stringify({ status: "in_progress" }); }
    t += 20 * 60_000 + 14_900; // the poll itself runs past the 60 min deadline, then reports success
    return JSON.stringify({ status: "completed", conclusion: "success" });
  };
  const d = realDeps({ AUTOPILOT_ALERT_TO: "x", HOME: "/tmp" }, exec, async (ms) => { sleeps.push(ms); }, () => t);
  expect(await d.dispatch({ mode: "plan", sha: SHA })).toEqual({ runId: "99", conclusion: "deadline_exceeded" });
  expect(timeouts[0]).toBe(60 * 60_000);
  expect(timeouts[2]).toBe(20 * 60_000); // the third poll may use only what is left
  expect(Math.max(...sleeps)).toBeLessThanOrEqual(15_000);
  // Already past the deadline: no poll at all.
  let polled = false;
  const late = realDeps({ AUTOPILOT_ALERT_TO: "x", HOME: "/tmp" }, (a) => { if (a[1] === "api") polled = true;
    return a[1] === "workflow" ? "https://github.com/AgentWorkforce/relayhistory-pipeline/actions/runs/5\n" : ""; },
    async () => {}, (() => { let n = 0; return () => (n++ === 0 ? 0 : 61 * 60_000); })());
  expect(await late.dispatch({ mode: "plan", sha: SHA })).toEqual({ runId: "5", conclusion: "deadline_exceeded" });
  expect(polled).toBe(false);
});
