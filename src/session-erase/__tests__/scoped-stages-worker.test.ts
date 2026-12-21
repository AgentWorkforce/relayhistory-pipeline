/** SESSION_ERASE_STAGES=scoped in the erase worker (runtime.ts): the inbox lifecycle rule replaces the inbox proof. */
import { expect, test } from "bun:test";
import { sessionEraseWorker, type EraseLedger, type EraseWork, type SweepPass } from "../runtime.ts";

const key = { orgId: "o", workspaceId: "w", source: "claude", sessionId: "s" };
const identity = { bucket: "b", keyRoot: "root", storeRef: "a".repeat(64) };
const work: EraseWork = { ...key, ...identity, sessionIds: ["s"] };

function worker(mode: "preexisting" | "worker_transition", opts: { lifecycle?: "covered" | "missing" | "unreadable" | "throws" | "absent"; orgAbsent?: boolean; pass?: SweepPass;
  deadLetters?: number | "throws" | "absent" } = {}) {
  const calls: string[] = [];
  const logs: Record<string, unknown>[] = [];
  const ledger = {
    admission: async () => mode,
    next: async () => opts.pass ? null : work,
    authorize: async () => true,
    release: async () => { calls.push("release"); },
    purge: async () => { calls.push("purge"); },
    step: async (_w: unknown, _l: string, artifact: string, state: string, count: number, code?: string) => { calls.push(`${artifact}:${state}:${count}${code ? `:${code}` : ""}`); },
    recordUnverified: async () => { calls.push("recordUnverified"); },
    sweepClaim: async () => opts.pass ?? null,
    sweepAuthorize: async () => 600_000,
    sweepSettle: async (_p: SweepPass, o: object) => { calls.push(`sweepSettle:${JSON.stringify(o)}`); },
  } as unknown as EraseLedger;
  const lifecycle = opts.lifecycle ?? "covered";
  const w = sessionEraseWorker({
    ledger, identity, log: (f) => { logs.push(f); },
    bytes: {
      stagesAbsent: async (_k, _a, o) => { calls.push(`stagesAbsent:${o?.orgOnly ? "org" : "global"}`); return opts.orgAbsent ?? true; },
      ...(lifecycle === "absent" ? {} : { inboxLifecycle: async (gate?: () => number) => { calls.push(gate ? "lifecycle:gated" : "lifecycle"); if (lifecycle === "throws") throw new Error("lifecycle_unavailable"); return lifecycle; } }),
      erase: async () => { calls.push("bytes"); return { verified: true, transcriptObjects: 1, pointerObjects: 1, versionsDeleted: 2 } as never; },
      ...(opts.deadLetters === "absent" ? {} : { deadLetters: async (k: { orgId: string; workspaceId: string }) => {
        calls.push(`deadLetters:${k.orgId}/${k.workspaceId}`);
        if (opts.deadLetters === "throws") throw new Error("erasure_inventory");
        return opts.deadLetters ?? 0;
      } }),
    },
    search: { erase: async () => { calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  });
  return { w, calls, logs };
}

test("scoped: the lifecycle rule is checked, only the org-scoped prefixes are proven absent, and stagedObjects is done with 0", async () => {
  const f = worker("worker_transition");
  await f.w.scan();
  expect(f.calls.slice(0, 3)).toEqual(["lifecycle", "stagesAbsent:org", "bytes"]);
  expect(f.calls).toContain("stagedObjects:done:0");
  expect(f.calls).not.toContain("stagedObjects:not_applicable:0");
  expect(f.calls).toContain("bufferedBatches:not_applicable:0");
  expect(f.calls.indexOf("recordUnverified")).toBeGreaterThan(f.calls.indexOf("stagedObjects:done:0"));
  // The pass log states when copies go: after PROCESSING, not after the erase.
  expect(f.logs).toContainEqual({ event: "operator_session_erase_pass", outcome: "erased_unverified", staged_copies_expire_after_processing_hours: 48,
    dead_lettered_attempts_in_workspace: 0 });
});

test("scoped: a readable configuration without the exact rule is staged_lifecycle_missing; a failed read is staged_lifecycle_unreadable", async () => {
  for (const [lifecycle, code] of [["missing", "staged_lifecycle_missing"], ["unreadable", "staged_lifecycle_unreadable"], ["throws", "staged_lifecycle_unreadable"]] as const) {
    const f = worker("worker_transition", { lifecycle });
    await f.w.scan();
    expect(f.calls).toEqual(["lifecycle", `stagedObjects:failed_retryable:0:${code}`, "release"]);
  }
});

test("scoped: an org-scoped live or buffered batch still blocks with the drain code", async () => {
  const f = worker("worker_transition", { orgAbsent: false });
  await f.w.scan();
  expect(f.calls).toEqual(["lifecycle", "stagesAbsent:org", "stagedObjects:failed_retryable:0:staged_objects_require_drain", "release"]);
});

test("scoped on a preexisting install refuses before the lifecycle read: copies staged later are never verified", async () => {
  const f = worker("preexisting");
  await f.w.scan();
  expect(f.calls).toEqual(["stagedObjects:failed_retryable:0:staged_scope_requires_transition", "release"]);
});

test("global (no lifecycle port): the original proof over every prefix, stagedObjects not_applicable", async () => {
  const f = worker("worker_transition", { lifecycle: "absent" });
  await f.w.scan();
  expect(f.calls[0]).toBe("stagesAbsent:global");
  expect(f.calls).toContain("stagedObjects:not_applicable:0");
});

test("sweep passes re-check the rule under the request gate, report a code only, and never fail for it", async () => {
  const pass: SweepPass = { ...work, requestId: "r", passNo: 2, leaseToken: "t", hardStopAt: new Date(Date.now() + 86_400_000).toISOString(), leaseUntil: new Date(Date.now() + 15 * 60_000).toISOString() };
  const ok = worker("worker_transition", { pass });
  await ok.w.scan();
  expect(ok.calls).toEqual(["lifecycle:gated", "bytes", "search", 'sweepSettle:{"lateObjects":2}']);
  expect(ok.logs.some((l) => l.outcome === "lifecycle_check")).toBe(false);
  for (const [lifecycle, code] of [["missing", "staged_lifecycle_missing"], ["unreadable", "staged_lifecycle_unreadable"], ["throws", "staged_lifecycle_unreadable"]] as const) {
    const f = worker("worker_transition", { pass, lifecycle });
    await f.w.scan();
    expect(f.calls).toEqual(["lifecycle:gated", "bytes", "search", 'sweepSettle:{"lateObjects":2}']);
    expect(f.logs).toContainEqual({ event: "operator_session_erase_sweep", outcome: "lifecycle_check", code });
  }
  // A global install's sweep reads no lifecycle.
  const g = worker("worker_transition", { pass, lifecycle: "absent" });
  await g.w.scan();
  expect(g.calls).toEqual(["bytes", "search", 'sweepSettle:{"lateObjects":2}']);
});

test("scoped: the erased_unverified log line reports the workspace's dead-lettered attempts (current copies the rule never expires)", async () => {
  const f = worker("worker_transition", { deadLetters: 3 });
  await f.w.scan();
  expect(f.calls).toContain("deadLetters:o/w");
  expect(f.logs.find(l => l.outcome === "erased_unverified")).toMatchObject({ dead_lettered_attempts_in_workspace: 3 });
  // Counted only after the receipt is recorded: a slow listing can never lapse the erase lease or gate the erase.
  expect(f.calls.indexOf("deadLetters:o/w")).toBeGreaterThan(f.calls.indexOf("recordUnverified"));
  const g = worker("worker_transition", { deadLetters: "throws" });
  await g.w.scan();
  expect(g.calls).toContain("recordUnverified");
  expect(g.logs.find(l => l.outcome === "erased_unverified")).toMatchObject({ dead_lettered_attempts_in_workspace: "unavailable" });
  // Global installs never count.
  const h = worker("worker_transition", { lifecycle: "absent", deadLetters: 5 });
  await h.w.scan();
  expect(h.calls.some(c => c.startsWith("deadLetters:"))).toBe(false);
});
