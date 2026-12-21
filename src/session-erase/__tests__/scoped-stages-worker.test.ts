/** SESSION_ERASE_STAGES=scoped in the erase worker (runtime.ts): the scoped staged-payload step replaces stagesAbsent. */
import { expect, test } from "bun:test";
import { sessionEraseWorker, STAGE_DRAIN_MAX_MS, type EraseLedger, type EraseWork, type SweepPass } from "../runtime.ts";
import type { ScopedStagesResult } from "../scoped-stages.ts";

const key = { orgId: "o", workspaceId: "w", source: "claude", sessionId: "s" };
const identity = { bucket: "b", keyRoot: "root", storeRef: "a".repeat(64) };
const work: EraseWork = { ...key, ...identity, sessionIds: ["s"] };
const REQUESTED = Date.parse("2026-12-21T10:00:00.000Z");

type StagesCall = { key: { orgId: string; workspaceId: string }; fenceAtMs?: number; gated: boolean };
function worker(mode: "preexisting" | "worker_transition", stages: ScopedStagesResult, opts: { now?: number; pass?: SweepPass } = {}) {
  const calls: string[] = [];
  const stagesCalls: StagesCall[] = [];
  const ledger = {
    admission: async () => mode,
    next: async () => opts.pass ? null : work,
    // As the real parser (erasureReceipt): exactly the erase key, nothing else the work item carries.
    receipt: async (k: object) => { expect(k).toEqual(key); return { ...key, requestId: "r", status: "in_progress", requestedAt: new Date(REQUESTED).toISOString() }; },
    authorize: async () => true,
    release: async () => { calls.push("release"); },
    purge: async () => { calls.push("purge"); },
    step: async (_w: unknown, _l: string, artifact: string, state: string, count: number, code?: string) => { calls.push(`${artifact}:${state}:${count}${code ? `:${code}` : ""}`); },
    recordUnverified: async () => { calls.push("recordUnverified"); },
    sweepClaim: async () => opts.pass ?? null,
    sweepAuthorize: async () => 600_000,
    sweepSettle: async (_p: SweepPass, o: object) => { calls.push(`sweepSettle:${JSON.stringify(o)}`); },
  } as unknown as EraseLedger;
  const w = sessionEraseWorker({
    ledger, identity, now: () => opts.now ?? REQUESTED + 60_000,
    bytes: {
      stagesAbsent: async () => { calls.push("stagesAbsent"); return true; },
      stages: async (k, authorize, o) => { await authorize(); stagesCalls.push({ key: { orgId: k.orgId, workspaceId: k.workspaceId }, ...(o.fenceAtMs !== undefined ? { fenceAtMs: o.fenceAtMs } : {}), gated: !!o.requestGate }); return stages; },
      erase: async () => { calls.push("bytes"); return { verified: true, transcriptObjects: 1, pointerObjects: 1, versionsDeleted: 2 } as never; },
    },
    search: { erase: async () => { calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  });
  return { w, calls, stagesCalls };
}

test("scoped: the step runs from the receipt's fence time instead of stagesAbsent, and records stagedObjects done with its count", async () => {
  const f = worker("worker_transition", { state: "erased", verified: true, versionsDeleted: 7 });
  await f.w.scan();
  expect(f.stagesCalls).toEqual([{ key: { orgId: "o", workspaceId: "w" }, fenceAtMs: REQUESTED, gated: false }]);
  expect(f.calls).not.toContain("stagesAbsent");
  expect(f.calls.indexOf("bytes")).toBeGreaterThan(-1);
  expect(f.calls).toContain("stagedObjects:done:7");
  expect(f.calls).not.toContain("stagedObjects:not_applicable:0");
  expect(f.calls).toContain("bufferedBatches:not_applicable:0");
  expect(f.calls.indexOf("recordUnverified")).toBeGreaterThan(f.calls.indexOf("stagedObjects:done:7"));
});

test("scoped: a queued payload keeps the pass waiting with no step written; no bytes, search or purge", async () => {
  const f = worker("worker_transition", { state: "pending", pendingPayloads: 2 });
  await f.w.scan();
  expect(f.calls).toEqual(["release"]);
});

test("scoped: still queued past the drain bound fails retryably with staged_objects_require_drain (a repeat DELETE retries)", async () => {
  const f = worker("worker_transition", { state: "pending", pendingPayloads: 1 }, { now: REQUESTED + STAGE_DRAIN_MAX_MS + 1 });
  await f.w.scan();
  expect(f.calls).toEqual(["stagedObjects:failed_retryable:0:staged_objects_require_drain", "release"]);
});

test("scoped: an incomplete (budget) staged pass retries next tick before any byte work", async () => {
  const f = worker("worker_transition", { state: "erased", verified: false, versionsDeleted: 3 });
  await f.w.scan();
  expect(f.calls).toEqual(["release"]);
});

test("scoped on a preexisting install refuses: only the re-verify sweeps remove staged copies that arrive after a pass", async () => {
  const f = worker("preexisting", { state: "erased", verified: true, versionsDeleted: 0 });
  await f.w.scan();
  expect(f.stagesCalls).toEqual([]);
  expect(f.calls).toEqual(["stagedObjects:failed_retryable:0:staged_scope_requires_transition", "release"]);
});

test("sweep: re-runs the scoped step delete-only under the request gate and counts its deletions as late objects", async () => {
  const pass: SweepPass = { ...work, requestId: "r", passNo: 2, leaseToken: "t", hardStopAt: new Date(Date.now() + 86_400_000).toISOString(), leaseUntil: new Date(Date.now() + 15 * 60_000).toISOString() };
  const f = worker("worker_transition", { state: "erased", verified: true, versionsDeleted: 4 }, { pass, now: Date.now() });
  await f.w.scan();
  expect(f.stagesCalls).toEqual([{ key: { orgId: "o", workspaceId: "w" }, gated: true }]);
  expect(f.calls).toEqual(["bytes", "search", 'sweepSettle:{"lateObjects":6}']);

  const g = worker("worker_transition", { state: "erased", verified: false, versionsDeleted: 1 }, { pass, now: Date.now() });
  await g.w.scan();
  expect(g.calls).toEqual(['sweepSettle:{"errorCode":"sweep_incomplete"}']);
});
