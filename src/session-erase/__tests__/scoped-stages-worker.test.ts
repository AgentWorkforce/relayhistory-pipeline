/** SESSION_ERASE_STAGES=scoped in the erase worker (runtime.ts): the inbox lifecycle rule replaces the inbox proof. */
import { expect, test } from "bun:test";
import { sessionEraseWorker, type EraseLedger, type EraseWork, type SweepPass } from "../runtime.ts";

const key = { orgId: "o", workspaceId: "w", source: "claude", sessionId: "s" };
const identity = { bucket: "b", keyRoot: "root", storeRef: "a".repeat(64) };
const work: EraseWork = { ...key, ...identity, sessionIds: ["s"] };

function worker(mode: "preexisting" | "worker_transition", opts: { lifecycle?: boolean | "throws" | "absent"; orgAbsent?: boolean; pass?: SweepPass } = {}) {
  const calls: string[] = [];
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
  const lifecycle = opts.lifecycle ?? true;
  const w = sessionEraseWorker({
    ledger, identity,
    bytes: {
      stagesAbsent: async (_k, _a, o) => { calls.push(`stagesAbsent:${o?.orgOnly ? "org" : "global"}`); return opts.orgAbsent ?? true; },
      ...(lifecycle === "absent" ? {} : { inboxLifecycle: async () => { calls.push("lifecycle"); if (lifecycle === "throws") throw new Error("lifecycle_unavailable"); return lifecycle; } }),
      erase: async () => { calls.push("bytes"); return { verified: true, transcriptObjects: 1, pointerObjects: 1, versionsDeleted: 2 } as never; },
    },
    search: { erase: async () => { calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  });
  return { w, calls };
}

test("scoped: the lifecycle rule is checked, only the org-scoped prefixes are proven absent, and stagedObjects is done with 0", async () => {
  const f = worker("worker_transition");
  await f.w.scan();
  expect(f.calls.slice(0, 3)).toEqual(["lifecycle", "stagesAbsent:org", "bytes"]);
  expect(f.calls).toContain("stagedObjects:done:0");
  expect(f.calls).not.toContain("stagedObjects:not_applicable:0");
  expect(f.calls).toContain("bufferedBatches:not_applicable:0");
  expect(f.calls.indexOf("recordUnverified")).toBeGreaterThan(f.calls.indexOf("stagedObjects:done:0"));
});

test("scoped: no covering lifecycle rule, or an unreadable one, fails retryably before any byte work", async () => {
  for (const lifecycle of [false, "throws"] as const) {
    const f = worker("worker_transition", { lifecycle });
    await f.w.scan();
    expect(f.calls).toEqual(["lifecycle", "stagedObjects:failed_retryable:0:staged_lifecycle_missing", "release"]);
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

test("sweep passes are unchanged by scoped stages: no lifecycle read, no staged work", async () => {
  const pass: SweepPass = { ...work, requestId: "r", passNo: 2, leaseToken: "t", hardStopAt: new Date(Date.now() + 86_400_000).toISOString(), leaseUntil: new Date(Date.now() + 15 * 60_000).toISOString() };
  const f = worker("worker_transition", { pass });
  await f.w.scan();
  expect(f.calls).toEqual(["bytes", "search", 'sweepSettle:{"lateObjects":2}']);
});
