/** Design rev 7 cut 1 wiring (runtime.ts): admission, the unverified record, the deployment expectation and the sweep. */
import { expect, test } from "bun:test";
import { SessionEraseServiceError } from "../receipt.ts";
import { eraseWorkerTransitionExpected } from "../flags.ts";
import { sessionEraseWorker, sqlEraseLedger, type EraseLedger, type EraseWork, type SweepPass } from "../runtime.ts";

const key = { orgId: "o", workspaceId: "w", source: "claude", sessionId: "s" };
const identity = { bucket: "b", keyRoot: "root", storeRef: "a".repeat(64) };
const work: EraseWork = { ...key, ...identity, sessionIds: ["s"] };

function worker(mode: "preexisting" | "worker_transition" | "refused", opts: { pass?: SweepPass | null; late?: number; verified?: boolean } = {}) {
  const calls: string[] = [];
  let claimed = false;
  const ledger = {
    admission: async () => { calls.push("admission"); if (mode === "refused") throw new SessionEraseServiceError("unsupported_storage"); return mode; },
    next: async () => { calls.push("next"); return work; },
    authorize: async () => true,
    release: async () => { calls.push("release"); },
    purge: async () => { calls.push("purge"); },
    step: async (_w: unknown, _l: string, artifact: string, state: string) => { calls.push(`${artifact}:${state}`); },
    recordUnverified: async () => { calls.push("recordUnverified"); },
    sweepClaim: async () => { if (claimed) return null; claimed = true; calls.push("sweepClaim"); return opts.pass ?? null; },
    sweepAuthorize: async () => 600_000, sweepSettle: async (_p: SweepPass, outcome: object) => { calls.push(`sweepSettle:${JSON.stringify(outcome)}`); },
  } as unknown as EraseLedger;
  const w = sessionEraseWorker({
    ledger, identity,
    bytes: { stagesAbsent: async () => true,
      erase: async (_k: unknown, _a: unknown, o?: { summarySentinels: boolean }) => { calls.push(`bytes:sentinels=${o?.summarySentinels}`); return { verified: opts.verified !== false, transcriptObjects: 0, pointerObjects: 0, versionsDeleted: opts.late ?? 0 } as never; } },
    search: { erase: async () => { calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  });
  return { w, calls };
}

test("worker transition: every stage done, then erased_unverified is recorded; never logged as verified", async () => {
  const f = worker("worker_transition");
  await f.w.scan();
  expect(f.calls).toContain("bytes:sentinels=true");
  expect(f.calls).toContain("purge");
  expect(f.calls).toContain("historyDerivedObjects:not_applicable");
  expect(f.calls.indexOf("recordUnverified")).toBeGreaterThan(f.calls.indexOf("historyDerivedObjects:not_applicable"));
  expect(f.calls.at(-1)).toBe("release");
});

test("preexisting (qualified zero-worker): unchanged completion path, no unverified record, NO summary sentinels (review R1)", async () => {
  const f = worker("preexisting");
  await f.w.scan();
  expect(f.calls).toContain("bytes:sentinels=false");
  expect(f.calls).toContain("purge");
  expect(f.calls).not.toContain("recordUnverified");
});

test("refused admission: no lease, no bytes, no search, no purge, no sweep", async () => {
  const f = worker("refused");
  expect(await f.w.scan()).toBe(false);
  expect(f.calls).toEqual(["admission"]);
});

test("sweep pass: re-erases the recorded scope, settles with the late-object count; an unverified pass settles failed", async () => {
  const pass: SweepPass = { ...work, requestId: "r", passNo: 2, leaseToken: "t", hardStopAt: new Date(Date.now() + 86_400_000).toISOString(), leaseUntil: new Date(Date.now() + 15 * 60_000).toISOString() };
  // No erase work this tick (next returns work, so make the erase path idle by refusing nothing: use a scan where
  // runOnce works first, then the sweep runs on the following scan).
  const ok = worker("preexisting", { pass, late: 3 });
  await ok.w.scan(); // erase pass
  const sweepOnly = worker("preexisting", { pass, late: 3 });
  // Drive the sweep directly: the erase worker returns false when next() is empty.
  (sweepOnly as unknown as { w: { scan(): Promise<boolean> } }).w = sessionEraseWorker({
    ledger: { admission: async () => "preexisting", next: async () => null, release: async () => {},
      sweepClaim: async () => pass, sweepAuthorize: async () => 600_000, sweepSettle: async (_p: SweepPass, o: object) => { sweepOnly.calls.push(`sweepSettle:${JSON.stringify(o)}`); } } as unknown as EraseLedger,
    identity,
    bytes: { stagesAbsent: async () => true, erase: async () => { sweepOnly.calls.push("bytes"); return { verified: true, versionsDeleted: 3 } as never; } },
    search: { erase: async () => { sweepOnly.calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  });
  await sweepOnly.w.scan();
  expect(sweepOnly.calls).toEqual(["bytes", "search", 'sweepSettle:{"lateObjects":3}']);

  const failing: string[] = [];
  await sessionEraseWorker({
    ledger: { admission: async () => "preexisting", next: async () => null, release: async () => {},
      sweepClaim: async () => pass, sweepAuthorize: async () => 600_000, sweepSettle: async (_p: SweepPass, o: object) => { failing.push(`sweepSettle:${JSON.stringify(o)}`); } } as unknown as EraseLedger,
    identity,
    bytes: { stagesAbsent: async () => true, erase: async () => ({ verified: false, versionsDeleted: 1 }) as never },
    search: { erase: async () => { failing.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  }).scan();
  expect(failing).toEqual(['sweepSettle:{"errorCode":"sweep_incomplete"}']);
});

test("review R3: sweep work never runs past the hard stop (deadline = min(lease, hard stop - 1 min))", async () => {
  const calls: string[] = [];
  await sessionEraseWorker({
    ledger: { admission: async () => "worker_transition", next: async () => null, release: async () => {},
      sweepClaim: async () => ({ ...work, requestId: "r", passNo: 9, leaseToken: "t", hardStopAt: new Date(Date.now() + 30_000).toISOString(), leaseUntil: new Date(Date.now() + 30_000).toISOString() }),
      sweepAuthorize: async () => 600_000, sweepSettle: async (_p: SweepPass, o: object) => { calls.push(`sweepSettle:${JSON.stringify(o)}`); } } as unknown as EraseLedger,
    identity,
    bytes: { stagesAbsent: async () => true, erase: async (_k: unknown, authorize: () => Promise<void>) => { await authorize(); calls.push("bytes"); return { verified: true, versionsDeleted: 0 } as never; } },
    search: { erase: async () => { calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  }).scan();
  expect(calls).toEqual(['sweepSettle:{"errorCode":"sweep_incomplete"}']);
});

test("review R3: a delayed claim response cannot start work: the SERVER lease (leaseUntil + DB authority) binds, not a fresh local budget", async () => {
  for (const variant of ["lease-already-short", "db-says-expired"] as const) {
    const calls: string[] = [];
    await sessionEraseWorker({
      ledger: { admission: async () => "worker_transition", next: async () => null, release: async () => {},
        // The claim response arrived late: the server lease it carries is (nearly) over.
        sweepClaim: async () => ({ ...work, requestId: "r", passNo: 3, leaseToken: "t", hardStopAt: new Date(Date.now() + 86_400_000).toISOString(),
          leaseUntil: new Date(Date.now() + (variant === "lease-already-short" ? 30_000 : 15 * 60_000)).toISOString() }),
        sweepAuthorize: async () => (variant !== "db-says-expired" ? 600_000 : 0),
        sweepSettle: async (_p: SweepPass, o: object) => { calls.push(`sweepSettle:${JSON.stringify(o)}`); } } as unknown as EraseLedger,
      identity,
      bytes: { stagesAbsent: async () => true, erase: async (_k: unknown, authorize: () => Promise<void>) => { await authorize(); calls.push("bytes"); return { verified: true, versionsDeleted: 0 } as never; } },
      search: { erase: async () => { calls.push("search"); } },
      searchLock: async (_w, fn) => fn(),
    }).scan();
    expect(calls).toEqual(['sweepSettle:{"errorCode":"sweep_incomplete"}']);
  }
});

test("a sweep pass bound to another store never touches bytes", async () => {
  const calls: string[] = [];
  await sessionEraseWorker({
    ledger: { admission: async () => "preexisting", next: async () => null, release: async () => {},
      sweepClaim: async () => ({ ...work, storeRef: "c".repeat(64), requestId: "r", passNo: 1, leaseToken: "t", hardStopAt: new Date(Date.now() + 86_400_000).toISOString(), leaseUntil: new Date(Date.now() + 15 * 60_000).toISOString() }),
      sweepAuthorize: async () => 600_000, sweepSettle: async (_p: SweepPass, o: object) => { calls.push(`sweepSettle:${JSON.stringify(o)}`); } } as unknown as EraseLedger,
    identity,
    bytes: { stagesAbsent: async () => true, erase: async () => { calls.push("bytes"); return { verified: true } as never; } },
    search: { erase: async () => { calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  }).scan();
  expect(calls).toEqual(['sweepSettle:{"errorCode":"unsupported_storage"}']);
});

test("deployment expectation vs DB mode: both mismatches refuse before begin; a match proceeds", async () => {
  const sql = (mode: string) => async (text: string) => {
    if (text.includes("operator_erase_admission_v1")) return { rows: [{ result: { mode } }] };
    throw Error(`unexpected ${text}`);
  };
  const request = { requestId: "r", actor: { kind: "user", id: "u" } } as never;
  // A restored or not-yet-cut-over DB while the chart expects the transition.
  await expect(sqlEraseLedger(sql("preexisting") as never, identity, { unverifiedOutcome: true, expectTransition: true }).erase(key, request))
    .rejects.toBeInstanceOf(SessionEraseServiceError);
  // Rolled-back values against a transitioned DB.
  await expect(sqlEraseLedger(sql("worker_transition") as never, identity, { unverifiedOutcome: true, expectTransition: false }).admission())
    .rejects.toBeInstanceOf(SessionEraseServiceError);
  expect(await sqlEraseLedger(sql("worker_transition") as never, identity, { unverifiedOutcome: true, expectTransition: true }).admission())
    .toBe("worker_transition");
  expect(await sqlEraseLedger(sql("preexisting") as never, identity).admission()).toBe("preexisting");
});

test("SESSION_ERASE_WORKER_TRANSITION parses strictly", () => {
  expect(eraseWorkerTransitionExpected({})).toBe(false);
  expect(eraseWorkerTransitionExpected({ SESSION_ERASE_WORKER_TRANSITION: "1" })).toBe(true);
  expect(() => eraseWorkerTransitionExpected({ SESSION_ERASE_WORKER_TRANSITION: "true" })).toThrow();
});
