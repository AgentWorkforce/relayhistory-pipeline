/**
 * Review R3 (dispatch boundary): no provider request is dispatched at or after the sweep's absolute deadline.
 * (1) A TRUE authority reply that arrives after the deadline starts no work (the deadline is re-checked after the
 *     await). (2) Inside one page, every single version DELETE is gated immediately before dispatch: with a short
 *     window and slow DELETEs, the run stops unsent instead of finishing the page past expiry.
 */
import { expect, test } from "bun:test";
import { FakeS3Versions } from "../../migration/__tests__/fake-s3-versions.ts";
import { sessionEraseWorker, type EraseLedger, type EraseWork, type SweepPass } from "../runtime.ts";

const identity = { bucket: "b", keyRoot: "root", storeRef: "a".repeat(64) };
const work: EraseWork = { orgId: "o", workspaceId: "w", source: "claude", sessionId: "s", ...identity, sessionIds: ["s"] };

test("a delayed TRUE authority reply past the deadline dispatches nothing (re-checked after the await)", async () => {
  const calls: string[] = [];
  const now = Date.now();
  await sessionEraseWorker({
    ledger: { admission: async () => "worker_transition", next: async () => null, release: async () => {},
      // The server lease leaves 1.5 s of protected time (lease - 1 min margin).
      sweepClaim: async () => ({ ...work, requestId: "r", passNo: 2, leaseToken: "t",
        hardStopAt: new Date(now + 86_400_000).toISOString(), leaseUntil: new Date(now + 61_500).toISOString() }),
      // The DB says "plenty left" but the reply is parked for 2 s, across the deadline.
      sweepAuthorize: async () => { await Bun.sleep(2_000); return 600_000; },
      sweepSettle: async (_p: SweepPass, o: object) => { calls.push(`settle:${JSON.stringify(o)}`); } } as unknown as EraseLedger,
    identity,
    bytes: { stagesAbsent: async () => true, erase: async (_k: unknown, authorize: () => Promise<void>) => { await authorize(); calls.push("bytes"); return { verified: true, versionsDeleted: 0 } as never; } },
    search: { erase: async () => { calls.push("search"); } },
    searchLock: async (_w, fn) => fn(),
  }).scan();
  expect(calls).toEqual(['settle:{"errorCode":"sweep_incomplete"}']);
});

test("every DELETE in one page is gated: none is dispatched whose armed deadline would cross the window end", async () => {
  const s3 = new FakeS3Versions();
  for (let i = 0; i < 31; i++) s3.put("root/org/v1/ws=w/m=m/h=claude/d=2026/12/01/s=s/raw/x", Date.now() - 1000 - i);
  const inner = s3.fetch;
  const dispatched: number[] = [];
  s3.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    if (init?.method === "DELETE") { dispatched.push(Date.now()); await Bun.sleep(20); }
    return inner(input, init);
  }) as typeof fetch;
  const REQUEST_DEADLINE = 50;
  const eraser = s3.eraser({ requestDeadlineMs: REQUEST_DEADLINE });
  const deadline = Date.now() + 300;
  const outcome = await eraser.eraseStep("root/org/v1/ws=w/m=m/h=claude/d=2026/12/01/s=s/", {
    scope: "t", authorize: async () => {}, requestGate: () => deadline - Date.now(),
  }).then(() => "completed", (e: { code?: string; notSent?: boolean }) => `${e.code}:${e.notSent}`);
  // The page did not finish: the gate refused the next DELETE unsent.
  expect(outcome).toBe("stale_prefix_deadline:true");
  expect(dispatched.length).toBeGreaterThan(0);
  expect(dispatched.length).toBeLessThan(31);
  // Zero requests dispatched whose armed per-request deadline reaches the window end (so none at or after it).
  for (const t of dispatched) expect(t + REQUEST_DEADLINE).toBeLessThanOrEqual(deadline);
  expect(s3.deletes.length).toBe(dispatched.length);
});

test("read-only listing pages (select false, so no authorize call) are gated too: no ListVersions dispatched past the window", async () => {
  const s3 = new FakeS3Versions();
  s3.pageSize = 1;
  for (let i = 0; i < 31; i++) s3.put(`root/org/v1/ws=w/m=m/h=claude/d=2026/12/01/s=s/raw/k${String(i).padStart(2, "0")}`, Date.now() - 1000);
  const inner = s3.fetch;
  const listed: number[] = [];
  s3.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    if ((init?.method ?? "GET") === "GET") { listed.push(Date.now()); await Bun.sleep(20); }
    return inner(input, init);
  }) as typeof fetch;
  const REQUEST_DEADLINE = 50;
  let authorizations = 0;
  const deadline = Date.now() + 300;
  const outcome = await s3.eraser({ requestDeadlineMs: REQUEST_DEADLINE }).eraseStep("root/org/v1/ws=w/m=m/h=claude/d=2026/12/01/s=s/", {
    scope: "t", select: () => false, authorize: async () => { authorizations++; }, requestGate: () => deadline - Date.now(),
  }).then(() => "completed", (e: { code?: string; notSent?: boolean }) => `${e.code}:${e.notSent}`);
  expect(outcome).toBe("stale_prefix_deadline:true");
  expect(authorizations).toBe(0); // read-only: the per-request gate is the only boundary, and it holds
  expect(listed.length).toBeLessThan(31);
  for (const t of listed) expect(t + REQUEST_DEADLINE).toBeLessThanOrEqual(deadline);
});
