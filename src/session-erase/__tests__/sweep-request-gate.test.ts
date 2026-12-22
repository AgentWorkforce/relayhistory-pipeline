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

test("review R3 search: OpenSearch erase gates EVERY request (both indexes, every conflict retry); none dispatched past the window", async () => {
  const { createOpenSearchSearchIndex } = await import("../../../packages/pipeline/src/search-index/opensearch.ts");
  const dispatched: number[] = [];
  let calls = 0;
  const fetch = (async (_url: string, _init: unknown) => {
    dispatched.push(Date.now()); calls++;
    await Bun.sleep(20);
    // Every delete-by-query reports a version conflict, so the adapter retries (up to 5 per index, 2 indexes).
    return new Response(JSON.stringify({ deleted: 0, version_conflicts: 1, failures: [], timed_out: false }), { status: 200, headers: { "content-type": "application/json" } });
  });
  const REQUEST_TIMEOUT = 50;
  const adapter = createOpenSearchSearchIndex({ url: "http://127.0.0.1:9200", indexPrefix: "t", eraseBothVersions: true,
    requestTimeoutMs: REQUEST_TIMEOUT, fetch: fetch as never });
  const deadline = Date.now() + 120;
  const outcome = await adapter.eraseScope({ orgId: "o", workspaceId: "w", source: "claude", sessionIds: ["s"] }, { requestGate: () => deadline - Date.now() })
    .then(() => "completed", (e: { detail?: string; code?: string }) => `${e.code}:${e.detail}`);
  expect(outcome).toBe("unavailable:deadline");
  expect(calls).toBeLessThan(10);
  for (const t of dispatched) expect(t + REQUEST_TIMEOUT).toBeLessThanOrEqual(deadline);
});

test("review R3 preflight: the S3 bucket reads (versioning, lifecycle, encryption) are gated; a slow signer past the deadline sends none", async () => {
  const s3 = new FakeS3Versions();
  const inner = s3.fetch;
  let sent = 0;
  s3.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => { sent++; return inner(input, init); }) as typeof fetch;
  // A slow signer: preparation itself crosses the deadline before the gate is read.
  const { signRequest } = await import("../../../packages/object-store/src/sigv4.ts");
  const eraser = s3.eraser({ requestDeadlineMs: 50, signer: (async (a: Parameters<typeof signRequest>[0]) => { await Bun.sleep(80); return signRequest(a); }) as never });
  const deadline = Date.now() + 70; // would fit a 50 ms request, but not after an 80 ms preparation
  const { s3SentinelPreflight } = await import("../selfhost-runtime.ts");
  const outcome = await s3SentinelPreflight(eraser, "root", false, "global")(() => deadline - Date.now())
    .then(() => "passed", (e: { code?: string; notSent?: boolean }) => `${e.code}:${e.notSent}`);
  expect(outcome).toBe("stale_prefix_deadline:true");
  expect(sent).toBe(0);
});

test("review R3 search (Postgres): every statement but ROLLBACK is refused unsent once the window cannot fit a whole statement", async () => {
  const { gatedSqlClient } = await import("../selfhost-runtime.ts");
  const sent: string[] = [];
  let left = 20_000;
  const client = gatedSqlClient({ query: async (text: string) => { sent.push(text); return { rows: [] }; } }, () => left, 6_000);
  await client.query("BEGIN");
  await client.query("DELETE FROM search_index.transcript_events WHERE true");
  left = 5_999; // less than one full statement_timeout left
  await expect(client.query("SELECT 1")).rejects.toMatchObject({ code: "deadline", notSent: true });
  await expect(client.query("COMMIT")).rejects.toMatchObject({ code: "deadline" }); // a late COMMIT is refused too
  await client.query("ROLLBACK"); // always allowed: it only undoes work
  expect(sent).toEqual(["BEGIN", "DELETE FROM search_index.transcript_events WHERE true", "ROLLBACK"]);
});
