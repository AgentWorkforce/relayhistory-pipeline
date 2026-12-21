/** s3EraseFenceGuard on a many-session batch (bounded HEADs) and the accept path's session identity (writer.ts sessionPairs). */
import { describe, expect, test } from "bun:test";
import { ObjectStoreError, type ObjectStore } from "../../shared/vendor.ts";
import { s3EraseFenceGuard, sessionEraseTombstoneKey, TOMBSTONE_HEAD_CONCURRENCY } from "../s3-erase-fence.ts";
import { groupRecords, NO_SESSION_HARNESS, NO_SESSION_ID, sessionPairs } from "../writer.ts";
import { record } from "./support.ts";

const ROOT = "96bulls";
const tenant = { orgId: "org-a", workspaceId: "ws-a" };
/** A store answering HEAD only, after a tick, counting the peak number of HEADs in flight. */
function headStore(opts: { erased?: Set<string>; failOn?: Set<string> } = {}) {
  let inFlight = 0, peak = 0;
  const heads: string[] = [];
  const store = {
    async head(key: { toString(): string } | string) {
      const k = String(key);
      heads.push(k); inFlight++; peak = Math.max(peak, inFlight);
      await new Promise((r) => setTimeout(r, 1));
      inFlight--;
      if (opts.failOn?.has(k)) throw new ObjectStoreError("transient", "test", "injected");
      if (opts.erased?.has(k)) return { size: 1 };
      throw new ObjectStoreError("not_found", "test", "absent");
    },
  } as unknown as ObjectStore;
  return { store, heads, peak: () => peak };
}
const sessions = (n: number) => Array.from({ length: n }, (_, i) => ["claude", `s-${i}`] as [string, string]);
const tomb = (id: string) => sessionEraseTombstoneKey(ROOT, tenant, "claude", id);

describe("s3EraseFenceGuard on a batch of many sessions", () => {
  test("every pair is read, never more than the cap at once, and an unerased batch is admitted", async () => {
    const s = headStore();
    let ran = false;
    await s3EraseFenceGuard(s.store, ROOT)(tenant, sessions(500), async () => { ran = true; });
    expect(ran).toBe(true);
    expect(s.heads.length).toBeGreaterThanOrEqual(500);
    expect(s.peak()).toBeLessThanOrEqual(TOMBSTONE_HEAD_CONCURRENCY);
    expect(s.peak()).toBeGreaterThan(1);
  });

  test("one erased session refuses the whole batch 409; one failed read refuses 503, also when another is erased", async () => {
    const erased = headStore({ erased: new Set([tomb("s-321")]) });
    await expect(s3EraseFenceGuard(erased.store, ROOT)(tenant, sessions(500), async () => {})).rejects.toMatchObject({ code: "operator_session_erased", status: 409 });
    const failing = headStore({ erased: new Set([tomb("s-1")]), failOn: new Set([tomb("s-400")]) });
    await expect(s3EraseFenceGuard(failing.store, ROOT)(tenant, sessions(500), async () => {})).rejects.toMatchObject({ code: "delivery_unavailable", status: 503 });
  });
});

describe("sessionPairs (the accept path's session identity)", () => {
  test("the same pairs, in the same order, as groupRecords, including the no-session pair", () => {
    const records = [record({ session_id: "a" }), record({ session_id: null }), record({ session_id: "b" }), record({ session_id: "a" }), record({ session_id: "" })] as never[];
    expect(sessionPairs(records)).toEqual(groupRecords(records, new Date(0)).groups.map((g) => [g.source, g.sessionId]));
    expect(sessionPairs(records)).toContainEqual([NO_SESSION_HARNESS, NO_SESSION_ID]);
  });
});
