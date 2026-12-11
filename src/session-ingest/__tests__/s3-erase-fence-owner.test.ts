/**
 * INGEST_S3_ERASE_FENCE with the owner route (s3-erase-fence.ts withS3EraseTombstones): an AUTHORIZED owner erase
 * leaves the same tombstones as the operator's; a refused one writes nothing; the read-only owner methods never write.
 * Fake SQL service, scratch fs store, synthetic ids.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { objectKey, ObjectStoreError, type ObjectStore } from "../../shared/vendor.ts";
import { ARTIFACT_KEYS, SessionEraseServiceError } from "../../session-erase/receipt.ts";
import { sessionEraseTombstoneKey, withS3EraseTombstones } from "../s3-erase-fence.ts";
import { OWNER_REFUSAL_REASONS, type OwnerEraseResult, type SessionEraseService } from "../session-erase.ts";
import { scratchStore } from "./support.ts";

const ROOT = "96bulls";
const KEY = { orgId: "org-a", workspaceId: "ws-a", source: "claude", sessionId: "s-1" };
const REQUEST = { requestId: "req-1", actor: { kind: "user" as const, id: "user-owner" } };
const cleanups: (() => unknown)[] = [];
afterEach(() => { for (const f of cleanups.splice(0)) f(); });

const receipt = {
  ...KEY, requestId: "req-1", status: "in_progress", requestedAt: "2026-12-11T00:00:00.000Z", completedAt: null, unreadable: true,
  unreadableAt: "2026-12-11T00:00:01.000Z", bytesErased: false, bytesErasedAt: null, uploadsFenced: true, legacyScope: "excluded",
  artifacts: Object.fromEntries(ARTIFACT_KEYS.map((k) => [k, { count: 0, state: "pending" }])), failure: null,
};
function rig(own: () => Promise<OwnerEraseResult>, o: { failPuts?: boolean } = {}) {
  const s = scratchStore();
  cleanups.push(s.done);
  let puts = 0;
  const store: ObjectStore = new Proxy(s.store, {
    get(target, prop) {
      const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
      if (prop !== "put") return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      return async (...args: unknown[]) => {
        puts++;
        if (o.failPuts) throw new ObjectStoreError("transient", "fs", "synthetic");
        return (value as (...a: unknown[]) => unknown).apply(target, args);
      };
    },
  });
  const calls = { erase: 0, receipt: 0, eraseOwn: 0, ownReceipt: 0, ownerCapability: 0 };
  const inner: SessionEraseService = {
    async erase() { calls.erase++; return receipt; },
    async receipt() { calls.receipt++; return receipt; },
    async eraseOwn() { calls.eraseOwn++; return own(); },
    async ownReceipt() { calls.ownReceipt++; return own(); },
    async ownerCapability() { calls.ownerCapability++; return { sessionDeleteOwn: true }; },
  };
  const tombstone = async () => (await s.store.head(objectKey(sessionEraseTombstoneKey(ROOT, KEY, KEY.source, KEY.sessionId)))) !== undefined;
  return { service: withS3EraseTombstones(inner, store, ROOT, () => 1_800_000_000_000), calls, tombstone, puts: () => puts };
}

describe("S3 erase fence: the owner route", () => {
  test("an authorized owner erase writes the tombstone before its receipt is returned; a repeat is idempotent", async () => {
    const r = rig(async () => ({ authorized: true, receipt }));
    expect(await r.service.eraseOwn!(KEY, "user-owner", REQUEST)).toEqual({ authorized: true, receipt });
    expect(await r.tombstone()).toBe(true);
    expect(await r.service.eraseOwn!(KEY, "user-owner", REQUEST)).toEqual({ authorized: true, receipt });
    expect(r.calls.erase).toBe(0); // never the operator erase
  });

  test("every refusal writes nothing: no tombstone, not even a store call", async () => {
    for (const reason of OWNER_REFUSAL_REASONS) {
      const r = rig(async () => ({ authorized: false, reason }));
      expect(await r.service.eraseOwn!(KEY, "user-other", REQUEST)).toEqual({ authorized: false, reason });
      expect({ reason, tombstone: await r.tombstone(), puts: r.puts() }).toEqual({ reason, tombstone: false, puts: 0 });
    }
  });

  test("the owner cap after a passed proof (too_many_owners: the SQL fence is kept) writes the tombstone; any other error does not", async () => {
    const capped = rig(async () => { throw new SessionEraseServiceError("too_many_owners"); });
    await expect(capped.service.eraseOwn!(KEY, "user-owner", REQUEST)).rejects.toMatchObject({ code: "too_many_owners" });
    expect(await capped.tombstone()).toBe(true);
    for (const code of ["unavailable", "unsupported_storage"] as const) {
      const r = rig(async () => { throw new SessionEraseServiceError(code); });
      await expect(r.service.eraseOwn!(KEY, "user-owner", REQUEST)).rejects.toMatchObject({ code });
      expect({ code, tombstone: await r.tombstone(), puts: r.puts() }).toEqual({ code, tombstone: false, puts: 0 });
    }
  });

  test("a tombstone write failure fails the authorized erase closed (503 unavailable, no receipt)", async () => {
    const r = rig(async () => ({ authorized: true, receipt }), { failPuts: true });
    await expect(r.service.eraseOwn!(KEY, "user-owner", REQUEST)).rejects.toMatchObject({ code: "unavailable" });
  });

  test("the owner receipt and the capability read only: they pass through and never touch the store", async () => {
    const r = rig(async () => ({ authorized: true, receipt }));
    expect(await r.service.ownReceipt!(KEY, "user-owner")).toEqual({ authorized: true, receipt });
    expect(await r.service.ownerCapability!()).toEqual({ sessionDeleteOwn: true });
    expect({ puts: r.puts(), tombstone: await r.tombstone() }).toEqual({ puts: 0, tombstone: false });
    expect(r.calls).toMatchObject({ erase: 0, eraseOwn: 0, ownReceipt: 1, ownerCapability: 1 });
  });

  test("an operator-only inner service gains no owner method from the wrapper", () => {
    const s = scratchStore();
    cleanups.push(s.done);
    const wrapped = withS3EraseTombstones({ async erase() { return receipt; }, async receipt() { return receipt; } }, s.store, ROOT);
    expect(wrapped.eraseOwn).toBeUndefined();
    expect(wrapped.ownReceipt).toBeUndefined();
  });
});
