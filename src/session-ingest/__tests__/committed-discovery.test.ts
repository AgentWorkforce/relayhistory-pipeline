import { afterEach, describe, expect, test } from "bun:test";
import { ObjectStoreError, objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { deliverPrepared } from "../deliver.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import { s3Ledger, s3LedgerKeys, s3LedgerObjects, validBatch, newFence, sessionKeyHash } from "../ledger-s3.ts";
import { storeEraser } from "../../migration/neon-s3-erasure/eraser.ts";
import { sweepRearmMarkers } from "../rearm-sweeper.ts";
import { liveMachineId } from "../writer.ts";
import { discoveryDigest, discoveryKey, discoveryPrefix, validDiscoveryIntent, type DiscoveryIntent } from "../committed-discovery.ts";
import { ledgerRoutedStore, isLedgerKey, ledgerListScope } from "../ledger-store.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";
import type { CommitInput } from "../ledger.ts";

const ROOT = "96bulls";
const keys = s3LedgerKeys(ROOT, TENANT);
const canonical = { provider: "fs" as const, bucket: "canonical-store", keyRoot: ROOT };
const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));
function fresh() { const s = scratchStore(); cleanups.push(s.done); return s.store; }
async function json(store: ObjectStore, key: string) { return JSON.parse(new TextDecoder().decode(await readAll((await store.getObject(objectKey(key))).body))); }
async function all(store: ObjectStore, prefix: string) {
  const out: string[] = []; let cursor: string | undefined;
  do { const p = await store.list(objectKey(prefix), cursor); out.push(...p.items.map((i) => String(i.key))); cursor = p.nextCursor; } while (cursor);
  return out;
}
function wrap(base: ObjectStore, put: ObjectStore["put"]): ObjectStore {
  return { backend: base.backend, head: (k) => base.head(k), get: (k, r) => base.get(k, r), getObject: (k, r) => base.getObject(k, r),
    list: (p, c) => base.list(p, c), presignGet: (k, t) => base.presignGet(k, t), delete: (k) => base.delete(k), put };
}
async function fixture() {
  return prepareDelivery(TENANT, await batch([record({ record_id: "r1" }), record({ record_id: "r2", session_id: "sess-2" })]));
}
const ledgerOn = (store: ObjectStore, nowMs = () => 120_000) => s3Ledger(store, ROOT, { committedDiscovery: { canonical }, nowMs, sleep: async () => {} });
const deps = (store: ObjectStore, ledger = ledgerOn(store)) => ({ ledger, acceptanceMode: "canonical" as const, target: { store, keyRoot: ROOT } });

describe("opt-in committed discovery through the real inline writer and fs CAS store", () => {
  test("default has no capability, candidate, or extra batch bytes", async () => {
    const store = fresh(), p = await fixture(), ledger = s3Ledger(store, ROOT);
    expect(Object.hasOwn(ledger, "committedDiscovery")).toBe(false);
    await deliverPrepared(deps(store, ledger), TENANT, p);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
    expect(Object.hasOwn(await json(store, keys.batch(p.originId, p.batchId)), "discovery")).toBe(false);
  });

  for (const deleted of [false, true]) test(`activation cannot guess settlement of a legacy pending attempt (deleted=${deleted})`, async () => {
    const store = fresh(), p = await fixture(), old = s3Ledger(store, ROOT);
    const capture = { ...old, commit: async () => { throw new Error("legacy crash"); } };
    await expect(deliverPrepared(deps(store, capture), TENANT, p)).rejects.toThrow();
    if (deleted) await old.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"], ["claude", "sess-2"]], enabled: false });
    const pending = await json(store, keys.batch(p.originId, p.batchId));
    await expect(deliverPrepared(deps(store), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_legacy_pending" });
    expect(await json(store, keys.batch(p.originId, p.batchId))).toEqual(pending);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
    if (!deleted) expect((await deliverPrepared(deps(store, old), TENANT, p)).outcome).toBe("accepted");
  });

  test("canonical configuration is validated and copied at construction", async () => {
    const store = fresh(), p = await fixture();
    expect(() => s3Ledger(store, ROOT, { committedDiscovery: { canonical: { ...canonical, bucket: "" } } })).toThrow();
    const options = { committedDiscovery: { canonical: { ...canonical } } };
    const ledger = s3Ledger(store, ROOT, options);
    options.committedDiscovery.canonical.bucket = "changed-after-construction";
    await deliverPrepared(deps(store, ledger), TENANT, p);
    expect((await json(store, keys.batch(p.originId, p.batchId))).discovery.candidate.canonical).toEqual(canonical);
  });

  test("ACK binds every exact server writer ref, creation stays unknown, and committed replay is stable", async () => {
    const store = fresh(), p = await fixture(), d = deps(store);
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("accepted");
    const doc = await json(store, keys.batch(p.originId, p.batchId));
    expect(validBatch(doc)).toBe(true);
    const intent: DiscoveryIntent = doc.discovery;
    expect(validBatch({ ...doc, discoveryCanonical: { ...canonical, bucket: "another-store" } })).toBe(false);
    expect(validDiscoveryIntent(intent)).toBe(true);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([intent.key]);
    expect(intent.key).toContain("/t=197001010002/");
    expect(await json(store, intent.key)).toEqual(intent.candidate);
    expect(intent.candidate).toMatchObject({ tenant: TENANT, claimToken: doc.claimToken, canonical, discoveredAtMs: 120_000, creation: { kind: "unknown" } });
    expect(intent.candidate.manifests).toHaveLength(2);
    for (const ref of intent.candidate.manifests) {
      expect((await store.head(objectKey(ref.key)))?.version).toEqual(ref.version);
      expect((await json(store, ref.key)).revision).toBe(ref.revision);
    }
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("replay");
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([intent.key]);
  });

  for (const failure of ["intent", "index", "locator", "final"] as const) test(`crash at ${failure} survives retry without replay_fast or duplicate chunks`, async () => {
    const base = fresh(), p = await fixture(); let armed = true;
    const store = wrap(base, async (k, b, o) => {
      const key = String(k), text = new TextDecoder().decode(b);
      const hit = failure === "intent" ? key.includes("/ledger/batches/") && text.includes('"discovery":') && text.includes('"state":"pending"')
        : failure === "index" ? key.includes("/ledger/revisions/")
        : failure === "locator" ? key.startsWith(`${discoveryPrefix(ROOT)}/`)
        : key.includes("/ledger/batches/") && text.includes('"state":"committed"');
      if (armed && hit) { armed = false; throw new ObjectStoreError("transient", "fs", "synthetic crash"); }
      return base.put(k, b, o);
    });
    const inner = ledgerOn(store); let captured: CommitInput | undefined;
    const d = deps(store, { ...inner, commit: async (input: CommitInput) => { captured = input; return inner.commit(input); } });
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const before = await json(base, keys.batch(p.originId, p.batchId));
    expect(before.state).toBe("pending");
    if (failure === "intent") expect(await all(base, keys.revisionsRoot)).toEqual([]);
    const oldHints = await all(base, discoveryPrefix(ROOT));
    if (failure === "intent") {
      await expect(deliverPrepared(d, TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_recovery_unproven" });
      // The original in-process commit still holds genuine writer evidence; it may retry.
      await inner.commit(captured!);
    } else {
      const resumed = await deliverPrepared(deps(store, ledgerOn(store, () => 180_000)), TENANT, p);
      expect(resumed.outcome).toBe("accepted");
      expect(resumed.stats.manifests_written).toBe(0);
    }
    const after = await json(base, keys.batch(p.originId, p.batchId));
    expect(after.claimToken).toBe(before.claimToken);
    expect(after.discovery.candidate.manifests).toHaveLength(2);
    expect(after.discovery.candidate.discoveredAtMs).toBe(120_000);
    for (const ref of after.discovery.candidate.manifests) expect((await json(base, ref.key)).raw.chunks).toHaveLength(1);
    for (const oldKey of oldHints) expect((await json(base, oldKey)).claimToken).toBe(after.claimToken);
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("replay");
  });

  test("recovery after digest-window rollover never appends an already-written chunk", async () => {
    const base = fresh(), p = await fixture(); let fail = true;
    const store = wrap(base, async (k, b, o) => {
      if (fail && String(k) === keys.batch(p.originId, p.batchId) && new TextDecoder().decode(b).includes('"state":"committed"')) {
        fail = false; throw new ObjectStoreError("transient", "fs", "crash after canonical write and index merge");
      }
      return base.put(k, b, o);
    });
    const d = deps(store);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const pending = await json(base, keys.batch(p.originId, p.batchId));
    const first = pending.discovery.candidate.manifests.find((m: { key: string }) => m.key.includes("/s=sess-1/"));
    for (let i = 0; i < 65; i++) {
      const next = await prepareDelivery(TENANT, await batch([record({ record_id: `later-${i}` })], { batch_id: `later-${i}` }));
      await deliverPrepared(d, TENANT, next);
    }
    const before = await json(base, first.key);
    expect(before.raw.chunks).toHaveLength(66);
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("accepted");
    expect(await json(base, first.key)).toEqual(before);
    const final = await json(base, keys.batch(p.originId, p.batchId));
    expect(final.claimToken).toBe(pending.claimToken);
    expect(final.discovery).toEqual(pending.discovery);
  }, 30_000);

  test("pre-write crash followed by a newer revision refuses recovery without durable write evidence", async () => {
    const store = fresh();
    const p = await prepareDelivery(TENANT, await batch([record({ record_id: "r1" })]));
    const d = deps(store);
    await expect(deliverPrepared({ ...d, admissionGate: async () => { throw new Error("crash before canonical write"); } }, TENANT, p)).rejects.toThrow();
    const pending = await json(store, keys.batch(p.originId, p.batchId));
    expect(pending.discoveryStale).toEqual([]);
    expect(pending.discovery).toBeUndefined();
    const newer = await prepareDelivery(TENANT, await batch([record({ record_id: "r1", revision: 2 })], { batch_id: "newer" }));
    await deliverPrepared(d, TENANT, newer);
    const newerDoc = await json(store, keys.batch(newer.originId, newer.batchId));
    const manifest = newerDoc.discovery.candidate.manifests[0].key;
    const before = await json(store, manifest);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_recovery_unproven" });
    expect(await json(store, manifest)).toEqual(before);
    expect(await json(store, keys.batch(p.originId, p.batchId))).toEqual(pending);
  });

  test("a flag-off second instance cannot commit a discovery claim before its intent exists", async () => {
    const store = fresh(), p = await fixture();
    const enabled = ledgerOn(store), disabled = s3Ledger(store, ROOT);
    const mixed = { ...enabled, commit: (input: CommitInput) => disabled.commit(input) };
    await expect(deliverPrepared(deps(store, mixed), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_required" });
    const pending = await json(store, keys.batch(p.originId, p.batchId));
    expect(pending.state).toBe("pending");
    expect(pending.discoveryStale).toEqual([]);
    expect(pending.discovery).toBeUndefined();
    expect(await all(store, keys.revisionsRoot)).toEqual([]);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
  });

  test("first commit cannot rebind writer references to another enabled canonical store", async () => {
    const store = fresh(), p = await fixture(), original = ledgerOn(store);
    const other = s3Ledger(store, ROOT, { committedDiscovery: { canonical: { ...canonical, bucket: "other-bucket" } }, sleep: async () => {} });
    const mixed = { ...original, commit: (input: CommitInput) => other.commit(input) };
    await expect(deliverPrepared(deps(store, mixed), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_canonical_mismatch" });
    const pending = await json(store, keys.batch(p.originId, p.batchId));
    expect(pending.state).toBe("pending");
    expect(pending.discoveryCanonical).toEqual(canonical);
    expect(pending.discovery).toBeUndefined();
    expect(await all(store, keys.revisionsRoot)).toEqual([]);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
  });

  for (const lostRefinementAck of [false, true]) test(`mixed-deletion recovery commits surviving A without rewriting B (lost refinement ACK=${lostRefinementAck})`, async () => {
    const base = fresh(), p = await fixture(); let failFinal = true, failRefinement = lostRefinementAck;
    const store = wrap(base, async (k, b, o) => {
      const key = String(k), value = key === keys.batch(p.originId, p.batchId) ? JSON.parse(new TextDecoder().decode(b)) : null;
      if (value?.state === "committed" && failFinal) {
        failFinal = false; throw new ObjectStoreError("transient", "fs", "crash after A+B write");
      }
      const result = await base.put(k, b, o);
      if (value?.state === "pending" && value.discovery?.candidate.manifests.length === 1 && failRefinement) {
        failRefinement = false; throw new ObjectStoreError("transient", "fs", "lost A-only intent acknowledgement");
      }
      return result;
    });
    const ledger = ledgerOn(store), d = deps(store, ledger);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const pending = await json(base, keys.batch(p.originId, p.batchId));
    expect(typeof pending.fenceInstance).toBe("string");
    const a = pending.discovery.candidate.manifests.find((m: { key: string }) => m.key.includes("/s=sess-1/"));
    const before = await json(base, a.key);
    const b = pending.discovery.candidate.manifests.find((m: { key: string }) => m.key.includes("/s=sess-2/"));
    const bBefore = await json(base, b.key);
    await ledger.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-2"]], enabled: false });
    if (lostRefinementAck) {
      await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
      // A lost narrowing ACK must not restore B when it becomes enabled again.
      await ledger.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-2"]], enabled: true });
    }
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("accepted");
    const final = await json(base, keys.batch(p.originId, p.batchId));
    expect(final.state).toBe("committed");
    expect(final.discovery.candidate.manifests).toEqual([a]);
    expect(Object.keys(final.discovery.candidate.epochs)).toHaveLength(1);
    expect(final.discovery.digest).not.toBe(pending.discovery.digest);
    expect(await json(base, a.key)).toEqual(before);
    expect(await json(base, b.key)).toEqual(bBefore);
    expect(await base.head(objectKey(keys.rearm(p.originId, "claude", "sess-2")))).toBeDefined();
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("replay");
  });

  test("recovery cannot narrow away a live group or accept an unbound canonical claim", async () => {
    const base = fresh(), p = await fixture(); let captured: CommitInput | undefined;
    const inner = ledgerOn(base);
    // Leave a pending intent by refusing only the final batch CAS.
    const blocked = wrap(base, async (k, b, o) => {
      if (String(k) === keys.batch(p.originId, p.batchId) && JSON.parse(new TextDecoder().decode(b)).state === "committed")
        throw new ObjectStoreError("transient", "fs", "final CAS interrupted");
      return base.put(k, b, o);
    });
    const pendingLedger = ledgerOn(blocked);
    await expect(deliverPrepared(deps(blocked, { ...pendingLedger, commit: async (i: CommitInput) => { captured = i; return pendingLedger.commit(i); } }), TENANT, p)).rejects.toThrow();
    const before = await json(base, keys.batch(p.originId, p.batchId));
    const good = captured!, ref = good.discoveryManifests![0]!, id = ref.key.includes("/s=sess-1/") ? "sess-1" : "sess-2";
    const records = good.records.filter((r) => r.sessionId === id);
    const ordinals = good.discoveryRecordOrdinals!.filter((_, i) => good.records[i]!.sessionId === id);
    await expect(inner.commit({ ...good, records, discoveryRecordOrdinals: ordinals, sessions: good.sessions.filter(([, session]) => session === id), discoveryManifests: [ref] }))
      .rejects.toMatchObject({ code: "ledger_attempt_superseded" });
    expect(await json(base, keys.batch(p.originId, p.batchId))).toEqual(before);
    const { discoveryCanonical: _pin, ...unbound } = before;
    await base.put(objectKey(keys.batch(p.originId, p.batchId)), new TextEncoder().encode(JSON.stringify(unbound)));
    await expect(deliverPrepared(deps(base, inner), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_canonical_mismatch" });
  });

  test("a recreated empty fence cannot authorize an exact original commit retry", async () => {
    const store = fresh(), p = await fixture(), inner = ledgerOn(store); let captured: CommitInput | undefined;
    await expect(deliverPrepared(deps(store, { ...inner, commit: async (i: CommitInput) => { captured = i; throw new Error("before intent"); } }), TENANT, p)).rejects.toThrow();
    await store.put(objectKey(keys.fence), new TextEncoder().encode(JSON.stringify(newFence())));
    await expect(inner.commit(captured!)).rejects.toMatchObject({ code: "ledger_discovery_recovery_fenced" });
    expect((await json(store, keys.batch(p.originId, p.batchId))).discovery).toBeUndefined();
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
    expect(await all(store, keys.revisionsRoot)).toEqual([]);
    expect(await store.head(objectKey(keys.rearm(p.originId, "claude", "sess-1")))).toBeDefined();
  });

  test("durable recovery preserves newer revisions and the default canonical delivery mode", async () => {
    const base = fresh();
    const p = await prepareDelivery(TENANT, await batch([record({ record_id: "r1" })])); let fail = true;
    const store = wrap(base, async (k, b, o) => {
      if (fail && String(k) === keys.batch(p.originId, p.batchId) && new TextDecoder().decode(b).includes('"state":"committed"')) {
        fail = false; throw new ObjectStoreError("transient", "fs", "crash");
      }
      return base.put(k, b, o);
    });
    const d = deps(store);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const pending = await json(base, keys.batch(p.originId, p.batchId));
    const newer = await prepareDelivery(TENANT, await batch([record({ record_id: "r1", revision: 2 })], { batch_id: "newer" }));
    await deliverPrepared(d, TENANT, newer);
    const manifest = pending.discovery.candidate.manifests[0].key;
    const before = await json(base, manifest);
    expect((await deliverPrepared({ ...d, acceptanceMode: undefined }, TENANT, p)).outcome).toBe("accepted");
    expect(await json(base, manifest)).toEqual(before);
    const probe = await prepareDelivery(TENANT, await batch([record({ record_id: "r1", revision: 2 })], { batch_id: "probe" }));
    expect((await deliverPrepared(d, TENANT, probe)).outcome).toBe("replay_fast");
  });

  test("a feature-enabled second instance cannot promote a legacy pending claim at commit", async () => {
    const store = fresh(), p = await fixture();
    const disabled = s3Ledger(store, ROOT), enabled = ledgerOn(store);
    const mixed = { ...disabled, commit: (input: CommitInput) => enabled.commit(input) };
    await expect(deliverPrepared(deps(store, mixed), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_legacy_pending" });
    const pending = await json(store, keys.batch(p.originId, p.batchId));
    expect(pending.state).toBe("pending");
    expect(pending.discoveryStale).toBeUndefined();
    expect(await all(store, keys.revisionsRoot)).toEqual([]);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
  });

  test("a changed canonical identity cannot reuse the persisted recovery evidence", async () => {
    const store = fresh(), p = await fixture();
    // Retain a real pending intent by interrupting its locator PUT.
    const wrapped = wrap(store, async (k, b, o) => {
      if (String(k).startsWith(`${discoveryPrefix(ROOT)}/`)) throw new ObjectStoreError("transient", "fs", "crash before locator");
      return store.put(k, b, o);
    });
    await expect(deliverPrepared(deps(wrapped), TENANT, p)).rejects.toThrow();
    const before = await json(store, keys.batch(p.originId, p.batchId));
    const changed = s3Ledger(store, ROOT, { committedDiscovery: { canonical: { ...canonical, bucket: "different-store" } }, sleep: async () => {} });
    await expect(deliverPrepared(deps(store, changed), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_canonical_mismatch" });
    expect(await json(store, keys.batch(p.originId, p.batchId))).toEqual(before);
  });

  test("a second recovery crash preserves the original token and durable writer evidence", async () => {
    const base = fresh(), p = await fixture(); let fail = true;
    const store = wrap(base, async (k, b, o) => {
      if (fail && String(k).includes("/ledger/batches/") && new TextDecoder().decode(b).includes('"state":"committed"')) {
        fail = false; throw new ObjectStoreError("transient", "fs", "first crash");
      }
      return base.put(k, b, o);
    });
    const ledger = ledgerOn(store), d = deps(store, ledger);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const once = await json(base, keys.batch(p.originId, p.batchId));
    const second = { ...ledger, commit: async () => { throw new Error("second crash during evidence-only recovery"); } };
    await expect(deliverPrepared(deps(store, second), TENANT, p)).rejects.toThrow();
    const twice = await json(base, keys.batch(p.originId, p.batchId));
    expect(twice.claimToken).toBe(once.claimToken);
    expect(twice.discovery).toEqual(once.discovery);
    expect(twice.discoveryStale).toEqual([]);
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("accepted");
    const final = await json(base, keys.batch(p.originId, p.batchId));
    expect(final.state).toBe("committed");
    expect(final.discovery.candidate.claimToken).toBe(final.claimToken);
  });

  test("recovery preserves pre-existing stale exclusions instead of rewriting older records", async () => {
    const base = fresh(); let armed = false;
    const store = wrap(base, async (k, b, o) => {
      if (armed && String(k).includes("/ledger/batches/") && new TextDecoder().decode(b).includes('"state":"committed"')) {
        armed = false; throw new ObjectStoreError("transient", "fs", "crash");
      }
      return base.put(k, b, o);
    });
    const d = deps(store);
    const previous = await prepareDelivery(TENANT, await batch([record({ record_id: "r1" })], { batch_id: "earlier" }));
    await deliverPrepared(d, TENANT, previous);
    const p = await fixture(); armed = true;
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const before = await json(base, keys.batch(p.originId, p.batchId));
    expect(before.discoveryStale).toEqual([0]);
    const result = await deliverPrepared(d, TENANT, p);
    expect(result.stats.stale).toBe(1);
    expect(result.stats.manifests_written).toBe(0);
    const after = await json(base, keys.batch(p.originId, p.batchId));
    expect(after.discovery.candidate.manifests).toHaveLength(1);
    expect(after.discovery.candidate.excludedRecordOrdinals).toEqual([0]);
    expect(after.discovery.candidate.manifests[0].key).toContain("/s=sess-2/");
  });

  for (const retirementFault of ["none", "before", "after"] as const) test(`stale A plus deletion of sole writer B retires obsolete intent across a second retry (${retirementFault})`, async () => {
    const base = fresh(), p = await fixture(); let failOriginal = true, failRetirement = retirementFault !== "none";
    const targetKey = keys.batch(p.originId, p.batchId);
    const store = wrap(base, async (k, b, o) => {
      const doc = String(k) === targetKey ? JSON.parse(new TextDecoder().decode(b)) : null;
      if (doc?.state === "committed" && failOriginal) {
        failOriginal = false; throw new ObjectStoreError("transient", "fs", "original final CAS interrupted");
      }
      if (doc?.state === "committed" && !doc.discovery && failRetirement) {
        failRetirement = false;
        if (retirementFault === "after") await base.put(k, b, o);
        throw new ObjectStoreError("transient", "fs", "retirement final CAS interrupted");
      }
      return base.put(k, b, o);
    });
    const ledger = ledgerOn(store), d = deps(store, ledger);
    const earlier = await prepareDelivery(TENANT, await batch([record({ record_id: "r1", revision: 2 })], { batch_id: "earlier" }));
    await deliverPrepared(d, TENANT, earlier);
    const aKey = (await json(base, keys.batch(earlier.originId, earlier.batchId))).discovery.candidate.manifests[0].key;
    const aBefore = await json(base, aKey), aIndexBefore = await json(base, keys.revisions(p.originId, "r1"));
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const pending = await json(base, targetKey), oldIntent = pending.discovery;
    expect(pending.discoveryStale).toEqual([0]);
    expect(oldIntent.candidate.manifests).toHaveLength(1);
    expect(oldIntent.candidate.manifests[0].key).toContain("/s=sess-2/");
    const bKey = oldIntent.candidate.manifests[0].key, bBefore = await json(base, bKey);
    const hintsBefore = await all(base, discoveryPrefix(ROOT));
    expect(await base.head(objectKey(oldIntent.key))).toBeDefined();
    await ledger.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-2"]], enabled: false });
    const retry = () => deliverPrepared(d, TENANT, p);
    if (retirementFault === "none") {
      const first = await retry();
      expect(first.outcome).toBe("accepted");
      expect(first.stats.stale).toBe(1);
      expect(first.stats.manifests_written).toBe(0);
    } else {
      await expect(retry()).rejects.toThrow();
      const interrupted = await json(base, targetKey);
      expect(interrupted.discoveryStale).toEqual([0]);
      expect(interrupted.state).toBe(retirementFault === "before" ? "pending" : "committed");
      if (retirementFault === "before") expect(interrupted.discovery).toEqual(oldIntent);
      else expect(interrupted.discovery).toBeUndefined();
    }
    expect(await base.head(objectKey(keys.rearm(p.originId, "claude", "sess-2")))).toBeDefined();
    const second = await retry();
    expect(second.outcome).toBe(retirementFault === "before" ? "accepted" : "replay");
    if (retirementFault === "before") { expect(second.stats.stale).toBe(1); expect(second.stats.manifests_written).toBe(0); }
    const final = await json(base, targetKey);
    expect(final.state).toBe("committed");
    expect(final.claimToken).toBe(pending.claimToken);
    expect(final.discoveryStale).toEqual([0]);
    expect(final.discovery).toBeUndefined(); // old hint cannot match the committed batch's intent
    expect(await json(base, oldIntent.key)).toEqual(oldIntent.candidate); // immutable locator is retained, ineligible
    expect(await json(base, aKey)).toEqual(aBefore);
    expect(await json(base, bKey)).toEqual(bBefore);
    expect(await json(base, keys.revisions(p.originId, "r1"))).toEqual(aIndexBefore);
    expect(await base.head(objectKey(keys.rearm(p.originId, "claude", "sess-1")))).toBeUndefined();
    expect(await all(base, discoveryPrefix(ROOT))).toEqual(hintsBefore);
    expect((await retry()).outcome).toBe("replay");
  });

  for (const priorIntent of [false, true]) for (const omitted of [0, 1]) test(
    `partial direct retry cannot omit surviving sibling ordinal ${omitted} (priorIntent=${priorIntent})`, async () => {
    const base = fresh(), p = await prepareDelivery(TENANT, await batch([
      record({ record_id: "surviving-1", session_id: "survivor" }),
      record({ record_id: "surviving-2", session_id: "survivor" }),
      record({ record_id: "deleted-1", session_id: "deleted" }),
    ]));
    let fail = priorIntent, captured: CommitInput | undefined;
    const targetKey = keys.batch(p.originId, p.batchId);
    const store = wrap(base, async (k, b, o) => {
      if (fail && String(k) === targetKey && JSON.parse(new TextDecoder().decode(b)).state === "committed") {
        fail = false; throw new ObjectStoreError("transient", "fs", "final CAS interrupted");
      }
      return base.put(k, b, o);
    });
    const inner = ledgerOn(store), ledger = { ...inner, commit: async (i: CommitInput) => {
      captured = i;
      if (!priorIntent) throw new Error("interrupted before first intent");
      return inner.commit(i);
    } };
    await expect(deliverPrepared(deps(store, ledger), TENANT, p)).rejects.toThrow();
    const full = captured!, before = await json(base, targetKey);
    expect(before.discoveryWriteOrdinals).toEqual([0, 1, 2]);
    if (priorIntent) expect(before.discoveryMembership.writtenRecordOrdinals).toEqual([0, 1, 2]);
    else expect(before.discovery).toBeUndefined();
    const a = full.discoveryManifests!.find(r => r.key.includes("/s=survivor/"))!;
    const manifestBefore = await json(base, a.key);
    const hintsBefore = await all(base, discoveryPrefix(ROOT));
    await inner.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "deleted"]], enabled: false });
    await expect(inner.commit({
      ...full, records: full.records.filter((_, i) => i !== omitted),
      discoveryRecordOrdinals: full.discoveryRecordOrdinals!.filter(i => i !== omitted),
    })).rejects.toMatchObject({ code: "ledger_attempt_superseded" });
    expect(await json(base, targetKey)).toEqual(before);
    expect(await all(base, discoveryPrefix(ROOT))).toEqual(hintsBefore);
    expect(await json(base, a.key)).toEqual(manifestBefore);
    expect((await inner.commit(full)).rearmed).toBe(1);
    const final = await json(base, targetKey);
    expect(final.state).toBe("committed");
    expect(final.discoveryMembership.writtenRecordOrdinals).toEqual([0, 1]);
    expect(final.discovery.candidate.manifests).toEqual([a]);
    expect(await json(base, a.key)).toEqual(manifestBefore);
    expect((await deliverPrepared(deps(store, inner), TENANT, p)).outcome).toBe("replay");
  });

  for (const format of [16, 17]) for (const enabled of [false, true]) test(`legacy ${format}-field committed receipt replays after upgrade (enabled=${enabled})`, async () => {
    const store = fresh(), p = await fixture();
    await deliverPrepared(deps(store), TENANT, p);
    const key = keys.batch(p.originId, p.batchId), legacy = await json(store, key);
    if (format === 17) {
      legacy.discovery.candidate.writtenRecordOrdinals = legacy.discoveryMembership.writtenRecordOrdinals;
      legacy.discovery.digest = discoveryDigest(legacy.discovery.candidate);
      legacy.discovery.key = discoveryKey(ROOT, legacy.discovery.candidate);
      await store.put(objectKey(legacy.discovery.key), new TextEncoder().encode(JSON.stringify(legacy.discovery.candidate)));
    }
    expect(Object.keys(legacy.discovery.candidate)).toHaveLength(format);
    delete legacy.discoveryMembership; delete legacy.discoveryRecordCount; delete legacy.discoveryWriteOrdinals;
    await store.put(objectKey(key), new TextEncoder().encode(JSON.stringify(legacy)));
    const before = await all(store, ROOT);
    const ledger = enabled ? ledgerOn(store) : s3Ledger(store, ROOT);
    const result = await deliverPrepared(deps(store, ledger), TENANT, p);
    expect(result.outcome).toBe("replay");
    expect(result.receipt.receiptId).toBe(p.receipt.receiptId);
    expect(await json(store, key)).toEqual(legacy);
    expect(await all(store, ROOT)).toEqual(before);
  });

  for (const format of [16, 17]) for (const enabled of [false, true]) for (const deleted of [false, true]) test(`legacy ${format}-field pending receipt refuses ambiguous recovery after upgrade (enabled=${enabled}, deleted=${deleted})`, async () => {
    const base = fresh(), p = await fixture(), key = keys.batch(p.originId, p.batchId);
    const store = wrap(base, async (k, b, o) => {
      if (String(k) === key && JSON.parse(new TextDecoder().decode(b)).state === "committed")
        throw new ObjectStoreError("transient", "fs", "legacy final CAS interrupted");
      return base.put(k, b, o);
    });
    await expect(deliverPrepared(deps(store), TENANT, p)).rejects.toThrow();
    const legacy = await json(base, key);
    if (format === 17) {
      legacy.discovery.candidate.writtenRecordOrdinals = legacy.discoveryMembership.writtenRecordOrdinals;
      legacy.discovery.digest = discoveryDigest(legacy.discovery.candidate);
      legacy.discovery.key = discoveryKey(ROOT, legacy.discovery.candidate);
      await base.put(objectKey(legacy.discovery.key), new TextEncoder().encode(JSON.stringify(legacy.discovery.candidate)));
    }
    expect(Object.keys(legacy.discovery.candidate)).toHaveLength(format);
    delete legacy.discoveryMembership; delete legacy.discoveryRecordCount; delete legacy.discoveryWriteOrdinals;
    await base.put(objectKey(key), new TextEncoder().encode(JSON.stringify(legacy)));
    const ledger = enabled ? ledgerOn(base) : s3Ledger(base, ROOT);
    if (deleted) await ledger.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"], ["claude", "sess-2"]], enabled: false });
    await expect(deliverPrepared(deps(base, ledger), TENANT, p)).rejects.toMatchObject({
      cause_code: enabled ? "ledger_discovery_membership_unproven" : "ledger_discovery_required",
    });
    expect(await json(base, key)).toEqual(legacy);
  });

  test("discovery flag rollback replays new committed membership receipts", async () => {
    const store = fresh(), p = await fixture();
    await deliverPrepared(deps(store), TENANT, p);
    const key = keys.batch(p.originId, p.batchId), before = await json(store, key);
    expect(before.discoveryMembership.writtenRecordOrdinals).toEqual([0, 1]);
    expect((await deliverPrepared(deps(store, s3Ledger(store, ROOT)), TENANT, p)).outcome).toBe("replay");
    expect(await json(store, key)).toEqual(before);
  });

  for (const seeded of [false, true]) test(`live kept aliases refuse before every canonical mutation (seeded=${seeded})`, async () => {
    const base = fresh(), prefix = `${ROOT}/${TENANT.orgId}/v1`;
    let armed = false, canonicalPuts = 0;
    const store = wrap(base, async (k, b, o) => {
      if (armed && String(k).startsWith(prefix)) canonicalPuts++;
      return base.put(k, b, o);
    });
    const d = deps(store);
    if (seeded) await deliverPrepared(d, TENANT, await prepareDelivery(TENANT,
      await batch([record({ record_id: "seed", session_id: "live:x" })], { batch_id: "seed" })));
    const snapshot = async () => Promise.all((await all(base, prefix)).map(async (key) => ({ key, version: (await base.head(objectKey(key)))!.version })));
    const before = await snapshot();
    const p = await prepareDelivery(TENANT, await batch([
      record({ record_id: "live-a", session_id: "live:x" }),
      record({ record_id: "live-b", session_id: "live?x" }),
    ]));
    armed = true;
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    expect(canonicalPuts).toBe(0);
    expect(await snapshot()).toEqual(before);
    expect((await json(base, keys.batch(p.originId, p.batchId))).discovery).toBeUndefined();
  });

  for (const reenableAlias of [false, true]) test(`deleted raw alias and live writer retain exact membership over repeated recovery (reenabled=${reenableAlias})`, async () => {
    const base = fresh(), deletedAlias = "alias:x", writtenAlias = "alias?x";
    const p = await prepareDelivery(TENANT, await batch([
      record({ record_id: "alias-deleted", session_id: deletedAlias }),
      record({ record_id: "alias-written", session_id: writtenAlias }),
    ]));
    let failures = 2;
    const targetKey = keys.batch(p.originId, p.batchId), commits: CommitInput[] = [];
    const store = wrap(base, async (k, b, o) => {
      if (String(k) === targetKey && JSON.parse(new TextDecoder().decode(b)).state === "committed" && failures > 0) {
        failures--; throw new ObjectStoreError("transient", "fs", "final CAS interrupted");
      }
      return base.put(k, b, o);
    });
    const inner = ledgerOn(store), ledger = { ...inner, commit: async (i: CommitInput) => { commits.push(i); return inner.commit(i); } };
    const d = deps(store, ledger);
    await inner.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", deletedAlias]], enabled: false });
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const pending = await json(base, targetKey), original = pending.discovery;
    expect(original.candidate.manifests).toHaveLength(1);
    expect(original.candidate.epochs).toEqual({ [sessionKeyHash("claude", writtenAlias)]: 0 });
    const manifest = original.candidate.manifests[0].key, before = await json(base, manifest);
    if (reenableAlias) await inner.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", deletedAlias]], enabled: true });
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    expect(commits.at(-1)!.records.map(r => r.sessionId)).toEqual([writtenAlias]);
    expect(commits.at(-1)!.sessions).toEqual([["claude", writtenAlias]]);
    expect(failures).toBe(0); // recovery reached the injected final CAS rather than refusing an altered intent
    expect((await json(base, targetKey)).discovery).toEqual(original);
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("accepted");
    const final = await json(base, targetKey);
    expect(final.discovery).toEqual(original);
    expect(final.discovery.candidate.epochs).toEqual({ [sessionKeyHash("claude", writtenAlias)]: 0 });
    expect(final.discoveryMembership.writtenRecordOrdinals).toEqual([1]);
    expect(commits.at(-1)!.records.map(r => r.sessionId)).toEqual([writtenAlias]);
    expect(await json(base, manifest)).toEqual(before);
    expect(await base.head(objectKey(keys.revisions(p.originId, "alias-deleted")))).toBeUndefined();
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("replay");
  });

  test("changed privacy generation cannot rebind a prior attempt's deduped bytes", async () => {
    const base = fresh(), p = await fixture(); let fail = true;
    const store = wrap(base, async (k, b, o) => {
      if (fail && String(k).includes("/ledger/batches/") && new TextDecoder().decode(b).includes('"state":"committed"')) {
        fail = false; throw new ObjectStoreError("transient", "fs", "crash");
      }
      return base.put(k, b, o);
    });
    const ledger = ledgerOn(store), d = deps(store, ledger);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    const before = await json(base, keys.batch(p.originId, p.batchId));
    await ledger.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"]], enabled: false });
    await ledger.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"]], enabled: true });
    await expect(deliverPrepared(d, TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_recovery_fenced" });
    expect((await json(base, keys.batch(p.originId, p.batchId))).claimToken).toBe(before.claimToken);
    expect(await all(base, discoveryPrefix(ROOT))).toHaveLength(1);
  });

  test("a lost locator PUT answer can be retried by the exact commit without rotating authority", async () => {
    const base = fresh(), p = await fixture(); let fail = true; let captured: CommitInput | undefined;
    const store = wrap(base, async (k, b, o) => {
      const ack = await base.put(k, b, o);
      if (fail && String(k).startsWith(`${discoveryPrefix(ROOT)}/`)) { fail = false; throw new ObjectStoreError("transient", "fs", "lost locator ACK"); }
      return ack;
    });
    const inner = ledgerOn(store), ledger = { ...inner, commit: async (i: CommitInput) => { captured = i; return inner.commit(i); } };
    await expect(deliverPrepared(deps(store, ledger), TENANT, p)).rejects.toThrow();
    const pending = await json(base, keys.batch(p.originId, p.batchId));
    expect(await all(base, discoveryPrefix(ROOT))).toEqual([pending.discovery.key]);
    await inner.commit(captured!);
    const final = await json(base, keys.batch(p.originId, p.batchId));
    expect(final.state).toBe("committed");
    expect(final.claimToken).toBe(pending.claimToken);
    expect(final.discovery).toEqual(pending.discovery);
    expect(await all(base, discoveryPrefix(ROOT))).toEqual([pending.discovery.key]);
  });

  test("a delayed direct commit retry may populate an already listed old minute", async () => {
    const base = fresh(), p = await fixture(); let fail = true, clock = 120_000; let captured: CommitInput | undefined;
    const store = wrap(base, async (k, b, o) => {
      if (fail && String(k).startsWith(`${discoveryPrefix(ROOT)}/`)) { fail = false; throw new ObjectStoreError("transient", "fs", "crash"); }
      return base.put(k, b, o);
    });
    const inner = ledgerOn(store, () => clock);
    const ledger = { ...inner, commit: async (i: CommitInput) => { captured = i; return inner.commit(i); } };
    await expect(deliverPrepared(deps(store, ledger), TENANT, p)).rejects.toThrow();
    expect(await all(base, discoveryPrefix(ROOT))).toEqual([]); // a scanner could have passed this minute
    clock = 600_000;
    await inner.commit(captured!);
    const hints = await all(base, discoveryPrefix(ROOT));
    expect(hints).toHaveLength(1);
    expect(hints[0]).toContain("/t=197001010002/"); // NOT a sealed partition; later readers must revisit
    expect((await json(base, hints[0]!)).discoveredAtMs).toBe(120_000);
  });

  for (const changed of [false, true]) test(`final CAS fallback requires the exact intent (changed=${changed})`, async () => {
    const base = fresh(), p = await fixture(); let armed = true;
    const store = wrap(base, async (k, b, o) => {
      if (armed && String(k).includes("/ledger/batches/") && new TextDecoder().decode(b).includes('"state":"committed"')) {
        armed = false;
        const doc = JSON.parse(new TextDecoder().decode(b));
        if (changed) {
          // Change valid intent bytes while retaining the claim's canonical pin.
          doc.discovery.candidate.discoveredAtMs += 1;
          doc.discovery.digest = discoveryDigest(doc.discovery.candidate);
          doc.discoveryMembership.intentDigest = doc.discovery.digest;
          doc.discovery.key = doc.discovery.key.replace(/[^/]+\.json$/, `${doc.discovery.digest}.json`);
        }
        await base.put(k, new TextEncoder().encode(JSON.stringify(doc)), o);
        throw new ObjectStoreError("precondition_failed", "fs", "synthetic competing completion");
      }
      return base.put(k, b, o);
    });
    if (changed) await expect(deliverPrepared(deps(store), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_attempt_superseded" });
    else expect((await deliverPrepared(deps(store), TENANT, p)).outcome).toBe("accepted");
  });

  test("lost final ACK replays the committed attempt, not another locator", async () => {
    const base = fresh(), p = await fixture(); let fail = true;
    const store = wrap(base, async (k, b, o) => {
      const ack = await base.put(k, b, o);
      if (fail && String(k).includes("/ledger/batches/") && new TextDecoder().decode(b).includes('"state":"committed"')) {
        fail = false; throw new ObjectStoreError("transient", "fs", "lost ACK");
      }
      return ack;
    });
    const d = deps(store);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("replay");
    expect(await all(base, discoveryPrefix(ROOT))).toHaveLength(1);
  });

  for (const markerFailure of [false, true]) test(`all-deleted retry cannot retire an outstanding PUT across sweep completion (marker failure=${markerFailure})`, async () => {
    const base = fresh(), prefix = `${ROOT}/${TENANT.orgId}/v1`;
    const p = await prepareDelivery(TENANT, await batch([record({ record_id: "late" })]));
    let started!: () => void, release!: () => void, paused = false, failMarker = false;
    let captured: CommitInput | undefined;
    let retryAcknowledged = false, retryError: unknown, pendingBeforeRetry: unknown;
    const writing = new Promise<void>((resolve) => { started = resolve; });
    const resume = new Promise<void>((resolve) => { release = resolve; });
    const marker = keys.rearm(p.originId, "claude", "sess-1");
    const store = wrap(base, async (k, b, o) => {
      if (!paused && String(k).startsWith(prefix + "/")) {
        paused = true; started(); await resume;
      }
      if (failMarker && String(k) === marker) {
        failMarker = false; throw new ObjectStoreError("transient", "fs", "marker unavailable");
      }
      if (String(k) === keys.batch(p.originId, p.batchId) && new TextDecoder().decode(b).includes('"state":"committed"'))
        expect(await base.head(objectKey(marker))).toBeDefined();
      return base.put(k, b, o);
    });
    const inner = ledgerOn(store);
    const interrupted = deliverPrepared(deps(store, { ...inner, commit: async (i: CommitInput) => { captured = i; throw new Error("before first intent"); } }), TENANT, p)
      .then(() => { throw new Error("expected interruption"); }, () => {});
    try {
      await Promise.race([writing, interrupted.then(() => { throw new Error("writer never paused"); })]);
      await inner.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"]], enabled: false });
      pendingBeforeRetry = await json(base, keys.batch(p.originId, p.batchId));
      // A previous erasure obligation is fully swept while this PUT is outstanding.
      await s3LedgerObjects(store, ROOT, { nowMs: () => 100_000 }).writeRearm(marker, {
        originId: p.originId, source: "claude", sessionId: "sess-1", workspaceId: TENANT.workspaceId,
        machineId: liveMachineId(TENANT.workspaceId, p.originId, TENANT.userId),
      });
      const sweep = () => sweepRearmMarkers({ store, eraser: storeEraser(store) }, { keyRoot: ROOT, bucket: canonical.bucket,
        now: () => Date.now() + 600_000 });
      expect((await sweep()).counts.erased).toBe(1);
      expect((await sweep()).counts.alreadyDone).toBe(1);
      await deliverPrepared(deps(store, inner), TENANT, p).then(() => { retryAcknowledged = true; }, (e) => { retryError = e; });
      // Sweep AGAIN after retry has answered, still before the original PUT lands.
      // The broken fast-ACK path creates a new marker here, which is now completed.
      const afterRetry = await sweep();
      expect(afterRetry.counts.erased + afterRetry.counts.alreadyDone).toBe(1);
      expect((await sweep()).counts.alreadyDone).toBe(1);
      expect(captured).toBeUndefined(); // no completion proof: the original writer is still paused
    } finally { release(); await interrupted; }
    expect(captured).toBeDefined();
    expect(retryAcknowledged).toBe(false);
    expect(retryError).toMatchObject({ cause_code: "ledger_discovery_recovery_unproven" });
    const pending = await json(base, keys.batch(p.originId, p.batchId));
    expect(pending).toEqual(pendingBeforeRetry);
    expect(pending.state).toBe("pending");
    expect(pending.discovery).toBeUndefined();
    expect(pending.discoveryWriteOrdinals).toEqual([0]);
    const versions = await Promise.all((await all(base, prefix)).map(async (k) => [k, (await base.head(objectKey(k)))!.version]));
    expect(versions.length).toBeGreaterThan(0);
    const previousMarker = await json(base, marker);
    await expect(deliverPrepared(deps(store, inner), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_recovery_unproven" });
    expect(await json(base, keys.batch(p.originId, p.batchId))).toEqual(pending);
    failMarker = markerFailure;
    if (markerFailure) {
      await expect(inner.commit(captured!)).rejects.toThrow();
      expect(await json(base, keys.batch(p.originId, p.batchId))).toEqual(pending);
      expect(await json(base, marker)).toEqual(previousMarker);
    }
    // Only the original server writer's completed refs can settle its pending claim.
    expect((await inner.commit(captured!)).rearmed).toBe(1);
    expect((await json(base, marker)).atMs).toBeGreaterThan(previousMarker.atMs);
    expect(await base.head(objectKey(marker))).toBeDefined();
    expect((await json(base, keys.batch(p.originId, p.batchId))).state).toBe("committed");
    expect(await all(base, discoveryPrefix(ROOT))).toEqual([]);
    expect(await Promise.all((await all(base, prefix)).map(async (k) => [k, (await base.head(objectKey(k)))!.version]))).toEqual(versions);
    expect((await deliverPrepared(deps(store, inner), TENANT, p)).outcome).toBe("replay");
    const swept = await sweepRearmMarkers({ store, eraser: storeEraser(store) }, { keyRoot: ROOT, bucket: canonical.bucket,
      now: () => Date.now() + 600_000 });
    expect(swept.counts.erased).toBe(1);
    expect(swept.counts.alreadyDone).toBe(0);
    expect(await all(base, prefix)).toEqual([]);
  });

  test("all-deleted recovery cannot promote an old attempt's hint; rollback refuses pending intent", async () => {
    const base = fresh(), p = await fixture(); let fail = true;
    const store = wrap(base, async (k, b, o) => {
      if (fail && String(k).includes("/ledger/batches/") && new TextDecoder().decode(b).includes('"state":"committed"')) {
        fail = false; throw new ObjectStoreError("transient", "fs", "crash");
      }
      return base.put(k, b, o);
    });
    const ledger = ledgerOn(store), d = deps(store, ledger);
    await expect(deliverPrepared(d, TENANT, p)).rejects.toThrow();
    await expect(deliverPrepared(deps(store, s3Ledger(store, ROOT)), TENANT, p)).rejects.toThrow();
    await ledger.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"], ["claude", "sess-2"]], enabled: false });
    const pending = await json(base, keys.batch(p.originId, p.batchId));
    expect((await deliverPrepared(d, TENANT, p)).outcome).toBe("accepted");
    const final = await json(base, keys.batch(p.originId, p.batchId));
    expect(final.claimToken).toBe(pending.claimToken);
    expect(final.discovery).toBeUndefined();
    for (const id of ["sess-1", "sess-2"]) expect(await base.head(objectKey(keys.rearm(p.originId, "claude", id)))).toBeDefined();
    expect(final.discoveryMembership).toBeUndefined(); // no old locator has a committed intent to bind
  });

  test("all-deleted legacy pending state without writer settlement refuses retirement", async () => {
    const store = fresh(), p = await fixture(), inner = ledgerOn(store);
    await expect(deliverPrepared(deps(store, { ...inner, commit: async () => { throw new Error("before intent"); } }), TENANT, p)).rejects.toThrow();
    const key = objectKey(keys.batch(p.originId, p.batchId));
    const pending = await json(store, String(key));
    delete pending.discoveryWriteOrdinals;
    await store.put(key, new TextEncoder().encode(JSON.stringify(pending)));
    await inner.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"], ["claude", "sess-2"]], enabled: false });
    await expect(deliverPrepared(deps(store, inner), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_recovery_unproven" });
    expect(await json(store, String(key))).toEqual(pending);
  });

  test("a commit fenced after writing emits no candidate for the now-deleted bytes", async () => {
    const store = fresh(), p = await fixture(), inner = ledgerOn(store);
    const ledger = { ...inner, commit: async (i: CommitInput) => {
      await inner.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"], ["claude", "sess-2"]], enabled: false });
      return inner.commit(i);
    } };
    const result = await deliverPrepared(deps(store, ledger), TENANT, p);
    expect(result.stats.rearmed).toBe(2);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
    expect((await json(store, keys.batch(p.originId, p.batchId))).discovery).toBeUndefined();
  });

  test("an all-deleted settled attempt replays without republishing its captured references", async () => {
    const store = fresh(), p = await fixture(), inner = ledgerOn(store); let old: CommitInput | undefined;
    const capture = { ...inner, commit: async (i: CommitInput) => { old = i; throw new Error("crash"); } };
    await expect(deliverPrepared(deps(store, capture), TENANT, p)).rejects.toThrow();
    await inner.setSessionUploads({ tenant: TENANT, originId: p.originId, sessions: [["claude", "sess-1"], ["claude", "sess-2"]], enabled: false });
    await expect(deliverPrepared(deps(store, inner), TENANT, p)).rejects.toMatchObject({ cause_code: "ledger_discovery_recovery_unproven" });
    expect(await inner.commit(old!)).toEqual({ rearmed: 2 });
    const before = await all(store, discoveryPrefix(ROOT));
    expect(await inner.commit(old!)).toEqual({ rearmed: 0 });
    expect(await all(store, discoveryPrefix(ROOT))).toEqual(before);
  });

  test("candidate decoding refuses mutated bindings, unknown creation claims and malformed versions", async () => {
    const store = fresh(), p = await fixture(); await deliverPrepared(deps(store), TENANT, p);
    const doc = await json(store, keys.batch(p.originId, p.batchId));
    const intent: DiscoveryIntent = doc.discovery;
    for (const patch of [{ creation: { kind: "authenticated", createdAtMs: 1 } }, { canonical: { ...canonical, provider: "http" } },
      { discoveredAtMs: -1 }, { manifests: [] }, { excludedRecordOrdinals: [-1] },
      { writtenRecordOrdinals: [] }]) {
      const candidate = { ...intent.candidate, ...patch } as typeof intent.candidate;
      expect(validDiscoveryIntent({ ...intent, candidate, digest: discoveryDigest(candidate), key: discoveryKey(ROOT, candidate) })).toBe(false);
    }
    expect(validBatch({ ...doc, discoveryRecordCount: 0 })).toBe(false);
    for (const ordinals of [[], [0, 0], [-1], [2, 3]]) expect(validBatch({ ...doc,
      discoveryMembership: { intentDigest: intent.digest, writtenRecordOrdinals: ordinals } })).toBe(false);
    expect(validBatch({ ...doc, discoveryMembership: { ...doc.discoveryMembership, intentDigest: "0".repeat(64) } })).toBe(false);
    for (const field of ["claimToken", "originId", "fenceVersion", "resets", "epochs", "discoveryStale"]) {
      const changed = structuredClone(doc);
      changed[field] = field === "epochs" ? {} : field === "discoveryStale" ? [0] : typeof changed[field] === "number" ? changed[field] + 1 : "different";
      expect(validBatch(changed)).toBe(false);
    }
  });

  test("untrusted references and omitted enabled refs refuse before revision merge or locator", async () => {
    const store = fresh(), p = await fixture(), inner = ledgerOn(store);
    let captured: CommitInput | undefined;
    const capture = { ...inner, commit: async (input: CommitInput) => { captured = input; throw new Error("capture"); } };
    await expect(deliverPrepared(deps(store, capture), TENANT, p)).rejects.toThrow();
    expect(captured?.discoveryManifests).toHaveLength(2);
    const good = captured!;
    for (const ordinals of [undefined, [0], [1, 0], [2, 3]]) {
      await expect(inner.commit({ ...good, discoveryRecordOrdinals: ordinals })).rejects.toMatchObject({ code: "ledger_discovery_input_refused" });
    }
    const first = good.discoveryManifests![0]!;
    for (const refs of [undefined, [], [{ ...first, key: first.key.replace(`/${TENANT.orgId}/`, "/foreign-org/") }, good.discoveryManifests![1]!],
      [{ ...first, version: {} }, good.discoveryManifests![1]!], [{ ...first, revision: 0 }, good.discoveryManifests![1]!], Array(65).fill(first)]) {
      await expect(inner.commit({ ...good, discoveryManifests: refs })).rejects.toMatchObject({ code: "ledger_discovery_input_refused" });
    }
    await expect(inner.commit({ ...good, records: [], discoveryManifests: undefined })).rejects.toMatchObject({ code: "ledger_discovery_input_refused" });
    expect(await all(store, keys.revisionsRoot)).toEqual([]);
    expect(await all(store, discoveryPrefix(ROOT))).toEqual([]);
    await inner.commit(good);
  });

  test("discovery uses the ledger store while canonical refs identify a separately configured store", async () => {
    const main = fresh(), ledger = fresh(), routed = ledgerRoutedStore(main, ledger, ROOT), p = await fixture();
    await deliverPrepared(deps(routed), TENANT, p);
    const doc = await json(ledger, keys.batch(p.originId, p.batchId));
    expect(isLedgerKey(ROOT, doc.discovery.key)).toBe(true);
    expect(ledgerListScope(ROOT, discoveryPrefix(ROOT))).toBe("ledger");
    expect(await all(main, discoveryPrefix(ROOT))).toEqual([]);
    expect(await all(ledger, discoveryPrefix(ROOT))).toEqual([doc.discovery.key]);
    for (const r of doc.discovery.candidate.manifests) {
      expect(await main.head(objectKey(r.key))).toBeDefined();
      expect(await ledger.head(objectKey(r.key))).toBeUndefined();
    }
  });
});
