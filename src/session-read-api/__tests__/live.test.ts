/** GET /v1/sessions/:id/live over chunks and manifests the real ingest writer stored (fs object store). */
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { request as httpRequest } from "node:http";
import { zstdDecompressSync } from "node:zlib";
import type { AddressInfo } from "node:net";
import { createReadApi, type ReadApiDeps } from "../app.ts";
import type { CanonicalDeps, CanonicalIdentity, CanonicalPointer } from "../canonical.ts";
import { LiveSlots, liveBody, liveFrames, livePollMs, type LiveStats } from "../live-stream.ts";
import { LIVE_CATCHUP_CHUNKS, LIVE_CURSOR_PREFIX, LIVE_FOLLOW_BYTES, LIVE_MANIFEST_ENTRY_BYTES, LIVE_WINDOW_CHUNKS, LiveBusy, LiveLoadsBusy, LiveResync, LiveTail, SharedManifests, liveManifestLoadsRunning, sharedManifests } from "../live-tail.ts";
import { objectStoreManifestReader } from "../../../packages/pipeline/src/lib/pipeline/adapter.ts";
import { readApiHttpServer, writeBody } from "../server.ts";
import { EventEmitter } from "node:events";
import type { ServerResponse } from "node:http";
import type { Liveness, ShapedEvent } from "../page.ts";
import type { SearchServiceBinding } from "../../session-pipeline/search-adapter.ts";
import { canonicalManifestIdentity } from "../../shared/manifest-identity.ts";
import { objectKey, readAll, type ManifestV1, type ObjectStore } from "../../shared/vendor.ts";
import { prepareDelivery } from "../../session-ingest/vendor/delivery/prepare.ts";
import { writeBatchObjects } from "../../session-ingest/writer.ts";
import { TENANT, batch, record, scratchStore } from "../../session-ingest/__tests__/support.ts";
import { ID as SF_ID, T0 as SF_T0, USER, activity, decompress as sfDecompress, exportStreamScope, type Line } from "./stream-fixture.ts";

const cleanup: Array<() => void> = [];
afterEach(() => cleanup.splice(0).forEach((f) => f()));
const ID: CanonicalIdentity = { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, source: "claude", sessionId: "sess-1" };
const signal = new AbortController().signal;
const T0 = 1_761_955_200_000;

async function fixture(now?: () => Date) {
  const fs = scratchStore();
  cleanup.push(fs.done);
  const reads = { gets: 0, heads: 0 };
  const store = new Proxy(fs.store, {
    get(target, name) {
      const value = Reflect.get(target, name) as unknown;
      if (typeof value !== "function") return value;
      return (...args: unknown[]) => {
        if (name === "getObject") reads.gets++;
        if (name === "head") reads.heads++;
        return (value as (...a: unknown[]) => unknown).apply(target, args);
      };
    },
  }) as ObjectStore;
  let n = 0;
  const put = async (id: string, text: string, over: Record<string, unknown> = {}, payload: Record<string, unknown> | null = {}, origin?: string) => {
    const p = await prepareDelivery(TENANT, await batch(
      [record({ record_id: id, payload: payload === null ? null : { role: "assistant", text, ts_ms: T0 + ++n * 1000, ...payload }, ...over } as never)], { batch_id: `b-${++n}`, ...(origin ? { origin_id: origin } : {}) } as never));
    await writeBatchObjects({ store: fs.store, keyRoot: "96bulls", sleep: async () => {}, ...(now ? { now } : {}) },
      { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, userId: TENANT.userId, originId: p.originId, batchDigest: p.batchDigest, records: p.records });
  };
  const state = { pointers: [] as CanonicalPointer[], fenced: false, erased: false };
  const index = async () => {
    const listed = await fs.store.list(objectKey("96bulls/org-a/v1"));
    state.pointers = await Promise.all(listed.items.filter((x) => String(x.key).endsWith("manifest.json")).map(async (x) => {
      const m = JSON.parse(new TextDecoder().decode(await readAll((await fs.store.getObject(x.key)).body))) as ManifestV1;
      const c = canonicalManifestIdentity(m);
      return { org_id: ID.orgId, workspace_id: ID.workspaceId, harness: m.session.harness, session_id: c.sessionId, machine_id: c.machineId, user_id: TENANT.userId,
        storage_provider: "s3", bucket: "fixture", manifest_key: String(x.key), content_sha256: m.raw.content_sha256, raw_format: "ndjson", revision: m.revision, deleted_at: null };
    }));
  };
  const canonical: CanonicalDeps = {
    pointers: async () => state.pointers, store, provider: "s3", bucket: "fixture",
    prefix: { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" },
    decompress: (b, max) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: max })),
  };
  const manifests = sharedManifests(canonical, 0);
  const tail = () => new LiveTail({ canonical: () => canonical, manifests }, ID);
  return { put, index, state, canonical, tail, reads };
}
const texts = (events: ShapedEvent[]) => events.map((e) => e.content);
async function opened(f: Awaited<ReturnType<typeof fixture>>, cursor?: string) {
  const tail = f.tail();
  expect(await tail.refresh(signal)).toBe(true);
  return { tail, first: await tail.open(signal, cursor) };
}

describe("LiveTail", () => {
  test("legacy absent and unknown native metadata do not produce a display revision", async () => {
    const f = await fixture(() => new Date(T0));
    await f.put("legacy-block", "Synthetic legacy block", { revision: 1 }, { ts_ms: T0 });
    await f.index();
    const { tail, first } = await opened(f);
    expect(first.events).toHaveLength(1);
    expect(first.events[0]).not.toHaveProperty("nativeKind");
    const before = tail.cursor();
    await f.put("legacy-block", "Synthetic legacy block", { revision: 2 },
      { kind: "future_native_kind", ts_ms: T0 });
    const advance = await tail.poll(signal);
    expect(advance).not.toBeNull();
    expect(advance!.events).toEqual([]);
    expect(advance!.removed).toEqual([]);
    expect(tail.cursor()).not.toBe(before);
    expect(await tail.poll(signal)).toBeNull();
  });

  test("a native-kind-only revision emits even when all legacy display fields are unchanged", async () => {
    const f = await fixture(() => new Date(T0));
    await f.put("native-block", "Synthetic block", { revision: 1 }, { kind: "text", ts_ms: T0 });
    await f.index();
    const { tail, first } = await opened(f);
    expect(first.events).toHaveLength(1);
    expect(first.events[0]!.nativeKind).toBe("text");
    await f.put("native-block", "Synthetic block", { revision: 2 }, { kind: "thinking", ts_ms: T0 });
    const next = await tail.poll(signal);
    expect(next).not.toBeNull();
    expect(next!.events).toHaveLength(1);
    expect(next!.events[0]!.nativeKind).toBe("thinking");
    const { nativeKind: beforeKind, ...before } = first.events[0]!;
    const { nativeKind: afterKind, ...after } = next!.events[0]!;
    expect(after).toEqual(before);
    expect(next!.removed).toEqual([]);
    expect(await tail.poll(signal)).toBeNull();
  });

  test("shows a stored chunk before any indexing has caught up, reading only that chunk", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail, first } = await opened(f);
    expect(texts(first.events)).toEqual(["one"]);
    expect(tail.complete).toBe(true);
    expect(await tail.poll(signal)).toBeNull();
    f.reads.gets = 0;
    await f.put("r2", "two"); // the pointer still names revision 1
    const next = await tail.poll(signal);
    expect(texts(next!.events)).toEqual(["two"]);
    expect(next!.removed).toEqual([]);
    expect(f.reads.gets).toBe(2); // the manifest and the one new chunk
    f.reads.gets = 0;
    expect(await tail.poll(signal)).toBeNull();
    expect(f.reads.gets).toBe(0);
  });

  test("a resumed cursor returns exactly what was stored while nobody was connected", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail } = await opened(f);
    const cursor = tail.cursor();
    expect(cursor.startsWith(LIVE_CURSOR_PREFIX)).toBe(true);
    await f.put("r2", "two"); await f.put("r3", "three");
    expect(texts((await opened(f, cursor)).first.events)).toEqual(["two", "three"]);
    const current = (await opened(f, cursor)).tail.cursor();
    expect((await opened(f, current)).first.events).toEqual([]);
  });

  test("a session of many small uploads opens on the newest of them, in order, and resumes within a bound", async () => {
    const f = await fixture();
    await f.put("r0", "first"); await f.index();
    const start = (await opened(f)).tail.cursor();
    const total = LIVE_CATCHUP_CHUNKS + 1;
    for (let i = 1; i < total; i++) await f.put(`r${i}`, `t${i}`);
    const resumed = await opened(f, start); // exactly the bound
    expect(texts(resumed.first.events)).toEqual(Array.from({ length: total - 1 }, (_, i) => `t${i + 1}`));
    await f.index(); // a fresh stream opens no further back than its pointer: here the newest chunk
    f.reads.gets = 0;
    const { tail, first } = await opened(f);
    expect(tail.complete).toBe(false);
    expect(texts(first.events)).toEqual(Array.from({ length: LIVE_WINDOW_CHUNKS }, (_, i) => `t${total - LIVE_WINDOW_CHUNKS + i}`));
    expect(f.reads.gets).toBeLessThanOrEqual(LIVE_WINDOW_CHUNKS + 1);
    await f.put("last", "one too many");
    await expect(opened(f, start)).rejects.toThrow("too_far_behind");
  }, 60_000);

  test("opening reaches back to the indexed generation, so nothing falls between /events and the stream", async () => {
    const f = await fixture();
    await f.put("r0", "indexed"); await f.index();
    const behind = LIVE_WINDOW_CHUNKS + 40;
    for (let i = 1; i <= behind; i++) await f.put(`r${i}`, `t${i}`); // stored, but the index still names r0
    const { tail, first } = await opened(f);
    expect(texts(first.events)).toEqual(Array.from({ length: behind }, (_, i) => `t${i + 1}`));
    expect(tail.complete).toBe(false); // r0 itself comes from /events
    await f.put("next", "after");
    expect(texts((await tail.poll(signal))!.events)).toEqual(["after"]);
    for (let i = behind + 1; i <= LIVE_CATCHUP_CHUNKS + 1; i++) await f.put(`r${i}`, `t${i}`);
    await expect(opened(f)).rejects.toThrow("index_behind");
    await f.index();
    expect(texts((await opened(f)).first.events).length).toBe(LIVE_WINDOW_CHUNKS);
  }, 60_000);

  test("a stretched opening stays charged for its whole batch until the stream has sent it", async () => {
    const f = await fixture();
    await f.put("r0", "indexed"); await f.index();
    for (let i = 1; i <= LIVE_WINDOW_CHUNKS + 40; i++) await f.put(`r${i}`, `t${i} ${"x".repeat(2000)}`);
    const charged: number[] = [];
    const tail = f.tail(); tail.reserve = (b) => { charged.push(b); return true; };
    expect(await tail.refresh(signal)).toBe(true);
    const first = await tail.open(signal);
    expect(first.events.length).toBe(LIVE_WINDOW_CHUNKS + 40); // more than the window it keeps
    const batch = first.events.reduce((n, e) => n + JSON.stringify(e).length, 0);
    const held = tail.heldBytes();
    expect(held).toBeGreaterThanOrEqual(batch); // a stream that stalls now still has its batch charged
    expect(charged.at(-1)).toBe(held);
    tail.delivered();
    expect(charged.at(-1)!).toBeLessThanOrEqual(held - batch);
  }, 60_000);

  test("manifest bodies are charged before they are read, and at most four are read at once (the rest are refused, not queued)", async () => {
    const f = await fixture();
    for (let i = 0; i < 5; i++) await f.put(`r${i}`, `t${i}`);
    await f.index();
    const cold = () => new LiveTail({ canonical: () => f.canonical, manifests: sharedManifests(f.canonical, 0) }, ID);
    const refused = cold(); refused.reserve = () => false;
    expect(await refused.refresh(signal)).toBe(true);
    f.reads.gets = 0;
    await expect(refused.open(signal)).rejects.toBeInstanceOf(LiveBusy);
    expect(f.reads.gets).toBe(0); // the manifest was only HEADed
    const store = f.canonical.store, original = store.getObject.bind(store);
    let running = 0, most = 0;
    store.getObject = (async (key: Parameters<typeof original>[0], opts?: Parameters<typeof original>[1]) => {
      const manifest = String(key).endsWith("manifest.json");
      if (manifest) { running++; most = Math.max(most, running); await Bun.sleep(20); }
      try { return await original(key, opts); } finally { if (manifest) running--; }
    }) as typeof store.getObject;
    try {
      const tails = Array.from({ length: 12 }, cold);
      const results = await Promise.allSettled(tails.map(async (t) => { expect(await t.refresh(signal)).toBe(true); return t.open(signal); }));
      const refusedNow = results.filter((r) => r.status === "rejected");
      expect(refusedNow.every((r) => (r as PromiseRejectedResult).reason instanceof LiveLoadsBusy)).toBe(true);
      expect(results.filter((r) => r.status === "fulfilled").length).toBeGreaterThan(0);
      // Every refused stream opens once the slots are free again.
      for (const [i, r] of results.entries()) if (r.status === "rejected") await tails[i]!.open(signal);
    } finally { store.getObject = original; }
    expect(most).toBeGreaterThan(1);
    expect(most).toBeLessThanOrEqual(4);
    expect(liveManifestLoadsRunning()).toBe(0);
  }, 60_000);

  const BIG = "lorem ipsum dolor ".repeat(3000); // about 54 KB: ten of them make the window trim
  test("a record whose newer revision or delete aged out of the window is not shown again", async () => {
    const f = await fixture();
    await f.put("x", "x old", { revision: 1 }); await f.put("x", "x new", { revision: 2 });
    await f.put("y", "y here", { revision: 1 }); await f.put("y", "", { revision: 2, operation: "delete" }, null);
    await f.index();
    const { tail, first } = await opened(f);
    expect(texts(first.events)).toEqual(["x new"]);
    for (let i = 0; i < 14; i++) { await f.put(`big${i}`, `b${i} ${BIG}`); await tail.poll(signal); }
    const held = [...(tail as unknown as { sources: Map<string, { window: { records: { record_id: string }[] }[] }> }).sources.values()]
      .flatMap((s) => s.window).flatMap((w) => w.records).map((r) => r.record_id);
    expect(held).not.toContain("x"); // both revisions have aged out
    await f.put("x", "x old", { revision: 1 }); // a stale copy stored again
    await f.put("y", "y here", { revision: 1 });
    const next = await tail.poll(signal);
    expect(texts(next!.events)).toEqual([]);
    expect(next!.removed).toEqual([]);
    await f.put("x", "x newest", { revision: 3 }); // a real revision still shows
    expect(texts((await tail.poll(signal))!.events)).toEqual(["x newest"]);
  }, 60_000);

  test("after a reconnect, a later revision or a delete of a record from before the window is a resync", async () => {
    const f = await fixture();
    await f.put("x", "x one", { revision: 1 }); await f.index();
    for (let i = 0; i < 24; i++) await f.put(`big${i}`, `b${i} ${BIG}`); // past the opening window
    await f.index();
    const cursor = (await opened(f)).tail.cursor();
    await f.put("x", "x two", { revision: 2 });
    await expect(opened(f, cursor)).rejects.toThrow("revision_without_history");
    const g = await fixture();
    await g.put("x", "x one", { revision: 1 }); await g.index();
    for (let i = 0; i < 24; i++) await g.put(`big${i}`, `b${i} ${BIG}`);
    await g.index();
    const at = (await opened(g)).tail.cursor();
    await g.put("x", "", { revision: 2, operation: "delete" }, null);
    await expect(opened(g, at)).rejects.toThrow("deleted_earlier_event");
  }, 60_000);

  test("an opening is charged before it reads: of two concurrent opens under a small budget, one is refused", async () => {
    const f = await fixture();
    for (let i = 0; i < 6; i++) await f.put(`r${i}`, `t${i} ${BIG}`);
    await f.index();
    const probe = await opened(f);
    const peak = probe.tail.heldBytes(); probe.tail.delivered();
    const slots = new LiveSlots(10, 10, Date.now, Math.ceil(peak * 1.5));
    const tails = [f.tail(), f.tail()];
    f.reads.gets = 0;
    const results = await Promise.allSettled(tails.map(async (t) => {
      const lease = slots.take("u")!; t.reserve = (b) => lease.charge(b);
      expect(await t.refresh(signal)).toBe(true);
      return t.open(signal);
    }));
    expect(results.map((r) => r.status).sort()).toEqual(["fulfilled", "rejected"]);
    expect((results.find((r) => r.status === "rejected") as PromiseRejectedResult).reason).toBeInstanceOf(LiveBusy);
    expect(f.reads.gets).toBeLessThanOrEqual(6 + 2); // the refused open read no chunk
  }, 60_000);

  test("growth past the budget while following ends the stream with a resync, before it is read", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail } = await opened(f);
    const slots = new LiveSlots(10, 10, Date.now, tail.heldBytes() + 20_000);
    const lease = slots.take("u")!; tail.reserve = (b) => lease.charge(b);
    expect(lease.charge(tail.heldBytes())).toBe(true);
    await f.put("r2", "small");
    expect(texts((await tail.poll(signal))!.events)).toEqual(["small"]);
    await f.put("r3", BIG); // a second machine joining with this much would be charged the same way
    f.reads.gets = 0;
    await expect(tail.poll(signal)).rejects.toThrow("live_busy");
    expect(f.reads.gets).toBe(1); // the manifest only, not the chunk
  });

  // Machine A's copy of record x was accepted last (seat 20), before the window; machine B holds an older copy
  // (seat 5). The session (/events) shows A's; the stream must never show B's. Seated lines need the buffered
  // publication path, so these sessions are exported (stream-fixture.ts), and which machines are visible is set
  // through their pointers.
  async function seated(b: Line[], a: "upsert" | "delete" = "upsert", bigs = 24, aSeated = true) {
    const at = (i: number) => SF_T0 + i * 1000;
    const say = (machine: string, id: string, i: number, text: string, seq?: number) =>
      activity(machine, `capacity:${machine}`, "session_event", id, at(i), { role: "assistant", text }, "1", machine === "a" && !aSeated ? undefined : seq);
    const linesA: Line[] = a === "upsert" ? [say("a", "x", 0, "x from A", 20)]
      : [say("a", "x", 0, "x from A", 18), { machine: "a", record: { ...say("a", "x", 1, "", 20).record, revision: "2", operation: "delete", payload: null } }];
    for (let i = 0; i < bigs; i++) linesA.push(say("a", `big${i}`, 2 + i, `b${i} ${BIG}`, 21 + i));
    const x = await exportStreamScope([...linesA, ...b], 1500);
    cleanup.push(() => void x.dispose());
    const all = await Promise.all(x.keys.map(async (key) => {
      const m = (await x.reader.read(key))!.manifest;
      return { org_id: SF_ID.orgId, workspace_id: SF_ID.workspaceId, harness: m.session.harness, session_id: canonicalManifestIdentity(m).sessionId,
        machine_id: m.session.machine_id, user_id: USER, storage_provider: "s3", bucket: "stream-parity", manifest_key: key,
        content_sha256: m.raw.content_sha256, raw_format: "ndjson", revision: m.revision, deleted_at: null } as CanonicalPointer;
    }));
    const state = { pointers: all };
    const canonical: CanonicalDeps = {
      pointers: async () => state.pointers, store: x.store, provider: "s3", bucket: "stream-parity",
      prefix: { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" }, decompress: sfDecompress,
    };
    const manifests = sharedManifests(canonical, 0);
    const only = (machine: string) => all.filter((p) => p.machine_id === machine);
    const open = async (cursor?: string) => {
      const tail = new LiveTail({ canonical: () => canonical, manifests }, SF_ID);
      expect(await tail.refresh(signal)).toBe(true);
      return { tail, first: await tail.open(signal, cursor) };
    };
    return { state, all, only, open, manifests, say };
  }
  for (const winner of ["upsert", "delete"] as const) {
    test(`after a reconnect, another machine's older copy of a record whose ${winner} is before the window is a resync`, async () => {
      const f = await seated([], winner);
      const g = await seated([{ ...f.say("b", "x", 30, "x from B", 5) }], winner);
      g.state.pointers = g.only("a");
      const cursor = (await g.open()).tail.cursor();
      g.state.pointers = g.all; // B becomes visible
      await expect(g.open(cursor)).rejects.toThrow("acceptance_without_history");
    }, 60_000);
  }
  test("a fresh stream leaves another machine's unproven copy to /events once indexed, and waits for the index before", async () => {
    const probe = await seated([]);
    const pad = " ".repeat(2000); // one chunk each
    const f = await seated([probe.say("b", "y", 30, `y from B${pad}`, 4), probe.say("b", "x", 31, `x from B${pad}`, 5)]);
    const { first } = await f.open();
    expect(texts(first.events).filter((t) => t?.includes("from B"))).toEqual([]); // y is unproven too: /events decides both
    expect(texts(first.events)).toContain(`b23 ${BIG}`);
    const b = f.all.find((p) => p.machine_id === "b")!;
    const head = (await f.manifests.head(b.manifest_key))!;
    expect(head.chain.length).toBe(2);
    f.state.pointers = [...f.only("a"), { ...b, content_sha256: head.chain[0]! }]; // the index has B's first chunk only
    await expect(f.open()).rejects.toThrow("index_behind");
  }, 60_000);
  test("a seated copy is live while every other machine is held whole, and resyncs once one has unseen history, whatever its seat", async () => {
    const probe = await seated([]);
    const f = await seated([probe.say("b", "z", 30, "z from B", 1000)]);
    f.state.pointers = f.only("a");
    const { tail } = await f.open();
    f.state.pointers = f.all;
    expect(await tail.refresh(signal)).toBe(true);
    await expect(tail.poll(signal)).rejects.toThrow("acceptance_without_history"); // seats are not storage order
    const g = await seated([probe.say("b", "z", 30, "z from B", 3)], "upsert", 0); // A held whole, B's seat lower
    g.state.pointers = g.only("a");
    const held = await g.open();
    expect(texts(held.first.events)).toEqual(["x from A"]);
    g.state.pointers = g.all;
    expect(await held.tail.refresh(signal)).toBe(true);
    expect(texts((await held.tail.poll(signal))!.events)).toEqual(["z from B"]); // the fold decides, nothing hidden
  }, 60_000);

  for (const winner of ["upsert", "delete"] as const) {
    test(`without seats too: after a reconnect, another machine's copy of a record whose ${winner} is before the window is a resync`, async () => {
      const f = await fixture();
      await f.put("x", "x from A");
      if (winner === "delete") await f.put("x", "", { revision: 2, operation: "delete" }, null);
      for (let i = 0; i < 24; i++) await f.put(`big${i}`, `b${i} ${BIG}`);
      await f.index();
      const cursor = (await opened(f)).tail.cursor();
      await f.put("x", "x from B", {}, {}, "origin-2"); await f.index();
      await expect(opened(f, cursor)).rejects.toThrow("acceptance_without_history");
    }, 60_000);
  }
  for (const winner of ["upsert", "delete"] as const) {
    test(`without seats: once another machine's same record (${winner}) is trimmed while following, a copy from a second machine is a resync`, async () => {
      const f = await fixture();
      await f.put("x", "x from A");
      if (winner === "delete") await f.put("x", "", { revision: 2, operation: "delete" }, null);
      await f.put("y", "B is here", {}, {}, "origin-2");
      await f.index();
      const { tail, first } = await opened(f);
      expect((tail as unknown as { sources: Map<string, { from: number }> }).sources.size).toBe(2);
      expect(first.events.length).toBeGreaterThan(0);
      for (let i = 0; i < 14; i++) { await f.put(`big${i}`, `b${i} ${BIG}`); await tail.poll(signal); } // x is trimmed
      await f.put("x", "x from B", {}, {}, "origin-2");
      await expect(tail.poll(signal)).rejects.toThrow("acceptance_without_history");
    }, 60_000);
  }
  for (const [aSeated, bSeat] of [[true, undefined], [false, 9]] as const) {
    test(`mixed seats (A ${aSeated ? "seated" : "unseated"}, B ${bSeat ? "seated" : "unseated"}): the same record from B after reconnect is a resync`, async () => {
      const probe = await seated([]);
      const g = await seated([probe.say("b", "x", 30, "x from B", bSeat)], "upsert", 24, aSeated);
      g.state.pointers = g.only("a");
      const cursor = (await g.open()).tail.cursor();
      g.state.pointers = g.all;
      await expect(g.open(cursor)).rejects.toThrow("acceptance_without_history");
    }, 60_000);
  }
  test("a second machine is live while the first is held whole", async () => {
    const f = await fixture();
    await f.put("r0", "from A"); await f.index();
    const { tail } = await opened(f);
    await f.put("r1", "from B", {}, {}, "origin-2"); await f.index();
    expect(await tail.refresh(signal)).toBe(true);
    expect(texts((await tail.poll(signal))!.events)).toEqual(["from B"]);
    await f.put("r2", "more from B", {}, {}, "origin-2");
    expect(texts((await tail.poll(signal))!.events)).toEqual(["more from B"]);
  }, 60_000);

  test("a manifest body larger than its HEAD said is refused, not read past what was admitted", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const store = f.canonical.store, head = store.head.bind(store);
    store.head = (async (...args: Parameters<typeof head>) => {
      const meta = await head(...args);
      return meta && String(args[0]).endsWith("manifest.json") ? { ...meta, size: meta.size - 100 } : meta; // replaced after the HEAD
    }) as typeof store.head;
    try {
      const admitted: number[] = [];
      const t = new LiveTail({ canonical: () => f.canonical, manifests: sharedManifests(f.canonical, 0) }, ID);
      t.reserve = (b) => { admitted.push(b); return true; };
      expect(await t.refresh(signal)).toBe(true);
      await expect(t.open(signal)).rejects.toThrow("source_replaced");
      expect(admitted.length).toBeGreaterThan(0);
    } finally { store.head = head; }
  });

  test("the manifest cache keeps at most its byte cap across many sessions read one after another", async () => {
    const f = await fixture();
    for (let m = 0; m < 6; m++) for (let i = 0; i < 20; i++) await f.put(`m${m}r${i}`, "t", {}, {}, `origin-${m}`);
    await f.index();
    const keys = f.state.pointers.map((p) => p.manifest_key);
    expect(keys).toHaveLength(6);
    const one = 20 * LIVE_MANIFEST_ENTRY_BYTES;
    const cache = new SharedManifests(f.canonical.store,
      (max) => objectStoreManifestReader(f.canonical.store, { provider: "s3", bucket: "fixture", maxBytes: max }), 0, 3000, Date.now, 2 * one);
    for (const key of keys) {
      expect(await cache.head(key)).not.toBeNull();
      expect(cache.cachedBytes()).toBeLessThanOrEqual(2 * one);
    }
  });

  test("a replaced manifest is charged whole until the tail swaps to it, even for a one-chunk append", async () => {
    const f = await fixture();
    for (let i = 0; i < 300; i++) await f.put(`r${i}`, "t"); // a long manifest
    await f.index();
    const { tail } = await opened(f);
    tail.delivered();
    const held = tail.heldBytes(), whole = 301 * LIVE_MANIFEST_ENTRY_BYTES;
    const slots = new LiveSlots(10, 10, Date.now, held + 2 * whole + 10_000); // room for the body's parse estimate
    const lease = slots.take("u")!; tail.reserve = (b) => lease.charge(b);
    expect(lease.charge(held)).toBe(true);
    await f.put("last", "tiny append");
    const store = f.canonical.store, get = store.getObject.bind(store);
    let release!: () => void, blocked!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const reached = new Promise<void>((resolve) => { blocked = resolve; });
    store.getObject = (async (...args: Parameters<typeof get>) => {
      if (!String(args[0]).endsWith("manifest.json")) { blocked(); await gate; }
      return get(...args);
    }) as typeof store.getObject;
    try {
      const polling = tail.poll(signal);
      await reached; // old and new manifests are both reachable here
      // Fits only if the new manifest were charged as one entry: it is charged whole.
      expect(slots.take("v")!.charge(whole + 20_000)).toBe(false);
      release();
      expect(texts((await polling)!.events)).toEqual(["tiny append"]);
    } finally { store.getObject = get; }
    tail.delivered();
    expect(lease.charge(tail.heldBytes())).toBe(true);
    expect(tail.heldBytes()).toBeLessThan(held + 2 * LIVE_MANIFEST_ENTRY_BYTES + 1000); // after the swap only one copy
  }, 60_000);

  test("simultaneous loads of distinct manifests leave the cache within its cap once they settle", async () => {
    const f = await fixture();
    for (let m = 0; m < 6; m++) for (let i = 0; i < 20; i++) await f.put(`m${m}r${i}`, "t", {}, {}, `origin-${m}`);
    await f.index();
    const one = 20 * LIVE_MANIFEST_ENTRY_BYTES;
    const cache = new SharedManifests(f.canonical.store,
      (max) => objectStoreManifestReader(f.canonical.store, { provider: "s3", bucket: "fixture", maxBytes: max }), 0, 3000, Date.now, one);
    const settled = await Promise.allSettled(f.state.pointers.map((p) => cache.head(p.manifest_key)));
    // At most four load at once: the others are refused outright, never held.
    expect(settled.filter((r) => r.status === "rejected").every((r) => (r as PromiseRejectedResult).reason instanceof LiveLoadsBusy)).toBe(true);
    await Bun.sleep(0);
    expect(cache.cachedBytes()).toBeLessThanOrEqual(one); // without any further read
  });

  test("an advance reserves every source's growth before its first chunk is read", async () => {
    const f = await fixture();
    await f.put("a0", "from A"); await f.put("b0", "from B", {}, {}, "origin-2"); await f.index();
    const { tail } = await opened(f);
    tail.delivered();
    const slots = new LiveSlots(10, 10, Date.now, tail.heldBytes() + 400_000);
    const lease = slots.take("u")!; tail.reserve = (b) => lease.charge(b);
    expect(lease.charge(tail.heldBytes())).toBe(true);
    await f.put("a1", "small"); await f.put("b1", BIG, {}, {}, "origin-2"); // both grow
    const store = f.canonical.store, get = store.getObject.bind(store);
    let release!: () => void, blocked!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const reached = new Promise<void>((resolve) => { blocked = resolve; });
    let first = true;
    store.getObject = (async (...args: Parameters<typeof get>) => {
      if (!String(args[0]).endsWith("manifest.json") && first) { first = false; blocked(); await gate; }
      return get(...args);
    }) as typeof store.getObject;
    try {
      const polling = tail.poll(signal);
      await reached; // the first chunk read is blocked
      const competitor = slots.take("v")!;
      expect(competitor.charge(350_000)).toBe(false); // the whole advance is already charged, BIG included
      release();
      expect(texts((await polling)!.events).sort()).toEqual([BIG, "small"].sort());
    } finally { store.getObject = get; }
  }, 60_000);

  test("a failed chunk read is reported only once the reads beside it have ended", async () => {
    const f = await fixture();
    for (let i = 0; i < 4; i++) await f.put(`r${i}`, `t${i}`);
    await f.index();
    const store = f.canonical.store, get = store.getObject.bind(store);
    let release!: () => void, chunks = 0, siblingDone = false;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    store.getObject = (async (...args: Parameters<typeof get>) => {
      if (String(args[0]).endsWith("manifest.json")) return get(...args);
      const n = ++chunks;
      if (n === 1) throw new Error("chunk read failed");
      if (n === 2) { await gate; const out = await get(...args); siblingDone = true; return out; }
      return get(...args);
    }) as typeof store.getObject;
    try {
      const t = new LiveTail({ canonical: () => f.canonical, manifests: sharedManifests(f.canonical, 0) }, ID);
      expect(await t.refresh(signal)).toBe(true);
      let settled = false;
      const opening = t.open(signal).finally(() => { settled = true; });
      opening.catch(() => {});
      await Bun.sleep(30);
      expect(settled).toBe(false); // the blocked sibling is still reading
      release();
      await expect(opening).rejects.toThrow();
      expect(siblingDone).toBe(true);
    } finally { store.getObject = get; }
  });

  test("a second machine that joins while nobody was connected is sent in full; one that leaves is a resync", async () => {
    const f = await fixture();
    await f.put("r1", "from A"); await f.index();
    const onlyA = (await opened(f)).tail.cursor();
    await f.put("r2", "from B", {}, {}, "origin-2"); await f.put("r3", "more from B", {}, {}, "origin-2"); await f.index();
    expect(f.state.pointers).toHaveLength(2);
    const joined = await opened(f, onlyA);
    expect(texts(joined.first.events)).toEqual(["from B", "more from B"]);
    const both = joined.tail.cursor();
    expect((await opened(f, both)).first.events).toEqual([]);
    const all = f.state.pointers;
    for (const left of all) {
      f.state.pointers = [left];
      await expect(opened(f, both)).rejects.toThrow("source_removed");
    }
  });

  test("a revision replaces its event and a delete names it", async () => {
    const f = await fixture();
    await f.put("r1", "draft"); await f.put("r2", "kept"); await f.index();
    const { tail, first } = await opened(f);
    await f.put("r1", "final", { revision: 2 }, { ts_ms: T0 });
    const revised = await tail.poll(signal);
    expect(texts(revised!.events)).toEqual(["final"]);
    expect(revised!.events[0]!.eventId).toBe(first.events.find((e) => e.content === "draft")!.eventId);
    await f.put("r1", "", { revision: 3, operation: "delete" }, null);
    const gone = await tail.poll(signal);
    expect(gone!.events).toEqual([]);
    expect(gone!.removed.map((k) => k.eventId)).toEqual([revised!.events[0]!.eventId]);
  });

  test("a delete of an event the tail never held is a resync, not silence", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail } = await opened(f);
    await f.put("never-seen", "", { operation: "delete" }, null);
    await expect(tail.poll(signal)).rejects.toThrow("deleted_earlier_event");
  });

  test("refuses a pointer whose generation the manifest does not contain, or that names another owner", async () => {
    for (const over of [{ content_sha256: "a".repeat(64) }, { user_id: "someone-else" }, { machine_id: "other" }, { revision: 99 }]) {
      const f = await fixture();
      await f.put("r1", "one"); await f.index();
      f.state.pointers = f.state.pointers.map((p) => ({ ...p, ...over }));
      const tail = f.tail();
      await tail.refresh(signal);
      await expect(tail.open(signal)).rejects.toMatchObject({ reason: "manifest_mismatch" });
    }
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    f.state.pointers = f.state.pointers.map((p) => ({ ...p, workspace_id: "ws-b" }));
    await expect(f.tail().refresh(signal)).rejects.toMatchObject({ reason: "tenant_mismatch" });
  });

  test("a cursor from another session, a forged one, and one the manifest no longer contains are refused", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail } = await opened(f);
    const [scope, at] = JSON.parse(Buffer.from(tail.cursor().slice(LIVE_CURSOR_PREFIX.length), "base64url").toString()) as [string, unknown[][]];
    const encode = (v: unknown) => LIVE_CURSOR_PREFIX + Buffer.from(JSON.stringify(v)).toString("base64url");
    for (const bad of ["nope", encode(["f".repeat(32), at]), encode([scope, [["zz", 1, "a"]]]), encode([scope, [[at[0]![0], -1, ""]]])])
      await expect(opened(f, bad)).rejects.toMatchObject({ reason: "cursor_scope", status: 400 });
    for (const stale of [encode([scope, [[at[0]![0], 1, "a".repeat(64)]]]), encode([scope, [[at[0]![0], 9, at[0]![2]]]])])
      await expect(opened(f, stale)).rejects.toThrow("cursor_superseded");
  });

  test("a manifest that loses its pointer while watched is a resync", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail } = await opened(f);
    f.state.pointers = [];
    expect(await tail.refresh(signal)).toBe(false);
    await expect(tail.poll(signal)).rejects.toBeInstanceOf(LiveResync);
  });
});

describe("manifest load slots", () => {
  test("five distinct streams with four loads pending: the fifth is refused at once, never queued, and all recover", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    // Every manifest body read waits on a gate: four loads stay pending as long as we hold them.
    const gates: Array<() => void> = [];
    // A failing assertion must not leave slots held for the tests after this one.
    cleanup.push(() => { const release = () => { gates.splice(0).forEach((r) => r()); if (liveManifestLoadsRunning() > 0) setTimeout(release, 1); }; release(); });
    const store = new Proxy(f.canonical.store, {
      get(target, name) {
        const value = Reflect.get(target, name) as unknown;
        if (name !== "getObject" || typeof value !== "function") return value;
        return async (...args: unknown[]) => {
          if (String(args[0]).endsWith("manifest.json")) await new Promise<void>((resolve) => gates.push(resolve));
          return (value as (...a: unknown[]) => unknown).apply(target, args);
        };
      },
    }) as ObjectStore;
    const canonical = { ...f.canonical, store };
    // Distinct streams: each its own manifest cache, so none joins another's pending read.
    const stream = () => new LiveTail({ canonical: () => canonical, manifests: sharedManifests(canonical, 0) }, ID);
    const tails = Array.from({ length: 5 }, stream);
    for (const t of tails) expect(await t.refresh(signal)).toBe(true);
    const pending = tails.slice(0, 4).map((t) => t.open(signal));
    while (gates.length < 4) await Bun.sleep(1);
    expect(liveManifestLoadsRunning()).toBe(4);
    // The fifth does not wait on the others' release: it is refused immediately (an open answers live_busy).
    const fifth = await tails[4]!.open(signal).then(() => "opened", (e) => e);
    expect(fifth).toBeInstanceOf(LiveLoadsBusy);
    expect(fifth).toBeInstanceOf(LiveBusy);
    // A cancelled owner frees its slot on settling; then every other owner settles too.
    gates.splice(0).forEach((release) => release());
    const opened = await Promise.all(pending);
    expect(opened.every((a) => a.events.length === 1)).toBe(true);
    expect(liveManifestLoadsRunning()).toBe(0);
    // Recovery: the refused stream opens once a slot is free.
    const retry = tails[4]!.open(signal);
    while (gates.length < 1) await Bun.sleep(1);
    gates.splice(0).forEach((release) => release());
    expect(texts((await retry).events)).toEqual(["one"]);
    expect(liveManifestLoadsRunning()).toBe(0);
  });

  test("a following stream whose poll finds no free slot just looks again on its next tick", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail } = await opened(f);
    await f.put("r2", "two"); await f.index();
    expect(await tail.refresh(signal)).toBe(true);
    // Hold every slot with loads that never read: four tails whose body reads wait on a gate.
    const gates: Array<() => void> = [];
    // A failing assertion must not leave slots held for the tests after this one.
    cleanup.push(() => { const release = () => { gates.splice(0).forEach((r) => r()); if (liveManifestLoadsRunning() > 0) setTimeout(release, 1); }; release(); });
    const store = new Proxy(f.canonical.store, {
      get(target, name) {
        const value = Reflect.get(target, name) as unknown;
        if (name !== "getObject" || typeof value !== "function") return value;
        return async (...args: unknown[]) => {
          if (String(args[0]).endsWith("manifest.json")) await new Promise<void>((resolve) => gates.push(resolve));
          return (value as (...a: unknown[]) => unknown).apply(target, args);
        };
      },
    }) as ObjectStore;
    const canonical = { ...f.canonical, store };
    const holders = Array.from({ length: 4 }, () => new LiveTail({ canonical: () => canonical, manifests: sharedManifests(canonical, 0) }, ID));
    for (const h of holders) await h.refresh(signal);
    const held = holders.map((h) => h.open(signal));
    while (gates.length < 4) await Bun.sleep(1);
    expect(await tail.poll(signal)).toBeNull();
    gates.splice(0).forEach((release) => release());
    await Promise.all(held);
    expect(texts((await tail.poll(signal))!.events)).toEqual(["two"]);
  });
});

describe("liveFrames", () => {
  const collect = async (f: Awaited<ReturnType<typeof fixture>>, step: (n: number) => Promise<void> | void, allowed = async () => true,
    over: { maxMs?: number; refreshMs?: number; cursor?: string; now?: () => number; authorizedAt?: number } = {}) => {
    const { tail, first } = await opened(f, over.cursor);
    const stats: LiveStats = { frames: 0, events: 0, lagMs: [], reason: "closed" };
    const out: string[] = [];
    const stop = new AbortController();
    for await (const text of liveFrames({ tail, identity: ID, allowed, signal: stop.signal, maxMs: 400, refreshMs: 50, pollMs: () => 5, ...over }, first, stats)) {
      out.push(text);
      await step(out.length);
    }
    return { out, stats };
  };

  test("time runs from authorization: a body first pulled after it gets only the end frame", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const clock = 1_000_000;
    // Authorized 35 s ago with a 30 s stream: the first pull comes after the window, before the 60 s stall cutoff.
    const { out, stats } = await collect(f, () => {}, async () => true, { maxMs: 30_000, now: () => clock, authorizedAt: clock - 35_000 });
    expect(out).toEqual([`event: end\ndata: {"reason":"renew"}\n\n`]);
    expect(stats.events).toBe(0);
  });
  test("time runs from authorization: a slow open leaves only what is left of the window", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    let clock = 1_000_000;
    // 25 s of the 30 s went on authorizing and opening; the snapshot fits, the next 6 s do not.
    const { out } = await collect(f, async (n) => { if (n === 2) { clock += 6_000; await f.put("r2", "too late"); } },
      async () => true, { maxMs: 30_000, refreshMs: 1e9, now: () => clock, authorizedAt: clock - 25_000 });
    expect(out.join("")).toContain("one");
    expect(out.join("")).not.toContain("too late");
    expect(out.at(-1)!.startsWith("event: end")).toBe(true);
  });
  test("no load slot for the check before content: the stream ends resumably with renew, nothing sent", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail, first } = await opened(f);
    tail.verify = async () => { throw new LiveLoadsBusy(); };
    const stats: LiveStats = { frames: 0, events: 0, lagMs: [], reason: "closed" };
    const out: string[] = [];
    for await (const text of liveFrames({ tail, identity: ID, allowed: async () => true, signal: new AbortController().signal }, first, stats)) out.push(text);
    expect(out.length).toBe(2);
    expect(out[0]!.startsWith("event: ready")).toBe(true);
    expect(out[1]).toBe(`event: end\ndata: {"reason":"renew"}\n\n`);
    expect(out.some((t) => t.startsWith("event: events"))).toBe(false);
  });
  test("ready, snapshot, live activity, then an end frame whose cursor resumes", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { out, stats } = await collect(f, (n) => n === 2 ? f.put("r2", "two") : undefined);
    expect(out.map((x) => x.split("\n")[0])).toEqual(["event: ready", "event: events", "event: events", "event: end"]);
    expect(out[0]).toContain(`"complete":true`);
    expect(out[2]).toContain(`"two"`); expect(out[2]).not.toContain(`"one"`);
    expect(stats).toMatchObject({ frames: 2, events: 2, reason: "renew" });
    expect(stats.lagMs).toHaveLength(1);
    const cursor = (JSON.parse(out[3]!.split("data: ")[1]!) as { cursor: string }).cursor;
    expect((await opened(f, cursor)).first.events).toEqual([]);
  });

  test("a fence that lands after the chunk was read keeps its content from leaving", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    let open = true;
    const { out, stats } = await collect(f, async (n) => { if (n === 2) { await f.put("r2", "secret-after-fence"); open = false; } }, async () => open);
    expect(out.join("")).not.toContain("secret-after-fence");
    expect(out.at(-1)).toBe(`event: resync\ndata: {"reason":"not_available"}\n\n`);
    expect(stats.reason).toBe("not_available");
  });

  test("a slow reader gets no further frame of a large advance once the session is fenced", async () => {
    const f = await fixture();
    for (const n of [1, 2, 3]) await f.put(`r${n}`, `part-${n} ${"x".repeat(150_000)}`);
    await f.index();
    let open = true;
    const { out, stats } = await collect(f, (n) => { if (n === 2) open = false; }, async () => open, { refreshMs: 60_000 });
    expect(out).toHaveLength(3); // ready, the first frame, then the resync in place of the rest
    expect(out[1]).toContain("part-1"); expect(out.join("")).not.toContain("part-3");
    expect(out[2]).toBe(`event: resync\ndata: {"reason":"not_available"}\n\n`);
    expect(stats.reason).toBe("not_available");
  });

  test("losing one of two machines stops the next frame, though the session still has a pointer", async () => {
    const f = await fixture();
    await f.put("r1", `from A ${"x".repeat(150_000)}`);
    for (const n of [2, 3]) await f.put(`r${n}`, `from B ${"x".repeat(150_000)}`, {}, {}, "origin-2");
    await f.index();
    const { out } = await collect(f, (n) => { if (n === 2) f.state.pointers = f.state.pointers.slice(1); }, async () => true, { refreshMs: 60_000 });
    expect(out).toHaveLength(3);
    expect(out[2]).toBe(`event: resync\ndata: {"reason":"source_removed"}\n\n`);
  });

  test("a stream past its time ends between frames, at the last cursor the client was given", async () => {
    const f = await fixture();
    await f.put("r0", "start"); await f.index();
    const cursor = (await opened(f)).tail.cursor();
    for (const n of [1, 2, 3]) await f.put(`r${n}`, `part-${n} ${"x".repeat(150_000)}`);
    const slow = async (n: number) => { if (n === 2) await Bun.sleep(80); };
    const resumed = await collect(f, slow, async () => true, { maxMs: 60, cursor });
    expect(resumed.out.map((x) => x.split("\n")[0])).toEqual(["event: ready", "event: events", "event: end"]);
    expect(resumed.out[2]).toBe(`event: end\ndata: ${JSON.stringify({ reason: "renew", cursor })}\n\n`);
    expect(texts((await opened(f, cursor)).first.events)).toHaveLength(3); // nothing of the cut advance is lost
    expect((await collect(f, slow, async () => true, { maxMs: 60 })).out.at(-1)).toBe(`event: end\ndata: {"reason":"renew"}\n\n`);
  });

  test("no content leaves once the time is up, whether it ran out after ready, after a frame or inside the last check", async () => {
    const f = await fixture();
    await f.put("r0", "start"); await f.index();
    const cursor = (await opened(f)).tail.cursor();
    await f.put("r1", "unseen");
    for (const when of ["after ready", "in the check"]) {
      let clock = 0;
      const { out } = await collect(f, (n) => { if (n === 1 && when === "after ready") clock = 100; }, async () => { if (when === "in the check") clock = 100; return true; }, { maxMs: 100, now: () => clock, cursor });
      expect(out.map((x) => x.split("\n")[0]), when).toEqual(["event: ready", "event: end"]);
      expect(out[1], when).toBe(`event: end\ndata: ${JSON.stringify({ reason: "renew", cursor })}\n\n`);
    }
    // After the opening frame: the next advance is read, then the check of it outlives the stream.
    let clock = 0, checks = 0;
    const { out } = await collect(f, async (n) => { if (n === 2) await f.put("r2", "too late"); }, async () => { if (++checks === 2) clock = 100; return true; }, { maxMs: 100, refreshMs: 1e9, now: () => clock, cursor });
    expect(out.map((x) => x.split("\n")[0])).toEqual(["event: ready", "event: events", "event: end"]);
    expect(out.join("")).not.toContain("too late");
    const given = (text: string) => (JSON.parse(text.split("data: ")[1]!) as { cursor: string }).cursor;
    expect(given(out[2]!)).toBe(given(out[1]!));
    expect(texts((await opened(f, given(out[2]!))).first.events)).toEqual(["too late"]);
  });

  test("cancelling the body stops the tail", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail, first } = await opened(f);
    const stop = new AbortController();
    const stats: LiveStats = { frames: 0, events: 0, lagMs: [], reason: "open" };
    let closes = 0, closedWhileAborted = false;
    const reader = liveBody(liveFrames({ tail, identity: ID, allowed: async () => true, signal: stop.signal, pollMs: () => 10_000 }, first, stats),
      () => { closes++; closedWhileAborted = stop.signal.aborted; }, () => stop.abort()).getReader();
    await reader.read(); await reader.read();
    const waiting = reader.read(); // the generator is now blocked in its 10 s wait
    await reader.cancel();
    expect((await waiting).done).toBe(true);
    expect(stop.signal.aborted).toBe(true);
    await Bun.sleep(20);
    expect(closes).toBe(1); // released once, after the blocked generator settled
    expect(closedWhileAborted).toBe(true);
  });
  test("a stalled body releases its slot only once its blocked generator has settled, exactly once", async () => {
    let release!: () => void, closes = 0, settled = false;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    async function* frames() { try { yield "event: ready\ndata: {}\n\n"; await gate; yield "event: x\ndata: {}\n\n"; } finally { settled = true; } }
    const body = liveBody(frames(), () => { closes++; }, () => release());
    const reader = body.getReader();
    await reader.read();
    const blocked = reader.read(); // next() is pending on the gate
    await Bun.sleep(5);
    body.stop(); body.stop();
    await expect(blocked).rejects.toThrow("live_stalled");
    await Bun.sleep(5);
    expect(settled).toBe(true);
    expect(closes).toBe(1);
    await reader.cancel().catch(() => {});
    expect(closes).toBe(1);
  });

  test("looks often while a session moves and less once it is quiet", () => {
    expect([0, 59_999, 60_000, 600_000].map(livePollMs)).toEqual([150, 150, 500, 1000]);
  });
  test("quiet is counted from the session's last activity, not from when the stream opened", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { tail, first } = await opened(f);
    const stop = new AbortController(), asked: number[] = [];
    const stats: LiveStats = { frames: 0, events: 0, lagMs: [], reason: "open" };
    const at = 1_000_000_000;
    const frames = liveFrames({ tail, identity: ID, allowed: async () => true, signal: stop.signal, now: () => at,
      pollMs: (quiet) => { asked.push(quiet); stop.abort(); return 1; } }, { ...first, storedAtMs: at - 120_000 }, stats);
    for await (const _ of frames) { /* ready, snapshot */ }
    expect(asked).toEqual([120_000]);
    expect(livePollMs(asked[0]!)).toBe(500);
  });
  test("slots are bounded per user and released once", () => {
    const slots = new LiveSlots(3, 2);
    const a = slots.take("u")!; slots.take("u");
    expect(slots.take("u")).toBeNull();
    a(); a();
    expect(slots.take("u")).not.toBeNull();
    expect(slots.take("v")).not.toBeNull();
    expect(slots.take("w")).toBeNull();
  });
  test("slots are bounded by what the open streams hold", () => {
    const slots = new LiveSlots(10, 10, Date.now, 100);
    const a = slots.take("u")!, b = slots.take("u")!;
    expect(a.charge(60)).toBe(true);
    expect(b.charge(41)).toBe(false); // nothing charged: b holds 0
    expect(b.charge(40)).toBe(true);
    a();
    expect(slots.take("u")!.charge(60)).toBe(true);
    b(); expect(b.charge(1)).toBe(false); // a released slot takes no charge
  });
  test("a slot and its charge stay held while cleanup is blocked, however long, until released", () => {
    let at = 0;
    const slots = new LiveSlots(2, 1, () => at, 1500);
    const release = slots.take("u")!;
    expect(release.charge(1000)).toBe(true);
    at += 16 * 60_000; // cleanup still blocked past any age
    expect(slots.take("u")).toBeNull();
    expect(slots.take("v")!.charge(1000)).toBe(false); // the charge is still counted
    release();
    expect(slots.take("u")).not.toBeNull();
  });

  test("stopping a live body errors it and returns its generator", async () => {
    let finished = false, closed = 0;
    async function* frames() { try { for (;;) yield "event: x\ndata: {}\n\n"; } finally { finished = true; } }
    const body = liveBody(frames(), () => { closed++; });
    const reader = body.getReader();
    await reader.read();
    body.stop();
    await expect(reader.read()).rejects.toThrow("live_stalled");
    await Bun.sleep(0);
    expect(finished).toBe(true);
    expect(closed).toBe(1);
  });
  test("a body stopped while the client applies backpressure is dropped at once, not after the write deadline", async () => {
    let writes = 0, destroyed = false;
    const res = Object.assign(new EventEmitter(), {
      destroyed: false, flushHeaders() {}, write: () => ++writes < 3,
      destroy() { destroyed = true; this.destroyed = true; this.emit("close"); },
    }) as unknown as ServerResponse;
    async function* frames() { for (;;) yield "event: x\ndata: {}\n\n"; }
    const body = liveBody(frames(), () => {});
    setTimeout(() => body.stop(), 30);
    const startedAt = Date.now();
    await writeBody(res, body, 10_000);
    expect(Date.now() - startedAt).toBeLessThan(1_000);
    expect(destroyed).toBe(true);
  });
  test("a client that accepts nothing is disconnected, and its body cancelled", async () => {
    let cancelled = false, destroyed = false;
    const res = Object.assign(new EventEmitter(), {
      destroyed: false, flushHeaders() {}, write: () => false,
      destroy() { destroyed = true; this.destroyed = true; this.emit("close"); },
    }) as unknown as ServerResponse;
    const body = new ReadableStream<Uint8Array>({ pull(c) { c.enqueue(new Uint8Array(1024)); }, cancel() { cancelled = true; } });
    const startedAt = Date.now();
    await writeBody(res, body, 50);
    expect(Date.now() - startedAt).toBeGreaterThanOrEqual(45);
    expect(destroyed).toBe(true);
    expect(cancelled).toBe(true);
  });
});

describe("GET /v1/sessions/:id/live", () => {
  function app(f: Awaited<ReturnType<typeof fixture>>, over: Partial<ReadApiDeps> = {}) {
    const logs: Record<string, unknown>[] = [];
    const liveness = { async erased() { return new Set(f.state.erased ? ["claude\u0000sess-1"] : []); } } as unknown as Liveness;
    const deps: ReadApiDeps = {
      verify: async () => ({ orgId: ID.orgId, workspaceId: ID.workspaceId, userId: "viewer", scopes: ["rth:read"] }),
      adapter: { index: { backend: "postgres" } } as unknown as SearchServiceBinding, liveness, completeSinceMs: 0, directoryWorkspaces: "*",
      operatorErased: async () => f.state.fenced, log: (x) => logs.push(x),
      live: { tail: () => f.tail(), slots: new LiveSlots(10, 1) }, ...over,
    };
    return { api: createReadApi(deps), logs };
  }
  const path = "/v1/sessions/sess-1/live?workspace=ws-a&source=claude";
  const auth = { headers: { authorization: "Bearer synthetic" } };

  test("refuses before opening: no bearer, other workspace, no source, unknown, fenced, erased, not wired, not enabled", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const status = async (p = path, over: Partial<ReadApiDeps> = {}, init: RequestInit = auth) => (await app(f, over).api.request(p, init)).status;
    expect(await status(path, {}, {})).toBe(401);
    expect(await status("/v1/sessions/sess-1/live?workspace=ws-b&source=claude")).toBe(403);
    expect(await status("/v1/sessions/sess-1/live?workspace=ws-a")).toBe(400);
    expect(await status(`${path}&cursor=nope`)).toBe(400);
    expect(await status(path, { live: undefined })).toBe(501);
    expect(await status(path, { directoryWorkspaces: new Set() })).toBe(501);
    f.state.fenced = true; expect(await status()).toBe(404); f.state.fenced = false;
    f.state.erased = true; expect(await status()).toBe(404); f.state.erased = false;
    f.state.pointers = []; expect(await status()).toBe(404);
  });

  test("the route anchors the stream to authorization: an open that takes the whole window sends no content", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const real = Date.now;
    let skew = 0;
    const clock = spyOn(Date, "now").mockImplementation(() => real() + skew);
    try {
      const tail = () => {
        const t = f.tail(), open = t.open.bind(t);
        t.open = async (...args: Parameters<typeof open>) => { const out = await open(...args); skew = 31_000; return out; };
        return t;
      };
      const res = await app(f, { live: { tail, slots: new LiveSlots(10, 1) } }).api.request(path, auth);
      expect(res.status).toBe(200);
      expect(await res.text()).toBe(`event: end\ndata: {"reason":"renew"}\n\n`);
    } finally { clock.mockRestore(); }
  });

  test("the stream's time starts at bearer verification: a slow erase-fence lookup comes out of it", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const real = Date.now;
    let skew = 0, lookups = 0;
    const clock = spyOn(Date, "now").mockImplementation(() => real() + skew);
    try {
      // The first operator-fence lookup (the session middleware, before the route) takes 31 s and says "not fenced".
      const operatorErased = async () => { if (++lookups === 1) skew = 31_000; return false; };
      const res = await app(f, { operatorErased }).api.request(path, auth);
      expect(res.status).toBe(200);
      expect(await res.text()).toBe(`event: end\ndata: {"reason":"renew"}\n\n`);
      expect(lookups).toBeGreaterThan(0);
    } finally { clock.mockRestore(); }
  });

  test("over real HTTP: activity arrives while connected, and a client that leaves frees its slot", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { api, logs } = app(f);
    const server = readApiHttpServer(api);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    cleanup.push(() => server.close());
    const { port } = server.address() as AddressInfo;
    let seen = "", sentAt = 0, arrivedAt = 0;
    const client = httpRequest({ host: "127.0.0.1", port, path, headers: { authorization: "Bearer synthetic" } });
    await new Promise<void>((resolve, reject) => {
      client.on("error", (e) => arrivedAt ? undefined : reject(e));
      client.on("response", (res) => {
        expect(res.headers["content-type"]).toBe("text/event-stream; charset=utf-8");
        expect(res.headers["x-accel-buffering"]).toBe("no");
        res.on("error", () => {});
        res.on("data", (chunk: Buffer) => {
          seen += chunk.toString();
          if (seen.includes(`"one"`) && !sentAt) { sentAt = Date.now(); void f.put("r2", "two"); }
          if (seen.includes(`"two"`) && !arrivedAt) { arrivedAt = Date.now(); resolve(); }
        });
      });
      client.end();
    });
    expect(arrivedAt - sentAt).toBeLessThan(1000);
    expect((await api.request(path, auth)).status).toBe(503); // the one slot is held
    client.destroy();
    for (let i = 0; i < 100 && !logs.some((l) => l.reason === "live_closed"); i++) await Bun.sleep(10);
    expect(logs.find((l) => l.reason === "live_closed")).toMatchObject({ events: 2, frames: 2 });
    const again = await api.request(path, auth);
    expect(again.status).toBe(200);
    await again.body!.cancel();
  });

  test("a stream that would hold more than the budget allows is refused, and gives its slot back", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const slots = new LiveSlots(10, 1, Date.now, 10);
    const { api } = app(f, { live: { tail: () => f.tail(), slots } });
    const refused = await api.request(path, auth);
    expect(refused.status).toBe(503);
    expect(refused.headers.get("retry-after")).toBe("5");
    expect(((await refused.json()) as { error: { code: string } }).error.code).toBe("live_busy");
    expect(slots.take(JSON.stringify([ID.orgId, "viewer"]))).not.toBeNull();
  });

  test("an index too far behind for the window is a 409 the client retries", async () => {
    const f = await fixture();
    await f.put("r0", "indexed"); await f.index();
    for (let i = 1; i <= LIVE_CATCHUP_CHUNKS + 1; i++) await f.put(`r${i}`, `t${i}`);
    const res = await app(f).api.request(path, auth);
    expect(res.status).toBe(409);
    expect(res.headers.get("retry-after")).toBe("2");
  }, 60_000);

  test("a body never pulled again after ready is ended before its slot is given back (fetch adapter)", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const slots = new LiveSlots(10, 1);
    const { api, logs } = app(f, { live: { tail: () => f.tail(), slots, stalledMs: 50 } });
    const res = await api.request(path, auth);
    const reader = res.body!.getReader();
    await reader.read(); // ready, then never pulled again
    await Bun.sleep(120);
    expect(logs.find((l) => l.reason === "live_stalled")).toBeDefined();
    await expect(reader.read()).rejects.toThrow("live_stalled");
    expect(slots.take(JSON.stringify([ID.orgId, "viewer"]))).not.toBeNull();
  });

  test("a client that stops reading without leaving does not keep its slot", async () => {
    const f = await fixture();
    await f.put("r1", "one"); await f.index();
    const { api, logs } = app(f, { live: { tail: () => f.tail(), slots: new LiveSlots(10, 1), stalledMs: 50 } });
    const stalled = await api.request(path, auth);
    expect(stalled.status).toBe(200);
    expect((await api.request(path, auth)).status).toBe(503);
    await Bun.sleep(120);
    expect(logs.find((l) => l.reason === "live_stalled")).toBeDefined();
    const again = await api.request(path, auth);
    expect(again.status).toBe(200);
    await again.body!.cancel();
  });

  test("following a large session: each advance shows only what is new, and the window stays small", async () => {
    const f = await fixture();
    for (let i = 0; i < 120; i++) await f.put(`w${i}`, `${i} ${"lorem ipsum dolor ".repeat(500)}`);
    await f.index();
    const { tail, first } = await opened(f);
    expect(tail.complete).toBe(false);
    expect(first.events.length).toBeLessThan(120);
    for (let i = 0; i < 80; i++) {
      await f.put(`n${i}`, `next ${i} ${"more ".repeat(1500)}`);
      const next = await tail.poll(signal);
      expect(next!.removed).toEqual([]);
      expect(next!.events.map((e) => e.content!.split(" more")[0])).toEqual([`next ${i}`]);
    }
    const kept = [...(tail as unknown as { sources: Map<string, { window: { bytes: number }[] }> }).sources.values()]
      .flatMap((x) => x.window).reduce((n, w) => n + w.bytes, 0);
    expect(kept).toBeLessThanOrEqual(2 * LIVE_FOLLOW_BYTES);
  }, 60_000);
});
