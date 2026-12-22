/**
 * SEARCH_INDEX_LAG_CERTIFY's proof (lag-certify.ts certifyLagSafe) over real exported manifests: a session whose
 * newer revision only appended plain inserts is certified lag-safe; every way content can shrink or change without an
 * erase (a move, a lost or new sibling, a canonical change, a rewrite, a newer record revision, a delete, a delivery
 * record that may contend across origins) and every race is refused, so such a session stays partial. The database
 * half (snapshot, the epoch-bound write) is in lag-certify.pglite.test.ts. Synthetic data only.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { contentSha256Chain, type ManifestV1 } from "../../../packages/object-store/src/manifest.ts";
import { streamManifestRecords } from "../../session-read-api/canonical-projection.ts";
import { activity, decompress, direct, exportStreamScope, prefixFor, SCOPE, T0, type ExportedScope, type Line } from "../../session-read-api/__tests__/stream-fixture.ts";
import { certifyLagSafe, chainPrefix, plainInsert, readSources, type LagCertifyIo, type LagSnapshot } from "../lag-certify.ts";

const lines = (from: number, to: number, machine = "m1"): Line[] =>
  Array.from({ length: to - from }, (_, i) => direct(machine, `e-${machine}-${from + i}`, T0 + (from + i) * 1_000));

/** The chain value after the first `k` chunks (what a complete pass over that revision recorded). */
async function chainAt(manifest: ManifestV1, k: number): Promise<string> {
  let i = 0;
  for await (const step of contentSha256Chain(manifest.raw.chunks)) if (++i === k) return step;
  throw new Error("short");
}

interface Rig { x: ExportedScope; manifests: Map<string, ManifestV1> }
async function rig(all: Line[]): Promise<Rig> {
  const x = await exportStreamScope(all, 400);
  const manifests = new Map<string, ManifestV1>();
  for (const key of x.keys) manifests.set(key, (await x.reader.read(key))!.manifest);
  return { x, manifests };
}

/** An io over `r` whose last complete pass covered the first `k` chunks of every manifest (all of them when k < 0). */
async function io(r: Rig, k: number, over: Partial<LagSnapshot> = {}, certified = true): Promise<LagCertifyIo & { writes: Array<[string, string]> }> {
  const sources: LagSnapshot["sources"] = {}, last: Record<string, [string, string]> = {};
  for (const [key, m] of r.manifests) {
    sources[key] = [key, m.raw.content_sha256];
    last[key] = [key, k < 0 ? m.raw.content_sha256 : await chainAt(m, k)];
  }
  const writes: Array<[string, string]> = [];
  return {
    writes,
    snapshot: async () => ({
      scope: SCOPE, canonicalId: r.x.canonicalId, epoch: "7", sources,
      last: { epoch: "5", at: new Date(T0), canonicalId: r.x.canonicalId, sources: last }, ...over,
    }),
    manifest: async (key) => r.manifests.get(key) ?? null,
    records: (m, chunks) => streamManifestRecords({ ...m, raw: { ...m.raw, chunks } }, r.x.store, prefixFor(SCOPE.orgId), decompress),
    certify: async (_scope, lastEpoch, epoch) => { writes.push([lastEpoch, epoch]); return certified; },
  };
}

describe("certifyLagSafe", () => {
  let plain: Rig;
  beforeAll(async () => { plain = await rig(lines(0, 40)); });
  afterAll(() => plain?.x.dispose());

  test("an append of plain inserts is certified for the current epoch, reading only the new chunks", async () => {
    const m = [...plain.manifests.values()][0]!;
    expect(m.raw.chunks.length).toBeGreaterThan(4);
    const k = 3;
    const fx = await io(plain, k);
    let read = 0;
    const counting: LagCertifyIo = { ...fx, records: (mm, chunks, s) => { read += chunks.length; return fx.records(mm, chunks, s); } };
    const out = await certifyLagSafe(plain.x.keys[0]!, counting);
    expect(out).toMatchObject({ status: "certified", epoch: "7", manifests: 1, newChunks: m.raw.chunks.length - k });
    expect(read).toBe(m.raw.chunks.length - k);
    expect(fx.writes).toEqual([["5", "7"]]);
  });

  test("an unchanged manifest needs no read; nothing new to prove is still a certificate", async () => {
    const fx = await io(plain, -1);
    expect(await certifyLagSafe(plain.x.keys[0]!, fx)).toMatchObject({ status: "certified", manifests: 0, newChunks: 0 });
  });

  test("no pointer, no complete pass, or an epoch not past the complete one: nothing to certify, nothing written", async () => {
    const fx = await io(plain, 2);
    expect(await certifyLagSafe("k", { ...fx, snapshot: async () => null })).toEqual({ status: "no_pointer" });
    expect(await certifyLagSafe("k", { ...fx, snapshot: async () => ({ ...(await fx.snapshot("k"))!, last: null }) })).toMatchObject({ status: "no_complete_pass" });
    expect(await certifyLagSafe("k", { ...fx, snapshot: async () => ({ ...(await fx.snapshot("k"))!, epoch: "5" }) })).toMatchObject({ status: "current" });
    expect(fx.writes).toEqual([]);
  });

  test("scope changes refuse: canonical id, a lost, new or moved sibling, a missing or raced manifest, a rewrite", async () => {
    const key = plain.x.keys[0]!;
    const fx = await io(plain, 2);
    const snap = (await fx.snapshot(key))!;
    const pointer = Object.keys(snap.sources)[0]!;
    const cases: Array<[string, Partial<LagSnapshot>, Partial<LagCertifyIo>?]> = [
      ["canonical_changed", { canonicalId: "other" }],
      ["siblings_changed", { sources: { ...snap.sources, m9: ["96bulls/x/manifest.json", "a".repeat(64)] } }],
      ["siblings_changed", { sources: {} }],
      ["moved", { sources: { [pointer]: ["96bulls/elsewhere/manifest.json", snap.sources[pointer]![1]] } }],
      ["manifest_missing", {}, { manifest: async () => null }],
      ["manifest_raced", { sources: { [pointer]: [snap.sources[pointer]![0], "b".repeat(64)] } }],
      ["not_append", { last: { ...snap.last!, sources: { [pointer]: [snap.sources[pointer]![0], "c".repeat(64)] } } }],
    ];
    for (const [reason, over, ioOver] of cases)
      expect(await certifyLagSafe(key, { ...fx, ...(ioOver ?? {}), snapshot: async () => ({ ...snap, ...over }) })).toMatchObject({ status: "refused", reason });
    expect(fx.writes).toEqual([]);
  });

  test("an epoch already certified is not proved or written again (review m3)", async () => {
    const fx = await io(plain, 3);
    let manifests = 0;
    const counting: LagCertifyIo = { ...fx, manifest: async (k) => { manifests++; return fx.manifest(k); },
      snapshot: async (k) => { const s = (await fx.snapshot(k))!; return { ...s, last: { ...s.last!, lagSafeEpoch: "7" } }; } };
    expect(await certifyLagSafe(plain.x.keys[0]!, counting)).toMatchObject({ status: "already_certified" });
    expect(manifests).toBe(0);
    expect(fx.writes).toEqual([]);
    // Certified for an older epoch: proved and written for the current one.
    const older: LagCertifyIo = { ...fx, snapshot: async (k) => { const s = (await fx.snapshot(k))!; return { ...s, last: { ...s.last!, lagSafeEpoch: "6" } }; } };
    expect(await certifyLagSafe(plain.x.keys[0]!, older)).toMatchObject({ status: "certified", epoch: "7" });
    expect(fx.writes).toEqual([["5", "7"]]);
  });

  test("an append larger than the budget waits for the full pass", async () => {
    const fx = await io(plain, 1);
    expect(await certifyLagSafe(plain.x.keys[0]!, { ...fx, maxNewBytes: 10 })).toMatchObject({ status: "refused", reason: "append_too_large" });
  });

  test("fails closed: an unreadable chunk or manifest, or a read past its time budget, refuses; nothing is written, nothing thrown", async () => {
    const fx = await io(plain, 1);
    const throwing: LagCertifyIo = { ...fx, records: () => ({ [Symbol.asyncIterator]: () => ({ next: async () => { throw new Error("chunk gone"); } }) }) };
    expect(await certifyLagSafe(plain.x.keys[0]!, throwing)).toMatchObject({ status: "refused", reason: "append_unreadable" });
    expect(await certifyLagSafe(plain.x.keys[0]!, { ...fx, manifest: async () => { throw new Error("store down"); } })).toMatchObject({ status: "refused", reason: "append_unreadable" });
    let t = 0;
    const slow: LagCertifyIo = { ...fx, maxReadMs: 5, now: () => (t += 10) };
    expect(await certifyLagSafe(plain.x.keys[0]!, slow)).toMatchObject({ status: "refused", reason: "append_read_budget" });
    expect(fx.writes).toEqual([]);
  });

  test("a certificate the epoch outran is refused, not reported", async () => {
    const fx = await io(plain, 2, {}, false);
    expect(await certifyLagSafe(plain.x.keys[0]!, fx)).toMatchObject({ status: "refused", reason: "epoch_moved" });
  });

  for (const [name, tail] of [
    ["a newer revision of an earlier record", [direct("m1", "e-m1-3", T0 + 3_000, {}, "2")]],
    ["a delete of an earlier record", [{ machine: "m1", record: { ...direct("m1", "e-m1-4", T0 + 4_000).record, revision: "2", operation: "delete" as const, payload: null } }]],
    ["a delivery record (may contend across origins)", [activity("m1", "delivery:o1", "delivery_event", "d-1", T0 + 50_000, { content: "x" })]],
  ] as const)
    test(`the appended chunks hold ${name}: refused (not_plain_insert)`, async () => {
      // Enough plain lines after the tail that it lands past the first chunks the complete pass covered.
      const r = await rig([...lines(0, 20), ...tail, ...lines(20, 40)]);
      try {
        const out = await certifyLagSafe(r.x.keys[0]!, await io(r, 1));
        expect(out).toMatchObject({ status: "refused", reason: "not_plain_insert" });
      } finally { await r.x.dispose(); }
    });
});

describe("chainPrefix / plainInsert", () => {
  test("chainPrefix finds the chunk a recorded digest stops at; the empty chain is before the first", async () => {
    const r = await rig(lines(0, 30));
    try {
      const m = [...r.manifests.values()][0]!;
      expect(await chainPrefix(m.raw.chunks, "0".repeat(64))).toBe(-1);
      expect(await chainPrefix(m.raw.chunks, await chainAt(m, 2))).toBe(1);
      expect(await chainPrefix(m.raw.chunks, m.raw.content_sha256)).toBe(m.raw.chunks.length - 1);
      expect(await chainPrefix(m.raw.chunks, "d".repeat(64))).toBeNull();
    } finally { await r.x.dispose(); }
  });

  test("plainInsert: only a first-revision upsert with a payload of a non-contending kind", () => {
    const base = direct("m1", "e", T0).record;
    expect(plainInsert(base)).toBe(true);
    expect(plainInsert({ ...base, revision: "2" })).toBe(false);
    expect(plainInsert({ ...base, operation: "delete" })).toBe(false);
    expect(plainInsert({ ...base, payload: null })).toBe(false);
    expect(plainInsert(activity("m1", "delivery:o", "delivery_event", "d", T0, {}).record)).toBe(false);
  });
});

describe("pointer identity (review major 1)", () => {
  test("readSources keys by manifest key: two pointers of one canonical session on ONE machine stay two; a collision is no map", async () => {
    const r = await rig(lines(0, 6));
    try {
      const [key] = r.x.keys;
      const m = r.manifests.get(key!)!;
      // A second physical session of the same canonical session on the same machine: another manifest key.
      const sibling = { key: "96bulls/org/v1/sibling/manifest.json", manifest: { ...m, raw: { ...m.raw, content_sha256: "d".repeat(64) } } };
      expect(sibling.manifest.session.machine_id).toBe(m.session.machine_id);
      expect(readSources([{ key: key!, manifest: m }, sibling])).toEqual({
        [key!]: [key!, m.raw.content_sha256],
        [sibling.key]: [sibling.key, "d".repeat(64)],
      });
      // The same key read twice cannot stand for two pointers: fail closed.
      expect(readSources([{ key: key!, manifest: m }, { key: key!, manifest: m }])).toBeNull();
    } finally { r.x.dispose(); }
  });
});
