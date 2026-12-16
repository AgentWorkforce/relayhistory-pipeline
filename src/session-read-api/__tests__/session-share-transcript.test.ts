/**
 * share-transcript (session-share-transcript.ts) over objects the REAL delivery writer stored and the REAL canonical
 * reader: what proves an upload, what refuses it, and what a page may say. Synthetic ids only, no database.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { zstdDecompressSync } from "node:zlib";
import { TURN_ORIGIN_ID } from "../../session-ingest/turns.ts";
import { deliveryAccount, prepareDelivery } from "../../session-ingest/vendor/delivery/prepare.ts";
import { liveMachineId, writeBatchObjects } from "../../session-ingest/writer.ts";
import { batch, record, scratchStore, TENANT } from "../../session-ingest/__tests__/support.ts";
import { LEGACY_EXPORT_ORIGIN_ID } from "../../shared/legacy-export-machine.ts";
import { canonicalManifestIdentity } from "../../shared/manifest-identity.ts";
import { objectKey, type ManifestV1, type ObjectStore } from "../../shared/vendor.ts";
import { canonicalSnapshot, type CanonicalPointer } from "../canonical.ts";
import type { ShareCheckVerdict } from "../session-share-check.ts";
import { parseVerifiedWorkspaces, proveUploads, SHARE_CURSOR_PREFIX, SHARE_READS_RUNNING, SHARE_READS_WAITING, sessionShareTranscript, type ShareTranscriptDeps } from "../session-share-transcript.ts";

const cleanups: Array<() => void> = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));
const T = 1_761_955_200_000;
const KEY = { ...TENANT, source: "claude", sessionId: "sess-1", limit: 200 };

function world(over: Partial<ShareTranscriptDeps> & { scopeBytes?: number; verdicts?: ShareCheckVerdict[] } = {}) {
  const fs = scratchStore();
  cleanups.push(fs.done);
  const { scopeBytes, verdicts = [], ...deps } = over;
  const manifests = new Map<string, ManifestV1>();
  let reads = 0;
  const store: ObjectStore = new Proxy(fs.store, { get: (t, k) => {
    const v = Reflect.get(t, k) as unknown;
    if (typeof v !== "function") return v;
    return (...a: unknown[]) => { if (k === "get" || k === "getObject") reads++; return (v as (...x: unknown[]) => unknown).apply(t, a); };
  } });
  /** One delivery through prepareDelivery and the writer. `stored` edits the records after preparation: a writer bug. */
  const put = async (o: { texts?: string[]; origin?: string; user?: string; batchId?: string; payload?: Record<string, unknown>; stored?: (r: any) => any } = {}) => {
    const origin = o.origin ?? "origin-1", userId = o.user ?? TENANT.userId, batchId = o.batchId ?? "batch-1";
    const tenant = { ...TENANT, userId };
    const records = (o.texts ?? ["one"]).map((text, i) => record({ record_id: `${batchId}-${i}`, origin_id: origin, payload: { text, role: "user", ts_ms: T + manifests.size * 1000 + i, ...o.payload } }));
    const p = await prepareDelivery(tenant, await batch(records, { origin_id: origin, batch_id: batchId, account_id: await deliveryAccount(tenant) }));
    const w = await writeBatchObjects({ store: fs.store, keyRoot: "96bulls", sleep: async () => {} },
      { ...tenant, originId: origin, batchDigest: p.batchDigest, records: p.records.map((r) => (o.stored ?? ((x) => x))(r)) });
    for (const m of w.manifests) manifests.set(m.key, m.manifest);
    return w;
  };
  let edit = (p: CanonicalPointer): CanonicalPointer => p;
  let onPointers = async (_n: number) => {}, pointerReads = 0;
  const pointers = async () => {
    await onPointers(++pointerReads);
    return [...manifests].map(([manifest_key, m]) => {
      const id = canonicalManifestIdentity(m);
      return edit({
        org_id: TENANT.orgId, workspace_id: TENANT.workspaceId, harness: m.session.harness, session_id: id.sessionId, machine_id: id.machineId,
        user_id: String((m.extensions as any)["96bulls"].user_id), storage_provider: "fs", bucket: "b", manifest_key, content_sha256: m.raw.content_sha256,
        raw_format: m.raw.format, revision: m.revision, deleted_at: null,
      });
    });
  };
  const checks: unknown[] = [];
  const read = sessionShareTranscript({
    verifiedWorkspaces: new Set([TENANT.workspaceId]),
    check: async (k) => { checks.push(k); return verdicts.shift() ?? "eligible"; },
    // As service-canonical.ts wires it.
    source: (identity, proof) => canonicalSnapshot({
      store, provider: "fs", bucket: "b", prefix: { PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true" },
      decompress: (b, max) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: max })),
      pointers: async () => { const p = await pointers(); proof.pointers(p); return p; }, admitParts: proof.parts,
    }, identity, scopeBytes === undefined ? {} : { scopeBytes }),
    ...deps,
  });
  return {
    put, read, checks, manifests, store: fs.store, reads: () => reads,
    edit: (f: typeof edit) => { edit = f; }, onPointers: (f: typeof onPointers) => { onPointers = f; },
  };
}
const refused = (reason: string) => ({ eligible: false, reason });

describe("what proves an upload", () => {
  test("the owner reads their transcript, oldest first; only the listed event fields leave", async () => {
    const w = world();
    await w.put({ texts: ["one", "two"] });
    const r = await w.read(KEY);
    if (!r.eligible) throw new Error(r.reason);
    expect(r.events.map((e) => e.content)).toEqual(["one", "two"]);
    expect(r.nextCursor).toBeNull();
    expect(r.generation).toMatch(/^[0-9a-f]{64}$/u);
    for (const e of r.events) expect(Object.keys(e).sort()).toEqual(["actorName", "actorRole", "content", "contentTruncated", "eventId", "kind", "toolName", "toolStatus", "ts", "type"]);
    expect(JSON.stringify(r)).not.toMatch(/user-1|srv_|org-a/u);
    // Before the read and after it.
    expect(w.checks).toEqual(Array(2).fill({ ...TENANT, source: "claude", sessionId: "sess-1" }));
  });

  test("one user's session from two machines is proven machine by machine", async () => {
    const w = world();
    await w.put({ texts: ["laptop"] });
    await w.put({ texts: ["desktop"], origin: "origin-2", batchId: "batch-2" });
    const r = await w.read(KEY);
    expect(w.manifests.size).toBe(2);
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["laptop", "desktop"]);
  });

  test("a second user's part refuses the whole session, even with a pointer that names the caller", async () => {
    const w = world();
    await w.put();
    await w.put({ user: "user-2", batchId: "batch-2" });
    expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
    expect(w.reads()).toBe(0);
    // A wrong index row does not help: the manifest is checked against its pointer and no page is served.
    w.edit((p) => ({ ...p, user_id: TENANT.userId }));
    await expect(w.read(KEY)).rejects.toThrow("Canonical session read refused");
  });

  test("ONE stored line from another origin refuses the session, wherever it is", async () => {
    for (const at of [0, 1, 2]) {
      const w = world();
      let n = 0;
      await w.put({ texts: ["a", "b", "c"], stored: (r) => (n++ === at ? { ...r, origin_id: "origin-9" } : r) });
      expect([at, await w.read(KEY)]).toEqual([at, refused("unverifiable_origin")]);
    }
  });

  test("a superseded or deleted line from another origin still refuses: the proof runs before lines are folded", async () => {
    const w = world();
    await w.put({ stored: (r) => ({ ...r, origin_id: "origin-9", record_id: "same", revision: 1 }) });
    await w.put({ batchId: "batch-2", stored: (r) => ({ ...r, record_id: "same", revision: 2 }) });
    expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
  });

  test("relay turns and the legacy export are never an upload, even under the caller's own machine id", async () => {
    for (const origin of [TURN_ORIGIN_ID, LEGACY_EXPORT_ORIGIN_ID]) {
      const w = world();
      await w.put({ stored: (r) => ({ ...r, origin_id: origin }) });
      expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
    }
  });

  test("courier pointers (jsonl, or a machine id without the user in it) are refused before any object is read", async () => {
    for (const edit of [{ raw_format: "jsonl" }, { machine_id: "m-1" }, { machine_id: `srv_${"g".repeat(32)}` }]) {
      const w = world();
      await w.put();
      w.edit((p) => ({ ...p, ...edit }));
      expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
      expect(w.reads()).toBe(0);
    }
  });

  test("the manifest's own writer, epochs, user and workspace are part of the proof; a missing origin is not one", async () => {
    const w = world();
    await w.put();
    const manifest = [...w.manifests.values()][0]!;
    const records = [{ origin_id: "origin-1" }] as any[];
    const proof = proveUploads(TENANT.workspaceId, TENANT.userId);
    const parts = (m: ManifestV1, r = records) => () => proof.parts([{ manifest: m, records: r }]);
    expect(manifest.session.machine_id).toBe(liveMachineId(TENANT.workspaceId, "origin-1", TENANT.userId));
    expect(parts(manifest)).not.toThrow();
    const e = manifest.raw.epochs[0]!;
    for (const m of [
      { ...manifest, raw: { ...manifest.raw, owner: "backfill" } },
      { ...manifest, raw: { ...manifest.raw, epochs: [e, { ...e, opened_by: "export" }] } },
      { ...manifest, session: { ...manifest.session, workspace_id: "ws-b" } },
      { ...manifest, session: { ...manifest.session, machine_id: liveMachineId(TENANT.workspaceId, "origin-1", "") } },
      { ...manifest, extensions: { ...manifest.extensions, "96bulls": { ...(manifest.extensions as any)["96bulls"], user_id: "user-2" } } },
      { ...manifest, extensions: {} },
    ]) expect(parts(m as ManifestV1)).toThrow();
    for (const origin of [undefined, null, "", 7]) expect(parts(manifest, [...records, { origin_id: origin }])).toThrow();
    expect(() => proveUploads("ws-b", TENANT.userId).parts([{ manifest, records }])).toThrow();
    expect(() => proveUploads(TENANT.workspaceId, "user-2").parts([{ manifest, records }])).toThrow();
  });
});

describe("what a read refuses", () => {
  test("a workspace nobody verified: no check, no read; the list takes exact ids only", async () => {
    const w = world({ verifiedWorkspaces: new Set() });
    await w.put();
    expect(await w.read(KEY)).toEqual(refused("workspace_not_verified"));
    expect([w.checks.length, w.reads()]).toEqual([0, 0]);
    expect([...parseVerifiedWorkspaces(undefined)]).toEqual([]);
    expect([...parseVerifiedWorkspaces(" ws-a, ,ws-b")]).toEqual(["ws-a", "ws-b"]);
    for (const raw of ["*", "ws-a,*", "ws-*"]) expect(() => parseVerifiedWorkspaces(raw)).toThrow("wildcard");
  });

  test("the SQL refusal, before the read, after it, and when the read itself failed", async () => {
    for (const v of ["not_found", "not_owner", "multiple_owners"] as const) {
      const before = world({ verdicts: [v] });
      await before.put();
      expect([await before.read(KEY), before.reads()]).toEqual([refused(v), 0]);
      const after = world({ verdicts: ["eligible", v] });
      await after.put();
      expect(await after.read(KEY)).toEqual(refused(v));
    }
    // Erased while the objects were going away: the answer is the erase, not an outage.
    const gone = world({ verdicts: ["eligible", "not_found"] });
    const { parts } = await gone.put();
    await gone.store.delete(objectKey(parts[0]!.chunkKey));
    expect(await gone.read(KEY)).toEqual(refused("not_found"));
  });

  test("a failed check is never an answer", async () => {
    for (const at of [1, 2]) {
      let n = 0;
      const w = world({ check: async () => { if (++n === at) throw new Error("db down"); return "eligible"; } });
      await w.put();
      await expect(w.read(KEY)).rejects.toThrow("db down");
    }
  });

  test("changed or missing stored bytes are an outage, never a page", async () => {
    for (const bytes of [new TextEncoder().encode("other bytes"), undefined]) {
      const w = world();
      const { parts } = await w.put();
      const key = objectKey(parts[0]!.chunkKey);
      await w.store.delete(key);
      if (bytes) await w.store.put(key, bytes);
      await expect(w.read(KEY)).rejects.toThrow();
    }
  });

  test("over the size bound is too_large, a permanent answer", async () => {
    const w = world({ scopeBytes: 64 });
    await w.put({ texts: ["x".repeat(500)] });
    expect(await w.read(KEY)).toEqual(refused("too_large"));
  });

  test("a read past the deadline is an outage", async () => {
    const w = world({ deadlineMs: 20 });
    await w.put();
    w.onPointers(() => new Promise(() => {}));
    await expect(w.read(KEY)).rejects.toThrow("Canonical session read refused");
  });
});

test("few reads run at once, a few wait, the rest fail; a failed read gives its slot back", async () => {
  const w = world();
  await w.put();
  let open = () => {}, inside = 0, most = 0;
  const gate = new Promise<void>((r) => { open = r; });
  w.onPointers(async () => { most = Math.max(most, ++inside); await gate; inside--; });
  const all = Array.from({ length: SHARE_READS_RUNNING + SHARE_READS_WAITING + 3 }, () => w.read(KEY).then((r) => r.eligible, () => "failed"));
  await Bun.sleep(20);
  open();
  const got = await Promise.all(all);
  expect([got.filter((r) => r === true).length, got.filter((r) => r === "failed").length, most]).toEqual([SHARE_READS_RUNNING + SHARE_READS_WAITING, 3, SHARE_READS_RUNNING]);
  w.onPointers(async () => { throw new Error("db down"); });
  for (let i = 0; i < SHARE_READS_RUNNING + 1; i++) await expect(w.read(KEY)).rejects.toThrow("db down");
  w.onPointers(async () => {});
  expect((await w.read(KEY)).eligible).toBe(true);
});

describe("paging", () => {
  test("pages join without a gap; every page checks twice and proves everything again", async () => {
    const w = world();
    await w.put({ texts: ["1", "2", "3", "4", "5"] });
    const seen: string[] = [];
    let cursor: string | undefined, pages = 0;
    do {
      const r = await w.read({ ...KEY, limit: 2, ...(cursor ? { cursor } : {}) });
      if (!r.eligible) throw new Error(r.reason);
      seen.push(...r.events.map((e) => e.content));
      cursor = r.nextCursor ?? undefined;
      if (cursor) expect(cursor.startsWith(SHARE_CURSOR_PREFIX)).toBe(true);
      pages++;
    } while (cursor);
    expect([seen, pages, w.checks.length]).toEqual([["1", "2", "3", "4", "5"], 3, 6]);
  });

  test("an upload between pages is share_generation_changed; one during the first page is retried once", async () => {
    const w = world();
    await w.put({ texts: ["1", "2", "3"] });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no cursor");
    await w.put({ texts: ["late"], batchId: "batch-2" });
    await expect(w.read({ ...KEY, limit: 1, cursor: first.nextCursor })).rejects.toMatchObject({ name: "share_generation_changed" });

    const during = world();
    await during.put({ texts: ["1"] });
    during.onPointers(async (n) => { if (n === 2) await during.put({ texts: ["2"], batchId: "batch-2" }); });
    const r = await during.read(KEY);
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["1", "2"]);

    const always = world();
    await always.put();
    always.onPointers(async (n) => { if (n % 2 === 0) await always.put({ batchId: `batch-${n}` }); });
    await expect(always.read(KEY)).rejects.toThrow("Canonical session read refused");
  });

  test("another user's line that lands between pages stops the next page", async () => {
    const w = world();
    await w.put({ texts: ["1", "2"] });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no cursor");
    await w.put({ user: "user-2", batchId: "batch-2" });
    expect(await w.read({ ...KEY, limit: 1, cursor: first.nextCursor })).toEqual(refused("unverifiable_origin"));
  });

  test("malformed cursors, /events cursors and another session's are share_cursor_invalid", async () => {
    const w = world();
    await w.put({ texts: ["1", "2"] });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no cursor");
    const [generation, inner] = JSON.parse(Buffer.from(first.nextCursor.slice(SHARE_CURSOR_PREFIX.length), "base64url").toString("utf8")) as [string, string];
    const { decodeCursor, encodeCursor } = await import("../cursor.ts");
    const other = SHARE_CURSOR_PREFIX + Buffer.from(JSON.stringify([generation, encodeCursor({ ...decodeCursor(inner)!, sessionId: "sess-2" })])).toString("base64url");
    for (const cursor of ["x", SHARE_CURSOR_PREFIX, `${SHARE_CURSOR_PREFIX}e30`, first.nextCursor.replace(SHARE_CURSOR_PREFIX, "b96c1:"), other])
      await expect(w.read({ ...KEY, cursor })).rejects.toMatchObject({ name: "share_cursor_invalid" });
  });
});
