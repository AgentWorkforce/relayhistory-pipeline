/**
 * Scoped staged-payload erase (scoped-stages.ts): the operator per-session erase's staged step on the S3 upload
 * ledger, async admission and direct upload, where `.admission-inbox/` and `.upload-inbox/` are never empty (the
 * ledger, privacy journal and upload fences live there) and consumed payloads survive as noncurrent versions.
 *
 * Synthetic in-memory versioned store driven through the shared strict paged primitive (createPagedEraser), so
 * every strict-page rule applies. No real store, tenant or session.
 */
import { describe, expect, test } from "bun:test";
import { createPagedEraser, type ListedVersion, type StrictPage } from "../../migration/neon-s3-erasure/eraser.ts";
import { INBOX_MIN_BYTES } from "../../session-ingest/async-admission.ts";
import { eraseScopedStages, isScopedStagePayload, scopedStagePrefixes } from "../scoped-stages.ts";

const ROOT = "96bulls";
const KEY = { orgId: "org-a", workspaceId: "ws-a" } as const;
const M = `m=srv_${"1".repeat(32)}`;
const R = `r=${"2".repeat(64)}`;
const inboxPayload = (ws = "ws-a", org = "org-a", n = 1) =>
  `${ROOT}/.admission-inbox/${org}/v1/ws=${ws}/${M}/${R}/a=${String(1_000 + n).padStart(15, "0")}-${"ab".repeat(8)}.ndjson.zst`;
const uploadPayload = (ws = "ws-a", org = "org-a", n = 1) =>
  `${ROOT}/.upload-inbox/${org}/v1/ws=${ws}/u=${"3".repeat(32)}/o=origin-1/b=${"4".repeat(32)}/d=${String(n).padStart(32, "5")}-w${n}.json.zst`;
/** Content-free neighbours under the same prefixes that the step must never list as payloads or delete. */
const KEPT = [
  `${ROOT}/.admission-inbox/org-a/v1/ws=ws-a/${M}/ledger/batches/o=${"6".repeat(32)}/b=${"7".repeat(32)}.json`,
  `${ROOT}/.admission-inbox/org-a/v1/ws=ws-a/${M}/ledger/revisions/o=${"6".repeat(32)}/r=abc.json`,
  `${ROOT}/.admission-inbox/org-a/v1/ws=ws-a/${M}/privacy-journal.json`,
  `${ROOT}/.admission-inbox/org-a/v1/ws=ws-a/${M}/upload-fences.json`,
  `${ROOT}/.admission-inbox/org-a/v1/ws=ws-a/${M}/${R}/outcome-admitted.json`,
];

const SMALL = 64; // a consumed inbox object's tombstone frame (< INBOX_MIN_BYTES by the admission invariant)
const BIG = INBOX_MIN_BYTES + 100;

interface V { versionId: string; deleteMarker: boolean; lastModified: number; size?: number }
/** A versioned store: per key, versions newest first, like S3 ListObjectVersions. */
function versionedStore() {
  const keys = new Map<string, V[]>();
  let seq = 0;
  const put = (key: string, size: number, at: number) => { keys.set(key, [{ versionId: `v${++seq}`, deleteMarker: false, lastModified: at, size }, ...(keys.get(key) ?? [])]); };
  const del = (key: string, at: number) => { keys.set(key, [{ versionId: `v${++seq}`, deleteMarker: true, lastModified: at }, ...(keys.get(key) ?? [])]); };
  const deleted: ListedVersion[] = [];
  const fetchPage = async (prefix: string, keyMarker?: string): Promise<StrictPage> => {
    const entries: ListedVersion[] = [];
    for (const key of [...keys.keys()].sort()) {
      if (!key.startsWith(prefix) || (keyMarker !== undefined && key <= keyMarker)) continue;
      keys.get(key)!.forEach((v, i) => entries.push({ key, versionId: v.versionId, latest: i === 0, deleteMarker: v.deleteMarker, lastModified: v.lastModified,
        ...(v.size !== undefined ? { size: v.size } : {}) }));
    }
    return { entries, truncated: false };
  };
  const eraser = createPagedEraser("synthetic", fetchPage, async (list) => {
    for (const v of list) {
      const rest = (keys.get(v.key) ?? []).filter(x => x.versionId !== v.versionId);
      if (rest.length) keys.set(v.key, rest); else keys.delete(v.key);
      deleted.push(v);
    }
    return list.length;
  });
  return { put, del, keys, deleted, eraser };
}

const FENCE = 10_000;
const opts = (now: number, extra: Partial<Parameters<typeof eraseScopedStages>[2]> = {}) =>
  ({ keyRoot: ROOT, fenceAtMs: FENCE, skewMs: 1_000, now: () => now, authorize: async () => {}, ...extra });

describe("scoped staged prefixes and payload shapes", () => {
  test("exactly the erased session's org and workspace, in both inboxes", () => {
    expect(scopedStagePrefixes(ROOT, KEY)).toEqual([
      `${ROOT}/.admission-inbox/org-a/v1/ws=ws-a/`,
      `${ROOT}/.upload-inbox/org-a/v1/ws=ws-a/`,
    ]);
  });

  test("only inbox attempt objects and upload objects are payloads; the ledger, journal, fences and outcomes never are", () => {
    expect(isScopedStagePayload(ROOT, KEY, inboxPayload())).toBe(true);
    expect(isScopedStagePayload(ROOT, KEY, uploadPayload())).toBe(true);
    for (const k of KEPT) expect(isScopedStagePayload(ROOT, KEY, k)).toBe(false);
    // Another workspace or org is out of scope even with a valid payload shape.
    expect(isScopedStagePayload(ROOT, KEY, inboxPayload("ws-b"))).toBe(false);
    expect(isScopedStagePayload(ROOT, KEY, uploadPayload("ws-a", "org-b"))).toBe(false);
    // A prefix-collision workspace (ws-a vs ws-ab) is a different workspace.
    expect(isScopedStagePayload(ROOT, KEY, inboxPayload("ws-ab"))).toBe(false);
  });
});

describe("eraseScopedStages", () => {
  test("pending while a payload received before the fence (plus skew) is not yet consumed; nothing is deleted", async () => {
    const s = versionedStore();
    s.put(inboxPayload(), BIG, FENCE - 5_000);             // queued before the erase, not consumed yet
    s.put(inboxPayload("ws-a", "org-a", 2), BIG, 1_000);   // consumed: tombstone over the payload
    s.put(inboxPayload("ws-a", "org-a", 2), SMALL, 2_000);
    const r = await eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000));
    expect(r).toEqual({ state: "pending", pendingPayloads: 1 });
    expect(s.deleted).toEqual([]);
  });

  test("an unpromoted upload object from before the fence also keeps it pending", async () => {
    const s = versionedStore();
    s.put(uploadPayload(), BIG, FENCE - 1);
    expect(await eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000))).toEqual({ state: "pending", pendingPayloads: 1 });
  });

  test("a payload received after the fence window saw the tombstone: it neither blocks nor is deleted while current", async () => {
    const s = versionedStore();
    const late = inboxPayload("ws-a", "org-a", 3);
    s.put(late, BIG, FENCE + 1_001);
    const r = await eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000));
    expect(r).toMatchObject({ state: "erased", verified: true, versionsDeleted: 0 });
    expect(s.keys.get(late)).toHaveLength(1);
  });

  test("deletes every noncurrent payload version in scope and keeps the current tombstone and delete marker", async () => {
    const s = versionedStore();
    const consumed = inboxPayload(), promoted = uploadPayload();
    s.put(consumed, BIG, 1_000); s.put(consumed, SMALL, 2_000);      // consumed inbox attempt (mixed batch, any session)
    s.put(promoted, BIG, 1_000); s.del(promoted, 2_000);             // promoted upload: a delete marker over the bytes
    for (const k of KEPT) { s.put(k, BIG, 1_000); s.put(k, BIG, 2_000); }  // content-free, with history: never touched
    const other = inboxPayload("ws-b"); s.put(other, BIG, 1_000); s.put(other, SMALL, 2_000);
    const r = await eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000));
    expect(r).toMatchObject({ state: "erased", verified: true, versionsDeleted: 2 });
    expect(s.deleted.every(v => !v.latest)).toBe(true);
    expect(s.keys.get(consumed)).toEqual([expect.objectContaining({ size: SMALL, deleteMarker: false })]);
    expect(s.keys.get(promoted)).toEqual([expect.objectContaining({ deleteMarker: true })]);
    for (const k of KEPT) expect(s.keys.get(k)).toHaveLength(2);
    expect(s.keys.get(other)).toHaveLength(2);
  });

  test("never deletes a current delete marker (that would resurrect the old payload for promotion)", async () => {
    const s = versionedStore();
    const promoted = uploadPayload();
    s.put(promoted, BIG, 1_000); s.del(promoted, 2_000);
    await eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000));
    expect(s.deleted.some(v => v.deleteMarker)).toBe(false);
    expect(s.keys.get(promoted)![0]!.deleteMarker).toBe(true);
  });

  test("versions written after the pass started are left for the next pass (a sweep), which removes them", async () => {
    const s = versionedStore();
    const late = uploadPayload("ws-a", "org-a", 4);
    const start = FENCE + 60_000;
    s.put(late, BIG, start + 10); s.del(late, start + 20);           // refused late upload, deleted after promotion
    const first = await eraseScopedStages(s.eraser, KEY, opts(start));
    expect(first).toMatchObject({ state: "erased", verified: true, versionsDeleted: 0 });
    expect(s.keys.get(late)).toHaveLength(2);
    const sweep = await eraseScopedStages(s.eraser, KEY, opts(start + 3_600_000));
    expect(sweep).toMatchObject({ state: "erased", verified: true, versionsDeleted: 1 });
    expect(s.keys.get(late)).toEqual([expect.objectContaining({ deleteMarker: true })]);
  });

  test("a listing without sizes cannot tell a tombstone from a payload: it fails closed as pending", async () => {
    const s = versionedStore();
    const k = inboxPayload();
    s.keys.set(k, [{ versionId: "x1", deleteMarker: false, lastModified: 2_000 }]);  // current version, size unknown
    expect(await eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000))).toEqual({ state: "pending", pendingPayloads: 1 });
  });

  test("delete-only (a sweep pass, no fence time): a queued payload does not block, and only noncurrent copies go", async () => {
    const s = versionedStore();
    s.put(inboxPayload(), BIG, 1_000);                                     // still queued: current, kept
    const consumed = inboxPayload("ws-a", "org-a", 2); s.put(consumed, BIG, 1_000); s.put(consumed, SMALL, 2_000);
    const { fenceAtMs: _f, ...sweep } = opts(FENCE + 60_000);
    expect(await eraseScopedStages(s.eraser, KEY, sweep)).toEqual({ state: "erased", verified: true, versionsDeleted: 1 });
    expect(s.keys.get(inboxPayload())).toHaveLength(1);
    expect(s.keys.get(consumed)).toEqual([expect.objectContaining({ size: SMALL })]);
  });

  test("lost authority stops before any delete", async () => {
    const s = versionedStore();
    s.put(inboxPayload(), BIG, 1_000); s.put(inboxPayload(), SMALL, 2_000);
    await expect(eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000, { authorize: async () => { throw new Error("lease_lost"); } })))
      .rejects.toThrow("lease_lost");
    expect(s.deleted).toEqual([]);
  });

  test("refuses a fence time or skew that is not a finite, non-negative number", async () => {
    const s = versionedStore();
    for (const bad of [{ fenceAtMs: Number.NaN }, { fenceAtMs: -1 }, { skewMs: -5 }, { skewMs: Number.POSITIVE_INFINITY }])
      await expect(eraseScopedStages(s.eraser, KEY, opts(FENCE + 60_000, bad))).rejects.toThrow();
  });
});
