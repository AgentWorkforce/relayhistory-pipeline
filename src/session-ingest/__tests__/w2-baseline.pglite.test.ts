/**
 * W2 integration, checkpoint 1: the baseline gap, pinned offline (lander b64129612205). This is a code-only proof:
 * PGlite with every real migration, including the 062320 hold and the 062340 erasure-history recorder triggers, and
 * a filesystem object store. No real data, no deploy.
 *
 * The baseline is this branch's tip before W2: 9794d603 (materialization plus record-level proof) merged with
 * review/s3-admission-fence-bridge @ 22cb58de (the writer switch). The real drain runs over a mixed stage [s1, s2].
 * s2's manifest PUT is parked after the drain's last check. A SQL-only erase of s2 commits through a real erasure
 * source (an INSERT into sessions.upload_deletions; its 062340 trigger records the history row) and nothing on S3
 * moves. The PUT then resumes, and the canonical layout is read immediately through the production reader
 * (readCanonicalSession, as canonical-projection reads it), before any repair.
 *
 * Acceptance (what W2 must make true): (A) s2's erased bytes are unreadable at S3, and (B) no stale publication: the
 * stage is never recorded as drained for s2. Both FAIL on the baseline. They are `test.failing` here, so the gap stays
 * pinned and the suite stays green. W2's implementation flips them to `test`. The baseline facts themselves are
 * asserted as plain tests.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { zstdDecompressSync } from "node:zlib";
import { objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { ACCEPTED_SUFFIX, DRAINED_SUFFIX, acceptedCompleteKey, drainBufferedBatches } from "../buffered-drain.ts";
import { readCanonicalSession } from "../drain-materialization.ts";
import { fenceEpoch, orgFenceAuthorityKey, s3LedgerKeys, s3LedgerObjects, sessionKeyHash } from "../ledger-s3.ts";
import { BUFFER_STAGE_MAX_BYTES, prepareBufferedStage, putBufferedStage } from "../staging.ts";
import { liveMachineId, type Group } from "../writer.ts";
import { authorityFixture } from "./privacy-authority-support.ts";
import { scratchStore } from "./support.ts";

setDefaultTimeout(180_000);
const ROOT = "96bulls";
const T = { orgId: "org-proof-a", workspaceId: "ws-proof", userId: "user-proof" };
const ORIGIN = "origin-proof";
const RECEIVED = "2030-01-02T00:00:00.000Z";
const sha = (v: string | Uint8Array) => createHash("sha256").update(v).digest("hex");
const enc = new TextEncoder();
const dec = new TextDecoder();
const decompress = (b: Uint8Array) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES }));
const KEYS = s3LedgerKeys(ROOT, T);

const open: Array<() => unknown> = [];
afterEach(async () => { for (const c of open.splice(0).reverse()) await c(); });

const line = (id: string) => JSON.stringify({ kind: "session_event", origin_id: ORIGIN, record_id: id, revision: "1", operation: "upsert", received_at: RECEIVED, payload: { text: `t-${id}`, ts_ms: 1_893_542_400_000 } });
const group = (session: string, ids: string[]): Group => ({ source: "claude", sessionId: session, lines: ids.map(line), meta: ids.map((id) => [`${id}:r1`, sha(`${id}:1`), "claude", session]) });

/** The S3 side of an enrolled org after the FULL and the export: fence, authority, slot entries, one accepted stage. */
async function s3Side(store: ObjectStore, groups: Group[]) {
  const io = s3LedgerObjects(store, ROOT);
  await io.editFence(KEYS.fence, (f) => ({ next: f, result: undefined }));
  await store.put(objectKey(orgFenceAuthorityKey(ROOT, T.orgId)), enc.encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete",
    ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: 1, orgId: T.orgId })));
  await store.put(objectKey(acceptedCompleteKey(ROOT, T.orgId)), enc.encode(JSON.stringify({ v: 1, kind: "buffered-accepted-complete", stages: 1, completedAtMs: 1 })));
  let ord = 0;
  const prepared = prepareBufferedStage(ROOT, { claim_token: randomUUID(), batch_digest: sha(randomUUID()), received_at: RECEIVED, org_id: T.orgId, workspace_id: T.workspaceId, origin_id: ORIGIN, user_id: T.userId },
    groups, groups.map((g) => g.lines.map(() => ord++)));
  await putBufferedStage(store, prepared);
  const read = await io.readFence(KEYS.fence);
  const fence = read.state === "present" ? read.fence : null;
  for (const g of groups) for (const m of g.meta!) {
    const id = m[0].split(":")[0]!;
    await io.mergeIndex(KEYS.revisions(ORIGIN, id), fence!, ORIGIN, [{ recordId: id, revision: 1, revisionId: null, digest: m[1], sessionKey: sessionKeyHash("claude", g.sessionId), epoch: 0, resets: 0 }]);
  }
  await store.put(objectKey(prepared.spec.key + ACCEPTED_SUFFIX), enc.encode(JSON.stringify({
    v: 2, kind: "buffered-accepted", stage_sha256: prepared.spec.sha256, live: true, kept: groups.map((g) => g.lines.map((_, j) => j)),
    fence: fence && { instance: fence.instance, resets: fence.resets, resetsCompleted: fence.resetsCompleted,
      epochs: Object.fromEntries(groups.map((g) => [sessionKeyHash("claude", g.sessionId), fenceEpoch(fence, ORIGIN, sessionKeyHash("claude", g.sessionId))])) },
  })));
  return prepared.spec.key;
}

/** A store that parks the first PUT matching `match` until resume(). */
function parked(store: ObjectStore, match: (key: string) => boolean) {
  let resume!: () => void;
  const gate = new Promise<void>((r) => (resume = r));
  let reached!: () => void;
  const atGate = new Promise<void>((r) => (reached = r));
  let armed = true;
  const s: ObjectStore = new Proxy(store, {
    get(target, prop) {
      const v = (target as unknown as Record<PropertyKey, unknown>)[prop];
      if (prop !== "put") return typeof v === "function" ? (v as (...a: unknown[]) => unknown).bind(target) : v;
      return async (k: unknown, ...rest: unknown[]) => {
        if (armed && match(String(k))) { armed = false; reached(); await gate; }
        return (v as (...a: unknown[]) => unknown).apply(target, [k, ...rest]);
      };
    },
  });
  return { store: s, atGate, resume: () => resume() };
}

/**
 * The race at the baseline. Returns what a reader sees immediately after resumption (before any repair), the stage's
 * marker, and the SQL side's own record of the erase.
 */
async function raceAtBaseline() {
  const f = await authorityFixture();
  open.push(f.close);
  const s = scratchStore();
  open.push(s.done);
  const store = s.store;
  const key = await s3Side(store, [group("s1", ["a1"]), group("s2", ["b1"])]);
  const historyBefore = Number((await f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history WHERE erased_org = $1", [T.orgId])).rows[0]!.n);
  const p = parked(store, (k) => k.includes("/s=s2/") && k.endsWith("/manifest.json"));
  const running = drainBufferedBatches({ store: p.store, keyRoot: ROOT, orgs: [T.orgId], dryRun: false, sleep: async () => {}, decompress, concurrency: 1 });
  await p.atGate;
  // The SQL-only erase of s2, through a real erasure source: the 062340 recorder writes the history row; S3 is untouched.
  await f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, $4, 'claude', 's2')",
    [T.orgId, T.workspaceId, T.userId, ORIGIN]);
  const historyAfter = Number((await f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history WHERE erased_org = $1", [T.orgId])).rows[0]!.n);
  const fenceDuringErase = await s3LedgerObjects(store, ROOT).readFence(KEYS.fence);
  p.resume();
  const summary = await running;
  const readS2 = await readCanonicalSession(store, { keyRoot: ROOT, orgId: T.orgId, workspaceId: T.workspaceId, machineId: liveMachineId(T.workspaceId, ORIGIN, T.userId), source: "claude", sessionId: "s2" }, decompress);
  const markerBytes = await store.getObject(objectKey(key + DRAINED_SUFFIX)).then(async (o) => dec.decode(await readAll(o.body)), () => null);
  return { summary, readS2, marker: markerBytes === null ? null : (JSON.parse(markerBytes) as Record<string, unknown>), historyBefore, historyAfter, fenceDuringErase };
}

describe("W2 checkpoint 1: a SQL-only erase during a parked drain PUT, at the integrated baseline", () => {
  test("baseline facts: the erase is recorded in SQL only; the resumed PUT publishes s2 and the stage is marked drained", async () => {
    const r = await raceAtBaseline();
    // The erase is real and SQL-only: one 062340 history row for the org, and the S3 fence never saw it.
    expect(r.historyAfter).toBe(r.historyBefore + 1);
    expect(r.fenceDuringErase.state).toBe("present");
    expect(r.fenceDuringErase.state === "present" && Object.keys(r.fenceDuringErase.fence.deletions ?? {}).length).toBe(0);
    // Immediately after resumption, before any repair: the production reader returns s2's erased record.
    expect(r.readS2?.map((c) => c.recordId)).toEqual(["b1"]);
    // And the stage is recorded as drained (stale publication), with nothing re-armed.
    expect(r.summary.objects.drained).toBe(1);
    expect(r.summary.rearmed).toBe(0);
    expect(r.marker).toMatchObject({ outcome: "drained" });
  });

  // Acceptance A. FAILS on the baseline (s2's bytes are readable); W2 must make it pass.
  test.failing("acceptance A: the erased session's bytes are unreadable at S3 immediately after resumption", async () => {
    const r = await raceAtBaseline();
    expect(r.readS2 === null || r.readS2.every((c) => c.recordId !== "b1")).toBe(true);
  });

  // Acceptance B. FAILS on the baseline (the stage is marked drained with s2 in it); W2 must make it pass.
  test.failing("acceptance B: no stale publication: the stage is never recorded as drained for the erased session", async () => {
    const r = await raceAtBaseline();
    expect(r.marker?.outcome).not.toBe("drained");
    expect(r.summary.objects.drained).toBe(0);
  });
});
