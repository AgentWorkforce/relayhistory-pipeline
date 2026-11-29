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
import { ACCEPTED_SUFFIX, DRAINED_SUFFIX, acceptedCompleteKey, drainBufferedBatches, s3DrainLedger, type DrainLedger } from "../buffered-drain.ts";
import { applyFenceChange } from "../ledger-s3.ts";
import { sweepRearmMarkers } from "../rearm-sweeper.ts";
import { storeEraser } from "../../migration/neon-s3-erasure/eraser.ts";
import { readManifestRecords } from "../../session-read-api/canonical-projection.ts";
import { chunkKeys, parseManifest } from "../../shared/vendor.ts";
import { readCanonicalSession } from "../drain-materialization.ts";
import { fenceEpoch, orgFenceAuthorityKey, s3LedgerKeys, s3LedgerObjects, sessionKeyHash } from "../ledger-s3.ts";
import { BUFFER_STAGE_MAX_BYTES, prepareBufferedStage, putBufferedStage } from "../staging.ts";
import { liveMachineId, type Group } from "../writer.ts";
import { authorityFixture } from "./privacy-authority-support.ts";
import { STAND_IN } from "./cutover-visibility-standin.ts";
import { readVisibleCanonicalSession, reconcileSettledEffects, replaySettledRearms, sqlCutoverVisibility, unreconciledSettledEffects, visibilityVerdictsFor, type CutoverVisibility } from "../cutover-visibility.ts";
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
async function raceAtBaseline(o: { w2?: boolean; erase?: "during" | "after" | "none"; ledger?: (base: DrainLedger) => DrainLedger } = {}) {
  const f = await authorityFixture();
  open.push(f.close);
  const eraseWhen = o.erase ?? "during";
  // W2: the stand-in SQL authority (test-only schema) over the real 062320 hold and 062340 history, the org held, and
  // the export's bound snapshot taken before the drain.
  let vis: CutoverVisibility | undefined;
  if (o.w2) {
    await f.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
    for (const slot of ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"])
      await f.db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [slot]);
    await f.db.exec(STAND_IN);
    await f.db.query("SELECT sessions.ingest_org_admission_hold_install($1, $2::uuid)", [T.orgId, randomUUID()]);
    const bound = String((await f.db.query<{ s: string }>("SELECT pg_current_snapshot()::text AS s")).rows[0]!.s);
    const sql = { query: async (t: string, p?: unknown[]) => ({ rows: (p?.length ? await f.db.query(t, p as never) : await f.db.query(t)).rows as Record<string, unknown>[] }) };
    vis = sqlCutoverVisibility(sql, { schema: "cutover_proof", bound });
  }
  const s = scratchStore();
  open.push(s.done);
  const store = s.store;
  const key = await s3Side(store, [group("s1", ["a1"]), group("s2", ["b1"])]);
  const historyBefore = Number((await f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history WHERE erased_org = $1", [T.orgId])).rows[0]!.n);
  const p = parked(store, (k) => k.includes("/s=s2/") && k.endsWith("/manifest.json"));
  const ledgerFor = (st: ObjectStore) => (o.ledger ? { ledger: o.ledger(s3DrainLedger(st, ROOT)) } : {});
  const running = drainBufferedBatches({ store: p.store, keyRoot: ROOT, orgs: [T.orgId], dryRun: false, sleep: async () => {}, decompress, concurrency: 1, ...(vis ? { visibility: vis } : {}), ...ledgerFor(p.store) });
  await p.atGate;
  // The SQL-only erase of s2, through a real erasure source: the 062340 recorder writes the history row; S3 is untouched.
  const eraseS2 = () => f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, $4, 'claude', 's2')",
    [T.orgId, T.workspaceId, T.userId, ORIGIN]);
  if (eraseWhen === "during") await eraseS2();
  const historyAfter = Number((await f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history WHERE erased_org = $1", [T.orgId])).rows[0]!.n);
  const fenceDuringErase = await s3LedgerObjects(store, ROOT).readFence(KEYS.fence);
  p.resume();
  const summary = await running;
  if (eraseWhen === "after") await eraseS2();
  const ref = (session: string) => ({ keyRoot: ROOT, orgId: T.orgId, workspaceId: T.workspaceId, machineId: liveMachineId(T.workspaceId, ORIGIN, T.userId), source: "claude", sessionId: session });
  const readS2 = await readCanonicalSession(store, ref("s2"), decompress);
  // W2's reader, immediately after resumption (and after the erase when it comes later), before any repair.
  const gated = vis ? {
    s1: await readVisibleCanonicalSession(store, ref("s1"), decompress, vis, { sessionKey: sessionKeyHash("claude", "s1") }),
    s2: await readVisibleCanonicalSession(store, ref("s2"), decompress, vis, { sessionKey: sessionKeyHash("claude", "s2") }),
  } : null;
  const markerBytes = await store.getObject(objectKey(key + DRAINED_SUFFIX)).then(async (o) => dec.decode(await readAll(o.body)), () => null);
  const drainAgain = () => drainBufferedBatches({ store, keyRoot: ROOT, orgs: [T.orgId], dryRun: false, sleep: async () => {}, decompress, concurrency: 1, ...(vis ? { visibility: vis } : {}), ...ledgerFor(store) });
  return { summary, readS2, gated, marker: markerBytes === null ? null : (JSON.parse(markerBytes) as Record<string, unknown>), historyBefore, historyAfter, fenceDuringErase,
    f, store, vis, key, ref, drainAgain };
}

describe("W2 checkpoint 1: a SQL-only erase during a parked drain PUT, at the integrated baseline", () => {
  test("without W2 (the drain's legacy path): the erase is recorded in SQL only; the resumed PUT publishes s2 and the stage is marked drained", async () => {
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

  const served = (g: unknown) => (g as { state: string; lines?: { recordId: string }[] });
  const S1 = sessionKeyHash("claude", "s1"), S2 = sessionKeyHash("claude", "s2");

  // Acceptance A (required): under W2 the immediate read excludes the erased bytes, before any repair.
  test("W2 acceptance A: the erased session's bytes are not served immediately after resumption", async () => {
    const r = await raceAtBaseline({ w2: true });
    expect(r.readS2?.map((c) => c.recordId)).toEqual(["b1"]); // the bytes are in the bucket (byte erasure comes later)
    expect(r.gated!.s2).toEqual({ state: "incomplete" }); // but no W2 reader serves them
    // 062340 records no session: the erase revokes org-wide (option (i), fail closed), so s1 is refused too.
    expect(r.gated!.s1).toEqual({ state: "incomplete" });
  });

  // Acceptance B (required): the mixed stage cannot record a stale drained outcome.
  test("W2 acceptance B: the mixed stage settles per session and is never recorded as drained", async () => {
    const r = await raceAtBaseline({ w2: true });
    expect(r.summary.objects).toMatchObject({ drained: 0, settled: 1 });
    expect(r.marker).toMatchObject({ kind: "buffered-drained", outcome: "settled", effects: {
      [S1]: { answer: "refused_erased", source: "claude", sessionId: "s1" }, [S2]: { answer: "refused_erased", source: "claude", sessionId: "s2" } } });
    const effects = r.marker!.effects as Record<string, { chunkKey: string }>;
    expect(effects[S2]!.chunkKey).toMatch(/\/s=s2\/raw\//); // the effect's reader identity is its chunk key
    expect(r.summary.rearmed).toBe(2); // both refused sessions' bytes re-armed for the eraser
  });

  test("W2 control: with no erase, every effect is published, the stage drains and both sessions are served", async () => {
    const r = await raceAtBaseline({ w2: true, erase: "none" });
    expect(r.summary.objects).toMatchObject({ drained: 1, settled: 0 });
    expect(r.marker).toMatchObject({ outcome: "drained" });
    expect(Object.hasOwn(r.marker!, "effects")).toBe(false);
    expect(served(r.gated!.s1)).toMatchObject({ state: "served" });
    expect(served(r.gated!.s1).lines!.map((l) => l.recordId)).toEqual(["a1"]);
    expect(served(r.gated!.s2).lines!.map((l) => l.recordId)).toEqual(["b1"]);
  });

  test("W2 reverse order: published first, then the SQL-only erase commits; the very next read is refused (no replay)", async () => {
    const r = await raceAtBaseline({ w2: true, erase: "after" });
    expect(r.summary.objects).toMatchObject({ drained: 1 });
    expect(r.historyAfter).toBe(r.historyBefore); // the erase came after the drain: nothing during it
    expect(r.gated!.s2).toEqual({ state: "incomplete" });
    expect(r.gated!.s1).toEqual({ state: "incomplete" }); // org-scoped revocation
  });

  // ---- review round (lander 7520367697fa / 5cc03343dfdf, fence owner ffbcffad7582) ----

  test("rearm interrupted: a failed re-arm leaves the stage unmarked; the replay restores every re-arm, then settles; nothing drains", async () => {
    let fail = true;
    const r = await raceAtBaseline({ w2: true, ledger: (base) => ({ ...base, writeRearm: async (k, m) => { if (fail) { fail = false; throw new Error("injected"); } return base.writeRearm(k, m); } }) });
    expect(r.summary.objects).toMatchObject({ rearm_failed: 1, settled: 0, drained: 0 });
    expect(r.marker).toBeNull(); // never terminal before every re-arm is on storage
    expect(r.gated!.s2).toEqual({ state: "incomplete" });
    const again = await r.drainAgain();
    expect(again.objects).toMatchObject({ settled: 1, drained: 0 });
    const keys = s3LedgerKeys(ROOT, T);
    for (const session of ["s1", "s2"]) expect(await r.store.head(objectKey(keys.rearm(ORIGIN, "claude", session)))).toBeDefined();
    const marker = JSON.parse(dec.decode(await readAll((await r.store.getObject(objectKey(r.key + DRAINED_SUFFIX))).body)));
    expect(marker.outcome).toBe("settled");
    // A further run passes the settled stage (terminal) and still never drains it.
    expect((await r.drainAgain()).objects).toMatchObject({ already_drained: 1, drained: 0 });
  });

  const sweep = (store: ObjectStore) => sweepRearmMarkers({ store, eraser: storeEraser(store) }, { keyRoot: ROOT, bucket: "transcripts", orgs: [T.orgId], now: () => Date.now() + 10 * 60_000 });

  test("physical erasure: the drain's re-arm is superseded while only SQL knows; after the bridge replay, the sweeper erases s2's bytes", async () => {
    const r = await raceAtBaseline({ w2: true });
    await sweep(r.store);
    // The fence does not delete s2 yet (SQL-only erase): the sweeper supersedes the marker and erases nothing.
    expect((await readCanonicalSession(r.store, r.ref("s2"), decompress))?.map((c) => c.recordId)).toEqual(["b1"]);
    // The bridge's erasure replay: the hold's erasure reaches the S3 fence, then every settled stage's refused effects
    // are re-armed against it.
    await s3LedgerObjects(r.store, ROOT).editFence(KEYS.fence, (fd) => { applyFenceChange(fd, { deletions: [{ originId: ORIGIN, sessions: [["claude", "s2"]] }] }); return { next: fd, result: undefined }; });
    expect(await replaySettledRearms(r.store, ROOT, T.orgId, decompress)).toBe(2);
    await sweep(r.store);
    const s2 = await readCanonicalSession(r.store, r.ref("s2"), decompress);
    expect(s2 === null || s2.length === 0).toBe(true); // physically gone (pointer and transcript)
    // s1 is not deleted by the fence: its re-arm is superseded again and its bytes stay.
    expect((await readCanonicalSession(r.store, r.ref("s1"), decompress))?.map((c) => c.recordId)).toEqual(["a1"]);
  });

  test("reconciliation: s1, refused only by the org-wide history, is republished and served; s2 (covered) stays refused", async () => {
    const r = await raceAtBaseline({ w2: true });
    expect(r.gated!.s1).toEqual({ state: "incomplete" });
    const covers = async (t: { orgId: string; workspaceId: string; userId: string }, origin: string, source: string, session: string) =>
      Number((await r.f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.upload_deletions WHERE org_id = $1 AND workspace_id = $2 AND user_id = $3 AND origin_id = $4 AND source = $5 AND session_id = $6",
        [t.orgId, t.workspaceId, t.userId, origin, source, session])).rows[0]!.n) > 0;
    const fresh = async () => String((await r.f.db.query<{ s: string }>("SELECT pg_current_snapshot()::text AS s")).rows[0]!.s);
    const answers = await reconcileSettledEffects(r.store, ROOT, T.orgId, decompress, r.vis!, covers, fresh);
    expect([...answers.values()].sort()).toEqual(["covered", "visible"]);
    const s1 = await readVisibleCanonicalSession(r.store, r.ref("s1"), decompress, r.vis!, { sessionKey: S1 });
    expect(served(s1).state).toBe("served");
    expect(served(s1).lines!.map((l) => l.recordId)).toEqual(["a1"]);
    expect(await readVisibleCanonicalSession(r.store, r.ref("s2"), decompress, r.vis!, { sessionKey: S2 })).toEqual({ state: "incomplete" });
  });

  test("the actual serving reader (canonical-projection readManifestRecords) with the W2 gate: s2 refused, s1 served after reconcile", async () => {
    const r = await raceAtBaseline({ w2: true });
    const manifestOf = async (session: string) => {
      const ref = r.ref(session);
      const pointer = `${ROOT}/${T.orgId}/live-sessions/v1/ws=${T.workspaceId}/m=${ref.machineId}/h=claude/s=${session}.json`;
      const mk = JSON.parse(dec.decode(await readAll((await r.store.getObject(objectKey(pointer))).body))).manifest_key as string;
      return parseManifest(dec.decode(await readAll((await r.store.getObject(objectKey(mk))).body)), mk);
    };
    const gate = (sessionKey: string, session: string) => ({
      scope: { orgId: T.orgId, workspaceId: T.workspaceId, harness: "claude", sessionId: session },
      verdicts: async (chunkKeys: string[]) => r.vis!.verdict(T.orgId, chunkKeys.map((chunkKey) => ({ kind: "drain" as const, chunkKey, sessionKey }))),
    });
    const read = async (session: string, sessionKey: string) =>
      readManifestRecords(await manifestOf(session), r.store, `${ROOT}/${T.orgId}`, (b, max) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: max })), Infinity, undefined, 1, gate(sessionKey, session));
    // Without the gate the same reader returns the erased record (the legacy serving behaviour).
    expect((await readManifestRecords(await manifestOf("s2"), r.store, `${ROOT}/${T.orgId}`, (b, max) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: max })))).length).toBe(1);
    await expect(read("s2", S2)).rejects.toMatchObject({ code: "scope_not_yet_visible" });
    await expect(read("s1", S1)).rejects.toMatchObject({ code: "scope_not_yet_visible" });
    const covers = async (_t: unknown, _o: string, _s: string, session: string) => session === "s2";
    const fresh = async () => String((await r.f.db.query<{ s: string }>("SELECT pg_current_snapshot()::text AS s")).rows[0]!.s);
    await reconcileSettledEffects(r.store, ROOT, T.orgId, decompress, r.vis!, covers, fresh);
    expect((await read("s1", S1)).length).toBe(1);
    await expect(read("s2", S2)).rejects.toMatchObject({ code: "scope_not_yet_visible" });
  });

  test("reconcile boundary (lander 0331dcfc35e4): an s1 erase committed right after its coverage read never republishes s1", async () => {
    for (const at of ["after_covers", "before_covers"] as const) {
      const r = await raceAtBaseline({ w2: true });
      const eraseS1 = () => r.f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, $4, 'claude', 's1')",
        [T.orgId, T.workspaceId, T.userId, ORIGIN]);
      const coveredSql = async (t: { orgId: string; workspaceId: string; userId: string }, origin: string, source: string, session: string) =>
        Number((await r.f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.upload_deletions WHERE org_id = $1 AND workspace_id = $2 AND user_id = $3 AND origin_id = $4 AND source = $5 AND session_id = $6",
          [t.orgId, t.workspaceId, t.userId, origin, source, session])).rows[0]!.n) > 0;
      const covers = async (t: { orgId: string; workspaceId: string; userId: string }, origin: string, source: string, session: string) => {
        if (session === "s1" && at === "before_covers") await eraseS1(); // committed after the bound, before the read
        const c = await coveredSql(t, origin, source, session);
        if (session === "s1" && at === "after_covers") await eraseS1(); // committed after the read said "not covered"
        return c;
      };
      const fresh = async () => String((await r.f.db.query<{ s: string }>("SELECT pg_current_snapshot()::text AS s")).rows[0]!.s);
      const answers = await reconcileSettledEffects(r.store, ROOT, T.orgId, decompress, r.vis!, covers, fresh);
      // after_covers: covers said false, the publish refuses (the erase is not in the bound); before_covers: covered.
      expect([...answers.values()].sort()).toEqual(at === "after_covers" ? ["covered", "refused_erased"] : ["covered", "covered"]);
      // The actual serving reader refuses s1's a1, and s2 stays refused.
      const m = async (session: string) => {
        const pointer = `${ROOT}/${T.orgId}/live-sessions/v1/ws=${T.workspaceId}/m=${r.ref(session).machineId}/h=claude/s=${session}.json`;
        const mk = JSON.parse(dec.decode(await readAll((await r.store.getObject(objectKey(pointer))).body))).manifest_key as string;
        return parseManifest(dec.decode(await readAll((await r.store.getObject(objectKey(mk))).body)), mk);
      };
      const gate = (sessionKey: string, session: string) => ({
        scope: { orgId: T.orgId, workspaceId: T.workspaceId, harness: "claude", sessionId: session },
        verdicts: async (chunkKeys: string[]) => r.vis!.verdict(T.orgId, chunkKeys.map((chunkKey) => ({ kind: "drain" as const, chunkKey, sessionKey }))),
      });
      const read = async (session: string, sk: string) => readManifestRecords(await m(session), r.store, `${ROOT}/${T.orgId}`, (b, max) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: max })), Infinity, undefined, 1, gate(sk, session));
      await expect(read("s1", S1)).rejects.toMatchObject({ code: "scope_not_yet_visible" });
      await expect(read("s2", S2)).rejects.toMatchObject({ code: "scope_not_yet_visible" });
    }
  });

  test("release-before-reconcile guard: uncovered refused effects block release until reconciled; a failed coverage read blocks too", async () => {
    const r = await raceAtBaseline({ w2: true });
    const covers = async (_t: unknown, _o: string, _s: string, session: string) => session === "s2";
    const before = await unreconciledSettledEffects(r.store, ROOT, T.orgId, decompress, r.vis!, covers);
    expect(before).toHaveLength(1); // s1: refused only by the org-wide history, not covered, not yet republished
    expect(before[0]).toMatch(/\/s=s1\/raw\//);
    // An unknown coverage answer never lets release proceed.
    expect(await unreconciledSettledEffects(r.store, ROOT, T.orgId, decompress, r.vis!, async () => { throw new Error("down"); })).toHaveLength(2);
    const fresh = async () => String((await r.f.db.query<{ s: string }>("SELECT pg_current_snapshot()::text AS s")).rows[0]!.s);
    await reconcileSettledEffects(r.store, ROOT, T.orgId, decompress, r.vis!, covers, fresh);
    expect(await unreconciledSettledEffects(r.store, ROOT, T.orgId, decompress, r.vis!, covers)).toEqual([]);
  });

  test("visibilityVerdictsFor: the read-side adapter over the SQL authority; drain chunks of the scope's session, fail closed otherwise", async () => {
    const r = await raceAtBaseline({ w2: true, erase: "none" });
    const verdicts = visibilityVerdictsFor(r.vis!);
    const scopeOf = (session: string) => ({ orgId: T.orgId, workspaceId: T.workspaceId, harness: "claude", sessionId: session });
    const keysOf = async (session: string) => {
      const pointer = `${ROOT}/${T.orgId}/live-sessions/v1/ws=${T.workspaceId}/m=${r.ref(session).machineId}/h=claude/s=${session}.json`;
      const mk = JSON.parse(dec.decode(await readAll((await r.store.getObject(objectKey(pointer))).body))).manifest_key as string;
      const m = await parseManifest(dec.decode(await readAll((await r.store.getObject(objectKey(mk))).body)), mk);
      return chunkKeys(m, { prefix: `${ROOT}/${T.orgId}` }).map((c) => String(c.key));
    };
    const k2 = await keysOf("s2");
    expect([...(await verdicts(k2, scopeOf("s2"))).values()]).toEqual(["visible"]);
    // The same chunk asked under another session id (an alias): absent, so refused (never served).
    expect([...(await verdicts(k2, scopeOf("s2-alias"))).values()]).toEqual(["absent"]);
    // An unknown chunk (a direct batch's, unpublished): absent.
    expect([...(await verdicts(["96bulls/x/raw/unknown"], scopeOf("s2"))).values()]).toEqual(["absent"]);
    // After a SQL-only erase of the org: revoked.
    await r.f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, $4, 'claude', 's2')", [T.orgId, T.workspaceId, T.userId, ORIGIN]);
    expect([...(await verdicts(k2, scopeOf("s2"))).values()]).toEqual(["revoked"]);
  });
});
