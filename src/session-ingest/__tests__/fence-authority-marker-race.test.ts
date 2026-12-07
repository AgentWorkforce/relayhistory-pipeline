/**
 * The marker's publication race (layered-sessions-pipeline, HOLD on 61e504cb): a control lands AFTER the marker's
 * coverage check and BEFORE its PUT. The claim under test: with the S3 fence mirror on, every such NARROWING control (a
 * disable or a reset) goes through ledger-s3's own control path (S3 first), whose effect does not depend on the
 * marker, and the marker's bytes do not
 * depend on the fence. So "check, control, marker" and "check, marker, control" leave the same ledger and the same
 * admission outcomes. Driven here with the REAL ledger-s3 paths (s3Ledger's resetUploadedSessions / setSessionUploads,
 * s3ControlMirror's beginOrdered / finishOrdered, withSqlControlMirror's SQL follow-up), never a hand-edited fence:
 * two worlds built identically, the control run inside the marker's final window in one and after the marker in the
 * other, then the same claims through a fenceAuthority-required ledger and the same reads compared. Scope: narrowing
 * controls and mirrored resets only, not every control. Enables and lifts reach SQL first (app.ts excludes enables
 * from beginOrdered); they are safe by a different argument (S3 stays conservative, still disabled, until its own
 * lift, so admission is only stricter meanwhile), stated in fence-authority-marker.ts and not exercised here.
 */
import { afterEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import type { ClaimInput, CommitInput, Ledger, LedgerRecord, OrderedControlInput } from "../ledger.ts";
import { fenceAuthorityStopKey, newFence, orgFenceAuthorityKey, s3ControlMirror, s3Ledger, s3LedgerKeys, withSqlControlMirror } from "../ledger-s3.ts";
import { liveMachineId } from "../writer.ts";
import { MARKER_ATTESTATIONS, MARKER_REVISION_ROWS_SQL, MARKER_SLOT_ROWS_SQL, runFenceAuthorityMarker, type MarkerEvidence } from "../fence-authority-marker.ts";
import type { BackfillFingerprint, BackfillSql } from "../upload-fence-backfill.ts";
import { fakeCursors, scratchStore } from "./support.ts";

const ROOT = "96bulls";
const ORG = "11111111-2222-4333-8444-555555555555";
const T = { orgId: ORG, workspaceId: "ws-1", userId: "user-1" };
const ORIGIN = "origin-1";
const MACHINE = liveMachineId(T.workspaceId, ORIGIN, T.userId);
const KEYS = s3LedgerKeys(ROOT, T);
const NOW = 1_800_000_000_000;
/** The ordered control's hold id (s3ControlMirror newToken): per request, the same request in both worlds. */
const HOLD = "00000000-0000-4000-8000-0000000000aa";
const hex = (v: string) => createHash("sha256").update(v).digest("hex");
const FP: BackfillFingerprint = { revisions_count: 1, revisions_max_updated_ms: 1, revisions_hash: 1, ownership_count: 1, ownership_hash: 1, slots_owned_count: 0,
  slots_revision_sum: 0, slots_hash: 0 };
const EVIDENCE: MarkerEvidence = { fingerprint: FP, revisionsWritten: 2, catchupCreatedMs: NOW - 3600_000,
  rearm: { bucket: "96bulls-locker-000000000000", ledgerBucket: null, writer: { namespace: "sessions", cronJobName: "rearm-sweeper" },
    revisions: { imageDigests: [`sha256:${"a".repeat(64)}`] } }, rearmMaxAgeMs: 900_000 };

const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));
const fresh = () => { const s = scratchStore(); cleanups.push(s.done); return s.store; };
const ledgerOn = (store: ObjectStore, opts = {}) => s3Ledger(store, ROOT, { sleep: async () => {}, nowMs: () => NOW, ...opts });
const rec = (recordId: string, revision: number, sessionId = "sess-1"): LedgerRecord =>
  ({ source: "claude", sessionId, recordId, revisionId: `${recordId}:r${revision}`, revision, digest: hex(`${recordId}:${revision}`) });
const claimInput = (batchId: string, records: LedgerRecord[]): ClaimInput => ({
  tenant: T, originId: ORIGIN, batchId, batchDigest: hex(`batch:${batchId}:${JSON.stringify(records)}`), receiptId: `rhr_${hex(`receipt:${batchId}`)}`,
  sessions: [...new Map(records.map((r) => [r.sessionId!, ["claude", r.sessionId!] as [string, string]])).values()], records,
});
const commitOf = (c: ClaimInput, claimToken: string): CommitInput => ({ tenant: c.tenant, originId: c.originId, batchId: c.batchId, batchDigest: c.batchDigest,
  claimToken, sessions: c.sessions, records: c.records, machineId: MACHINE });
const read = async (store: ObjectStore, key: string) => {
  try { return JSON.parse(new TextDecoder().decode(await readAll((await store.getObject(objectKey(key))).body))); } catch { return null; }
};

/** The SQL population the marker reads: exactly what the world's ledger stored (two records of sess-1). */
const SQL_ROWS = [rec("r0", 1), rec("r1", 2)].map((r) => ({ workspace_id: T.workspaceId, user_id: T.userId, origin_id: ORIGIN, record_id: r.recordId,
  revision: String(r.revision), revision_id: r.revisionId, digest: r.digest, source: r.source, session_id: r.sessionId }));
const fakeSql = (): BackfillSql => {
  const cursor = fakeCursors((text) => (text === MARKER_REVISION_ROWS_SQL ? SQL_ROWS : []));
  return { query: async (text: string, params?: unknown[]) => {
    const c = cursor(text, params);
    if (c) return c;
    if (text.startsWith("SHOW transaction_read_only")) return { rows: [{ transaction_read_only: "on" }] };
    if (text.includes("WITH RECURSIVE") || text.includes("FROM sessions.ingest_batches")) return { rows: [] };
    if (text.includes("FROM sessions.ingest_record_revisions")) return { rows: [{ n: "1", max_ms: "1", h: "1" }] };
    if (text.includes("FROM sessions.ingest_session_ownership")) return { rows: [{ n: "1", h: "1" }] };
    if (text.includes("FROM sessions.ingest_lazy_native_slots")) return { rows: [{ n: "0", rev_sum: "0", h: "0" }] };
    if (text.includes("upload_deletions")) return { rows: [{ deletion_ms: "0", reset_ms: "0" }] };
    return { rows: [] };
  } };
};

/** A world as the cutover leaves it: the user's fence (fences section), two records admitted and committed through the real ledger. */
async function world(): Promise<ObjectStore> {
  const store = fresh();
  await store.put(objectKey(KEYS.fence), new TextEncoder().encode(JSON.stringify(newFence(() => "00000000-0000-4000-8000-000000000001"))), { contentType: "application/json" });
  const ledger = ledgerOn(store);
  const input = claimInput("b0", [rec("r0", 1), rec("r1", 2)]);
  const c = await ledger.claim(input);
  if (c.kind !== "claimed") throw new Error(`setup claim ${c.kind}`);
  await ledger.commit(commitOf(input, c.claimToken));
  return store;
}

/** The marker's execute; `inWindow` runs during its final .stop.json read, after every check and before the PUT. */
async function marker(store: ObjectStore, inWindow?: () => Promise<void>) {
  let stopReads = 0;
  const hooked: ObjectStore = { ...store, backend: store.backend, head: (k) => store.head(k), get: (k, r) => store.get(k, r), list: (p, c) => store.list(p, c),
    presignGet: (k, t) => store.presignGet(k, t), delete: (k) => store.delete(k), put: (k, b, o) => store.put(k, b, o),
    getObject: async (k, r) => {
      if (String(k) === fenceAuthorityStopKey(ROOT) && ++stopReads === 2 && inWindow) await inWindow();
      return store.getObject(k, r);
    } };
  const s = await runFenceAuthorityMarker({ store: hooked, keyRoot: ROOT, orgs: [ORG], execute: true, attested: [...MARKER_ATTESTATIONS], sql: fakeSql(),
    evidence: EVIDENCE, now: () => NOW, verify: async () => ({ listed: 1, legacy_shards: 0, entries: 0, merged: 0, would_merge: 0, shards: 0, invalid: 0, failed: 0, verified: 0, missing: 0 }),
    sweeperPass: async () => ({ ok: true, ageMs: 1, receipt: { startedAtMs: NOW - 1, finishedAtMs: NOW - 1 } as never }) });
  return { s, stopReads };
}

/** What admission does next, through a ledger that requires the marker: the same claims, in order, normalised. */
async function outcomes(store: ObjectStore): Promise<unknown[]> {
  const ledger = ledgerOn(store, { fenceAuthority: "required" });
  const out: unknown[] = [];
  for (const [id, records] of [
    ["c1", [rec("r0", 1)]],             // a re-upload of a covered record, same revision
    ["c2", [rec("r1", 3)]],             // a newer revision of a covered record
    ["c3", [rec("r9", 1)]],             // a new record in the same session
    ["c4", [rec("r7", 1, "sess-2")]],   // a new session
  ] as const) {
    const input = claimInput(id, [...records]);
    try {
      const r = await ledger.claim(input) as Record<string, unknown>;
      const { claimToken: _t, ...rest } = r;
      out.push(rest);
      if (r.kind === "claimed") await ledger.commit(commitOf(input, r.claimToken as string));
    } catch (e) { out.push({ refused: (e as Error).message }); }
  }
  return out;
}

/** The ledger's durable state the control touches (the fence's instance is fixed by the world). */
async function state(store: ObjectStore) {
  const marker = await read(store, orgFenceAuthorityKey(ROOT, ORG));
  return { fence: await read(store, KEYS.fence), r0: await read(store, KEYS.revisions(ORIGIN, "r0")), r1: await read(store, KEYS.revisions(ORIGIN, "r1")),
    owner: await read(store, KEYS.owner(ORIGIN, "claude", "sess-1")), rearm: await read(store, KEYS.rearm(ORIGIN, "claude", "sess-1")),
    marker: marker && { ...marker, writtenAtMs: "t" } };
}

const control = (version: string, kind: "selection" | "reset") => ({ epoch: hex("epoch"), version, digest: hex(`${kind}:${version}`), kind });
/** The real control paths, each run once in the window and once after the marker. */
const CONTROLS: [string, (store: ObjectStore) => Promise<void>][] = [
  ["unordered reset (s3Ledger.resetUploadedSessions)", async (store) => { await ledgerOn(store).resetUploadedSessions(T, "req-1"); }],
  ["unordered disable (s3Ledger.setSessionUploads)", async (store) => {
    await ledgerOn(store).setSessionUploads({ tenant: T, originId: ORIGIN, sessions: [["claude", "sess-1"]], enabled: false }); }],
  ["ordered reset, begun only (s3ControlMirror.beginOrdered: pending)", async (store) => {
    await s3ControlMirror(store, ROOT, { nowMs: () => NOW, newToken: () => HOLD }).beginOrdered({ tenant: T, requestId: "req-o", control: control("1", "reset") } as OrderedControlInput); }],
  ["ordered reset, begun and finished applied", async (store) => {
    const m = s3ControlMirror(store, ROOT, { nowMs: () => NOW, newToken: () => HOLD });
    const input = { tenant: T, requestId: "req-o", control: control("1", "reset") } as OrderedControlInput;
    await m.beginOrdered(input);
    await m.finishOrdered(input, "applied");
  }],
  ["ordered disable, begun and finished applied", async (store) => {
    const m = s3ControlMirror(store, ROOT, { nowMs: () => NOW, newToken: () => HOLD });
    const input = { tenant: T, originId: ORIGIN, sessions: [["claude", "sess-1"]], enabled: false, control: control("2", "selection") } as OrderedControlInput;
    await m.beginOrdered(input);
    await m.finishOrdered(input, "applied");
  }],
];

for (const [name, run] of CONTROLS) {
  test(`publication race, ${name}: check-control-marker and check-marker-control leave the same ledger and the same admission`, async () => {
    // Order A: the control lands inside the marker's final window (after coverage, before the PUT).
    const a = await world();
    const ma = await marker(a, () => run(a));
    // Order B: the marker first, then the same control.
    const b = await world();
    const mb = await marker(b);
    await run(b);
    // The marker is written either way: its bytes do not depend on the fence, and nothing it checked was SQL-only.
    expect(ma.stopReads).toBe(2);
    expect(ma.s).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
    expect(mb.s).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
    // The same durable ledger: fence, index shards, owner stub, re-arm marker, the marker doc.
    const sa = await state(a), sb = await state(b);
    expect(sa).toEqual(sb);
    // The same admission afterwards, claim by claim (fenceAuthority required, so the marker is what lets them run).
    const oa = await outcomes(a), ob = await outcomes(b);
    expect(oa).toEqual(ob);
    // The control really acted (never a vacuous equality): without it a re-upload of r0 is judged stale and the rest
    // admit; with it nothing of sess-1 escapes, in either order.
    const base = await world();
    await marker(base);
    const ob0 = await outcomes(base);
    expect(ob0[0]).toEqual({ kind: "replay_fast", deleted: [], stale: [0], resets: 0 });
    expect(oa).not.toEqual(ob0);
    const deleted = [["claude", "sess-1"]];
    if (name.includes("begun only")) {
      // A pending ordered reset: admission refuses every claim (fail closed) until SQL's verdict lands.
      for (const o of oa) expect(o).toEqual({ refused: "session ingest ledger unavailable: ledger_control_pending" });
    } else {
      // A landed reset or disable: every claim naming sess-1 is answered with the session deleted, nothing written;
      // only the new session admits.
      for (const o of oa.slice(0, 3)) expect(o).toMatchObject({ kind: "replay_fast", deleted, stale: [] });
      expect(oa[3]).toMatchObject({ kind: "claimed", deleted: [], stale: [] });
    }
  });
}

test("publication race, the SQL side of a mirrored reset: withSqlControlMirror tells SQL the same thing in both orders (S3 first, SQL follows)", async () => {
  const calls = (log: unknown[]): Pick<Ledger, "setSessionUploads" | "resetUploadedSessions"> => ({
    setSessionUploads: async (input) => { log.push(["select", input.originId, input.sessions, input.enabled]); },
    resetUploadedSessions: async (_t, requestId) => { log.push(["reset", requestId]); return 1; },
  });
  const la: unknown[] = [], lb: unknown[] = [];
  const a = await world();
  await marker(a, async () => { await withSqlControlMirror(ledgerOn(a), calls(la), a, ROOT).resetUploadedSessions(T, "req-1"); });
  const b = await world();
  await marker(b);
  await withSqlControlMirror(ledgerOn(b), calls(lb), b, ROOT).resetUploadedSessions(T, "req-1");
  expect(la).toEqual(lb);
  // SQL hears the reset, then the S3 fence's deletions, so SQL ends deleting exactly what S3 deleted.
  expect(la[0]).toEqual(["reset", "req-1"]);
  expect(la.slice(1)).toEqual([["select", ORIGIN, [["claude", "sess-1"]], false]]);
  expect(await state(a)).toEqual(await state(b));
});
