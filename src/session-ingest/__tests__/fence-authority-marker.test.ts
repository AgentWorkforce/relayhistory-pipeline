/**
 * The no-hold fence-authority marker (src/session-ingest/fence-authority-marker.ts, scripts/fence-authority-marker.ts):
 * every refusal, the SQL proof, the sweeper proof, the deadline, the stop re-read, the create-only race, the readback,
 * the real reshard verify (single-bucket and routed), and the fork guard, on scratch fs stores and a fake read-only SQL
 * client. No credentials.
 */
import { afterEach, expect, test } from "bun:test";
import { ObjectStoreError, objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { fenceAuthorityStopKey, newFence, orgFenceAuthorityKey, recordGeneration, s3LedgerObjects, validOrgFenceAuthority } from "../ledger-s3.ts";
import { ledgerHomeKey, ledgerRoutedStore } from "../ledger-store.ts";
import type { BackfillFingerprint, BackfillSql } from "../upload-fence-backfill.ts";
import { rearmBucketHash, REARM_ALL_ORGS, REARM_RECEIPT_FUTURE_SKEW_MS, rearmPassLatestKey, writeRearmPassReceipt, type freshSweeperPass, type RearmPassExpectation,
  type RearmPassReceipt } from "../rearm-sweeper-receipt.ts";
import { rearmScopeHash, rearmScopes } from "../rearm-sweeper.ts";
import {
  MARKER_ERROR_CLASSES,
  markerErrorClass,
  markerErrorName,
  markerLedgerCode,
  markerReadRetryable,
  markerRetryingReadStore,
  withMarkerReadRetry,
  markerPool,
  MARKER_READ_RETRY,
  MARKER_ATTESTATIONS,
  MARKER_ATTEST_CLAUSE,
  MARKER_POPULATION_FETCH_ROWS,
  MARKER_POPULATION_MAX_ROWS,
  MARKER_READBACK_ATTEMPTS,
  MARKER_READ_MAX_BYTES,
  MARKER_REVISION_ROWS_SQL,
  MARKER_SLOT_ROWS_SQL,
  MarkerRunRefusal,
  markerFenceUnresolved,
  markerRunPassed,
  verifyRevisionPopulation,
  orgMarkerDoc,
  runFenceAuthorityMarker,
  type MarkerEvidence,
  type MarkerRunOptions,
} from "../fence-authority-marker.ts";
import { parseMarkerArgs, parseMarkerStdin, runMarkerTool } from "../../../scripts/fence-authority-marker.ts";
import { BACKLOG_OPS_CATCHUP_MARGIN_MS, BACKLOG_OPS_FRESH_BACKFILL_MS, BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS, backlogOpsScope, countsOnly } from "../backlog-ops.ts";
import { fakeCursors, scratchStore } from "./support.ts";

const ROOT = "96bulls";
const ORG1 = "11111111-2222-4333-8444-555555555555", ORG2 = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const CREATED = 1_800_000_000_000;
const NOW = CREATED + 3600_000;
const ATTESTED = [...MARKER_ATTESTATIONS];
const FP: BackfillFingerprint = { revisions_count: 5, revisions_max_updated_ms: CREATED - 9e6, revisions_hash: 77, ownership_count: 2, ownership_hash: 88,
  slots_owned_count: 3, slots_revision_sum: 12, slots_hash: 99 };
const REARM: RearmPassExpectation = { bucket: "96bulls-locker-000000000000", ledgerBucket: null, writer: { namespace: "sessions", cronJobName: "rearm-sweeper" },
  revisions: { imageDigests: [`sha256:${"a".repeat(64)}`] } };
const EVIDENCE: MarkerEvidence = { fingerprint: FP, revisionsWritten: 0, catchupCreatedMs: CREATED, rearm: REARM, rearmMaxAgeMs: 900_000 };
const cleanVerify = async () => ({ listed: 3, legacy_shards: 0, entries: 0, merged: 0, would_merge: 0, shards: 0, invalid: 0, failed: 0, verified: 0, missing: 0 });
/** A proven pass whose receipt started and finished 1 ms before the clock it was asked at (the marker re-judges both). */
const passOk: typeof freshSweeperPass = async (_store, _root, _org, nowMs) => ({ ok: true, ageMs: 1, receipt: { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never });

/** A read-only SQL client answering the fingerprint's and the controls' reads, recording every statement. The population
 * rows come through cursors (DECLARE / FETCH / CLOSE), each LIMITed by its $2 as the SQL is. */
function fakeSql(over: { fp?: Partial<BackfillFingerprint>; deletionMs?: number; resetMs?: number; readOnly?: string; fail?: boolean;
  revisionRows?: Record<string, unknown>[]; slotRows?: Record<string, unknown>[]; users?: Record<string, unknown>[] } = {}) {
  const log: string[] = [];
  const fp = { ...FP, ...over.fp };
  const cursor = fakeCursors((text, params) =>
    (text === MARKER_REVISION_ROWS_SQL ? over.revisionRows ?? [] : text === MARKER_SLOT_ROWS_SQL ? over.slotRows ?? [] : []).slice(0, params[1] as number));
  const sql: BackfillSql = {
    query: async (text: string, params?: unknown[]) => {
      log.push(text);
      if (over.fail && text.includes("ingest_record_revisions")) throw new Error("connection reset");
      // The population reads (MARKER_REVISION_ROWS_SQL / MARKER_SLOT_ROWS_SQL), through their cursors.
      const c = cursor(text, params);
      if (c) return c;
      if (text.startsWith("SHOW transaction_read_only")) return { rows: [{ transaction_read_only: over.readOnly ?? "on" }] };
      // The fences section's user enumeration (backfillUserQueries): the given users, from the first source only.
      if (text.includes("WITH RECURSIVE")) return { rows: text.includes("FROM sessions.upload_deletions") ? over.users ?? [] : [] };
      if (text.includes("FROM sessions.ingest_batches")) return { rows: [] };
      if (text.includes("FROM sessions.ingest_record_revisions"))
        return { rows: [{ n: String(fp.revisions_count), max_ms: String(fp.revisions_max_updated_ms), h: String(fp.revisions_hash) }] };
      if (text.includes("FROM sessions.ingest_session_ownership")) return { rows: [{ n: String(fp.ownership_count), h: String(fp.ownership_hash) }] };
      if (text.includes("FROM sessions.ingest_lazy_native_slots"))
        return { rows: [{ n: String(fp.slots_owned_count), rev_sum: String(fp.slots_revision_sum), h: String(fp.slots_hash) }] };
      if (text.includes("upload_deletions")) return { rows: [{ deletion_ms: String(over.deletionMs ?? 0), reset_ms: String(over.resetMs ?? 0) }] };
      return { rows: [] };
    },
  };
  return { sql, log };
}

const stores: Array<() => void> = [];
afterEach(() => { while (stores.length) stores.pop()!(); });
const fresh = () => { const s = scratchStore(); stores.push(s.done); return s.store; };
const put = (store: ObjectStore, key: string, text: string) => store.put(objectKey(key), new TextEncoder().encode(text), { contentType: "application/json" });
const get = async (store: ObjectStore, key: string) => {
  try { return new TextDecoder().decode(await readAll((await store.getObject(objectKey(key))).body)); }
  catch (e) { if (e instanceof ObjectStoreError && e.code === "not_found") return null; throw e; }
};
const run = (store: ObjectStore, over: Partial<MarkerRunOptions> = {}) =>
  runFenceAuthorityMarker({ store, keyRoot: ROOT, orgs: [ORG1], execute: false, attested: [], sql: fakeSql().sql, evidence: EVIDENCE, now: () => NOW,
    verify: cleanVerify, sweeperPass: passOk, ...over });
const exec = (store: ObjectStore, over: Partial<MarkerRunOptions> = {}) => run(store, { execute: true, attested: ATTESTED, ...over });
const codeOf = async (p: Promise<unknown>) => { try { await p; return null; } catch (e) { return (e as MarkerRunRefusal).code ?? String(e); } };

test("dry run: every org ready, nothing written, the SQL proof in one READ ONLY snapshot, a counts-only summary", async () => {
  const store = fresh(), { sql, log } = fakeSql();
  const s = await run(store, { sql });
  expect(s).toMatchObject({ mode: "dry_run", orgs: 1, orgs_ready: 1, orgs_present: 0, orgs_written: 0, orgs_refused: 0, stop: "absent", sql: "unchanged" });
  expect(s.attested).toEqual({ worker_http_admission_off: false, control_mirror_on: false });
  expect(s.reshard.listed).toBe(3);
  expect(markerRunPassed(s)).toBe(true);
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // One transaction: BEGIN read-only, checked, the reads, then ROLLBACK; the scoped (org index) form, never a write.
  expect(log[0]).toBe("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  expect(log.at(-1)).toBe("ROLLBACK");
  expect(log.filter((l) => l.startsWith("BEGIN")).length).toBe(1);
  expect(log.some((l) => /\b(INSERT|UPDATE|DELETE)\b/u.test(l))).toBe(false);
  // Every read scoped to the org (the array form, or the user scans' single-org form), never the "IS NULL OR" form.
  expect(log.filter((l) => l.includes("FROM sessions.")).every((l) => (l.includes("org_id = ANY($1::text[])") || l.includes("org_id = $1::text")) && !l.includes("IS NULL OR"))).toBe(true);
  // The population through server-side cursors in that same snapshot, each closed before the ROLLBACK.
  expect(log).toContain(`DECLARE fingerprint_cursor_0 NO SCROLL CURSOR FOR ${MARKER_REVISION_ROWS_SQL}`);
  expect(log).toContain(`DECLARE fingerprint_cursor_1 NO SCROLL CURSOR FOR ${MARKER_SLOT_ROWS_SQL}`);
  expect(log.indexOf("CLOSE fingerprint_cursor_1")).toBe(log.length - 2);
  expect(() => countsOnly(s)).not.toThrow();
  expect(JSON.stringify(s)).not.toContain(ORG1.slice(0, 8));
});

test("execute: writes exactly the doc admission and the drain accept, create-only, read back", async () => {
  const store = fresh();
  const s = await exec(store);
  expect(s).toMatchObject({ mode: "execute", orgs_written: 1, orgs_ready: 0, orgs_refused: 0 });
  expect(s.attested).toEqual({ worker_http_admission_off: true, control_mirror_on: true });
  expect(markerRunPassed(s)).toBe(true);
  for (const org of [ORG1]) {
    const doc = JSON.parse((await get(store, orgFenceAuthorityKey(ROOT, org)))!);
    expect(doc).toEqual(orgMarkerDoc(org, NOW));
    // ledger-s3's own check, the one admission (requireFenceAuthority) and the drain (orgAuthority) apply, with the org.
    expect(validOrgFenceAuthority(doc) && doc.orgId === org).toBe(true);
  }
  // A rerun finds them present and writes nothing (the doc keeps its first writtenAtMs).
  const again = await exec(store, { now: () => NOW + 5 });
  expect(again).toMatchObject({ orgs_present: 1, orgs_written: 0, orgs_refused: 0 });
  expect(JSON.parse((await get(store, orgFenceAuthorityKey(ROOT, ORG1)))!).writtenAtMs).toBe(NOW);
});

test("the SQL proof: any fingerprint field moved, or a control at or after the catch-up's created_at minus the margin, refuses every org", async () => {
  for (const k of Object.keys(FP) as (keyof BackfillFingerprint)[]) {
    const store = fresh();
    const s = await exec(store, { sql: fakeSql({ fp: { [k]: FP[k] + 1 } }).sql });
    expect(s).toMatchObject({ sql: "moved", orgs_refused: 1, orgs_written: 0, refused_codes: { marker_sql_moved: 1 } });
    expect(markerRunPassed(s)).toBe(false);
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  const floor = CREATED - BACKLOG_OPS_CATCHUP_MARGIN_MS;
  for (const over of [{ deletionMs: floor }, { resetMs: floor + 1 }, { deletionMs: NOW }]) {
    const store = fresh();
    expect(await exec(store, { sql: fakeSql(over).sql })).toMatchObject({ sql: "controls_moved", orgs_refused: 1, refused_codes: { marker_sql_controls_moved: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  // Just before the floor is fine.
  expect(await exec(fresh(), { sql: fakeSql({ deletionMs: floor - 1, resetMs: floor - 1 }).sql })).toMatchObject({ sql: "unchanged", orgs_written: 1 });
  // Unreadable, or a session that is not read-only: the run refuses before any org.
  expect(await codeOf(exec(fresh(), { sql: fakeSql({ fail: true }).sql }))).toBe("marker_sql_unreadable");
  expect(await codeOf(exec(fresh(), { sql: fakeSql({ readOnly: "off" }).sql }))).toBe("marker_sql_unreadable");
});

test("rearmSweeper live is proven per org by freshSweeperPass against the expectation; not covered is its own code, any other refusal rearm_sweeper_unproven", async () => {
  const seen: unknown[][] = [];
  const spy: typeof freshSweeperPass = async (...a) => { seen.push(a.slice(1)); return { ok: true, ageMs: 1, receipt: { startedAtMs: NOW - 1, finishedAtMs: NOW - 1 } as never }; };
  await exec(fresh(), { sweeperPass: spy });
  // Execute proves it twice: at the start and again at write time.
  expect(seen).toEqual([[ROOT, ORG1, NOW, 900_000, REARM], [ROOT, ORG1, NOW, 900_000, REARM]]);
  seen.length = 0;
  await run(fresh(), { sweeperPass: spy });
  expect(seen).toEqual([[ROOT, ORG1, NOW, 900_000, REARM]]);
  for (const reason of ["malformed", "mismatch", "stale", "future", "invalid_request"] as const) {
    const store = fresh();
    const s = await exec(store, { sweeperPass: async () => ({ ok: false, reason }) });
    expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { [reason]: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  expect(await exec(fresh(), { sweeperPass: async () => { throw new Error("access_denied"); } }))
    .toMatchObject({ refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { unreadable: 1 } });
  const notCovered = fresh();
  expect(await exec(notCovered, { sweeperPass: async () => ({ ok: false, reason: "not_covered" }) })).toMatchObject({ orgs_refused: 1, orgs_written: 0,
    refused_codes: { rearm_sweeper_org_not_covered: 1, rearm_sweeper_unproven: 0 }, rearm_refusals: { not_covered: 1 } });
  expect(await get(notCovered, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // The real freshSweeperPass over a store with no receipt: the org is not covered.
  const real = await runFenceAuthorityMarker({ store: fresh(), keyRoot: ROOT, orgs: [ORG1], execute: false, attested: [], sql: fakeSql().sql, evidence: EVIDENCE,
    now: () => NOW, verify: cleanVerify });
  expect(real).toMatchObject({ orgs_refused: 1, refused_codes: { rearm_sweeper_org_not_covered: 1 }, rearm_refusals: { not_covered: 1 } });
});

test("a present marker: valid for the org is a no-op; anything else at the key refuses that org and is never overwritten", async () => {
  for (const [text, want] of [
    [JSON.stringify(orgMarkerDoc(ORG1, NOW - 1)), "present"],
    [JSON.stringify(orgMarkerDoc(ORG2, NOW - 1)), "marker_invalid_present"],
    [JSON.stringify({ ...orgMarkerDoc(ORG1, NOW - 1), revisionLayout: "64" }), "marker_invalid_present"],
    [JSON.stringify({ ...orgMarkerDoc(ORG1, NOW - 1), extra: 1 }), "marker_invalid_present"],
    ["not json", "marker_invalid_present"],
    // Over the 64 KB read cap (the drain's orgAuthority reads at most the same): not a marker, never read further.
    [JSON.stringify({ ...orgMarkerDoc(ORG1, NOW - 1), pad: "x".repeat(MARKER_READ_MAX_BYTES) }), "marker_invalid_present"],
  ] as const) {
    const store = fresh();
    await put(store, orgFenceAuthorityKey(ROOT, ORG1), text);
    for (const execute of [false, true]) {
      const s = await run(store, execute ? { execute, attested: ATTESTED } : {});
      if (want === "present") expect(s).toMatchObject({ orgs_present: 1, orgs_refused: 0, orgs_written: 0 });
      else expect(s).toMatchObject({ orgs_refused: 1, orgs_present: 0, orgs_written: 0, refused_codes: { [want]: 1 } });
      expect(markerRunPassed(s)).toBe(want === "present");
      expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBe(text);
    }
  }
});

test("the deployment-wide stop, valid or not, refuses every org; read at the start and again just before each write", async () => {
  for (const text of [JSON.stringify({ v: 1, stop: "all", writtenAtMs: 1 }), "garbage"]) {
    const store = fresh();
    await put(store, fenceAuthorityStopKey(ROOT), text);
    let verified = 0;
    const s = await exec(store, { verify: async () => { verified++; return cleanVerify(); } });
    expect(s).toMatchObject({ stop: "present", sql: "not_run", orgs_refused: 1, orgs_written: 0, refused_codes: { fence_authority_stopped: 1 } });
    expect(verified).toBe(0);
    expect(markerRunPassed(s)).toBe(false);
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  // Written after the run began (here: during the org's verify): the write refuses.
  const store = fresh();
  const s = await exec(store, { verify: async () => {
    await put(store, fenceAuthorityStopKey(ROOT), JSON.stringify({ v: 1, stop: "all", writtenAtMs: 1 }));
    return cleanVerify();
  } });
  expect(s).toMatchObject({ stop: "absent", orgs_written: 0, orgs_refused: 1, refused_codes: { fence_authority_stopped: 1 } });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("the sweeper receipt is re-proven at write time: one that aged out during verification refuses, no PUT", async () => {
  for (const late of [{ ok: false as const, reason: "stale" as const }, "throw"] as const) {
    const store = fresh();
    let calls = 0;
    const pass: typeof freshSweeperPass = async () => {
      calls++;
      if (calls === 1) return { ok: true, ageMs: 1, receipt: { startedAtMs: NOW - 1, finishedAtMs: NOW - 1 } as never };
      if (late === "throw") throw new Error("access_denied");
      return late;
    };
    const s = await exec(store, { sweeperPass: pass });
    expect(calls).toBe(2);
    expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 },
      rearm_refusals: { [late === "throw" ? "unreadable" : "stale"]: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  // A dry run proves it once and reports ready.
  let dryCalls = 0;
  expect(await run(fresh(), { sweeperPass: async () => { dryCalls++; return { ok: true, ageMs: 1, receipt: { startedAtMs: NOW - 1, finishedAtMs: NOW - 1 } as never }; } }))
    .toMatchObject({ orgs_ready: 1 });
  expect(dryCalls).toBe(1);
});

test("the deadline: no write at or past the catch-up's created_at plus the drain's freshness bound; a dry run still reports", async () => {
  const deadline = CREATED + BACKLOG_OPS_FRESH_BACKFILL_MS;
  for (const at of [deadline, deadline + 1]) {
    const store = fresh();
    expect(await exec(store, { now: () => at })).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { marker_deadline_passed: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  expect(await exec(fresh(), { now: () => deadline - 1 })).toMatchObject({ orgs_written: 1 });
  expect(await run(fresh(), { now: () => deadline + 1 })).toMatchObject({ orgs_ready: 1 });
});

test("the legacy layout: missing, invalid or failed refuses; a verify that throws or lies refuses", async () => {
  for (const bad of [{ missing: 1 }, { invalid: 2 }, { failed: 1 }]) {
    const store = fresh();
    const s = await exec(store, { verify: async () => ({ ...(await cleanVerify()), ...bad }) });
    expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { revision_layout_unverified: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  for (const verify of [async () => { throw new Error("store down"); }, async () => ({ ...(await cleanVerify()), missing: -1 }),
    async () => ({ ...(await cleanVerify()), listed: Number.NaN })])
    expect(await exec(fresh(), { verify: verify as MarkerRunOptions["verify"] })).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unreadable: 1 } });
});

const legacyShard = (org: string) => `${ROOT}/.admission-inbox/${org}/v1/ws=w1/m=srv_${"0".repeat(32)}/ledger/revisions/o=${"a".repeat(32)}/r=0f.json`;

test("the real reshard verify, one bucket: an org with no legacy shard passes; an unreadable legacy shard refuses", async () => {
  const store = fresh();
  const base = { keyRoot: ROOT, attested: [], sql: fakeSql().sql, evidence: EVIDENCE, now: () => NOW, sweeperPass: passOk };
  expect(await runFenceAuthorityMarker({ ...base, store, orgs: [ORG1], execute: false })).toMatchObject({ orgs_ready: 1, orgs_refused: 0 });
  await put(store, legacyShard(ORG2), "{not json");
  expect(await runFenceAuthorityMarker({ ...base, store, orgs: [ORG1], execute: true, attested: ATTESTED })).toMatchObject({ orgs_written: 1 });
  const dirty = await runFenceAuthorityMarker({ ...base, store, orgs: [ORG2], execute: true, attested: ATTESTED });
  expect(dirty).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { revision_layout_unverified: 1 } });
  expect(dirty.reshard).toMatchObject({ legacy_shards: 1, invalid: 1 });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG2))).toBeNull();
});

// ---- the revision population: every record the backfill writes for the org, in its 4096-layout shard ----

const T1 = { orgId: ORG1, workspaceId: "ws-1", userId: "user-1" };
const io1 = (store: ObjectStore) => s3LedgerObjects(store, ROOT);
/** A slot row (MARKER_SLOT_ROWS_SQL's shape) and a revision row (MARKER_REVISION_ROWS_SQL's). */
const slotRow = (origin: string, record: string, revision: number, session: string | null = "sess-1", user = T1.userId) =>
  ({ workspace_id: T1.workspaceId, user_id: user, origin_id: origin, record_id: record, revision: String(revision), revision_id: null, digest: "d".repeat(64), source: "claude", session_id: session });
const revRow = (origin: string, record: string, revision: number) =>
  ({ ...slotRow(origin, record, revision), revision_id: `${record}:r${revision}` });
/** The user's fence (as the backfill's fences section leaves it). */
async function fence(store: ObjectStore, over: Partial<ReturnType<typeof newFence>> = {}, tenant = T1) {
  const f = { ...newFence(), ...over };
  await put(store, io1(store).keysFor(tenant).fence, JSON.stringify(f));
  return f;
}
/** Write what the backfill writes for these rows: one mergeIndex per shard, the entry generation from the fence. */
async function backfillWrites(store: ObjectStore, f: ReturnType<typeof newFence>, rows: ReturnType<typeof slotRow>[]) {
  const io = io1(store), groups = new Map<string, { origin: string; entries: any[] }>();
  for (const r of rows) {
    const [sessionKey, epoch, resets] = recordGeneration(f, r.origin_id, r.source, r.session_id);
    const key = io.keysFor({ ...T1, userId: r.user_id }).revisions(r.origin_id, r.record_id);
    const g = groups.get(key) ?? { origin: r.origin_id, entries: [] };
    g.entries.push({ recordId: r.record_id, revision: Number(r.revision), revisionId: r.revision_id, digest: r.digest, sessionKey, epoch, resets });
    groups.set(key, g);
  }
  for (const [key, g] of groups) await io.mergeIndex(key, f, g.origin, g.entries);
  return [...groups.keys()];
}
const popRun = (store: ObjectStore, rows: { slotRows?: any[]; revisionRows?: any[] }, revisionsWritten: number, over: Partial<MarkerRunOptions> = {}) =>
  exec(store, { sql: fakeSql(rows).sql, evidence: { ...EVIDENCE, revisionsWritten }, ...over });

test("population: owner stubs only, with an expected population, refuses revision_layout_incomplete; they never count as revision evidence", async () => {
  const store = fresh();
  await fence(store);
  const keys = io1(store).keysFor(T1);
  // The ownership section's stub, and an unrelated object, under the org's directory; no revision shard at all.
  await put(store, keys.owner("origin-1", "claude", "sess-1"), JSON.stringify({ v: 1 }));
  await put(store, `${ROOT}/.admission-inbox/${ORG1}/v1/ws=${T1.workspaceId}/other.json`, "{}");
  const s = await popRun(store, { slotRows: [slotRow("origin-1", "rec-1", 3), slotRow("origin-1", "rec-2", 4)] }, 2);
  expect(s).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { revision_layout_incomplete: 1 },
    population: { slot_rows: 2, expected: 2, covered: 0, missing: 2, shards_found: 0 } });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("population: a partially populated target (one shard missing, one record short or stale) refuses", async () => {
  const rows = [slotRow("origin-1", "rec-1", 3), slotRow("origin-1", "rec-2", 4), slotRow("origin-2", "rec-9", 1)];
  // One whole shard missing.
  const a = fresh();
  const f = await fence(a);
  const shards = await backfillWrites(a, f, rows);
  expect(shards.length).toBeGreaterThan(1);
  await a.delete(objectKey(shards[shards.length - 1]!));
  const sa = await popRun(a, { slotRows: rows }, 3);
  expect(sa).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { expected: 3 } });
  expect(sa.population.missing).toBeGreaterThan(0);
  expect(await get(a, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // A record never written (the shard holds the others).
  const b = fresh();
  const fb = await fence(b);
  await backfillWrites(b, fb, rows.slice(0, 2));
  expect(await popRun(b, { slotRows: rows }, 3)).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { expected: 3, covered: 2, missing: 1 } });
  // A shard entry at a lower revision than SQL's (stale): not covered.
  const c = fresh();
  const fc = await fence(c);
  await backfillWrites(c, fc, [slotRow("origin-1", "rec-1", 2)]);
  expect(await popRun(c, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1)).toMatchObject({ refused_codes: { revision_layout_incomplete: 1 }, population: { covered: 0, missing: 1 } });
  // A user with SQL rows but no fence: the backfill could not have written them.
  const d = fresh();
  expect(await popRun(d, { slotRows: rows }, 3)).toMatchObject({ refused_codes: { revision_layout_incomplete: 1 }, population: { users_without_fence: 1, expected: 3, missing: 3 } });
});

test("population: a genuine zero (no revision row, no owned slot, no shard) passes without reading a shard", async () => {
  const store = fresh();
  await put(store, io1(store).keysFor(T1).owner("origin-1", "claude", "sess-1"), JSON.stringify({ v: 1 }));
  const s = await popRun(store, {}, 0);
  expect(s).toMatchObject({ orgs_written: 1, orgs_refused: 0, population: { revision_rows: 0, slot_rows: 0, expected: 0, covered: 0, missing: 0, shards_read: 0 } });
  expect(markerRunPassed(s)).toBe(true);
});

test("population: full coverage passes; duplicate slots of one record collapse into one entry; deleted sessions are not expected", async () => {
  const store = fresh();
  // A deleted session on origin-3 (the fence names it): the backfill skips it, so the marker does not expect it.
  const f = await fence(store, { deleted: { "origin-3": [["claude", "sess-del"]] } } as never);
  const slots = [slotRow("origin-1", "rec-1", 3), slotRow("origin-1", "rec-1", 2), slotRow("origin-1", "rec-2", 4), slotRow("origin-2", "rec-9", 1),
    slotRow("origin-1", "rec-3", 5, null)];
  const revs = [revRow("origin-1", "rec-4", 7), revRow("origin-1", "rec-1", 3)];
  await backfillWrites(store, f, [...slots, ...revs]);
  const extra = [slotRow("origin-3", "rec-7", 1, "sess-del")];
  const s = await popRun(store, { slotRows: [...slots, ...extra], revisionRows: revs }, slots.length + revs.length);
  // Distinct (user, origin, record): rec-1 (two slots + a revision row), rec-2, rec-9, rec-3, rec-4.
  expect(s).toMatchObject({ orgs_written: 1, orgs_refused: 0,
    population: { revision_rows: 2, slot_rows: 6, deleted_rows: 1, invalid_rows: 0, expected: 5, covered: 5, missing: 0 } });
  expect(markerRunPassed(s)).toBe(true);
  // The receipts cross-check: more distinct records than the FULL and the catch-up merged cannot be true.
  const t = fresh();
  const ft = await fence(t);
  await backfillWrites(t, ft, slots);
  expect(await popRun(t, { slotRows: slots }, 3)).toMatchObject({ orgs_written: 0, refused_codes: { revision_population_mismatch: 1 } });
  // A shard that cannot be read refuses; so does a population above the in-memory cap.
  const u = fresh();
  const fu = await fence(u);
  const [k] = await backfillWrites(u, fu, [slotRow("origin-1", "rec-1", 3)]);
  await put(u, k!, "{not an index");
  expect(await popRun(u, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1)).toMatchObject({ refused_codes: { revision_layout_unreadable: 1 } });
});

test("population: an entry the CURRENT fence has forgotten never covers, at an equal or a higher revision; a current valid entry does", async () => {
  // Written under reset 0, then the fence moves to a completed reset (resets = resetsCompleted = 1): ledger-s3's
  // entryForgotten drops the stored entry, so the claim (judge) would admit the record again.
  for (const stored of [3, 5]) {
    const store = fresh();
    const f0 = await fence(store);
    await backfillWrites(store, f0, [slotRow("origin-1", "rec-1", stored)]);
    await fence(store, { instance: f0.instance, version: 1, resets: 1, resetsCompleted: 1 });
    const s = await popRun(store, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1);
    expect(s).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { expected: 1, covered: 0, missing: 1, shards_found: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  // An older epoch of the session (a disable since) forgets it too.
  const e = fresh();
  const fe = await fence(e);
  await backfillWrites(e, fe, [slotRow("origin-1", "rec-1", 3)]);
  const [sessionKey] = recordGeneration(fe, "origin-1", "claude", "sess-1");
  await fence(e, { instance: fe.instance, version: 1, epochs: { "origin-1": { [sessionKey!]: 1 } } } as never);
  expect(await popRun(e, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1)).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 } });
  // The same entry, written under the current fence (as the catch-up rewrites it after the reset): covers.
  const ok = fresh();
  const f1 = await fence(ok, { resets: 1, resetsCompleted: 1 });
  await backfillWrites(ok, f1, [slotRow("origin-1", "rec-1", 3)]);
  expect(await popRun(ok, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1)).toMatchObject({ orgs_written: 1, population: { covered: 1, missing: 0 } });
});

test("population: a shard document of the wrong identity at the expected key (another origin, another shard) never covers", async () => {
  for (const wrong of ["origin", "shard"] as const) {
    const store = fresh();
    const f = await fence(store);
    const [key] = await backfillWrites(store, f, [slotRow("origin-1", "rec-1", 3)]);
    const doc = JSON.parse((await get(store, key!))!);
    // A well-formed index (validIndex accepts it) naming another origin or another shard, with the record inside.
    await put(store, key!, JSON.stringify(wrong === "origin" ? { ...doc, originId: "origin-other" } : { ...doc, shard: doc.shard === "000" ? "001" : "000" }));
    const s = await popRun(store, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1);
    expect(s).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { covered: 0, missing: 1, shards_mismatched: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
});

test("population: any row the backfill would call invalid refuses revision_population_invalid (its catch-up could not have been complete)", async () => {
  for (const bad of [{ record_id: "" }, { revision: "-1" }, { revision: "1.5" }, { origin_id: null }, { source: "" }, { session_id: 7 }, { digest: 1 }, { user_id: "__proto__" }]) {
    const store = fresh();
    const f = await fence(store);
    const good = slotRow("origin-1", "rec-1", 3);
    await backfillWrites(store, f, [good]);
    const s = await popRun(store, { slotRows: [good, { ...slotRow("origin-1", "rec-2", 1), ...bad }] }, 2);
    expect(s).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { revision_population_invalid: 1 }, population: { invalid_rows: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  // One that only checkIndexEntryInput refuses (a revision id that is not a string of the right shape) counts too.
  const store = fresh();
  await fence(store);
  const s = await popRun(store, { revisionRows: [{ ...revRow("origin-1", "rec-1", 3), revision_id: "" }] }, 1);
  expect(s.population.invalid_rows).toBe(1);
  expect(s).toMatchObject({ orgs_written: 0, refused_codes: { revision_population_invalid: 1 } });
  // So do an entry digest that is not 64 hex, and a revision of 0 (entry checks, split between PopulationRows.add and the
  // generation check); but a row of a COMMITTED-deleted session is not expected at all, so it is deleted, not invalid.
  for (const bad of [{ digest: "zz" }, { revision: "0" }]) {
    const t = fresh();
    await fence(t, { deleted: { "origin-1": [["claude", "sess-del"]] } } as never);
    const st = await popRun(t, { slotRows: [{ ...slotRow("origin-1", "rec-1", 3), ...bad }] }, 1);
    expect(st).toMatchObject({ orgs_written: 0, refused_codes: { revision_population_invalid: 1 }, population: { invalid_rows: 1, deleted_rows: 0 } });
    const sd = await popRun(t, { slotRows: [{ ...slotRow("origin-1", "rec-1", 3, "sess-del"), ...bad }] }, 0);
    expect(sd).toMatchObject({ orgs_written: 1, population: { invalid_rows: 0, deleted_rows: 1, expected: 0 } });
    await t.delete(objectKey(orgFenceAuthorityKey(ROOT, ORG1)));
  }
});

test("controls: a pending (provisional) disable never removes a record, and any unresolved control refuses marker_controls_pending", async () => {
  const pendingSel = { "1:1:abc": { kind: "selection", originId: "origin-1", sessions: [["claude", "sess-1"]] } };
  // 1. Pending only: one SQL slot at revision 3, no shard, no committed deletion, only a pending disable of its session.
  const a = fresh();
  await fence(a, { v: 2, pending: pendingSel } as never);
  let puts = 0;
  const counting = wrap(a, { put: async (key, body, opts) => { puts++; return a.put(key, body, opts); } });
  const sa = await popRun(counting, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1);
  // The org-wide check refuses first (controls.pending); the pending disable never shrank anything.
  expect(sa).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { marker_controls_pending: 1 }, controls: { pending: 1 } });
  // The population alone (ledger-s3 isDeleted only): the record stays expected, the pending user counted.
  const popA = await verifyRevisionPopulation(a, ROOT, ORG1, { revisions: [], slots: [slotRow("origin-1", "rec-1", 3)] });
  expect(popA).toMatchObject({ users_with_pending_controls: 1, deleted_rows: 0, expected: 1, covered: 0, missing: 1 });
  expect(puts).toBe(0);
  expect(await get(a, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // 2. The pending disable clears without committing: the record is still required. Absent: refused; present: passes.
  const b = fresh();
  const fb = await fence(b, { v: 2, pending: pendingSel } as never);
  await fence(b, { instance: fb.instance, version: 2 });
  expect(await popRun(b, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1))
    .toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { users_with_pending_controls: 0, missing: 1 } });
  await backfillWrites(b, { ...fb, version: 2 }, [slotRow("origin-1", "rec-1", 3)]);
  expect(await popRun(b, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1)).toMatchObject({ orgs_written: 1, population: { expected: 1, covered: 1 } });
  // 3. A committed deletion (a tombstone in fence.deleted): the record is excluded, the marker passes without its shard.
  const c = fresh();
  await fence(c, { deleted: { "origin-1": [["claude", "sess-1"]] } } as never);
  expect(await popRun(c, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1))
    .toMatchObject({ orgs_written: 1, population: { deleted_rows: 1, expected: 0, shards_read: 0 } });
  // 4. A pending reset (kind reset in fence.pending): refused.
  const d = fresh();
  await fence(d, { v: 2, pending: { "1:2:def": { kind: "reset", requestId: "req-1" } } } as never);
  expect(await popRun(d, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1)).toMatchObject({ orgs_written: 0, refused_codes: { marker_controls_pending: 1 } });
  // A reset begun but not completed (resetRequests null, resets ahead of resetsCompleted): refused too.
  const e = fresh();
  await fence(e, { resets: 1, resetsCompleted: 0, resetRequests: { "req-2": null } } as never);
  expect(await popRun(e, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1)).toMatchObject({ orgs_written: 0, refused_codes: { marker_controls_pending: 1 } });
  // markerFenceUnresolved over ledger-s3's fence fields.
  expect(markerFenceUnresolved(newFence())).toBe(false);
  expect(markerFenceUnresolved({ ...newFence(), v: 2, pending: pendingSel } as never)).toBe(true);
  expect(markerFenceUnresolved({ ...newFence(), resets: 2, resetsCompleted: 1 })).toBe(true);
  expect(markerFenceUnresolved({ ...newFence(), resets: 1, resetsCompleted: 1, resetRequests: { r: 1 } })).toBe(false);
});

test("controls cover EVERY user of the org: a fence with no SQL rows (found by listing, or named by SQL) is checked; unreadable refuses", async () => {
  const T2 = { orgId: ORG1, workspaceId: "ws-2", userId: "user-2" };
  const pendingReset = { v: 2, pending: { "1:2:def": { kind: "reset", requestId: "req-1" } } };
  // A user with a pending reset and no SQL rows at all, found only by listing the org's admission prefix.
  const a = fresh();
  await fence(a, pendingReset as never, T2);
  let puts = 0;
  const counting = wrap(a, { put: async (key, body, opts) => { puts++; return a.put(key, body, opts); } });
  const sa = await popRun(counting, {}, 0);
  expect(sa).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { marker_controls_pending: 1 },
    controls: { sql_users: 0, fence_objects: 1, users: 1, pending: 1, unreadable: 0 }, population: { expected: 0 } });
  expect(puts).toBe(0);
  expect(await get(a, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // The same, named by SQL (a user the fences section enumerates) with its fence: one key, checked once.
  const b = fresh();
  await fence(b, pendingReset as never, T2);
  const users = [{ org_id: ORG1, workspace_id: T2.workspaceId, user_id: T2.userId }];
  expect(await popRun(b, { users } as never, 0)).toMatchObject({ refused_codes: { marker_controls_pending: 1 }, controls: { sql_users: 1, fence_objects: 1, users: 1 } });
  // A SQL user whose fence is absent: no control (and no rows here), the run passes; with a resolved fence, too.
  const c = fresh();
  expect(await popRun(c, { users } as never, 0)).toMatchObject({ orgs_written: 1, controls: { sql_users: 1, users: 1, absent: 1, pending: 0 } });
  const d = fresh();
  await fence(d, {}, T2);
  expect(await popRun(d, { users } as never, 0)).toMatchObject({ orgs_written: 1, controls: { fence_objects: 1, pending: 0 } });
  // Unreadable fences, by listing or by SQL, and a SQL user keysFor refuses: fail closed.
  const e = fresh();
  await put(e, io1(e).keysFor(T2).fence, "{not a fence");
  expect(await popRun(e, {}, 0)).toMatchObject({ orgs_written: 0, refused_codes: { marker_controls_unreadable: 1 }, controls: { unreadable: 1 } });
  expect(await popRun(fresh(), { users: [{ org_id: ORG2, workspace_id: "w", user_id: "u" }] } as never, 0))
    .toMatchObject({ orgs_written: 0, refused_codes: { marker_controls_unreadable: 1 } });
  const listDown = wrap(fresh(), { list: async () => { throw new ObjectStoreError("unavailable" as never, "fs", "x"); } });
  expect(await popRun(listDown, {}, 0)).toMatchObject({ orgs_written: 0, refused_codes: { marker_controls_unreadable: 1 } });
});

test("population, slot-only org: no revision rows, every record from owned slots (rows 0, slot_rows = would_merge); shards from the backfill cover them", async () => {
  const store = fresh();
  const f = await fence(store);
  // 60 slot rows over 25 records (several slots per record: one per source identity and control epoch), 3 origins.
  const slots = Array.from({ length: 60 }, (_, i) => slotRow(`origin-${(i % 25) % 3}`, `rec-${i % 25}`, 1 + (i % 4), `sess-${(i % 25) % 5}`));
  await backfillWrites(store, f, slots);
  const distinct = new Set(slots.map((r) => `${r.origin_id}/${r.record_id}`)).size;
  // revisionsWritten is the receipts' merged (entry inputs, 60 here, as a slot-only org's dry run's would_merge = slot_rows).
  const s = await popRun(store, { slotRows: slots }, 60);
  expect(s).toMatchObject({ orgs_written: 1, population: { revision_rows: 0, slot_rows: 60, expected: distinct, covered: distinct, missing: 0 } });
  expect(distinct).toBeLessThan(60);
});

test("population cap: cap+1 revision rows, or cap+1 owned slot rows, refuse revision_population_too_large with no marker PUT; exactly the cap passes", async () => {
  const CAP = 3;
  const rowsOf = (n: number, mk: typeof slotRow) => Array.from({ length: n }, (_, i) => mk("origin-1", `rec-${i}`, 2));
  for (const kind of ["revisionRows", "slotRows"] as const) {
    const mk = kind === "revisionRows" ? revRow : slotRow;
    // cap+1 rows (and many more: the LIMIT cap+1 reads only cap+1, which is enough to refuse), every one covered.
    for (const n of [CAP + 1, CAP + 7]) {
      const base = fresh();
      const f = await fence(base);
      await backfillWrites(base, f, rowsOf(n, mk));
      let puts = 0;
      const store = wrap(base, { put: async (key, body, opts) => { if (String(key) === orgFenceAuthorityKey(ROOT, ORG1)) puts++; return base.put(key, body, opts); } });
      const { sql, log } = fakeSql({ [kind]: rowsOf(n, mk) });
      const s = await popRun(store, {}, n, { sql, populationMaxRows: CAP, populationFetchRows: 2 });
      expect(s).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { revision_population_too_large: 1 } });
      expect(markerRunPassed(s)).toBe(false);
      expect(puts).toBe(0);
      expect(await get(base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
      // The cursor read stopped at the LIMIT (cap+1 = 4 rows): FETCHes of 2, 2 and the empty one for that kind, one
      // empty FETCH for the other.
      expect(log.filter((l) => /^FETCH FORWARD 2 FROM/u.test(l)).length).toBe(3 + 1);
    }
    // Exactly the cap: proven and written.
    const base = fresh();
    const f = await fence(base);
    await backfillWrites(base, f, rowsOf(CAP, mk));
    expect(await popRun(base, { [kind]: rowsOf(CAP, mk) }, CAP, { populationMaxRows: CAP, populationFetchRows: 2 }))
      .toMatchObject({ orgs_written: 1, orgs_refused: 0, population: { expected: CAP, covered: CAP } });
  }
  // The cap and the batch can only be lowered (tests), never raised past the constants, nor be nonsense.
  for (const over of [{ populationMaxRows: 0 }, { populationMaxRows: MARKER_POPULATION_MAX_ROWS + 1 }, { populationFetchRows: 0 }, { populationFetchRows: 1.5 },
    { populationFetchRows: MARKER_POPULATION_FETCH_ROWS + 1 }, { readbackDelayMs: -1 }])
    expect(await codeOf(exec(fresh(), over))).toBe("marker_options");
  expect(MARKER_POPULATION_MAX_ROWS).toBe(4_000_000);
});

test("population across cursor batches: a population many batches long (both kinds, several users and origins) is proven whole; a gap in a LATER batch refuses", async () => {
  // 12 revision rows and 17 slot rows, read 2 per FETCH: far more rows than one batch, every record checked in its shard.
  const T2 = { ...T1, userId: "user-2" };
  const slots = Array.from({ length: 17 }, (_, i) => slotRow(`origin-${i % 3}`, `s-rec-${i % 13}`, 1 + (i % 3), `sess-${i % 4}`, i % 2 ? T1.userId : T2.userId));
  const revs = Array.from({ length: 12 }, (_, i) => ({ ...revRow(`origin-${i % 2}`, `r-rec-${i}`, 5), user_id: i % 2 ? T1.userId : T2.userId }));
  const setup = async (written: typeof slots) => {
    const store = fresh();
    const f1 = await fence(store), f2 = await fence(store, { instance: f1.instance }, T2);
    await backfillWrites(store, f1, written.filter((r) => r.user_id === T1.userId));
    await backfillWrites(store, f2, written.filter((r) => r.user_id === T2.userId));
    return store;
  };
  const distinct = new Set([...slots, ...revs].map((r) => `${r.user_id}/${r.origin_id}/${r.record_id}`)).size;
  const whole = await setup([...slots, ...revs]);
  const { sql, log } = fakeSql({ slotRows: slots, revisionRows: revs });
  const s = await popRun(whole, {}, slots.length + revs.length, { sql, populationFetchRows: 2 });
  expect(s).toMatchObject({ orgs_written: 1, orgs_refused: 0,
    population: { revision_rows: 12, slot_rows: 17, invalid_rows: 0, expected: distinct, covered: distinct, missing: 0 } });
  expect(log.filter((l) => l.startsWith("FETCH FORWARD 2 ")).length).toBe(7 + 9);
  // The LAST slot row's record never written (it sits in the final FETCH): refused, nothing written.
  const last = slots.at(-1)!;
  const gap = await setup([...slots.filter((r) => r.record_id !== last.record_id || r.origin_id !== last.origin_id || r.user_id !== last.user_id), ...revs]);
  const sg = await popRun(gap, { slotRows: slots, revisionRows: revs }, slots.length + revs.length, { populationFetchRows: 2 });
  expect(sg).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { expected: distinct, covered: distinct - 1, missing: 1 } });
  expect(await get(gap, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // A stale entry for the last revision row (a later batch of the other cursor): refused.
  const stale = await setup([...slots, ...revs.slice(0, -1), { ...revs.at(-1)!, revision: "4" }]);
  expect(await popRun(stale, { slotRows: slots, revisionRows: revs }, slots.length + revs.length, { populationFetchRows: 2 }))
    .toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { missing: 1 } });
  // An invalid row in the last batch: refused revision_population_invalid.
  const bad = await setup([...slots, ...revs]);
  expect(await popRun(bad, { slotRows: [...slots, { ...slotRow("origin-1", "x", 1), revision: "-1" }], revisionRows: revs }, 99, { populationFetchRows: 2 }))
    .toMatchObject({ orgs_written: 0, refused_codes: { revision_population_invalid: 1 }, population: { invalid_rows: 1 } });
});

test("population of one large (user, origin), judged shard by shard: the same verdict as the whole, many shards, a single gap refuses", async () => {
  const store = fresh();
  const f = await fence(store);
  // 400 records of one user and origin, two rows each (a slot and a revision row): spread over hundreds of shards.
  const slots = Array.from({ length: 400 }, (_, i) => slotRow("origin-1", `big-${i}`, 3, `sess-${i % 7}`));
  const revs = slots.map((r) => ({ ...r, revision_id: `${r.record_id}:r3` }));
  const keys = await backfillWrites(store, f, [...slots, ...revs]);
  expect(keys.length).toBeGreaterThan(300);
  const s = await popRun(store, { slotRows: slots, revisionRows: revs }, 800, { populationFetchRows: 64 });
  expect(s).toMatchObject({ orgs_written: 1, population: { expected: 400, covered: 400, missing: 0, shards_read: keys.length, shards_found: keys.length } });
  // verifyRevisionPopulation over the raw rows agrees with the cursor-fed run.
  expect(await verifyRevisionPopulation(store, ROOT, ORG1, { revisions: revs, slots })).toMatchObject({ expected: 400, covered: 400, shards_read: keys.length });
  // One shard gone (and the marker just written removed, so the org is decided again): refused.
  await store.delete(objectKey(keys[keys.length - 1]!));
  await store.delete(objectKey(orgFenceAuthorityKey(ROOT, ORG1)));
  const t = await popRun(store, { slotRows: slots, revisionRows: revs }, 800, { populationFetchRows: 64 });
  expect(t).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { shards_found: keys.length - 1 } });
  expect(t.population.missing).toBeGreaterThan(0);
});

const BUCKET = "96bulls-locker-000000000000", LEDGER = "96bulls-ledger-000000000000", KMS = "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000";
const homeDoc = (bucket: string) => JSON.stringify({ v: 1, home: bucket, writtenAtMs: 1 });
const toolArgs = (mode: "dry" | "exec", orgs = [ORG1]) => parseMarkerArgs([mode === "dry" ? "--dry-run" : "--execute", "--bucket", BUCKET, "--region", "us-east-1",
  ...(mode === "exec" ? ["--kms-key-arn", KMS, "--attest", MARKER_ATTEST_CLAUSE] : []), "--catchup-created-ms", String(CREATED), ...orgs.flatMap((o) => ["--org", o])]);
/** Two scratch buckets as the tool's create() sees them: the Locker bucket and the relocated ledger bucket. */
function twoBuckets() {
  const locker = fresh(), ledger = fresh();
  return { locker, ledger, create: (c: { bucket: string }) => (c.bucket === LEDGER ? ledger : locker) };
}
const routedEnv = { INGEST_LEDGER_BUCKET: LEDGER, INGEST_LEDGER_REGION: "us-east-1" };

test("the real verify through the routed store: the ledger bucket's legacy shard decides; the Locker bucket's stale copy is never read", async () => {
  const deps = (b: ReturnType<typeof twoBuckets>) => ({ env: routedEnv, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" }, create: b.create,
    sql: fakeSql().sql, evidence: { ...EVIDENCE, rearm: { ...REARM, bucket: BUCKET, ledgerBucket: LEDGER } }, now: () => NOW });
  // The relocation left "moved" in the Locker bucket and the ledger bucket names itself.
  const setup = async () => { const b = twoBuckets(); await put(b.locker, ledgerHomeKey(ROOT), homeDoc(LEDGER)); await put(b.ledger, ledgerHomeKey(ROOT), homeDoc(LEDGER)); return b; };
  // A bad legacy shard only in the ledger bucket refuses (the verify reads the relocated ledger).
  const a = await setup();
  await put(a.ledger, legacyShard(ORG1), "{not json");
  const sa = await runMarkerTool(toolArgs("exec"), { ...deps(a), sweeperPass: passOk });
  expect(sa).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unverified: 1 } });
  expect(sa.reshard).toMatchObject({ legacy_shards: 1, invalid: 1 });
  expect(await get(a.locker, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // A stale bad copy only in the Locker bucket is a ledger key the routed listing never takes from there: it passes,
  // and the marker lands in the Locker bucket (never the ledger bucket), where the edge and the drain read it.
  const b = await setup();
  await put(b.locker, legacyShard(ORG1), "{not json");
  const sb = await runMarkerTool(toolArgs("exec"), { ...deps(b), sweeperPass: passOk });
  expect(sb).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  expect(sb.reshard.legacy_shards).toBe(0);
  expect(await get(b.locker, orgFenceAuthorityKey(ROOT, ORG1))).not.toBeNull();
  expect(await get(b.ledger, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("population through the routed store: shards in the ledger bucket cover it; a copy only in the Locker bucket never counts", async () => {
  const slots = [slotRow("origin-1", "rec-1", 3), slotRow("origin-2", "rec-2", 1)];
  const setup = async () => {
    const b = twoBuckets();
    await put(b.locker, ledgerHomeKey(ROOT), homeDoc(LEDGER));
    await put(b.ledger, ledgerHomeKey(ROOT), homeDoc(LEDGER));
    return { ...b, routed: ledgerRoutedStore(b.locker, b.ledger, ROOT) };
  };
  const deps = (b: Awaited<ReturnType<typeof setup>>, revisionsWritten: number) => ({ env: routedEnv, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" },
    create: b.create, sql: fakeSql({ slotRows: slots }).sql, evidence: { ...EVIDENCE, revisionsWritten }, now: () => NOW, sweeperPass: passOk });
  // As the backfill writes them: the fence in the Locker bucket, the shards (ledger keys) in the ledger bucket.
  const a = await setup();
  const f = await fence(a.routed);
  const keys = await backfillWrites(a.routed, f, slots);
  for (const k of keys) expect(await get(a.ledger, k)).not.toBeNull();
  for (const k of keys) expect(await get(a.locker, k)).toBeNull();
  expect(await runMarkerTool(toolArgs("exec"), deps(a, 2))).toMatchObject({ orgs_written: 1, population: { expected: 2, covered: 2 } });
  // The same shards only in the Locker bucket (a stale pre-relocation copy): the routed read never takes them.
  const b = await setup();
  const fb = await fence(b.routed);
  await backfillWrites(b.locker, fb, slots);
  expect(await runMarkerTool(toolArgs("exec"), deps(b, 2))).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_incomplete: 1 }, population: { covered: 0, missing: 2 } });
  expect(await get(b.locker, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("the fork guard: a ledger bucket the Locker bucket's marker does not name refuses ledger_home_mismatch before any read; nothing written", async () => {
  const b = twoBuckets();
  await put(b.locker, ledgerHomeKey(ROOT), homeDoc("96bulls-other-000000000000"));
  await put(b.ledger, ledgerHomeKey(ROOT), homeDoc(LEDGER));
  const { sql, log } = fakeSql();
  let passes = 0;
  const err = await codeOf(runMarkerTool(toolArgs("exec"), { env: routedEnv, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" }, create: b.create,
    sql, evidence: EVIDENCE, now: () => NOW, sweeperPass: async () => { passes++; return { ok: true, ageMs: 1, receipt: { startedAtMs: NOW - 1, finishedAtMs: NOW - 1 } as never }; } } as never));
  expect(err).toBe("ledger_home_mismatch");
  expect(log).toEqual([]);
  expect(passes).toBe(0);
  expect(await get(b.locker, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("execute re-runs the ledger-home guard right before the marker PUT: a home moved mid-run refuses with its code, nothing written", async () => {
  const setup = async () => { const b = twoBuckets(); await put(b.locker, ledgerHomeKey(ROOT), homeDoc(LEDGER)); await put(b.ledger, ledgerHomeKey(ROOT), homeDoc(LEDGER)); return b; };
  // The Locker bucket's marker moves to another ledger after the start-up guard passed (here, during the sweeper check).
  const moveMidRun = (b: ReturnType<typeof twoBuckets>) => (async () => { await put(b.locker, ledgerHomeKey(ROOT), homeDoc("96bulls-other-000000000000"));
    return { ok: true, ageMs: 1, receipt: { startedAtMs: NOW - 1, finishedAtMs: NOW - 1 } as never }; }) as never;
  const deps = (b: ReturnType<typeof twoBuckets>) => ({ env: routedEnv, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" }, create: b.create,
    sql: fakeSql().sql, evidence: EVIDENCE, now: () => NOW, sweeperPass: moveMidRun(b) });
  // No clock moves: the guard runs before EVERY write, not once a minute.
  const a = await setup();
  expect(await codeOf(runMarkerTool(toolArgs("exec"), deps(a)))).toBe("ledger_home_mismatch");
  expect(await get(a.locker, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  expect(await get(a.ledger, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // A dry run writes nothing and is not guarded: it still reports (the execute is what re-checks).
  const b = await setup();
  expect(await runMarkerTool(toolArgs("dry"), deps(b))).toMatchObject({ orgs_ready: 1, orgs_refused: 0 });
  // Unmoved, the execute writes as before (through the guarded store).
  const c = await setup();
  expect(await runMarkerTool(toolArgs("exec"), { ...deps(c), sweeperPass: passOk })).toMatchObject({ orgs_written: 1 });
  expect(await get(c.locker, orgFenceAuthorityKey(ROOT, ORG1))).not.toBeNull();
});

test("execute: a TRANSIENT home-read failure at the pre-PUT recheck only (start-up guard passed) fails the run with ledger_home_unavailable, nothing written", async () => {
  for (const [bucket, failure] of [["locker", () => new ObjectStoreError("transient", "fs", "503", { status: 503 })],
    ["ledger", () => new ObjectStoreError("transient", "fs", "503", { status: 503 })], ["locker", () => new TypeError("fetch failed")]] as const) {
    const b = twoBuckets();
    await put(b.locker, ledgerHomeKey(ROOT), homeDoc(LEDGER));
    await put(b.ledger, ledgerHomeKey(ROOT), homeDoc(LEDGER));
    // The home read fails only once armed: after the start-up guard (it passes), during the sweeper check.
    let armed = false, homeReads = 0, markerPuts = 0;
    const flaky = (s: ObjectStore, fails: boolean) => wrap(s, {
      getObject: async (key, range) => {
        if (String(key) === ledgerHomeKey(ROOT)) { homeReads++; if (armed && fails) throw failure(); }
        return s.getObject(key, range);
      },
      put: async (key, body, opts) => { if (String(key) === orgFenceAuthorityKey(ROOT, ORG1)) markerPuts++; return s.put(key, body, opts); },
    });
    const locker = flaky(b.locker, bucket === "locker"), ledger = flaky(b.ledger, bucket === "ledger");
    const err = await codeOf(runMarkerTool(toolArgs("exec"), { env: routedEnv, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" },
      create: (c: { bucket: string }) => (c.bucket === LEDGER ? ledger : locker), sql: fakeSql().sql, evidence: EVIDENCE, now: () => NOW,
      sweeperPass: async (...a) => { armed = true; return passOk(...a); } }));
    expect(err).toBe("ledger_home_unavailable");
    expect(homeReads).toBeGreaterThan(2);
    expect(markerPuts).toBe(0);
    expect(await get(b.locker, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
    expect(await get(b.ledger, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
});

/** A store that behaves as `store` except where `over` says. */
const wrap = (store: ObjectStore, over: Partial<ObjectStore>): ObjectStore => new Proxy(store, {
  get: (t, k) => (k in over ? (over as any)[k] : (t as any)[k]?.bind?.(t) ?? (t as any)[k]),
});

/**
 * A clock that moves only when a test moves it, and a store that counts the marker PUTs reaching it and calls `onStopRead`
 * on each read of the deployment-wide stop (the run's start-up read is n = 1, the pre-write re-read n = 2).
 */
function clocked(onStopRead: (n: number) => void = () => {}) {
  const clock = { t: NOW };
  const base = fresh();
  const counts = { puts: 0, stopReads: 0 };
  const store = wrap(base, {
    put: async (key, body, opts) => { if (String(key) === orgFenceAuthorityKey(ROOT, ORG1)) counts.puts++; return base.put(key, body, opts); },
    getObject: async (key, range) => { if (String(key) === fenceAuthorityStopKey(ROOT)) onStopRead(++counts.stopReads); return base.getObject(key, range); },
  });
  return { clock, base, store, counts, now: () => clock.t };
}

test("the final pre-write check: a deadline crossed DURING the late reads (stop re-read, late sweeper proof) refuses at the post-read clock, zero PUT", async () => {
  const deadline = CREATED + BACKLOG_OPS_FRESH_BACKFILL_MS;
  for (const at of [deadline, deadline + 1]) {
    // (1) The clock crosses the deadline while the stop is re-read: the early check passed before that read.
    const a = clocked((n) => { if (n === 2) a.clock.t = at; });
    const sa = await exec(a.store, { now: a.now });
    expect(a.counts.stopReads).toBe(2);
    expect(sa).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { marker_deadline_passed: 1 } });
    expect(a.counts.puts).toBe(0);
    expect(await get(a.base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
    // (2) The clock crosses it inside the late sweeper proof, whose receipt stays fresh at every clock reading.
    const b = clocked();
    let calls = 0;
    const sb = await exec(b.store, { now: b.now, sweeperPass: async () => {
      calls++;
      if (calls === 2) b.clock.t = at;
      return { ok: true, ageMs: 1, receipt: { startedAtMs: b.clock.t - 1, finishedAtMs: b.clock.t - 1 } as never };
    } });
    expect(calls).toBe(2);
    expect(sb).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { marker_deadline_passed: 1 }, rearm_refusals: { stale: 0 } });
    expect(b.counts.puts).toBe(0);
    expect(await get(b.base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
});

test("the final pre-write check: a receipt that ages past rearmMaxAgeMs during the late read refuses stale at the post-read clock, zero PUT", async () => {
  const maxAge = EVIDENCE.rearmMaxAgeMs;
  // Fresh at the clock freshSweeperPass was given (finished 1 ms before it); the read itself takes longer than the max age.
  const a = clocked();
  let calls = 0;
  const sa = await exec(a.store, { now: a.now, sweeperPass: async (_s, _r, _o, nowMs) => {
    calls++;
    const receipt = { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never;
    if (calls === 2) a.clock.t = nowMs + maxAge;
    return { ok: true, ageMs: 1, receipt };
  } });
  expect(calls).toBe(2);
  expect(a.clock.t).toBeLessThan(CREATED + BACKLOG_OPS_FRESH_BACKFILL_MS);
  expect(sa).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { stale: 1 } });
  expect(a.counts.puts).toBe(0);
  expect(await get(a.base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // The first proof is re-judged after its read the same way: aged during it, the org refuses before any verification.
  const b = clocked();
  let verified = 0, firstCalls = 0;
  const sb = await exec(b.store, { now: b.now, verify: async () => { verified++; return cleanVerify(); }, sweeperPass: async (_s, _r, _o, nowMs) => {
    firstCalls++;
    b.clock.t = nowMs + maxAge;
    return { ok: true, ageMs: 1, receipt: { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never };
  } });
  expect(sb).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { stale: 1 } });
  expect(firstCalls).toBe(1);
  expect(verified).toBe(0);
  expect(b.counts.puts).toBe(0);
  // A receipt more than the future skew ahead of the write-time clock: future, zero PUT.
  const c = clocked();
  let cCalls = 0;
  const sc = await exec(c.store, { now: c.now, sweeperPass: async (_s, _r, _o, nowMs) => {
    cCalls++;
    return { ok: true, ageMs: 0, receipt: { startedAtMs: cCalls === 2 ? nowMs + REARM_RECEIPT_FUTURE_SKEW_MS + 1 : nowMs - 1, finishedAtMs: cCalls === 2 ? nowMs + REARM_RECEIPT_FUTURE_SKEW_MS + 1 : nowMs - 1 } as never };
  } });
  expect(sc).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { future: 1 } });
  expect(c.counts.puts).toBe(0);
});

test("the final pre-write check fails closed: a proven pass whose receipt has no valid startedAtMs or finishedAtMs refuses malformed, zero PUT", async () => {
  const S = NOW - 1;
  for (const receipt of [{}, undefined, null, { startedAtMs: S, finishedAtMs: "1800000000000" }, { startedAtMs: S, finishedAtMs: NOW - 0.5 },
    { startedAtMs: S, finishedAtMs: 0 }, { startedAtMs: S, finishedAtMs: Number.NaN }, { startedAtMs: S }, { finishedAtMs: S },
    { startedAtMs: "1800000000000", finishedAtMs: S }, { startedAtMs: 0, finishedAtMs: S }, { startedAtMs: Number.NaN, finishedAtMs: S }]) {
    for (const which of [1, 2]) {
      const a = clocked();
      let calls = 0, verified = 0;
      const s = await exec(a.store, { now: a.now, verify: async () => { verified++; return cleanVerify(); }, sweeperPass: async (_s, _r, _o, nowMs) => {
        calls++;
        return { ok: true, ageMs: 1, receipt: (calls === which ? receipt : { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 }) as never };
      } });
      expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { malformed: 1 } });
      expect(calls).toBe(which);
      expect(verified).toBe(which === 1 ? 0 : 1);
      expect(a.counts.puts).toBe(0);
      expect(await get(a.base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
    }
  }
  // A dry run fails closed on it too.
  expect(await run(fresh(), { sweeperPass: async () => ({ ok: true, ageMs: 1, receipt: {} as never }) }))
    .toMatchObject({ orgs_ready: 0, orgs_refused: 1, rearm_refusals: { malformed: 1 } });
});

test("the final pre-write check, control: no clock advance writes once at NOW; a small advance during the late reads writes at the post-read clock", async () => {
  const a = clocked();
  expect(await exec(a.store, { now: a.now })).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  expect(a.counts.puts).toBe(1);
  expect(JSON.parse((await get(a.base, orgFenceAuthorityKey(ROOT, ORG1)))!)).toEqual(orgMarkerDoc(ORG1, NOW));
  // The clock moves during the stop re-read and the late proof, both bounds still met: written, writtenAtMs the writeAt reading.
  const b = clocked((n) => { if (n === 2) b.clock.t += 7; });
  let calls = 0;
  const sb = await exec(b.store, { now: b.now, sweeperPass: async (_s, _r, _o, nowMs) => {
    calls++;
    const receipt = { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never;
    if (calls === 2) b.clock.t += 5;
    return { ok: true, ageMs: 1, receipt };
  } });
  expect(sb).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  expect(b.counts.puts).toBe(1);
  expect(JSON.parse((await get(b.base, orgFenceAuthorityKey(ROOT, ORG1)))!).writtenAtMs).toBe(NOW + 12);
});

test("the create-only race: lost to a valid marker for the org is present; to anything else, or to nothing on the re-read, a conflict", async () => {
  for (const [winner, want] of [[JSON.stringify(orgMarkerDoc(ORG1, NOW - 9)), "present"], [JSON.stringify(orgMarkerDoc(ORG2, NOW - 9)), "marker_conflict"],
    ["{}", "marker_conflict"]] as const) {
    const base = fresh();
    // Another writer lands between our read (absent) and our create-only put.
    const store = wrap(base, {
      put: async (key, body, opts) => {
        if (String(key) === orgFenceAuthorityKey(ROOT, ORG1) && opts?.ifNoneMatch) await put(base, String(key), winner);
        return base.put(key, body, opts);
      },
    });
    const s = await exec(store);
    if (want === "present") expect(s).toMatchObject({ orgs_present: 1, orgs_refused: 0, orgs_written: 0 });
    else expect(s).toMatchObject({ orgs_refused: 1, refused_codes: { marker_conflict: 1 } });
    expect(await get(base, orgFenceAuthorityKey(ROOT, ORG1))).toBe(winner);
  }
  // S3's 409 (a concurrent conditional write) with nothing there on the re-read: a conflict, nothing written.
  for (const code of ["precondition_failed", "already_exists"] as const) {
    const base = fresh();
    const s = await exec(wrap(base, { put: async (key, body, opts) => {
      if (String(key) === orgFenceAuthorityKey(ROOT, ORG1)) throw new ObjectStoreError(code, "s3", "conflict");
      return base.put(key, body, opts);
    } }));
    expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { marker_conflict: 1 } });
    expect(await get(base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  const failing = wrap(fresh(), { put: async () => { throw new ObjectStoreError("access_denied" as never, "fs", "denied"); } });
  expect(await exec(failing)).toMatchObject({ orgs_refused: 1, refused_codes: { marker_write_failed: 1 } });
});

test("readback and reads: a marker that reads back different refuses; an unreadable key refuses; the stop unreadable refuses the run", async () => {
  const base = fresh();
  let puts = 0;
  const lying = wrap(base, {
    put: async (key, body, opts) => { puts++; return base.put(key, body, opts); },
    getObject: async (key) => {
      if (puts > 0 && String(key) === orgFenceAuthorityKey(ROOT, ORG1)) {
        const o = await base.getObject(key);
        return { ...o, body: new Response(JSON.stringify({ ...orgMarkerDoc(ORG1, NOW), writtenAtMs: NOW + 1 })).body! } as never;
      }
      return base.getObject(key);
    },
  });
  expect(await exec(lying)).toMatchObject({ orgs_refused: 1, refused_codes: { marker_readback_mismatch: 1 } });
  const unreadable = wrap(fresh(), {
    getObject: async (key) => {
      if (String(key).includes("/fence-authority/1111")) throw new ObjectStoreError("unavailable" as never, "fs", "x");
      throw new ObjectStoreError("not_found", "fs", "x");
    },
  });
  expect(await run(unreadable)).toMatchObject({ orgs_refused: 1, refused_codes: { marker_unreadable: 1 } });
  const stopDown = wrap(fresh(), { getObject: async () => { throw new ObjectStoreError("unavailable" as never, "fs", "x"); } });
  expect(await codeOf(run(stopDown))).toBe("marker_stop_unreadable");
});

test("readback: a failed GET is retried; never confirmed is marker_write_unconfirmed (never written), and a rerun finds the marker present", async () => {
  const key = orgFenceAuthorityKey(ROOT, ORG1);
  /** `base` with the marker's GETs after the PUT failing `failures` times. */
  const flaky = (base: ObjectStore, failures: number) => {
    let puts = 0, gets = 0;
    const store = wrap(base, {
      put: async (k, body, opts) => { if (String(k) === key) puts++; return base.put(k, body, opts); },
      getObject: async (k, range) => {
        if (puts > 0 && String(k) === key && gets++ < failures) throw new ObjectStoreError("unavailable" as never, "s3", "x");
        return base.getObject(k, range);
      },
    });
    return { store, gets: () => gets };
  };
  // Fails fewer times than the attempts: confirmed on a retry, written.
  const a = fresh(), fa = flaky(a, MARKER_READBACK_ATTEMPTS - 1);
  expect(await exec(fa.store, { readbackDelayMs: 0 })).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  expect(fa.gets()).toBe(MARKER_READBACK_ATTEMPTS);
  // Fails every attempt: unconfirmed, a refusal (the run fails), though the marker is durably there.
  const b = fresh(), fb = flaky(b, MARKER_READBACK_ATTEMPTS);
  const sb = await exec(fb.store, { readbackDelayMs: 0 });
  expect(sb).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { marker_write_unconfirmed: 1, marker_readback_mismatch: 0 } });
  expect(markerRunPassed(sb)).toBe(false);
  expect(fb.gets()).toBe(MARKER_READBACK_ATTEMPTS);
  expect(JSON.parse((await get(b, key))!)).toEqual(orgMarkerDoc(ORG1, NOW));
  // Rerunning the marker confirms it: present, nothing rewritten.
  expect(await run(b)).toMatchObject({ orgs_present: 1, orgs_refused: 0 });
  expect(await exec(b, { now: () => NOW + 9 })).toMatchObject({ orgs_present: 1, orgs_written: 0, orgs_refused: 0 });
  expect(JSON.parse((await get(b, key))!).writtenAtMs).toBe(NOW);
  // A readback that RETURNS a different doc is final: marker_readback_mismatch on the first read, no retry.
  const c = fresh();
  let cputs = 0, cgets = 0;
  const lying = wrap(c, {
    put: async (k, body, opts) => { if (String(k) === key) cputs++; return c.put(k, body, opts); },
    getObject: async (k, range) => {
      if (cputs > 0 && String(k) === key) { cgets++; return { ...(await c.getObject(k, range)), body: new Response(JSON.stringify(orgMarkerDoc(ORG2, NOW))).body! } as never; }
      return c.getObject(k, range);
    },
  });
  expect(await exec(lying, { readbackDelayMs: 0 })).toMatchObject({ orgs_refused: 1, refused_codes: { marker_readback_mismatch: 1, marker_write_unconfirmed: 0 } });
  expect(cgets).toBe(1);
});

test("a PUT whose ack is lost: read back; our exact bytes are written, nothing there is marker_write_failed, unreadable is marker_write_unconfirmed", async () => {
  const key = orgFenceAuthorityKey(ROOT, ORG1);
  /** The PUT lands (or not), then throws a transport error; the marker's GETs after it fail `failures` times. */
  const ackLost = (base: ObjectStore, lands: boolean, failures = 0, other?: string) => {
    let putTried = false, gets = 0;
    return wrap(base, {
      put: async (k, body, opts) => {
        if (String(k) !== key) return base.put(k, body, opts);
        putTried = true;
        if (other !== undefined) await put(base, key, other);
        else if (lands) await base.put(k, body, opts);
        throw new ObjectStoreError("transient" as never, "s3", "connection reset");
      },
      getObject: async (k, range) => {
        if (putTried && String(k) === key && gets++ < failures) throw new ObjectStoreError("unavailable" as never, "s3", "x");
        return base.getObject(k, range);
      },
    });
  };
  const a = fresh();
  expect(await exec(ackLost(a, true), { readbackDelayMs: 0 })).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  expect(JSON.parse((await get(a, key))!)).toEqual(orgMarkerDoc(ORG1, NOW));
  const b = fresh();
  expect(await exec(ackLost(b, false), { readbackDelayMs: 0 })).toMatchObject({ orgs_written: 0, refused_codes: { marker_write_failed: 1 } });
  expect(await get(b, key)).toBeNull();
  const c = fresh();
  const sc = await exec(ackLost(c, true, MARKER_READBACK_ATTEMPTS), { readbackDelayMs: 0 });
  expect(sc).toMatchObject({ orgs_written: 0, refused_codes: { marker_write_unconfirmed: 1 } });
  expect(markerRunPassed(sc)).toBe(false);
  // Some other writer's object there instead: create-only, so not ours; as a lost race.
  expect(await exec(ackLost(fresh(), false, 0, JSON.stringify(orgMarkerDoc(ORG1, NOW - 5))), { readbackDelayMs: 0 })).toMatchObject({ orgs_present: 1, orgs_written: 0, orgs_refused: 0 });
  expect(await exec(ackLost(fresh(), false, 0, "{}"), { readbackDelayMs: 0 })).toMatchObject({ orgs_written: 0, refused_codes: { marker_conflict: 1 } });
});

test("run refusals before any read: scope, attestations, evidence, key root", async () => {
  const store = fresh();
  for (const orgs of [[], [ORG1, ORG1], [ORG2.toUpperCase()], ["org-1"], Array.from({ length: 65 }, (_, i) => `${String(i).padStart(8, "0")}-2222-4333-8444-555555555555`)])
    expect(await codeOf(run(store, { orgs }))).toBe("marker_scope");
  // An execute needs exactly the two tokens (rearm_sweeper_live is proven, never attested); a dry run none.
  for (const attested of [[], ["worker_http_admission_off"], [...ATTESTED, "rearm_sweeper_live"], [ATTESTED[0]!, ATTESTED[0]!], ["Worker_http_admission_off", ATTESTED[1]!]])
    expect(await codeOf(exec(store, { attested }))).toBe("marker_attestation");
  expect(await codeOf(run(store, { attested: ATTESTED }))).toBe("marker_attestation");
  for (const evidence of [{ ...EVIDENCE, fingerprint: { ...FP, slots_hash: -1 } }, { ...EVIDENCE, fingerprint: { ...FP, extra: 1 } as never },
    { ...EVIDENCE, revisionsWritten: -1 }, { ...EVIDENCE, revisionsWritten: "5" as never }, { ...EVIDENCE, catchupCreatedMs: 0 }, { ...EVIDENCE, rearmMaxAgeMs: 0 }, { ...EVIDENCE, rearm: null as never },
    { ...EVIDENCE, rearmMaxAgeMs: BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS * 1000 + 1 }])
    expect(await codeOf(exec(store, { evidence }))).toBe("marker_evidence");
  expect(await codeOf(run(store, { keyRoot: "../x" }))).toBe("marker_key_root");
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("the CLI: strict argv; the attest clause on --execute only; the stdin evidence; through the tool's stores to the same marker", async () => {
  const base = ["--bucket", BUCKET, "--region", "us-east-1", "--catchup-created-ms", String(CREATED), "--org", ORG1];
  expect(parseMarkerArgs(["--dry-run", ...base])).toEqual({ mode: "dry_run", bucket: BUCKET, region: "us-east-1", orgs: [ORG1], attested: [], catchupCreatedMs: CREATED });
  expect(parseMarkerArgs(["--execute", ...base, "--kms-key-arn", KMS, "--attest", MARKER_ATTEST_CLAUSE]))
    .toEqual({ mode: "execute", bucket: BUCKET, region: "us-east-1", orgs: [ORG1], kmsKeyArn: KMS, attested: ATTESTED, catchupCreatedMs: CREATED });
  for (const argv of [
    base, ["--dry-run", "--execute", ...base], ["--dry-run", "--dry-run", ...base], ["--dry-run", "--bucket", BUCKET, "--region", "us-east-1", "--catchup-created-ms", "1"],
    ["--dry-run", ...base, "--org", ORG1], ["--dry-run", ...base, "--org", "ORG"], ["--dry-run", ...base, "--kms-key-arn", KMS],
    ["--dry-run", ...base, "--attest", MARKER_ATTEST_CLAUSE], ["--execute", ...base, "--kms-key-arn", KMS],
    ["--execute", ...base, "--kms-key-arn", KMS, "--attest", `${MARKER_ATTEST_CLAUSE},rearm_sweeper_live`], ["--execute", ...base, "--attest", MARKER_ATTEST_CLAUSE],
    ["--dry-run", ...base, "--checkpoint-file", "x"], ["--dry-run", ...base, "positional"],
    ["--dry-run", "--bucket", BUCKET, "--region", "us-east-1", "--org", ORG1], ["--dry-run", "--bucket", BUCKET, "--region", "us-east-1", "--org", ORG1, "--catchup-created-ms", "0"],
  ]) expect(() => parseMarkerArgs(argv)).toThrow();
  // The stdin evidence (scripts/backlog-ops.ts MarkerStdin) maps onto the library's.
  const stdin = { fingerprint: FP, revisionsWritten: 4, rearm: { bucket: BUCKET, ledgerBucket: null, namespace: "sessions", cronJobName: "rearm-sweeper",
    imageDigests: [`sha256:${"a".repeat(64)}`], maxAgeMs: 900_000 } };
  expect(parseMarkerStdin(stdin, CREATED)).toEqual({ fingerprint: FP, revisionsWritten: 4, catchupCreatedMs: CREATED, rearmMaxAgeMs: 900_000,
    rearm: { bucket: BUCKET, ledgerBucket: null, writer: { namespace: "sessions", cronJobName: "rearm-sweeper" }, revisions: { imageDigests: [`sha256:${"a".repeat(64)}`] } } });
  for (const bad of [null, {}, { ...stdin, extra: 1 }, { ...stdin, rearm: undefined }, { ...stdin, revisionsWritten: "4" }, { ...stdin, rearm: { ...stdin.rearm, maxAgeMs: 1.5 } }])
    expect(() => parseMarkerStdin(bad, CREATED)).toThrow();
  const store = fresh();
  const s = await runMarkerTool(toolArgs("exec"), { env: {}, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" }, create: () => store,
    sql: fakeSql().sql, evidence: EVIDENCE, now: () => NOW });
  // Without an injected check the real freshSweeperPass runs: no receipt in this store (the org is not covered), so no marker.
  expect(s).toMatchObject({ orgs_refused: 1, refused_codes: { rearm_sweeper_org_not_covered: 1 }, rearm_refusals: { not_covered: 1 } });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("preWrite (the tool's home guard) runs after the late reads and BEFORE the final check: time it takes counts, zero PUT", async () => {
  const deadline = CREATED + BACKLOG_OPS_FRESH_BACKFILL_MS;
  // The guard's own reads carry the clock past the catch-up deadline: refused, nothing written.
  const a = clocked();
  let guardCalls = 0;
  const sa = await exec(a.store, { now: a.now, sweeperPass: async (_s, _r, _o, nowMs) => ({ ok: true, ageMs: 1, receipt: { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never }),
    preWrite: async () => { guardCalls++; a.clock.t = deadline; } });
  expect(guardCalls).toBe(1);
  expect(sa).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { marker_deadline_passed: 1 } });
  expect(a.counts.puts).toBe(0);
  expect(await get(a.base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // ... or past the late receipt's max age: refused stale, nothing written.
  const b = clocked();
  const sb = await exec(b.store, { now: b.now, sweeperPass: async (_s, _r, _o, nowMs) => ({ ok: true, ageMs: 1, receipt: { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never }),
    preWrite: async () => { b.clock.t += EVIDENCE.rearmMaxAgeMs; } });
  expect(sb).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { stale: 1 } });
  expect(b.counts.puts).toBe(0);
  // A throwing guard aborts the run with its error; nothing written.
  const c = clocked();
  await expect(exec(c.store, { now: c.now, preWrite: async () => { throw new Error("ledger_home_unavailable"); } })).rejects.toThrow("ledger_home_unavailable");
  expect(c.counts.puts).toBe(0);
  // Ordering: the guard runs after both sweeper proofs, once, and a dry run never calls it.
  const order: string[] = [];
  const d = clocked();
  expect(await exec(d.store, { now: d.now, sweeperPass: async (_s, _r, _o, nowMs) => { order.push("sweeper"); return { ok: true, ageMs: 1, receipt: { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never }; },
    preWrite: async () => { order.push("preWrite"); } })).toMatchObject({ orgs_written: 1 });
  expect(order).toEqual(["sweeper", "sweeper", "preWrite"]);
  let dryGuard = 0;
  expect(await run(clocked().store, { preWrite: async () => { dryGuard++; } })).toMatchObject({ orgs_ready: 1 });
  expect(dryGuard).toBe(0);
});

test("full guarded execute path: time the pre-PUT home-guard reads take is judged at the PUT (deadline, receipt age), physical PUTs counted", async () => {
  const deadline = CREATED + BACKLOG_OPS_FRESH_BACKFILL_MS;
  // Each case: after the start-up guard (and during the run's late phase), every read of the ledger-home marker in
  // either bucket advances the clock by `step`; the marker PUTs that reach the real stores are counted.
  const runCase = async (step: (t: number, n: number) => number) => {
    const b = twoBuckets();
    await put(b.locker, ledgerHomeKey(ROOT), homeDoc(LEDGER));
    await put(b.ledger, ledgerHomeKey(ROOT), homeDoc(LEDGER));
    const clock = { t: NOW };
    let armed = false, sweeperCalls = 0, markerPuts = 0, homeReadsArmed = 0;
    const timed = (s: ObjectStore) => wrap(s, {
      getObject: async (key, range) => {
        if (armed && String(key) === ledgerHomeKey(ROOT)) { homeReadsArmed++; clock.t = step(clock.t, homeReadsArmed); }
        return s.getObject(key, range);
      },
      put: async (key, body, opts) => { if (String(key) === orgFenceAuthorityKey(ROOT, ORG1)) markerPuts++; return s.put(key, body, opts); },
    });
    const locker = timed(b.locker), ledger = timed(b.ledger);
    const summary = await runMarkerTool(toolArgs("exec"), { env: routedEnv, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" },
      create: (c: { bucket: string }) => (c.bucket === LEDGER ? ledger : locker), sql: fakeSql().sql, evidence: EVIDENCE, now: () => clock.t,
      // Arm after the late (second) sweeper proof: only the pre-PUT home guard's reads move the clock.
      sweeperPass: async (_s, _r, _o, nowMs) => { if (++sweeperCalls === 2) armed = true; return { ok: true, ageMs: 1, receipt: { startedAtMs: nowMs - 1, finishedAtMs: nowMs - 1 } as never }; } });
    return { summary, markerPuts, homeReadsArmed, clock, b };
  };
  // The guard's reads carry the clock to the catch-up deadline: refused at the PUT, no physical PUT.
  const a = await runCase(() => deadline);
  expect(a.homeReadsArmed).toBeGreaterThan(0);
  expect(a.summary).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { marker_deadline_passed: 1 } });
  expect(a.markerPuts).toBe(0);
  expect(await get(a.b.locker, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // ... or past the late receipt's max age (still before the deadline): refused stale, no physical PUT.
  const s = await runCase((t, n) => (n === 1 ? t + EVIDENCE.rearmMaxAgeMs : t));
  expect(s.clock.t).toBeLessThan(deadline);
  expect(s.summary).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { stale: 1 } });
  expect(s.markerPuts).toBe(0);
  // Control: a small advance still writes, once, and the marker carries the post-guard clock sample.
  const c = await runCase((t) => t + 1);
  expect(c.summary).toMatchObject({ orgs_written: 1 });
  expect(c.markerPuts).toBe(1);
  const raw = (await get(c.b.locker, orgFenceAuthorityKey(ROOT, ORG1))) as unknown;
  const doc = JSON.parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw as Uint8Array));
  expect(doc.writtenAtMs).toBe(c.clock.t);
  expect(c.clock.t).toBeGreaterThan(NOW);
});


test("a buffered cohort preflights each org before writing, with results in the sorted scope order", async () => {
  const store = fresh();
  const orgs = [ORG2, ORG1];
  await put(store, orgFenceAuthorityKey(ROOT, ORG2), {});
  const refused = await exec(store, { orgs });
  expect(refused.org_results).toEqual({
    org_0: { verdict: "refused", code: "marker_cohort_refused" },
    org_1: { verdict: "refused", code: "marker_invalid_present" },
  });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  await store.delete(objectKey(orgFenceAuthorityKey(ROOT, ORG2)));
  const written = await exec(store, { orgs });
  expect(markerRunPassed(written)).toBe(true);
  expect(written.org_results).toEqual({ org_0: { verdict: "written" }, org_1: { verdict: "written" } });
  const receipt = JSON.stringify(countsOnly(written));
  expect(receipt).not.toContain(ORG1);
  expect(receipt).not.toContain(ORG2);
  expect((await exec(store, { orgs })).orgs_present).toBe(2);
});

test("empty-ledger and multi-org CLI execution require a digest for the exact org set", () => {
  const argv = ["--execute", "--bucket", BUCKET, "--region", "us-east-1", "--kms-key-arn", KMS,
    "--attest", MARKER_ATTEST_CLAUSE, "--org", ORG2, "--org", ORG1, "--empty-ledger"];
  const digest = backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG1},${ORG2}` }).id;
  expect(() => parseMarkerArgs(argv)).toThrow(/attest-scope/);
  expect(() => parseMarkerArgs([...argv, "--attest-scope", backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }).id])).toThrow(/attest-scope/);
  expect(parseMarkerArgs([...argv, "--attest-scope", digest]).catchupCreatedMs).toBeNull();
  const tooMany = Array.from({ length: 64 }, (_, i) => ["--org", `${String(i).padStart(8, "0")}-2222-4333-8444-555555555555`]).flat();
  expect(() => parseMarkerArgs([...argv, ...tooMany, "--attest-scope", digest])).toThrow(/one to 64/);
});


test("a cohort preserves indexed results after a late guard failure and can retry create-only", async () => {
  const store = fresh();
  const orgs = [ORG1, ORG2];
  let writes = 0;
  const result = await exec(store, { orgs, preWrite: async () => {
    if (++writes === 2) throw new Error("synthetic guard refusal");
  } });
  expect(result.org_results).toEqual({
    org_0: { verdict: "written" },
    org_1: { verdict: "refused", code: "marker_prewrite_failed" },
  });
  expect(markerRunPassed(result)).toBe(false);
  const retried = await exec(store, { orgs });
  expect(retried.org_results).toEqual({ org_0: { verdict: "present" }, org_1: { verdict: "written" } });
  expect(markerRunPassed(retried)).toBe(true);
});

// ---- the real freshSweeperPass against real pass receipts in the marker's store ----

const JOB_UID = "0f0e0d0c-0b0a-4908-8706-050403020100";
const sweeperReceipt = (org: string, startedAtMs: number, finishedAtMs = startedAtMs + 1000, over: Partial<RearmPassReceipt> = {}): RearmPassReceipt => ({
  v: 1, kind: "rearm-sweeper-pass", org, enabled: true, dryRun: false, complete: true, fromStart: true, failures: 0, startedAtMs, finishedAtMs,
  scopeHash: rearmScopeHash(rearmScopes(ROOT, org === REARM_ALL_ORGS ? null : [org])), scopes: 1, keyRoot: ROOT, bucketHash: rearmBucketHash(REARM.bucket),
  revision: { imageDigest: `sha256:${"a".repeat(64)}` }, workload: { namespace: "sessions", cronJobName: "rearm-sweeper", jobName: "rearm-sweeper-1", jobUid: JOB_UID },
  counts: { listed: 0, erased: 0, superseded: 0, alreadyDone: 0, pending: 0, resetRunning: 0, reenabled: 0, fenceAbsent: 0, fenceUnreadable: 0, corrupt: 0,
    ownerMissing: 0, machineMismatch: 0, machineUnbound: 0, layoutCollision: 0, layoutScanTooLarge: 0, machineDerived: 0, emptyUnbound: 0, deferred: 0, gone: 0,
    failed: 0, wouldErase: 0, wouldSupersede: 0, versions: 0 },
  ...over,
});
/** An execute with the real sweeper check (no sweeperPass injected). */
const execReal = (store: ObjectStore, over: Partial<MarkerRunOptions> = {}) => exec(store, { sweeperPass: undefined, ...over });

test("real receipts: an org with its own fresh receipt, or covered only by .all, is written; neither is rearm_sweeper_org_not_covered", async () => {
  const own = clocked();
  await writeRearmPassReceipt(own.base, sweeperReceipt(ORG1, NOW - 60_000));
  expect(await execReal(own.store, { now: own.now })).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  const all = clocked();
  await writeRearmPassReceipt(all.base, sweeperReceipt(REARM_ALL_ORGS, NOW - 60_000));
  expect(await execReal(all.store, { now: all.now })).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  // Another org's receipt does not cover ORG1.
  const other = clocked();
  await writeRearmPassReceipt(other.base, sweeperReceipt(ORG2, NOW - 60_000));
  expect(await execReal(other.store, { now: other.now })).toMatchObject({ orgs_written: 0, orgs_refused: 1,
    refused_codes: { rearm_sweeper_org_not_covered: 1 }, rearm_refusals: { not_covered: 1 } });
  expect(other.counts.puts).toBe(0);
  // ORG1's own stale receipt falls through to a fresh .all: written.
  const both = clocked();
  await writeRearmPassReceipt(both.base, sweeperReceipt(ORG1, NOW - EVIDENCE.rearmMaxAgeMs - 1));
  await writeRearmPassReceipt(both.base, sweeperReceipt(REARM_ALL_ORGS, NOW - 60_000));
  expect(await execReal(both.store, { now: both.now })).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  // Stale own and stale .all: refused stale, zero PUT.
  const bothStale = clocked();
  await writeRearmPassReceipt(bothStale.base, sweeperReceipt(ORG1, NOW - EVIDENCE.rearmMaxAgeMs - 1));
  await writeRearmPassReceipt(bothStale.base, sweeperReceipt(REARM_ALL_ORGS, NOW - EVIDENCE.rearmMaxAgeMs - 1));
  expect(await execReal(bothStale.store, { now: bothStale.now })).toMatchObject({ orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { stale: 1 } });
  expect(bothStale.counts.puts).toBe(0);
  // A mismatched own receipt decides even with a fresh .all beside it.
  const misOwn = clocked();
  await writeRearmPassReceipt(misOwn.base, sweeperReceipt(ORG1, NOW - 60_000, NOW - 59_000, { revision: { imageDigest: `sha256:${"c".repeat(64)}` } }));
  await writeRearmPassReceipt(misOwn.base, sweeperReceipt(REARM_ALL_ORGS, NOW - 60_000));
  expect(await execReal(misOwn.store, { now: misOwn.now })).toMatchObject({ orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { mismatch: 1 } });
  expect(misOwn.counts.puts).toBe(0);
  // Wrong CronJob, namespace or image: mismatch, never written.
  for (const over of [{ workload: { namespace: "sessions", cronJobName: "impostor", jobName: "impostor-1", jobUid: JOB_UID } },
    { workload: { namespace: "other", cronJobName: "rearm-sweeper", jobName: "rearm-sweeper-1", jobUid: JOB_UID } },
    { revision: { imageDigest: `sha256:${"c".repeat(64)}` } }] as Partial<RearmPassReceipt>[]) {
    const c = clocked();
    await writeRearmPassReceipt(c.base, sweeperReceipt(ORG1, NOW - 60_000, NOW - 59_000, over));
    expect(await execReal(c.store, { now: c.now })).toMatchObject({ orgs_written: 0, rearm_refusals: { mismatch: 1 } });
    expect(c.counts.puts).toBe(0);
  }
});

test("real receipts, the pre-PUT boundary: valid at the pre-check, expired before the PUT, refuses with zero PUT", async () => {
  const maxAge = EVIDENCE.rearmMaxAgeMs;
  // The receipt's pass started exactly maxAge before the pre-check (inclusive: still fresh); verification takes 1 ms.
  const a = clocked();
  await writeRearmPassReceipt(a.base, sweeperReceipt(ORG1, NOW - maxAge, NOW - maxAge + 1000));
  let verified = 0;
  const sa = await execReal(a.store, { now: a.now, verify: async () => { verified++; a.clock.t += 1; return cleanVerify(); } });
  expect(verified).toBe(1);
  expect(sa).toMatchObject({ orgs_written: 0, orgs_refused: 1, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { stale: 1 } });
  expect(a.counts.puts).toBe(0);
  expect(await get(a.base, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // Control: the same receipt without the 1 ms is written (the boundary is inclusive).
  const b = clocked();
  await writeRearmPassReceipt(b.base, sweeperReceipt(ORG1, NOW - maxAge, NOW - maxAge + 1000));
  expect(await execReal(b.store, { now: b.now })).toMatchObject({ orgs_written: 1 });
  // An .all receipt the same way.
  const c = clocked();
  await writeRearmPassReceipt(c.base, sweeperReceipt(REARM_ALL_ORGS, NOW - maxAge, NOW - maxAge + 1000));
  expect(await execReal(c.store, { now: c.now, verify: async () => { c.clock.t += 1; return cleanVerify(); } }))
    .toMatchObject({ orgs_written: 0, rearm_refusals: { stale: 1 } });
  expect(c.counts.puts).toBe(0);
});

test("real receipts are re-read from the store right before the PUT: a scope change after the pre-check refuses, zero PUT", async () => {
  // Between the pre-check and the PUT the covering receipt goes away (here: its pointer replaced by garbage).
  const a = clocked();
  await writeRearmPassReceipt(a.base, sweeperReceipt(ORG1, NOW - 60_000));
  const sa = await execReal(a.store, { now: a.now, verify: async () => { await put(a.base, rearmPassLatestKey(ROOT, ORG1), "{nope"); return cleanVerify(); } });
  expect(sa).toMatchObject({ orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { malformed: 1 } });
  expect(a.counts.puts).toBe(0);
  // Covered by .all at the pre-check; a mismatched per-org receipt appears before the PUT and now decides.
  const b = clocked();
  await writeRearmPassReceipt(b.base, sweeperReceipt(REARM_ALL_ORGS, NOW - 60_000));
  const sb = await execReal(b.store, { now: b.now, verify: async () => {
    await writeRearmPassReceipt(b.base, sweeperReceipt(ORG1, NOW - 30_000, NOW - 29_000, { revision: { imageDigest: `sha256:${"c".repeat(64)}` } }));
    return cleanVerify(); } });
  expect(sb).toMatchObject({ orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { mismatch: 1 } });
  expect(b.counts.puts).toBe(0);
  // A future-dated start beyond the 30 s skew refuses at the pre-check.
  const c = clocked();
  await writeRearmPassReceipt(c.base, sweeperReceipt(ORG1, NOW + REARM_RECEIPT_FUTURE_SKEW_MS + 1, NOW + REARM_RECEIPT_FUTURE_SKEW_MS + 2));
  expect(await execReal(c.store, { now: c.now })).toMatchObject({ orgs_written: 0, rearm_refusals: { future: 1 } });
  expect(c.counts.puts).toBe(0);
});

test("the receipt max age is capped in the library too: above BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS refuses marker_evidence; at it runs", async () => {
  expect(BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS).toBe(1800);
  expect(await codeOf(exec(fresh(), { evidence: { ...EVIDENCE, rearmMaxAgeMs: 1_800_001 } }))).toBe("marker_evidence");
  expect(await exec(fresh(), { evidence: { ...EVIDENCE, rearmMaxAgeMs: 1_800_000 } })).toMatchObject({ orgs_written: 1 });
});


test("unreadable causes: each swallowed throw is counted by closed class, the refusal is unchanged, stderr names only stage and class", async () => {
  // The class matrix: AWS SDK metadata, S3 codes, KMS, throttling, timeouts, network, memory, SQL and fallthrough.
  const cases: [unknown, string][] = [
    [Object.assign(new Error("Access Denied"), { name: "AccessDenied", $metadata: { httpStatusCode: 403 } }), "access_denied"],
    [Object.assign(new Error("x"), { name: "NoSuchKey", $metadata: { httpStatusCode: 404 } }), "not_found"],
    [Object.assign(new Error("The ciphertext refers to a customer master key that does not exist"), { name: "KMS.NotFoundException", $metadata: { httpStatusCode: 403 } }), "kms"],
    [Object.assign(new Error("x"), { name: "SlowDown", $metadata: { httpStatusCode: 503 } }), "throttled"],
    [Object.assign(new Error("The operation was aborted"), { name: "AbortError" }), "timeout"],
    [Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }), "network"],
    [new RangeError("Invalid array length"), "memory"],
    [Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014", severity: "ERROR" }), "timeout"],
    [Object.assign(new Error("relation does not exist"), { code: "42P01", severity: "ERROR" }), "sql"],
    [new SyntaxError("Unexpected token n in JSON"), "other"],
    ["a string", "other"], [null, "other"],
    [new ObjectStoreError("unauthorized", "s3", "x", { status: 403 }), "access_denied"],
    [new ObjectStoreError("transient", "s3", "x", { status: 503 }), "throttled"],
  ];
  for (const [e, want] of cases) expect([String((e as any)?.name ?? e), markerErrorClass(e)]).toEqual([String((e as any)?.name ?? e), want]);
  for (const [, want] of cases) expect(MARKER_ERROR_CLASSES).toContain(want as never);

  const lines: string[] = [];
  const orig = console.error;
  console.error = (...a: unknown[]) => { lines.push(a.map(String).join(" ")); };
  try {
    // The legacy layout verify throws a 403: refused revision_layout_unreadable, counted under layout_verify.access_denied.
    const denied = Object.assign(new Error("Access Denied for 96bulls/.admission-inbox/secret-org/"), { name: "AccessDenied", $metadata: { httpStatusCode: 403 } });
    const a = await exec(fresh(), { verify: (async () => { throw denied; }) as MarkerRunOptions["verify"] });
    expect(a).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unreadable: 1 },
      unreadable_causes: { layout_verify: { access_denied: 1 }, population: { other: 0 }, controls: { other: 0 } } });
    // The population read throws (a revision shard GET denied by KMS): refused revision_layout_unreadable, counted under population.kms.
    const u = fresh();
    const fu = await fence(u);
    await backfillWrites(u, fu, [slotRow("origin-1", "rec-1", 3)]);
    const kms = Object.assign(new Error("KMS.KMSInvalidStateException"), { name: "KMS.KMSInvalidStateException", $metadata: { httpStatusCode: 400 } });
    const shardDenied = wrap(u, { getObject: (async (key: any, ...rest: any[]) => {
      if (String(key).includes("/ledger/revisions/")) throw kms;
      return (u as any).getObject(key, ...rest);
    }) as ObjectStore["getObject"] });
    // The legacy layout verify is stubbed clean so the throw lands in the population read (the real verify also reads shards).
    const b = await popRun(shardDenied, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1, { verify: cleanVerify as MarkerRunOptions["verify"] });
    // The ledger reader wraps a non-store throw as ledger_store_error (storeFailure), so the population reports it
    // through its closed ledger code; a store 403 through the ledger is access_denied (below).
    expect(b).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_unreadable: 1 },
      unreadable_causes: { layout_verify: { kms: 0 } }, unreadable_ledger_codes: { ledger_store_error: 1 } });
    const denied403 = wrap(u, { getObject: (async (key: any, ...rest: any[]) => {
      if (String(key).includes("/ledger/revisions/")) throw new ObjectStoreError("unauthorized", "s3", "denied", { status: 403 });
      return (u as any).getObject(key, ...rest);
    }) as ObjectStore["getObject"] });
    const b3 = await popRun(denied403, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1, { verify: cleanVerify as MarkerRunOptions["verify"] });
    expect(b3).toMatchObject({ refused_codes: { revision_layout_unreadable: 1 }, unreadable_causes: { population: { access_denied: 1 } },
      unreadable_ledger_codes: { ledger_store_unauthorized: 1 } });
    // Without the stub the real layout verify runs first; whichever stage hits the failing read, exactly one cause is
    // recorded, through the ledger's wrapped code (a non-store throw becomes ledger_store_error in storeFailure).
    const b2 = await popRun(shardDenied, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1);
    expect(b2).toMatchObject({ refused_codes: { revision_layout_unreadable: 1 }, unreadable_ledger_codes: { ledger_store_error: 1 } });
    expect(Object.values(b2.unreadable_causes).flatMap((c) => Object.values(c)).reduce((x, y) => x + y, 0)).toBe(1);
    // A malformed shard body still refuses the same way; its cause is "other".
    const m = fresh();
    const fm = await fence(m);
    const [k] = await backfillWrites(m, fm, [slotRow("origin-1", "rec-1", 3)]);
    await put(m, k!, "{not an index");
    const c = await popRun(m, { slotRows: [slotRow("origin-1", "rec-1", 3)] }, 1, { verify: cleanVerify as MarkerRunOptions["verify"] });
    expect(c).toMatchObject({ refused_codes: { revision_layout_unreadable: 1 }, unreadable_causes: { population: { invalid_object: 1 } },
      unreadable_ledger_codes: { ledger_revision_index_invalid: 1 } });
  } finally { console.error = orig; }
  const diag = lines.filter((l) => l.startsWith("fence_authority_marker_unreadable "));
  expect(diag).toContain("fence_authority_marker_unreadable stage=layout_verify class=access_denied error=AccessDenied");
  expect(diag).toContain("fence_authority_marker_unreadable stage=population class=access_denied error=LedgerUnavailableError code=ledger_store_unauthorized");
  expect(diag).toContain("fence_authority_marker_unreadable stage=population class=invalid_object error=LedgerUnavailableError code=ledger_revision_index_invalid");
  // No key, org id or message text ever reaches the line.
  for (const l of diag) expect(l).not.toMatch(/secret-org|96bulls|admission-inbox|Access Denied/u);
});


test("unreadable diagnostics are closed and contained (review HOLD fd2c94aa): no echoed ids, structured fields only, never alters the refusal", async () => {
  const UUID = "0d3f5b1a-9c2e-4e8b-8f00-123456789abc";
  // Structured fields win over message text: a 403 whose message (a key) contains "kms" is access_denied, not kms.
  expect(markerErrorClass(Object.assign(new Error(`Access Denied for 96bulls/kms-archive/${UUID}`), { name: "AccessDenied", $metadata: { httpStatusCode: 403 } })))
    .toBe("access_denied");
  // The ledger's closed transport cause etimedout is a timeout; econnreset is network.
  expect(markerErrorClass(Object.assign(new Error("x"), { name: "LedgerUnavailableError", code: "ledger_store_transient", storeCause: "etimedout" }))).toBe("timeout");
  expect(markerErrorClass(Object.assign(new Error("x"), { name: "LedgerUnavailableError", code: "ledger_store_transient", storeCause: "econnreset" }))).toBe("network");
  // Hostile shapes never throw from the classifier.
  const hostile = Object.assign(new Error("x"), { status: Symbol("s"), code: Symbol("c") });
  const getterBomb = Object.defineProperty(new Error("x"), "name", { get() { throw new Error("boom"); } });
  for (const e of [hostile, getterBomb, Object.create(null), 42, undefined])
    expect(() => markerErrorClass(e)).not.toThrow();
  expect(markerErrorClass(hostile)).toBe("other");
  // Names and ledger codes are fixed labels: an id-shaped name is "other"; an unlisted ledger_ code is ledger_other.
  expect(markerErrorName(Object.assign(new Error("x"), { name: UUID }))).toBe("other");
  expect(markerErrorName(Object.assign(new Error("x"), { name: "KMS.KMSInvalidStateException" }))).toBe("KMS");
  expect(markerLedgerCode(Object.assign(new Error("x"), { code: `ledger_${UUID.replaceAll("-", "_")}` }))).toBe("ledger_other");
  expect(markerLedgerCode(Object.assign(new Error("x"), { code: "ledger_revision_index_invalid" }))).toBe("ledger_revision_index_invalid");

  const lines: string[] = [];
  const orig = console.error;
  console.error = (...a: unknown[]) => { lines.push(a.map(String).join(" ")); };
  try {
    // An id in the error name and an unregistered ledger_ code reach neither stderr nor the receipt.
    const leaky = Object.assign(new Error(`read failed for ${UUID}`), { name: UUID, code: `ledger_${UUID.replaceAll("-", "_")}` });
    const a = await exec(fresh(), { verify: (async () => { throw leaky; }) as MarkerRunOptions["verify"] });
    expect(a).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unreadable: 1 }, unreadable_ledger_codes: { ledger_other: 1 } });
    expect(JSON.stringify(a)).not.toContain(UUID);
    expect(JSON.stringify(a)).not.toContain(UUID.replaceAll("-", "_"));
    // A symbol-valued status (and a throwing name getter) still refuses revision_layout_unreadable; the run never aborts.
    const b = await exec(fresh(), { verify: (async () => { throw hostile; }) as MarkerRunOptions["verify"] });
    expect(b).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unreadable: 1 } });
    const c = await exec(fresh(), { verify: (async () => { throw getterBomb; }) as MarkerRunOptions["verify"] });
    expect(c).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unreadable: 1 } });
  } finally { console.error = orig; }
  for (const l of lines.filter((x) => x.startsWith("fence_authority_marker_unreadable "))) {
    expect(l).not.toContain(UUID);
    expect(l).not.toContain(UUID.replaceAll("-", "_"));
    expect(l).toMatch(/^fence_authority_marker_unreadable stage=(layout_verify|controls|population) class=[a-z_]+ error=[A-Za-z.]+( code=ledger_[a-z0-9_]+)?$/u);
  }
});


test("read retry (Kareem marker-dry: one transient GET in ~37k refused the org): transient reads retry with bounded backoff, persistent or non-transient still refuse", async () => {
  const fast = { attempts: 5, baseMs: 200, maxMs: 5_000, sleep: async () => {} };
  const transient = () => new ObjectStoreError("transient", "s3", "x", { status: 503, transportCause: "econnreset" });
  // Classification: only transient store/ledger codes and the network/timeout/throttled classes retry.
  expect(markerReadRetryable(transient())).toBe(true);
  expect(markerReadRetryable(Object.assign(new Error("x"), { name: "LedgerUnavailableError", code: "ledger_store_transient" }))).toBe(true);
  expect(markerReadRetryable(Object.assign(new Error("x"), { code: "ECONNRESET" }))).toBe(true);
  expect(markerReadRetryable(Object.assign(new Error("x"), { name: "SlowDown", $metadata: { httpStatusCode: 503 } }))).toBe(true);
  for (const e of [new ObjectStoreError("unauthorized", "s3", "x", { status: 403 }), new ObjectStoreError("not_found", "s3", "x", { status: 404 }),
    Object.assign(new Error("x"), { name: "KMS.NotFoundException" }), Object.assign(new Error("x"), { code: "ledger_revision_index_invalid" }),
    Object.assign(new Error("x"), { code: "ledger_store_error" }), new SyntaxError("x"), Object.assign(new Error("x"), { status: Symbol("s") }), null])
    expect(markerReadRetryable(e)).toBe(false);

  // Backoff: full jitter under min(maxMs, baseMs * 2^(n-1)); attempts bound the tries; each retry is counted.
  const sleeps: number[] = [];
  const counter = { retries: 0 };
  let calls = 0;
  await expect(withMarkerReadRetry(async () => { calls++; throw transient(); },
    { ...MARKER_READ_RETRY, maxMs: 1_000, sleep: async (ms) => { sleeps.push(ms); }, random: () => 0.999 }, counter)).rejects.toMatchObject({ code: "transient" });
  expect([calls, counter.retries, sleeps]).toEqual([5, 4, [199, 399, 799, 999]]);
  const c2 = { retries: 0 };
  let n2 = 0;
  await expect(withMarkerReadRetry(async () => { n2++; throw new ObjectStoreError("unauthorized", "s3", "x", { status: 403 }); }, fast, c2))
    .rejects.toMatchObject({ code: "unauthorized" });
  expect([n2, c2.retries]).toEqual([1, 0]);
  // The retrying store retries reads only; a put failing transiently is NOT retried.
  const base = fresh();
  let puts = 0;
  const rs = markerRetryingReadStore(wrap(base, { put: (async () => { puts++; throw transient(); }) as ObjectStore["put"] }), fast, { retries: 0 });
  await expect(rs.put(objectKey(`${ROOT}/x`), new Uint8Array([1]))).rejects.toMatchObject({ code: "transient" });
  expect(puts).toBe(1);
  expect(rs.backend).toBe(base.backend);

  // End to end: the FIRST GET of every fence and revision shard fails transiently; the org is proven and written.
  const failOnce = (store: ObjectStore, match: (k: string) => boolean) => {
    const failed = new Set<string>();
    return wrap(store, { getObject: (async (key: any, ...rest: any[]) => {
      const k = String(key);
      if (match(k) && !failed.has(k)) { failed.add(k); throw transient(); }
      return (store as any).getObject(key, ...rest);
    }) as ObjectStore["getObject"] });
  };
  const rows = [slotRow("origin-1", "rec-1", 3), slotRow("origin-1", "rec-2", 3)];
  const u = fresh();
  await backfillWrites(u, await fence(u), rows);
  const flaky = (k: string) => k.includes("/ledger/revisions/") || k.endsWith("upload-fences.json");
  const ok = await popRun(failOnce(u, flaky), { slotRows: rows }, 2, { verify: cleanVerify as MarkerRunOptions["verify"], readRetry: fast });
  expect(ok).toMatchObject({ orgs_refused: 0, orgs_written: 1, population: { expected: 2, covered: 2, missing: 0 }, controls: { unreadable: 0 } });
  expect(ok.read_retries.controls).toBeGreaterThanOrEqual(1);
  expect(ok.read_retries.population).toBeGreaterThanOrEqual(1);
  // The same with the REAL layout verify: its reads go through the retrying store, and the org is still written.
  const u2 = fresh();
  await backfillWrites(u2, await fence(u2), rows);
  const ok2 = await popRun(failOnce(u2, flaky), { slotRows: rows }, 2, { readRetry: fast });
  expect(ok2).toMatchObject({ orgs_refused: 0, orgs_written: 1 });
  expect(ok2.read_retries.layout_verify + ok2.read_retries.controls + ok2.read_retries.population).toBeGreaterThanOrEqual(2);

  // A shard that is ALWAYS transient still refuses revision_layout_unreadable after the bounded attempts (4 retries), no write.
  const u3 = fresh();
  await backfillWrites(u3, await fence(u3), [rows[0]!]);
  const dead = wrap(u3, { getObject: (async (key: any, ...rest: any[]) => {
    if (String(key).includes("/ledger/revisions/")) throw transient();
    return (u3 as any).getObject(key, ...rest);
  }) as ObjectStore["getObject"] });
  const orig = console.error;
  console.error = () => {};
  try {
    const bad = await popRun(dead, { slotRows: [rows[0]!] }, 1, { verify: cleanVerify as MarkerRunOptions["verify"], readRetry: fast });
    expect(bad).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_unreadable: 1 }, read_retries: { population: 4 },
      unreadable_ledger_codes: { ledger_store_transient: 1 } });
    expect(await get(u3, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
    // A 403 on the shard is not retried at all.
    const denied = wrap(u3, { getObject: (async (key: any, ...rest: any[]) => {
      if (String(key).includes("/ledger/revisions/")) throw new ObjectStoreError("unauthorized", "s3", "x", { status: 403 });
      return (u3 as any).getObject(key, ...rest);
    }) as ObjectStore["getObject"] });
    const d = await popRun(denied, { slotRows: [rows[0]!] }, 1, { verify: cleanVerify as MarkerRunOptions["verify"], readRetry: fast });
    expect(d).toMatchObject({ refused_codes: { revision_layout_unreadable: 1 }, read_retries: { population: 0 }, unreadable_causes: { population: { access_denied: 1 } } });
  } finally { console.error = orig; }
});


test("read retry (review HOLD de7d5224): one budget per object covers the BODY, and a terminal failure stops the pool and settles it before the org returns", async () => {
  const fast = { attempts: 5, baseMs: 200, maxMs: 5_000, sleep: async () => {} };
  const reset = () => Object.assign(new Error("socket hang up"), { code: "ECONNRESET" });
  /** A body that delivers one chunk, then throws a raw ECONNRESET (as a reset mid-response does). */
  const brokenBody = () => new ReadableStream<Uint8Array>({ start(c) { c.enqueue(new TextEncoder().encode("{\"v\":")); }, pull(c) { c.error(reset()); } });
  const rows = [slotRow("origin-1", "rec-1", 3), slotRow("origin-1", "rec-2", 3)];
  const bodyResets = (store: ObjectStore, match: (k: string) => boolean, times: number) => {
    const n = new Map<string, number>();
    return wrap(store, { getObject: (async (key: any, ...rest: any[]) => {
      const k = String(key), got = await (store as any).getObject(key, ...rest);
      if (match(k) && (n.get(k) ?? 0) < times) { n.set(k, (n.get(k) ?? 0) + 1); return { meta: got.meta, body: brokenBody() }; }
      return got;
    }) as ObjectStore["getObject"] });
  };
  const shardOrFence = (k: string) => k.includes("/ledger/revisions/") || k.endsWith("upload-fences.json");
  // A reset mid-body on the first read of every fence and shard: retried within the object's budget; the org is written.
  const u = fresh();
  await backfillWrites(u, await fence(u), rows);
  const ok = await popRun(bodyResets(u, shardOrFence, 1), { slotRows: rows }, 2, { verify: cleanVerify as MarkerRunOptions["verify"], readRetry: fast });
  expect(ok).toMatchObject({ orgs_refused: 0, orgs_written: 1, population: { covered: 2, missing: 0 }, controls: { unreadable: 0 } });
  expect(ok.read_retries.population).toBeGreaterThanOrEqual(1);
  expect(ok.read_retries.controls).toBeGreaterThanOrEqual(1);
  // The same through the REAL layout verify (its getObject body is consumed inside the wrapper's budget too).
  const u2 = fresh();
  await backfillWrites(u2, await fence(u2), rows);
  expect(await popRun(bodyResets(u2, shardOrFence, 1), { slotRows: rows }, 2, { readRetry: fast })).toMatchObject({ orgs_refused: 0, orgs_written: 1 });
  // Body resets on every try: refused after the budget, and the closed transport cause survives (ledger_store_transient,
  // class network), not ledger_store_error.
  const lines: string[] = [];
  const orig = console.error;
  console.error = (...a: unknown[]) => { lines.push(a.map(String).join(" ")); };
  try {
    const u3 = fresh();
    await backfillWrites(u3, await fence(u3), rows);
    const bad = await popRun(bodyResets(u3, (k) => k.includes("/ledger/revisions/"), 99), { slotRows: rows }, 2,
      { verify: cleanVerify as MarkerRunOptions["verify"], readRetry: fast, concurrency: 1 });
    expect(bad).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_unreadable: 1 }, read_retries: { population: 4 },
      unreadable_causes: { population: { network: 1 } }, unreadable_ledger_codes: { ledger_store_transient: 1 } });
  } finally { console.error = orig; }
  expect(lines).toContain("fence_authority_marker_unreadable stage=population class=network error=LedgerUnavailableError code=ledger_store_transient");

  // markerPool: a terminal failure starts no new item, stops in-flight retries, and settles before it rejects.
  const started: string[] = [];
  let releaseB!: () => void, bSettled = false;
  const gate: { stopped?: boolean } = {};
  const pool = markerPool(["a", "b", "c"], 2, async (x) => {
    started.push(x);
    if (x === "a") throw new ObjectStoreError("unauthorized", "s3", "x", { status: 403 });
    if (x === "b") { await new Promise<void>((r) => { releaseB = r; }); bSettled = true; }
  }, gate);
  let rejected = false;
  void pool.catch(() => { rejected = true; });
  await new Promise((r) => setTimeout(r, 5));
  expect([gate.stopped, rejected, started]).toEqual([true, false, ["a", "b"]]);
  releaseB();
  await expect(pool).rejects.toMatchObject({ code: "unauthorized" });
  expect([bSettled, started]).toEqual([true, ["a", "b"]]);
  // A stopped stage never retries.
  const stopped = { retries: 0, stopped: true };
  let tries = 0;
  await expect(withMarkerReadRetry(async () => { tries++; throw reset(); }, fast, stopped)).rejects.toMatchObject({ code: "ECONNRESET" });
  expect([tries, stopped.retries]).toEqual([1, 0]);

  // End to end at concurrency 2 over 3+ shards: the first shard GET is denied while a sibling is pending; the sibling's
  // transient is NOT retried, no further shard is started, and nothing reads after the org returns.
  const many = Array.from({ length: 24 }, (_, i) => slotRow("origin-1", `rec-${i}`, 3));
  const m = fresh();
  const shards = await backfillWrites(m, await fence(m), many);
  expect(new Set(shards).size).toBeGreaterThanOrEqual(3);
  let gets = 0, after = 0, done = false;
  const racing = wrap(m, { getObject: (async (key: any, ...rest: any[]) => {
    if (!String(key).includes("/ledger/revisions/")) return (m as any).getObject(key, ...rest);
    if (done) after++;
    if (++gets === 1) throw new ObjectStoreError("unauthorized", "s3", "x", { status: 403 });
    await new Promise((r) => setTimeout(r, 20));
    throw new ObjectStoreError("transient", "s3", "x", { status: 503 });
  }) as ObjectStore["getObject"] });
  console.error = () => {};
  try {
    const r = await popRun(racing, { slotRows: many }, many.length, { verify: cleanVerify as MarkerRunOptions["verify"], readRetry: fast, concurrency: 2 });
    done = true;
    expect(r).toMatchObject({ orgs_written: 0, refused_codes: { revision_layout_unreadable: 1 }, read_retries: { population: 0 },
      unreadable_causes: { population: { access_denied: 1 } } });
    expect(gets).toBe(2);
    await new Promise((res) => setTimeout(res, 60));
    expect(after).toBe(0);
  } finally { console.error = orig; }
});


test("read retry (review HOLD acf7f509): a routed LIST settles both buckets before a retry or refusal; a retry is charged only when its attempt starts", async () => {
  const fast = { attempts: 5, baseMs: 200, maxMs: 5_000, sleep: async () => {} };
  const prefix = objectKey(`${ROOT}/.admission-inbox/${ORG1}`);
  // No fixed sleeps: each step waits for the state it is about to judge (bounded, so a hang still fails), then gives
  // the event loop a few turns in which a wrongly early retry would show. A loaded host changes how long a step takes,
  // never which state it reaches (a 5 ms tick used to be read before the next attempt's LIST had started).
  const until = async (what: string, reached: () => boolean) => {
    for (const end = Date.now() + 10_000; !reached(); ) {
      if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
      await new Promise((r) => setTimeout(r, 1));
    }
  };
  const turns = async () => { for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r)); };
  // The Locker bucket answers 503 at once; the ledger bucket's LIST is HELD until released.
  const build = (mainErr: () => Error) => {
    const main = fresh(), ledger = fresh();
    let active = 0, maxActive = 0, ledgerLists = 0, mainLists = 0;
    const held: (() => void)[] = [];
    const m = wrap(main, { list: (async () => { mainLists++; throw mainErr(); }) as ObjectStore["list"] });
    const l = wrap(ledger, { list: (async (p: any, c: any) => {
      ledgerLists++; active++; maxActive = Math.max(maxActive, active);
      await new Promise<void>((r) => held.push(r));
      active--;
      return (ledger as any).list(p, c);
    }) as ObjectStore["list"] });
    const counter = { retries: 0 };
    const store = markerRetryingReadStore(ledgerRoutedStore(m, l, ROOT), fast, counter);
    return { store, counter, held, stats: () => ({ active, maxActive, ledgerLists, mainLists }) };
  };
  // Transient: each attempt waits for its held ledger LIST; never more than one outstanding, and none left on refusal.
  const t = build(() => new ObjectStoreError("transient", "s3", "x", { status: 503 }));
  let settled = false;
  const lp = t.store.list(prefix).then(() => { settled = true; }, (e) => { settled = true; throw e; });
  for (let i = 0; i < 5; i++) {
    // Attempt i+1 has both LISTs out: the Locker one failed at once, the ledger one is held.
    await until(`attempt ${i + 1}'s held ledger LIST`, () => t.held.length === 1 && t.stats().mainLists === i + 1);
    await turns();
    // While it is held: not answered, and no further attempt on either bucket (a retry before both settle would be a
    // second Locker LIST and a second outstanding ledger LIST).
    expect(settled).toBe(false);
    expect(t.stats()).toEqual({ active: 1, maxActive: 1, ledgerLists: i + 1, mainLists: i + 1 });
    expect(t.counter.retries).toBe(i);
    t.held.shift()!();
  }
  await expect(lp).rejects.toMatchObject({ code: "transient" });
  expect(t.stats()).toMatchObject({ active: 0, maxActive: 1, ledgerLists: 5, mainLists: 5 });
  expect(t.counter.retries).toBe(4);
  // Permanent (403): no retry at all; the refusal still waits for the held ledger LIST, so nothing is left outstanding.
  const d = build(() => new ObjectStoreError("unauthorized", "s3", "x", { status: 403 }));
  let dSettled = false;
  const dp = d.store.list(prefix).then(() => { dSettled = true; }, (e) => { dSettled = true; throw e; });
  await until("the permanent case's held ledger LIST", () => d.held.length === 1 && d.stats().mainLists === 1);
  await turns();
  expect([dSettled, d.stats()]).toEqual([false, { active: 1, maxActive: 1, ledgerLists: 1, mainLists: 1 }]);
  d.held.shift()!();
  await expect(dp).rejects.toMatchObject({ code: "unauthorized" });
  expect(d.stats()).toMatchObject({ active: 0, ledgerLists: 1, mainLists: 1 });
  expect(d.counter.retries).toBe(0);

  // Receipt accuracy: a read whose backoff ends after the stage stopped makes no second request and charges no retry.
  const counter: { retries: number; stopped?: boolean } = { retries: 0 };
  let release: (() => void) | undefined, gets = 0;
  const pending = withMarkerReadRetry(async () => { gets++; throw new ObjectStoreError("transient", "s3", "x", { status: 503 }); },
    { ...fast, sleep: () => new Promise<void>((r) => { release = r; }) }, counter);
  await until("the first attempt's backoff", () => release !== undefined);
  expect([gets, counter.retries]).toEqual([1, 0]);
  counter.stopped = true;
  release!();
  await expect(pending).rejects.toMatchObject({ code: "transient" });
  expect([gets, counter.retries]).toEqual([1, 0]);
});


test("read retry (review HOLD d7dc700f): when both buckets of a routed LIST fail, a permanent error wins in either arrival order and is not retried", async () => {
  const fast = { attempts: 5, baseMs: 200, maxMs: 5_000, sleep: async () => {} };
  const prefix = objectKey(`${ROOT}/.admission-inbox/${ORG1}`);
  const t503 = () => new ObjectStoreError("transient", "s3", "x", { status: 503 });
  const p403 = () => new ObjectStoreError("unauthorized", "s3", "x", { status: 403 });
  /** Each bucket fails on its FIRST list only, after `delay` ms; later lists succeed (so a wrongly retried 403 is swallowed). */
  const bucket = (store: ObjectStore, err: () => Error, delay: number) => {
    let n = 0;
    return { calls: () => n, store: wrap(store, { list: (async (p: any, c: any) => {
      if (++n === 1) { await new Promise((r) => setTimeout(r, delay)); throw err(); }
      return (store as any).list(p, c);
    }) as ObjectStore["list"] }) };
  };
  for (const [mainErr, mainDelay, ledgerErr, ledgerDelay] of [[t503, 0, p403, 15], [p403, 0, t503, 15], [p403, 15, t503, 0], [t503, 15, p403, 0]] as const) {
    const m = bucket(fresh(), mainErr, mainDelay), l = bucket(fresh(), ledgerErr, ledgerDelay);
    const counter = { retries: 0 };
    const store = markerRetryingReadStore(ledgerRoutedStore(m.store, l.store, ROOT), fast, counter);
    await expect(store.list(prefix)).rejects.toMatchObject({ code: "unauthorized" });
    expect([m.calls(), l.calls(), counter.retries]).toEqual([1, 1, 0]);
  }
  // Both transient: retried, and the second attempt's page is returned (first-error choice unchanged among transients).
  const m2 = bucket(fresh(), t503, 0), l2 = bucket(fresh(), t503, 5);
  const c2 = { retries: 0 };
  await expect(markerRetryingReadStore(ledgerRoutedStore(m2.store, l2.store, ROOT), fast, c2).list(prefix)).resolves.toMatchObject({ items: [] });
  expect([m2.calls(), l2.calls(), c2.retries]).toEqual([2, 2, 1]);
});


test("read retry (review HOLD c967bdc9): through the REAL S3 adapter, a 403/404 LIST whose error body resets is refused at once; a truncated 200/503 is retried", async () => {
  const { createS3Store } = await import("../../shared/vendor.ts");
  const fast = { attempts: 5, baseMs: 200, maxMs: 5_000, sleep: async () => {} };
  const reset = () => Object.assign(new TypeError("terminated"), { cause: Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }) });
  const truncated = (status: number, chunk: string) => new Response(new ReadableStream<Uint8Array>({
    start(c) { c.enqueue(new TextEncoder().encode(chunk)); }, pull(c) { c.error(reset()); } }), { status });
  const ok = () => new Response("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>", { status: 200 });
  const run = async (first: () => Response) => {
    let calls = 0;
    const s3 = createS3Store({ bucket: "b", region: "us-east-1", endpoint: "http://localhost:1", credentials: { accessKeyId: "k", secretAccessKey: "s" },
      fetch: (async () => (++calls === 1 ? first() : ok())) as typeof fetch }) as unknown as ObjectStore;
    const counter = { retries: 0 };
    const out = await markerRetryingReadStore(s3, fast, counter).list(objectKey(`${ROOT}/.admission-inbox/${ORG1}`)).then((p) => p, (e) => e);
    return { out, calls, retries: counter.retries };
  };
  for (const [status, code] of [[403, "unauthorized"], [404, "not_found"]] as const) {
    const r = await run(() => truncated(status, "<Error><Code>X"));
    expect([r.out?.code, r.out?.status, r.calls, r.retries]).toEqual([code, status, 1, 0]);
  }
  for (const status of [200, 503]) {
    const r = await run(() => truncated(status, "<ListBucketResult><Contents>"));
    expect([r.out?.items, r.calls, r.retries]).toEqual([[], 2, 1]);
  }
});
