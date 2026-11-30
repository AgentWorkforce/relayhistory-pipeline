/**
 * The no-hold fence-authority marker (src/session-ingest/fence-authority-marker.ts, scripts/fence-authority-marker.ts):
 * every refusal, the SQL proof, the sweeper proof, the deadline, the stop re-read, the create-only race, the readback,
 * the real reshard verify (single-bucket and routed), and the fork guard, on scratch fs stores and a fake read-only SQL
 * client. No credentials.
 */
import { afterEach, expect, test } from "bun:test";
import { ObjectStoreError, objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { fenceAuthorityStopKey, orgFenceAuthorityKey, validOrgFenceAuthority } from "../ledger-s3.ts";
import { ledgerHomeKey } from "../ledger-store.ts";
import type { BackfillFingerprint, BackfillSql } from "../upload-fence-backfill.ts";
import type { freshSweeperPass, RearmPassExpectation } from "../rearm-sweeper-receipt.ts";
import {
  MARKER_ATTESTATIONS,
  MARKER_ATTEST_CLAUSE,
  MARKER_READ_MAX_BYTES,
  MarkerRunRefusal,
  markerRunPassed,
  orgMarkerDoc,
  runFenceAuthorityMarker,
  type MarkerEvidence,
  type MarkerRunOptions,
} from "../fence-authority-marker.ts";
import { parseMarkerArgs, parseMarkerStdin, runMarkerTool } from "../../../scripts/fence-authority-marker.ts";
import { BACKLOG_OPS_CATCHUP_MARGIN_MS, BACKLOG_OPS_FRESH_BACKFILL_MS, countsOnly } from "../backlog-ops.ts";
import { scratchStore } from "./support.ts";

const ROOT = "96bulls";
const ORG1 = "11111111-2222-4333-8444-555555555555", ORG2 = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const CREATED = 1_800_000_000_000;
const NOW = CREATED + 3600_000;
const ATTESTED = [...MARKER_ATTESTATIONS];
const FP: BackfillFingerprint = { revisions_count: 5, revisions_max_updated_ms: CREATED - 9e6, revisions_hash: 77, ownership_count: 2, ownership_hash: 88,
  slots_owned_count: 3, slots_revision_sum: 12, slots_hash: 99 };
const REARM: RearmPassExpectation = { orgs: null, bucket: "96bulls-locker-000000000000", ledgerBucket: null, writer: { namespace: "sessions", cronJobName: "rearm-sweeper" },
  revisions: { imageDigests: [`sha256:${"a".repeat(64)}`] } };
const EVIDENCE: MarkerEvidence = { fingerprint: FP, catchupRows: 0, catchupCreatedMs: CREATED, rearm: REARM, rearmMaxAgeMs: 3600_000 };
const cleanVerify = async () => ({ listed: 3, legacy_shards: 0, entries: 0, merged: 0, would_merge: 0, shards: 0, invalid: 0, failed: 0, verified: 0, missing: 0 });
const passOk: typeof freshSweeperPass = async () => ({ ok: true, ageMs: 1, receipt: {} as never });

/** A read-only SQL client answering the fingerprint's and the controls' reads, recording every statement. */
function fakeSql(over: { fp?: Partial<BackfillFingerprint>; deletionMs?: number; resetMs?: number; readOnly?: string; fail?: boolean } = {}) {
  const log: string[] = [];
  const fp = { ...FP, ...over.fp };
  const sql: BackfillSql = {
    query: async (text: string) => {
      log.push(text);
      if (over.fail && text.includes("ingest_record_revisions")) throw new Error("connection reset");
      if (text.startsWith("SHOW transaction_read_only")) return { rows: [{ transaction_read_only: over.readOnly ?? "on" }] };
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
  const s = await run(store, { orgs: [ORG1, ORG2], sql });
  expect(s).toMatchObject({ mode: "dry_run", orgs: 2, orgs_ready: 2, orgs_present: 0, orgs_written: 0, orgs_refused: 0, stop: "absent", sql: "unchanged" });
  expect(s.attested).toEqual({ worker_http_admission_off: false, control_mirror_on: false });
  expect(s.reshard.listed).toBe(6);
  expect(markerRunPassed(s)).toBe(true);
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // One transaction: BEGIN read-only, checked, the reads, then ROLLBACK; the scoped (org index) form, never a write.
  expect(log[0]).toBe("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  expect(log.at(-1)).toBe("ROLLBACK");
  expect(log.filter((l) => l.startsWith("BEGIN")).length).toBe(1);
  expect(log.some((l) => /\b(INSERT|UPDATE|DELETE)\b/u.test(l))).toBe(false);
  expect(log.filter((l) => l.includes("FROM sessions.ingest_")).every((l) => l.includes("org_id = ANY($1::text[])") && !l.includes("IS NULL OR"))).toBe(true);
  expect(() => countsOnly(s)).not.toThrow();
  expect(JSON.stringify(s)).not.toContain(ORG1.slice(0, 8));
});

test("execute: writes exactly the doc admission and the drain accept, create-only, read back", async () => {
  const store = fresh();
  const s = await exec(store, { orgs: [ORG1, ORG2] });
  expect(s).toMatchObject({ mode: "execute", orgs_written: 2, orgs_ready: 0, orgs_refused: 0 });
  expect(s.attested).toEqual({ worker_http_admission_off: true, control_mirror_on: true });
  expect(markerRunPassed(s)).toBe(true);
  for (const org of [ORG1, ORG2]) {
    const doc = JSON.parse((await get(store, orgFenceAuthorityKey(ROOT, org)))!);
    expect(doc).toEqual(orgMarkerDoc(org, NOW));
    // ledger-s3's own check, the one admission (requireFenceAuthority) and the drain (orgAuthority) apply, with the org.
    expect(validOrgFenceAuthority(doc) && doc.orgId === org).toBe(true);
  }
  // A rerun finds them present and writes nothing (the doc keeps its first writtenAtMs).
  const again = await exec(store, { orgs: [ORG1, ORG2], now: () => NOW + 5 });
  expect(again).toMatchObject({ orgs_present: 2, orgs_written: 0, orgs_refused: 0 });
  expect(JSON.parse((await get(store, orgFenceAuthorityKey(ROOT, ORG1)))!).writtenAtMs).toBe(NOW);
});

test("the SQL proof: any fingerprint field moved, or a control at or after the catch-up's created_at minus the margin, refuses every org", async () => {
  for (const k of Object.keys(FP) as (keyof BackfillFingerprint)[]) {
    const store = fresh();
    const s = await exec(store, { orgs: [ORG1, ORG2], sql: fakeSql({ fp: { [k]: FP[k] + 1 } }).sql });
    expect(s).toMatchObject({ sql: "moved", orgs_refused: 2, orgs_written: 0, refused_codes: { marker_sql_moved: 2 } });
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

test("rearmSweeper live is proven per org by freshSweeperPass against the expectation; any refusal is rearm_sweeper_unproven", async () => {
  const seen: unknown[][] = [];
  const spy: typeof freshSweeperPass = async (...a) => { seen.push(a.slice(1)); return { ok: true, ageMs: 1, receipt: {} as never }; };
  await exec(fresh(), { orgs: [ORG1, ORG2], sweeperPass: spy });
  expect(seen).toEqual([[ROOT, ORG1, NOW, 3600_000, REARM], [ROOT, ORG2, NOW, 3600_000, REARM]]);
  for (const reason of ["missing", "malformed", "mismatch", "stale", "future", "out_of_scope", "invalid_request"] as const) {
    const store = fresh();
    const s = await exec(store, { sweeperPass: async () => ({ ok: false, reason }) });
    expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { [reason]: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  expect(await exec(fresh(), { sweeperPass: async () => { throw new Error("access_denied"); } }))
    .toMatchObject({ refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { unreadable: 1 } });
  // The real freshSweeperPass over a store with no receipt: missing.
  const real = await runFenceAuthorityMarker({ store: fresh(), keyRoot: ROOT, orgs: [ORG1], execute: false, attested: [], sql: fakeSql().sql, evidence: EVIDENCE,
    now: () => NOW, verify: cleanVerify });
  expect(real).toMatchObject({ orgs_refused: 1, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { missing: 1 } });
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
    const s = await exec(store, { orgs: [ORG1, ORG2], verify: async () => { verified++; return cleanVerify(); } });
    expect(s).toMatchObject({ stop: "present", sql: "not_run", orgs_refused: 2, orgs_written: 0, refused_codes: { fence_authority_stopped: 2 } });
    expect(verified).toBe(0);
    expect(markerRunPassed(s)).toBe(false);
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  // Written after the run began (here: during the first org's verify): the next write refuses, the first org too.
  const store = fresh();
  const s = await exec(store, { orgs: [ORG1, ORG2], verify: async (org) => {
    if (org === ORG1) await put(store, fenceAuthorityStopKey(ROOT), JSON.stringify({ v: 1, stop: "all", writtenAtMs: 1 }));
    return cleanVerify();
  } });
  expect(s).toMatchObject({ stop: "absent", orgs_written: 0, orgs_refused: 2, refused_codes: { fence_authority_stopped: 2 } });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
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

test("the revision layout: missing, invalid or failed refuses; a verify that throws or lies refuses; an empty listing against catch-up rows refuses", async () => {
  for (const bad of [{ missing: 1 }, { invalid: 2 }, { failed: 1 }]) {
    const store = fresh();
    const s = await exec(store, { verify: async () => ({ ...(await cleanVerify()), ...bad }) });
    expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { revision_layout_unverified: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  for (const verify of [async () => { throw new Error("store down"); }, async () => ({ ...(await cleanVerify()), missing: -1 }),
    async () => ({ ...(await cleanVerify()), listed: Number.NaN })])
    expect(await exec(fresh(), { verify: verify as MarkerRunOptions["verify"] })).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unreadable: 1 } });
  // Nothing listed for the org while the catch-up read SQL rows: refused and counted; with no rows, fine.
  const empty = async () => ({ ...(await cleanVerify()), listed: 0 });
  const store = fresh();
  expect(await exec(store, { verify: empty, evidence: { ...EVIDENCE, catchupRows: 7 } }))
    .toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { revision_layout_empty: 1 } });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  expect(await exec(fresh(), { verify: empty, evidence: { ...EVIDENCE, catchupRows: 0 } })).toMatchObject({ orgs_written: 1 });
  // One org failing does not stop the next: each org is decided alone.
  const two = fresh();
  const s = await exec(two, { orgs: [ORG1, ORG2], verify: async (org) => ({ ...(await cleanVerify()), missing: org === ORG1 ? 1 : 0 }) });
  expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 1 });
  expect(await get(two, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  expect(await get(two, orgFenceAuthorityKey(ROOT, ORG2))).not.toBeNull();
});

const legacyShard = (org: string) => `${ROOT}/.admission-inbox/${org}/v1/ws=w1/m=srv_${"0".repeat(32)}/ledger/revisions/o=${"a".repeat(32)}/r=0f.json`;

test("the real reshard verify, one bucket: an org with no legacy shard passes; an unreadable legacy shard refuses", async () => {
  const store = fresh();
  const base = { keyRoot: ROOT, attested: [], sql: fakeSql().sql, evidence: EVIDENCE, now: () => NOW, sweeperPass: passOk };
  expect(await runFenceAuthorityMarker({ ...base, store, orgs: [ORG1], execute: false })).toMatchObject({ orgs_ready: 1, orgs_refused: 0 });
  await put(store, legacyShard(ORG2), "{not json");
  const dirty = await runFenceAuthorityMarker({ ...base, store, orgs: [ORG1, ORG2], execute: true, attested: ATTESTED });
  expect(dirty).toMatchObject({ orgs_written: 1, orgs_refused: 1, refused_codes: { revision_layout_unverified: 1 } });
  expect(dirty.reshard).toMatchObject({ legacy_shards: 1, invalid: 1 });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG2))).toBeNull();
});

test("the real verify, empty scans: a missing or wrong admission directory refuses revision_layout_empty; new-layout data only passes", async () => {
  const base = { keyRoot: ROOT, attested: ATTESTED, sql: fakeSql().sql, now: () => NOW, sweeperPass: passOk, execute: true };
  const rows = { ...EVIDENCE, catchupRows: 9 };
  // (a) The org's directory is absent: nothing at all in the bucket for it.
  const absent = fresh();
  expect(await runFenceAuthorityMarker({ ...base, store: absent, orgs: [ORG1], evidence: rows }))
    .toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { revision_layout_empty: 1 }, reshard: { listed: 0 } });
  expect(await get(absent, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // (a) The data sits under another org's (or another key root's) directory: still nothing for this org.
  const wrong = fresh();
  await put(wrong, `${ROOT}/.admission-inbox/${ORG2}/v1/ws=w1/m=srv_${"0".repeat(32)}/ledger/revisions/o=${"a".repeat(32)}/r=abc.json`, "{}");
  await put(wrong, `other/.admission-inbox/${ORG1}/v1/ws=w1/m=srv_${"0".repeat(32)}/ledger/revisions/o=${"a".repeat(32)}/r=abc.json`, "{}");
  expect(await runFenceAuthorityMarker({ ...base, store: wrong, orgs: [ORG1], evidence: rows }))
    .toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_empty: 1 }, reshard: { listed: 0 } });
  expect(await get(wrong, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // (b) Valid data in the 4096-shard layout only (no legacy shard), plus an owner stub: listed, nothing to verify, passes.
  const modern = fresh();
  const dir = `${ROOT}/.admission-inbox/${ORG1}/v1/ws=w1/m=srv_${"0".repeat(32)}`;
  await put(modern, `${dir}/ledger/revisions/o=${"a".repeat(32)}/r=abc.json`, JSON.stringify({ v: 1, originId: "o", shard: "abc", records: {} }));
  await put(modern, `${dir}/ledger/owners/o=${"a".repeat(32)}/s=${"b".repeat(32)}.json`, "{}");
  const ok = await runFenceAuthorityMarker({ ...base, store: modern, orgs: [ORG1], evidence: rows });
  expect(ok).toMatchObject({ orgs_written: 1, orgs_refused: 0, reshard: { listed: 2, legacy_shards: 0, missing: 0 } });
  expect(markerRunPassed(ok)).toBe(true);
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

test("the fork guard: a ledger bucket the Locker bucket's marker does not name refuses ledger_home_mismatch before any read; nothing written", async () => {
  const b = twoBuckets();
  await put(b.locker, ledgerHomeKey(ROOT), homeDoc("96bulls-other-000000000000"));
  await put(b.ledger, ledgerHomeKey(ROOT), homeDoc(LEDGER));
  const { sql, log } = fakeSql();
  let passes = 0;
  const err = await codeOf(runMarkerTool(toolArgs("exec"), { env: routedEnv, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" }, create: b.create,
    sql, evidence: EVIDENCE, now: () => NOW, sweeperPass: async () => { passes++; return { ok: true, ageMs: 1, receipt: {} as never }; } } as never));
  expect(err).toBe("ledger_home_mismatch");
  expect(log).toEqual([]);
  expect(passes).toBe(0);
  expect(await get(b.locker, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

/** A store that behaves as `store` except where `over` says. */
const wrap = (store: ObjectStore, over: Partial<ObjectStore>): ObjectStore => new Proxy(store, {
  get: (t, k) => (k in over ? (over as any)[k] : (t as any)[k]?.bind?.(t) ?? (t as any)[k]),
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

test("run refusals before any read: scope, attestations, evidence, key root", async () => {
  const store = fresh();
  for (const orgs of [[], [ORG1, ORG1], [ORG2.toUpperCase()], ["org-1"], Array.from({ length: 65 }, (_, i) => `${String(i).padStart(8, "0")}-2222-4333-8444-555555555555`)])
    expect(await codeOf(run(store, { orgs }))).toBe("marker_scope");
  // An execute needs exactly the two tokens (rearm_sweeper_live is proven, never attested); a dry run none.
  for (const attested of [[], ["worker_http_admission_off"], [...ATTESTED, "rearm_sweeper_live"], [ATTESTED[0]!, ATTESTED[0]!], ["Worker_http_admission_off", ATTESTED[1]!]])
    expect(await codeOf(exec(store, { attested }))).toBe("marker_attestation");
  expect(await codeOf(run(store, { attested: ATTESTED }))).toBe("marker_attestation");
  for (const evidence of [{ ...EVIDENCE, fingerprint: { ...FP, slots_hash: -1 } }, { ...EVIDENCE, fingerprint: { ...FP, extra: 1 } as never },
    { ...EVIDENCE, catchupRows: -1 }, { ...EVIDENCE, catchupCreatedMs: 0 }, { ...EVIDENCE, rearmMaxAgeMs: 0 }, { ...EVIDENCE, rearm: null as never }])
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
  const stdin = { fingerprint: FP, catchupRows: 4, rearm: { orgs: null, bucket: BUCKET, ledgerBucket: null, namespace: "sessions", cronJobName: "rearm-sweeper",
    imageDigests: [`sha256:${"a".repeat(64)}`], maxAgeMs: 3600_000 } };
  expect(parseMarkerStdin(stdin, CREATED)).toEqual({ fingerprint: FP, catchupRows: 4, catchupCreatedMs: CREATED, rearmMaxAgeMs: 3600_000,
    rearm: { orgs: null, bucket: BUCKET, ledgerBucket: null, writer: { namespace: "sessions", cronJobName: "rearm-sweeper" }, revisions: { imageDigests: [`sha256:${"a".repeat(64)}`] } } });
  for (const bad of [null, {}, { ...stdin, extra: 1 }, { ...stdin, rearm: undefined }, { ...stdin, catchupRows: "4" }, { ...stdin, rearm: { ...stdin.rearm, maxAgeMs: 1.5 } }])
    expect(() => parseMarkerStdin(bad, CREATED)).toThrow();
  const store = fresh();
  const s = await runMarkerTool(toolArgs("exec"), { env: {}, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" }, create: () => store,
    sql: fakeSql().sql, evidence: EVIDENCE, now: () => NOW });
  // Without an injected check the real freshSweeperPass runs: no receipt in this store, so no marker.
  expect(s).toMatchObject({ orgs_refused: 1, refused_codes: { rearm_sweeper_unproven: 1 }, rearm_refusals: { missing: 1 } });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});
