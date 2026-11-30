/**
 * The no-hold fence-authority marker (src/session-ingest/fence-authority-marker.ts, scripts/fence-authority-marker.ts):
 * every refusal, the create-only race, the readback, and the real reshard verify, on scratch fs stores. No credentials.
 */
import { afterEach, expect, test } from "bun:test";
import { ObjectStoreError, objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { fenceAuthorityStopKey, orgFenceAuthorityKey, validOrgFenceAuthority } from "../ledger-s3.ts";
import {
  MARKER_ATTESTATIONS,
  MARKER_ATTEST_CLAUSE,
  MarkerRunRefusal,
  markerRunPassed,
  orgMarkerDoc,
  runFenceAuthorityMarker,
  type MarkerRunOptions,
} from "../fence-authority-marker.ts";
import { parseMarkerArgs, runMarkerTool } from "../../../scripts/fence-authority-marker.ts";
import { countsOnly } from "../backlog-ops.ts";
import { scratchStore } from "./support.ts";

const ROOT = "96bulls";
const ORG1 = "11111111-2222-4333-8444-555555555555", ORG2 = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const NOW = 1_800_000_000_000;
const ATTESTED = [...MARKER_ATTESTATIONS];
const cleanVerify = async () => ({ listed: 3, legacy_shards: 0, entries: 0, merged: 0, would_merge: 0, shards: 0, invalid: 0, failed: 0, verified: 0, missing: 0 });

const stores: Array<() => void> = [];
afterEach(() => { while (stores.length) stores.pop()!(); });
const fresh = () => { const s = scratchStore(); stores.push(s.done); return s.store; };
const put = (store: ObjectStore, key: string, text: string) => store.put(objectKey(key), new TextEncoder().encode(text), { contentType: "application/json" });
const get = async (store: ObjectStore, key: string) => {
  try { return new TextDecoder().decode(await readAll((await store.getObject(objectKey(key))).body)); }
  catch (e) { if (e instanceof ObjectStoreError && e.code === "not_found") return null; throw e; }
};
const run = (store: ObjectStore, over: Partial<MarkerRunOptions> = {}) =>
  runFenceAuthorityMarker({ store, keyRoot: ROOT, orgs: [ORG1], execute: false, attested: [], now: () => NOW, verify: cleanVerify, ...over });
const codeOf = async (p: Promise<unknown>) => { try { await p; return null; } catch (e) { return (e as MarkerRunRefusal).code ?? String(e); } };

test("dry run: every org ready, nothing written, a counts-only summary", async () => {
  const store = fresh();
  const s = await run(store, { orgs: [ORG1, ORG2] });
  expect(s).toMatchObject({ mode: "dry_run", orgs: 2, orgs_ready: 2, orgs_present: 0, orgs_written: 0, orgs_refused: 0, stop: "absent" });
  expect(s.attested).toEqual({ worker_http_admission_off: false, control_mirror_on: false, rearm_sweeper_live: false });
  expect(s.reshard.listed).toBe(6);
  expect(markerRunPassed(s)).toBe(true);
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  // The receipt shape (backlog-ops.ts countsOnly): no id, key or bucket anywhere.
  expect(() => countsOnly(s)).not.toThrow();
  expect(JSON.stringify(s)).not.toContain(ORG1.slice(0, 8));
});

test("execute: writes exactly the doc admission and the drain accept, create-only, read back", async () => {
  const store = fresh();
  const s = await run(store, { execute: true, attested: ATTESTED, orgs: [ORG1, ORG2] });
  expect(s).toMatchObject({ mode: "execute", orgs_written: 2, orgs_ready: 0, orgs_refused: 0 });
  expect(s.attested).toEqual({ worker_http_admission_off: true, control_mirror_on: true, rearm_sweeper_live: true });
  expect(markerRunPassed(s)).toBe(true);
  for (const org of [ORG1, ORG2]) {
    const doc = JSON.parse((await get(store, orgFenceAuthorityKey(ROOT, org)))!);
    expect(doc).toEqual(orgMarkerDoc(org, NOW));
    // ledger-s3's own check, the one admission (requireFenceAuthority) and the drain (orgAuthority) apply, with the org.
    expect(validOrgFenceAuthority(doc) && doc.orgId === org).toBe(true);
  }
  // A rerun finds them present and writes nothing (the doc keeps its first writtenAtMs).
  const again = await run(store, { execute: true, attested: ATTESTED, orgs: [ORG1, ORG2], now: () => NOW + 5 });
  expect(again).toMatchObject({ orgs_present: 2, orgs_written: 0, orgs_refused: 0 });
  expect(markerRunPassed(again)).toBe(true);
  expect(JSON.parse((await get(store, orgFenceAuthorityKey(ROOT, ORG1)))!).writtenAtMs).toBe(NOW);
});

test("a present marker: valid for the org is a no-op; anything else at the key refuses that org and is never overwritten", async () => {
  for (const [text, want] of [
    [JSON.stringify(orgMarkerDoc(ORG1, NOW - 1)), "present"],
    [JSON.stringify(orgMarkerDoc(ORG2, NOW - 1)), "marker_invalid_present"],
    [JSON.stringify({ ...orgMarkerDoc(ORG1, NOW - 1), revisionLayout: "64" }), "marker_invalid_present"],
    [JSON.stringify({ ...orgMarkerDoc(ORG1, NOW - 1), extra: 1 }), "marker_invalid_present"],
    ["not json", "marker_invalid_present"],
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

test("the deployment-wide stop, valid or not, refuses every org and nothing is read further or written", async () => {
  for (const text of [JSON.stringify({ v: 1, stop: "all", writtenAtMs: 1 }), "garbage"]) {
    const store = fresh();
    await put(store, fenceAuthorityStopKey(ROOT), text);
    let verified = 0;
    const s = await run(store, { execute: true, attested: ATTESTED, orgs: [ORG1, ORG2], verify: async () => { verified++; return cleanVerify(); } });
    expect(s).toMatchObject({ stop: "present", orgs_refused: 2, orgs_written: 0, refused_codes: { fence_authority_stopped: 2 } });
    expect(verified).toBe(0);
    expect(markerRunPassed(s)).toBe(false);
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
});

test("the revision layout: a verify with missing, invalid or failed refuses the org; one that throws or lies refuses it too", async () => {
  for (const bad of [{ missing: 1 }, { invalid: 2 }, { failed: 1 }]) {
    const store = fresh();
    const s = await run(store, { execute: true, attested: ATTESTED, verify: async () => ({ ...(await cleanVerify()), ...bad }) });
    expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 0, refused_codes: { revision_layout_unverified: 1 } });
    expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  }
  for (const verify of [async () => { throw new Error("store down"); }, async () => ({ ...(await cleanVerify()), missing: -1 }),
    async () => ({ ...(await cleanVerify()), listed: Number.NaN })]) {
    const s = await run(fresh(), { execute: true, attested: ATTESTED, verify: verify as MarkerRunOptions["verify"] });
    expect(s).toMatchObject({ orgs_refused: 1, refused_codes: { revision_layout_unreadable: 1 } });
  }
  // One org failing does not stop the next: each org is decided alone.
  const store = fresh();
  const s = await run(store, { execute: true, attested: ATTESTED, orgs: [ORG1, ORG2],
    verify: async (org) => ({ ...(await cleanVerify()), missing: org === ORG1 ? 1 : 0 }) });
  expect(s).toMatchObject({ orgs_refused: 1, orgs_written: 1 });
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG2))).not.toBeNull();
});

test("the real reshard verify: an org with no legacy shard passes; an unreadable legacy shard refuses", async () => {
  const store = fresh();
  const clean = await runFenceAuthorityMarker({ store, keyRoot: ROOT, orgs: [ORG1], execute: false, attested: [] });
  expect(clean).toMatchObject({ orgs_ready: 1, orgs_refused: 0 });
  await put(store, `${ROOT}/.admission-inbox/${ORG2}/v1/ws=w1/m=srv_${"0".repeat(32)}/ledger/revisions/o=${"a".repeat(32)}/r=0f.json`, "{not json");
  const dirty = await runFenceAuthorityMarker({ store, keyRoot: ROOT, orgs: [ORG1, ORG2], execute: true, attested: ATTESTED });
  expect(dirty).toMatchObject({ orgs_written: 1, orgs_refused: 1, refused_codes: { revision_layout_unverified: 1 } });
  expect(dirty.reshard.legacy_shards).toBe(1);
  expect(dirty.reshard.invalid).toBe(1);
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG2))).toBeNull();
});

/** A store that behaves as `store` except where `over` says. */
const wrap = (store: ObjectStore, over: Partial<ObjectStore>): ObjectStore => new Proxy(store, {
  get: (t, k) => (k in over ? (over as any)[k] : (t as any)[k]?.bind?.(t) ?? (t as any)[k]),
});

test("the create-only race: lost to a valid marker for the org is present; to anything else a conflict; other put errors fail", async () => {
  for (const [winner, want] of [[JSON.stringify(orgMarkerDoc(ORG1, NOW - 9)), "present"], [JSON.stringify(orgMarkerDoc(ORG2, NOW - 9)), "marker_conflict"],
    ["{}", "marker_conflict"]] as const) {
    const base = fresh();
    // Another writer lands between our read (absent) and our create-only put.
    const store = wrap(base, {
      put: async (key, body, opts) => {
        if (String(key) === orgFenceAuthorityKey(ROOT, ORG1) && opts?.ifNoneMatch) {
          await put(base, String(key), winner);
          return base.put(key, body, opts);
        }
        return base.put(key, body, opts);
      },
    });
    const s = await run(store, { execute: true, attested: ATTESTED });
    if (want === "present") expect(s).toMatchObject({ orgs_present: 1, orgs_refused: 0, orgs_written: 0 });
    else expect(s).toMatchObject({ orgs_refused: 1, refused_codes: { marker_conflict: 1 } });
    expect(await get(base, orgFenceAuthorityKey(ROOT, ORG1))).toBe(winner);
  }
  const failing = wrap(fresh(), { put: async () => { throw new ObjectStoreError("access_denied" as never, "fs", "denied"); } });
  expect(await run(failing, { execute: true, attested: ATTESTED })).toMatchObject({ orgs_refused: 1, refused_codes: { marker_write_failed: 1 } });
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
  expect(await run(lying, { execute: true, attested: ATTESTED })).toMatchObject({ orgs_refused: 1, refused_codes: { marker_readback_mismatch: 1 } });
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

test("run refusals before any read: scope, attestations, key root", async () => {
  const store = fresh();
  for (const orgs of [[], [ORG1, ORG1], [ORG2.toUpperCase()], ["org-1"], Array.from({ length: 65 }, (_, i) => `${String(i).padStart(8, "0")}-2222-4333-8444-555555555555`)])
    expect(await codeOf(run(store, { orgs }))).toBe("marker_scope");
  // An execute needs exactly the three tokens; a dry run none.
  for (const attested of [[], ["worker_http_admission_off"], [...ATTESTED, "extra"], [...ATTESTED.slice(0, 2), ATTESTED[0]!], ["Worker_http_admission_off", ...ATTESTED.slice(1)]])
    expect(await codeOf(run(store, { execute: true, attested }))).toBe("marker_attestation");
  expect(await codeOf(run(store, { attested: ATTESTED }))).toBe("marker_attestation");
  expect(await codeOf(run(store, { keyRoot: "../x" }))).toBe("marker_key_root");
  expect(await get(store, orgFenceAuthorityKey(ROOT, ORG1))).toBeNull();
});

test("the CLI: strict argv; the attest clause on --execute only; through the tool's stores to the same marker", async () => {
  const bucket = "96bulls-aws-sessions-prod-transcripts-000000000000", kms = "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000";
  const base = ["--bucket", bucket, "--region", "us-east-1", "--org", ORG1];
  expect(parseMarkerArgs(["--dry-run", ...base])).toEqual({ mode: "dry_run", bucket, region: "us-east-1", orgs: [ORG1], attested: [] });
  expect(parseMarkerArgs(["--execute", ...base, "--kms-key-arn", kms, "--attest", MARKER_ATTEST_CLAUSE]))
    .toEqual({ mode: "execute", bucket, region: "us-east-1", orgs: [ORG1], kmsKeyArn: kms, attested: ATTESTED });
  for (const argv of [
    base, ["--dry-run", "--execute", ...base], ["--dry-run", "--dry-run", ...base], ["--dry-run", "--bucket", bucket, "--region", "us-east-1"],
    ["--dry-run", ...base, "--org", ORG1], ["--dry-run", ...base, "--org", "ORG"], ["--dry-run", ...base, "--kms-key-arn", kms],
    ["--dry-run", ...base, "--attest", MARKER_ATTEST_CLAUSE], ["--execute", ...base, "--kms-key-arn", kms],
    ["--execute", ...base, "--kms-key-arn", kms, "--attest", "worker_http_admission_off"], ["--execute", ...base, "--attest", MARKER_ATTEST_CLAUSE],
    ["--dry-run", ...base, "--checkpoint-file", "x"], ["--dry-run", ...base, "positional"], ["--dry-run", "--bucket", "s3://x", "--region", "us-east-1", "--org", ORG1],
  ]) expect(() => parseMarkerArgs(argv)).toThrow();
  const store = fresh();
  const s = await runMarkerTool(parseMarkerArgs(["--execute", ...base, "--kms-key-arn", kms, "--attest", MARKER_ATTEST_CLAUSE]),
    { env: {}, credentials: { accessKeyId: "AKIA0000000000000000", secretAccessKey: "x" }, create: () => store, now: () => NOW });
  expect(s).toMatchObject({ orgs_written: 1, orgs_refused: 0 });
  expect(JSON.parse((await get(store, orgFenceAuthorityKey(ROOT, ORG1)))!)).toEqual(orgMarkerDoc(ORG1, NOW));
});
