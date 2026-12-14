/**
 * Bridge parity (Khaliq's one-release plan, 2026-12-14, addition 2): an upload-inbox object written by the
 * relayhistory-cloud old-desktop inbox bridge (packages/relayhistory/src/lib/inbox-bridge.ts) must be promoted
 * exactly as the object a 2026.11.4+ desktop PUTs directly: the same witness, privacy-journal, fence and
 * revision decisions, the same receipt, the same canonical objects.
 *
 * The bridge's object differs from a desktop's in four ways (relayhistory-cloud docs/delivery-inbox-bridge.md,
 * "What it does", steps 2, 4 and 5):
 *   - its body is the old desktop's own zstd frame byte for byte, or the request re-framed as zstd, and with no
 *     zstd encoder in the runtime that frame is RAW blocks (inbox-bridge.ts rawZstdFrame, identical to raw-chunks.ts);
 *   - it carries no Content-Encoding (a deliberate deviation from contract section 2). The store abstraction used
 *     here keeps no Content-Encoding field at all, so this file proves only that promotion never depends on one
 *     (the consumer reads with response-content-encoding=identity); the header itself is pinned in relayhistory-cloud;
 *   - its witness `exp` is 14 days by default and may be up to 30 (not relay-control's short lifetime);
 *   - its witness seq is the privacy-journal seq read before the body, never cached.
 * Each case below runs the hosted promote path (the upload-admission Lambda over the S3 ledger, no SQL) once with
 * a desktop-shaped object and once with a bridge-shaped object for the same batch, on separate stores, and
 * asserts the two runs leave identical results. The cases also assert the expected decision itself, so a
 * change that broke both paths the same way still fails here.
 *
 * Not covered here (pinned on the relayhistory-cloud side or by design): the bridge's own HTTP answers and
 * receipt (its tests pin the receipt to prepareDelivery for the contract vectors), and its documented
 * divergence that a reused batch id with other content is acknowledged (200) and refused only after the ACK.
 */
import { afterAll, afterEach, beforeAll, describe, expect, mock, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { rawZstdFrame } from "@rhc/lib/pipeline/raw-chunks.ts";
import { objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import type { HistoryExportRecord } from "../vendor/delivery/delivery-contracts.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";

// No SQL on this path, as in upload-admission-s3-ledger.test.ts: every SQL entry point records a call and throws.
const REAL_LEDGER_SQL = { ...(await import("../ledger-sql.ts")) };
const REAL_CONSENT_SQL = { ...(await import("../upload-consent-sql.ts")) };
afterAll(() => {
  mock.module("../ledger-sql.ts", () => REAL_LEDGER_SQL);
  mock.module("../upload-consent-sql.ts", () => REAL_CONSENT_SQL);
});
const sqlCalls: string[] = [];
mock.module("../ledger-sql.ts", () => ({
  sqlLedger: () => { sqlCalls.push("sqlLedger"); throw new Error("SQL ledger used on the S3 path"); },
  ledgerErrorCode: () => "ledger_error",
  ledgerErrorCodeFrom: () => "ledger_error",
  parseClaimResult: () => { sqlCalls.push("parseClaimResult"); throw new Error("SQL"); },
  acceptedGenerationSet: () => { sqlCalls.push("acceptedGenerationSet"); throw new Error("SQL"); },
}));
mock.module("../upload-consent-sql.ts", () => ({
  sqlUploadConsentStore: () => { sqlCalls.push("sqlUploadConsentStore"); throw new Error("SQL consent store used on the S3 path"); },
  parseConsentSnapshot: () => { sqlCalls.push("parseConsentSnapshot"); throw new Error("SQL"); },
}));

const { createUploadAdmissionHandler } = await import("../upload-admission-lambda.ts");
const { hostedUploadAdmissionRuntime } = await import("../upload-admission-hosted.ts");
const { uploadAdmissionStatus, uploadDirectConfig, uploadStatusKey } = await import("../upload-admission.ts");
const { journalKey, outcomeKey, receiptDir } = await import("../async-admission.ts");
const { fenceAuthorityKey, s3Ledger, s3LedgerKeys } = await import("../ledger-s3.ts");
const { encodeUploadWitness, parseUploadKey, parseUploadWitnessKey, uploadKeyPrefix, uploadObjectKey, uploadObjectSha256Hex, UPLOAD_INBOX_MAX_OBJECT_AGE_MS } =
  await import("../upload-inbox-contract.ts");

const V = JSON.parse(readFileSync(join(import.meta.dir, "../../../docs/contracts/relay-upload-inbox-v1.vectors.json"), "utf8"));
const WITNESS_KEY = V.witness.testOnlyKey as string;
const KEY = parseUploadWitnessKey(WITNESS_KEY);
const ROOT = "96bulls";
const T0 = 1_800_000_000_000;
const DAY_S = 24 * 3600;
const ENV = {
  HISTORY_UPLOAD_DIRECT: "on", INGEST_LEDGER: "s3", AWS_REGION: "us-east-1",
  UPLOAD_ADMISSION_BUCKET: "96bulls-aws-synthetic-transcripts-111111111111", UPLOAD_ADMISSION_SECRET_ID: "96bulls/aws-synthetic/upload-admission", INGEST_KEY_ROOT: ROOT,
};
const saved: Record<string, string | undefined> = {};
beforeAll(() => { for (const [k, v] of Object.entries(ENV)) { saved[k] = process.env[k]; process.env[k] = v; } });
afterAll(() => { for (const k of Object.keys(ENV)) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; } });
const cleanups: (() => void)[] = [];
afterEach(() => { cleanups.splice(0).forEach((f) => f()); sqlCalls.length = 0; });

// The bridge's no-encoder framing is the pipeline's own rawZstdFrame byte for byte: relay-upload-inbox-v1.bridge-vectors.json
// pins both (upload-bridge-vectors.test.ts here, the vectors test in relayhistory-cloud there).
const MAX_RAW_BLOCK = 128 * 1024;

// ---- the two writers ----

type Shape = "desktop" | "bridge" | "bridge-raw";
interface UploadOpts {
  /** The witness seq (the journal seq the issuer read). Default 0. */
  seq?: number;
  /** Witness exp, seconds. Default: desktop 1 h, bridge 14 d (DEFAULT_WITNESS_TTL_SECONDS). */
  exp?: number;
  /** The witness's user, when a case needs a witness bound to someone else. Default: TENANT.userId. */
  witnessUser?: string;
}

const encoder = new TextEncoder();
const requestBytes = async (batchId: string, records: HistoryExportRecord[]) =>
  encoder.encode(JSON.stringify({ protocolVersion: 1, batch: await batch(records, { batch_id: batchId }) }));

async function put(store: ObjectStore, shape: Shape, batchId: string, records: HistoryExportRecord[], o: UploadOpts = {}): Promise<string> {
  const json = await requestBytes(batchId, records);
  // The desktop compresses; the bridge stores the old desktop's zstd frame (compressed) or, without an encoder, raw blocks.
  const bytes = shape === "bridge-raw" ? rawZstdFrame(json) : new Uint8Array(zstdCompressSync(Buffer.from(json)));
  const seq = o.seq ?? 0;
  const exp = o.exp ?? Math.floor(T0 / 1000) + (shape === "desktop" ? 3600 : 14 * DAY_S);
  const key = uploadObjectKey(uploadKeyPrefix({ keyRoot: ROOT, ...TENANT }), { originId: "origin-1", batchId, objectSha256Hex: uploadObjectSha256Hex(bytes), witnessSeq: seq });
  const witness = encodeUploadWitness(KEY, { v: 1, org: TENANT.orgId, ws: TENANT.workspaceId, user: o.witnessUser ?? TENANT.userId, seq, exp });
  // Both PUT Content-Type: application/json (contract section 2; inbox-bridge.ts putCreateOnly). The desktop adds
  // Content-Encoding: zstd and the bridge does not; this store abstraction keeps no Content-Encoding, so the two
  // objects differ here only in their bytes and witness, which is what promotion reads.
  await store.put(objectKey(key), bytes, { metadata: { "relay-witness": witness }, contentType: "application/json" });
  return key;
}

// ---- the hosted consumer, one per run ----

const s3Body = (key: string) => JSON.stringify({ Records: [{ eventName: "ObjectCreated:Put", s3: { object: { key: encodeURIComponent(key).replace(/%2F/g, "/") } } }] });
const exists = async (store: ObjectStore, key: string) => (await store.head(objectKey(key))) !== undefined;
const readJson = async (store: ObjectStore, key: string) => JSON.parse(new TextDecoder().decode(await readAll((await store.getObject(objectKey(key))).body)));
async function listAll(store: ObjectStore, prefix: string): Promise<string[]> {
  const out: string[] = [];
  let cursor: string | undefined;
  do { const page = await store.list(objectKey(prefix), cursor); out.push(...page.items.map((i) => String(i.key))); cursor = page.nextCursor; } while (cursor);
  return out.sort();
}

const writeAuthority = (store: ObjectStore) => store.put(objectKey(fenceAuthorityKey(ROOT)),
  encoder.encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: T0 })), { contentType: "application/json" });
const writeJournal = (store: ObjectStore, seq: number) => store.put(objectKey(journalKey(ROOT, TENANT)),
  encoder.encode(JSON.stringify({ v: 3, seq, pending: [], ambiguous: [] })), { contentType: "application/json" });

function consumer() {
  const s = scratchStore();
  cleanups.push(s.done);
  const inner = s.store;
  // LastModified is the PUT time the witness `exp` is judged at, and the age the read deadline is judged on.
  let lastModified = T0 - 1000;
  const store: ObjectStore = {
    backend: inner.backend,
    head: (k) => inner.head(k),
    get: (k, r) => inner.get(k, r),
    getObject: async (k, r) => { const o = await inner.getObject(k, r); return { ...o, meta: { ...o.meta, lastModified: new Date(lastModified) } }; },
    list: (p, c) => inner.list(p, c),
    presignGet: (k, t) => inner.presignGet(k, t),
    put: (k, b, o) => inner.put(k, b, o),
    delete: (k) => inner.delete(k),
  };
  const lines: Record<string, unknown>[] = [];
  const handler = createUploadAdmissionHandler(hostedUploadAdmissionRuntime({
    secret: async () => JSON.stringify({ upload_witness_key: WITNESS_KEY }),
    store: () => store,
    fetcher: (async () => { throw new Error("no network on this path"); }) as never,
    nowMs: () => T0,
  }), (l) => void lines.push(l));
  let n = 0;
  const deliver = async (key: string) => handler({ Records: [{ messageId: `m${++n}`, body: s3Body(key) }] });
  return { store, deliver, lines, setLastModified: (ms: number) => { lastModified = ms; } };
}
type Consumer = ReturnType<typeof consumer>;

/**
 * The canonical writer stamps wall-clock times (record `received_at`, manifest `created_at` / `updated_at` /
 * `opened_at`), not the consumer's injected clock, so two runs of the SAME upload differ in those fields and in
 * every digest, size and key segment derived from the chunk bytes. Those are blanked; everything else must match.
 */
const ISO = /\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z/g;
const DERIVED = new Set(["content_sha256", "sha256", "sha256_8", "stored_sha256", "raw_sha256", "stored_bytes"]);
function blank(v: unknown): unknown {
  if (Array.isArray(v)) return v.map(blank);
  if (v && typeof v === "object") return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, DERIVED.has(k) ? "<derived>" : blank(x)]));
  return typeof v === "string" ? v.replace(ISO, "<time>") : v;
}
function canonicalEntry(key: string, bytes: Uint8Array): [string, string] {
  const k = key.replace(/-[0-9a-f]{8}\.ndjson\.zst$/, "-<sha8>.ndjson.zst");
  const text = new TextDecoder().decode(key.endsWith(".zst") ? zstdDecompressSync(bytes) : bytes);
  const lines = key.endsWith(".ndjson.zst") ? text.split("\n").filter((l) => l !== "") : [text];
  return [k, JSON.stringify(lines.map((l) => blank(JSON.parse(l))))];
}

/** Everything a promotion decides, with nothing that depends on the object's bytes (the inbox key carries their digest). */
async function decisions(c: Consumer, key: string, batchIds: string[], recordIds: string[]) {
  const parts = parseUploadKey(key) as never;
  const status = await uploadAdmissionStatus({ store: c.store, keyRoot: ROOT }, uploadDirectConfig({ HISTORY_UPLOAD_DIRECT: "on" }), TENANT, key);
  const statusKey = uploadStatusKey(parts);
  const stored = (await exists(c.store, statusKey)) ? await readJson(c.store, statusKey) : null;
  const keys = s3LedgerKeys(ROOT, TENANT);
  const batches: Record<string, unknown> = {};
  for (const id of batchIds) {
    const k = keys.batch("origin-1", id);
    if (!(await exists(c.store, k))) { batches[id] = null; continue; }
    const b = await readJson(c.store, k);
    batches[id] = { state: b.state, digest: b.digest, receiptId: b.receiptId };
  }
  const revisions: Record<string, unknown> = {};
  for (const id of recordIds) {
    const k = keys.revisions("origin-1", id);
    revisions[id] = (await exists(c.store, k)) ? (await readJson(c.store, k)).records[id] ?? null : null;
  }
  // The canonical layout: every key and every object's content (what the read API and indexer serve), normalized.
  const canonical: [string, string][] = [];
  for (const k of await listAll(c.store, `${ROOT}/${TENANT.orgId}/v1`)) {
    const bytes = await readAll((await c.store.getObject(objectKey(k))).body);
    canonical.push(canonicalEntry(k, bytes));
  }
  let outcome: unknown = null;
  if (stored?.receiptId) {
    for (const state of ["admitted", "refused"] as const) {
      const k = outcomeKey(receiptDir(ROOT, TENANT, "origin-1", stored.receiptId), state);
      if (await exists(c.store, k)) { const o = await readJson(c.store, k); outcome = { state: o.state, code: o.code }; }
    }
  }
  return {
    inboxKept: await exists(c.store, key),
    status: status.ok ? { state: (status.body as { state: string }).state, code: (status.body as { code?: string }).code ?? null } : { http: status.status, code: status.code },
    stored: stored ? { state: stored.state, code: stored.code ?? null, receiptId: stored.receiptId ?? null } : null,
    outcome,
    batches,
    revisions,
    canonical,
  };
}

/** Runs one case on a desktop-shaped and a bridge-shaped object and returns both results for comparison. */
async function parity<T>(run: (c: Consumer, shape: Shape) => Promise<T>, bridgeShape: Shape = "bridge") {
  const desktop = await run(consumer(), "desktop");
  const bridge = await run(consumer(), bridgeShape);
  expect(sqlCalls).toEqual([]);
  return { desktop, bridge };
}

const TWO = () => [record({ record_id: "r1" }), record({ record_id: "r2", session_id: "sess-2" })];

describe("bridge parity: a bridged upload is promoted exactly as a direct desktop upload", () => {
  test("control: the comparison is not vacuous (one changed character in a payload is a difference)", async () => {
    const run = async (text: string) => {
      const c = consumer();
      await writeAuthority(c.store);
      const key = await put(c.store, "desktop", "batch-1", [record({ record_id: "r1", payload: { text, ts_ms: 1_761_955_200_000 } })]);
      await c.deliver(key);
      return decisions(c, key, ["batch-1"], ["r1"]);
    };
    const a = await run("hello");
    expect(await run("hello")).toEqual(a);
    expect(await run("hellp")).not.toEqual(a);
  });

  for (const bridgeShape of ["bridge", "bridge-raw"] as const) {
    test(`admitted (${bridgeShape}): same receipt, batch record, revisions and canonical objects; inbox emptied`, async () => {
      const { desktop, bridge } = await parity(async (c, shape) => {
        await writeAuthority(c.store);
        await writeJournal(c.store, 0);
        const key = await put(c.store, shape, "batch-1", TWO());
        const res = await c.deliver(key);
        return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
      }, bridgeShape);
      expect(desktop.res).toEqual({ batchItemFailures: [] });
      expect(desktop).toMatchObject({ inboxKept: false, status: { state: "admitted" }, outcome: { state: "admitted", code: "accepted" }, batches: { "batch-1": { state: "committed" } } });
      expect(desktop.canonical.filter(([k]) => k.endsWith("/manifest.json"))).toHaveLength(2);
      expect(bridge).toEqual(desktop);
    });
  }

  test("a raw-block frame over 128 KiB (several blocks) decodes and admits exactly as the compressed frame", async () => {
    // Twelve records of 16 KiB text: about 200 KiB of JSON, so rawZstdFrame writes two blocks.
    const big = () => Array.from({ length: 12 }, (_, i) => record({ record_id: `big-${i}`, payload: { text: `${i}:`.padEnd(16 * 1024, "x"), ts_ms: 1_761_955_200_000 + i } }));
    expect(rawZstdFrame(await requestBytes("batch-big", big())).byteLength).toBeGreaterThan(MAX_RAW_BLOCK + 9);
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      const key = await put(c.store, shape, "batch-big", big());
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-big"], big().map((r) => r.record_id))) };
    }, "bridge-raw");
    expect(desktop).toMatchObject({ res: { batchItemFailures: [] }, status: { state: "admitted" }, batches: { "batch-big": { state: "committed" } } });
    expect(bridge).toEqual(desktop);
  });

  test("a redelivered notification after admission acknowledges without writing again", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      const key = await put(c.store, shape, "batch-1", TWO());
      const first = await c.deliver(key);
      const before = await decisions(c, key, ["batch-1"], ["r1", "r2"]);
      const second = await c.deliver(key);
      return { first, second, before, after: await decisions(c, key, ["batch-1"], ["r1", "r2"]) };
    });
    expect(desktop.second).toEqual({ batchItemFailures: [] });
    expect(desktop.after).toEqual(desktop.before);
    expect(bridge).toEqual(desktop);
  });

  test("a reset that completes after the witness seq was read refuses the upload (privacy superseded), on both", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      await writeJournal(c.store, 0);
      const key = await put(c.store, shape, "batch-1", TWO(), { seq: 0 });
      await writeJournal(c.store, 1); // the reset lands between the witness read and the promotion
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(desktop).toMatchObject({ status: { state: "refused", code: "delivery_privacy_superseded" }, outcome: { state: "refused", code: "delivery_privacy_superseded" },
      batches: { "batch-1": { state: "pending" } }, revisions: { r1: null, r2: null }, canonical: [] });
    expect(bridge).toEqual(desktop);
  });

  test("a witness seq ahead of the user's journal is refused (upload_witness_seq_mismatch), on both", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      await writeJournal(c.store, 0);
      const key = await put(c.store, shape, "batch-1", TWO(), { seq: 3 });
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(desktop).toMatchObject({ inboxKept: false, stored: { state: "refused", code: "upload_witness_seq_mismatch" }, canonical: [] });
    expect(bridge).toEqual(desktop);
  });

  test("a disabled session (the S3 fence) is acknowledged and not stored, on both", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      await s3Ledger(c.store, ROOT).setSessionUploads({ tenant: TENANT, originId: "origin-1", sessions: [["claude", "sess-2"]], enabled: false });
      const key = await put(c.store, shape, "batch-1", TWO());
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(desktop.res).toEqual({ batchItemFailures: [] });
    expect(desktop).toMatchObject({ inboxKept: false, status: { state: "admitted" }, outcome: { state: "admitted" }, batches: { "batch-1": { state: "committed" } } });
    // The enabled session's record is stored and indexed; the disabled one's leaves no revision to forget later.
    expect((desktop.revisions.r1 as unknown[])[0]).toBe(1);
    expect(desktop.revisions.r2).toBeNull();
    expect(desktop.canonical.filter(([k]) => k.endsWith("/manifest.json"))).toHaveLength(1);
    expect(desktop.canonical.some(([k]) => k.includes("sess-2"))).toBe(false);
    expect(bridge).toEqual(desktop);
  });

  test("a lower revision after a higher one is stale: the revision index keeps the higher one, on both", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      const first = await put(c.store, shape, "batch-1", [record({ record_id: "r1", revision: 2, payload: { text: "newer", ts_ms: 1_761_955_200_000 } })]);
      await c.deliver(first);
      const before = await decisions(c, first, ["batch-1"], ["r1"]);
      const second = await put(c.store, shape, "batch-2", [record({ record_id: "r1", revision: 1, payload: { text: "older", ts_ms: 1_761_955_200_000 } })]);
      const res = await c.deliver(second);
      return { res, before, after: await decisions(c, second, ["batch-1", "batch-2"], ["r1"]) };
    });
    // batch-2 reaches a terminal admitted decision (a stale record is acknowledged, not retried or refused),
    // and the full revision tuple (revision, revisionId, digest, sessionKey, epoch, resets) is the higher one's.
    expect(desktop.res).toEqual({ batchItemFailures: [] });
    expect(desktop.after).toMatchObject({ inboxKept: false, status: { state: "admitted" }, outcome: { state: "admitted", code: "replay_fast" },
      batches: { "batch-2": { state: "committed" } } });
    expect(desktop.after.revisions.r1).toEqual(desktop.before.revisions.r1);
    expect((desktop.after.revisions.r1 as unknown[])[0]).toBe(2);
    expect(desktop.after.revisions.r1 as unknown[]).toHaveLength(6);
    expect(desktop.after.canonical).toEqual(desktop.before.canonical);
    expect(bridge).toEqual(desktop);
  });

  test("a reused batch id with other content is refused at the ledger claim, on both (the bridge already ACKed it)", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      await c.deliver(await put(c.store, shape, "batch-x", [record({ record_id: "r1" })]));
      const key = await put(c.store, shape, "batch-x", [record({ record_id: "r9", session_id: "sess-9" })]);
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-x"], ["r1", "r9"])) };
    });
    // The outcome is delivery_conflict; the status maps it to the section 6 catch-all (contractCode: a recorded gap).
    expect(desktop).toMatchObject({ outcome: { state: "refused", code: "delivery_conflict" }, status: { state: "refused", code: "admission_failed" }, revisions: { r9: null } });
    expect(desktop.canonical.some(([k]) => k.includes("sess-9"))).toBe(false);
    expect(bridge).toEqual(desktop);
  });

  test("a witness bound to another user than the key's tenant is refused, on both", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      const key = await put(c.store, shape, "batch-1", TWO(), { witnessUser: "user-2" });
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(desktop).toMatchObject({ stored: { state: "refused", code: "upload_tenant_mismatch" }, canonical: [], batches: { "batch-1": null } });
    expect(bridge).toEqual(desktop);
  });

  test("witness exp is judged at the PUT time: a 30-day bridge witness admits; one already expired at the PUT is refused, as a desktop's", async () => {
    const long = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      const exp = Math.floor(T0 / 1000) + (shape === "desktop" ? 3600 : 30 * DAY_S);
      const key = await put(c.store, shape, "batch-1", TWO(), { exp });
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(long.desktop).toMatchObject({ status: { state: "admitted" } });
    expect(long.bridge).toEqual(long.desktop);

    const expired = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      // PUT at T0 - 1 h; the witness expired an hour before that (well past the 5-minute skew allowance).
      c.setLastModified(T0 - 3600_000);
      const key = await put(c.store, shape, "batch-1", TWO(), { exp: Math.floor((T0 - 2 * 3600_000) / 1000) });
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(expired.desktop).toMatchObject({ stored: { state: "refused", code: "upload_witness_expired" }, canonical: [] });
    expect(expired.bridge).toEqual(expired.desktop);

    // Control: valid at the PUT, expired by the time the consumer reads it. Judged at the PUT, so it admits.
    const late = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      c.setLastModified(T0 - 2 * 3600_000);
      const key = await put(c.store, shape, "batch-1", TWO(), { exp: Math.floor((T0 - 3600_000) / 1000) });
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(late.desktop).toMatchObject({ res: { batchItemFailures: [] }, status: { state: "admitted" }, batches: { "batch-1": { state: "committed" } } });
    expect(late.bridge).toEqual(late.desktop);
  });

  test("an object past the 14-day read deadline is acknowledged expired and left for the inbox lifecycle, on both", async () => {
    const { desktop, bridge } = await parity(async (c, shape) => {
      await writeAuthority(c.store);
      c.setLastModified(T0 - UPLOAD_INBOX_MAX_OBJECT_AGE_MS - 60_000);
      // A bridge witness (14 d) issued at that PUT time is still valid then; the read deadline, not the witness, decides.
      const key = await put(c.store, shape, "batch-1", TWO(), { exp: Math.floor((T0 - UPLOAD_INBOX_MAX_OBJECT_AGE_MS) / 1000) + DAY_S });
      const res = await c.deliver(key);
      return { res, ...(await decisions(c, key, ["batch-1"], ["r1", "r2"])) };
    });
    expect(desktop).toMatchObject({ res: { batchItemFailures: [] }, inboxKept: true, stored: null, canonical: [], batches: { "batch-1": null } });
    expect(bridge).toEqual(desktop);
  });
});
