/**
 * Summary sentinels (design rev 6): the eraser fences every erased session dir's summary keys with a content-free,
 * nonce-bodied, single-part conditional sentinel installed under Bob Costas's own summary locks, purges every other version, and
 * verification accepts exactly the pinned sentinels. Offline: the versioned fake S3 (fake-s3-versions.ts) extended with
 * conditional single-part PutObject (ETag = MD5 of the body, as SSE-S3/unencrypted S3) and an ObjectStore view, so the UNCHANGED legacy writer
 * (src/bob-costas/summary-objects.ts writeSummaryObject / clearSummaryObject) runs against the same versions.
 */
import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { ObjectStoreError } from "../../../packages/object-store/src/errors.ts";
import { objectKey, type ObjectStore, type PutOpts } from "../../../packages/object-store/src/index.ts";
import { parseSessionKey } from "../../../packages/object-store/src/layout.ts";
import { FakeS3Versions } from "../../migration/__tests__/fake-s3-versions.ts";
import { createAzureBlobEraser } from "../../migration/azure-blob-erasure/eraser.ts";
import { summaryObjectKey } from "../../bob-costas/summary-objects.ts";
// The EXACT legacy writer (git blob 07db62f3: src/bob-costas/summary-objects.ts at main 93f2b2df and at services
// 3d579917, the customer's image), only its one import path rewritten; pinned by hash below.
import { clearSummaryObject, writeSummaryObject, type SummaryRecord } from "./fixtures/legacy-summary-objects-07db62f3.ts";
import { readFileSync } from "node:fs";
import { masterKeyring, parseMasterKeys } from "../../shared/keyring.ts";
import { assertNoExpiryUnderRoot, assertSentinelEncryption, eraseDiscoveredSessionBytes, SessionEraseRefused, type SummarySentinelPort } from "../selfhost-eraser.ts";
import { s3SentinelPreflight, summaryLockPort } from "../selfhost-runtime.ts";
import { sessionEraseWorker, type EraseLedger, type SweepPass } from "../runtime.ts";
import { isSummarySentinel, SUMMARY_SENTINEL_META, summarySentinelKeys } from "../summary-sentinel.ts";

const ROOT = "96bulls", ORG = "org-a", WS = "ws-1", SRC = "claude", SID = "abc";
const NOW = Date.UTC(2026, 11, 8, 12);
const dirOf = (machine: string, date = "2026/12/01", sid = SID, src = SRC) => `${ROOT}/${ORG}/v1/ws=${WS}/m=${machine}/h=${src}/d=${date}/s=${sid}/`;
const DIR = dirOf("m1"), DIR2 = dirOf("m2", "2026/12/02");
const SHORT = `${DIR}summary/short.json.enc`, LONG = `${DIR}summary/long.json.enc`;
const NEIGHBOURS = [`${dirOf("m1", "2026/12/01", "abcd")}manifest.json`, `${dirOf("m1", "2026/12/01", "abcd")}summary/short.json.enc`,
  `${dirOf("m1", "2026/12/01", SID, "codex")}summary/short.json.enc`, `${dirOf("m1", "2026/12/01", "other")}manifest.json`];
const KEY = { orgId: ORG, workspaceId: WS, source: SRC, sessionId: SID };
const md5 = (b: Uint8Array) => createHash("md5").update(b).digest("hex");
const bytes = (s: string) => new TextEncoder().encode(s);

/** In-process stand-in for Bob's pg advisory summary locks: one FIFO mutex per lock string. */
class Locks {
  #tails = new Map<string, Promise<void>>();
  held = new Set<string>();
  async with<T>(name: string, work: () => Promise<T>): Promise<T> {
    const prev = this.#tails.get(name) ?? Promise.resolve();
    let release!: () => void;
    const mine = new Promise<void>((r) => (release = r));
    this.#tails.set(name, prev.then(() => mine));
    await prev;
    this.held.add(name);
    try { return await work(); } finally { this.held.delete(name); release(); }
  }
  async withAll<T>(names: readonly string[], work: () => Promise<T>): Promise<T> {
    const [first, ...rest] = names;
    return first === undefined ? work() : this.with(first, () => this.withAll(rest, work));
  }
}

/** The versioned fake plus conditional single-part PutObject (with metadata) and a conditional ObjectStore view. */
class SentinelS3 extends FakeS3Versions {
  meta = new Map<string, Record<string, string>>();
  puts = 0;
  /** GET ?encryption answer (default: no default encryption configured). */
  encryption = { status: 404, body: "<Error><Code>ServerSideEncryptionConfigurationNotFoundError</Code></Error>" };
  /** Runs right before an eraser PUT is evaluated (simulates a late write winning the race). */
  beforePut?: (key: string) => void;
  /** Parks a legacy put AFTER its condition was fixed by the caller and BEFORE the store evaluates it. */
  parkPut?: (key: string, opts: PutOpts | undefined) => Promise<void>;
  constructor() {
    super();
    const base = this.fetch;
    this.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const u = new URL(String(input));
      const key = decodeURIComponent(u.pathname.replace(/^\/b\/?/, ""));
      const method = init?.method ?? "GET";
      const h = new Headers(init?.headers);
      if (method === "GET" && u.searchParams.has("encryption")) return new Response(this.encryption.body, { status: this.encryption.status });
      if (method === "PUT") {
        const body = new Uint8Array(await new Response(init!.body as BodyInit).arrayBuffer());
        this.beforePut?.(key);
        const cur = this.current(key);
        const inm = h.get("if-none-match"), im = h.get("if-match")?.replace(/^"|"$/g, "");
        if ((inm === "*" && cur) || (im !== undefined && (!cur || cur.etag !== im)))
          return new Response("<Error><Code>PreconditionFailed</Code></Error>", { status: 412 });
        this.puts++;
        const meta: Record<string, string> = {};
        h.forEach((v, k) => { if (k.startsWith("x-amz-meta-")) meta[k.slice(11)] = v; });
        const v = this.put(key, NOW, md5(body), body);
        this.meta.set(v, meta);
        return new Response(null, { headers: { "x-amz-version-id": v, etag: `"${md5(body)}"` } });
      }
      return base(input, init);
    }) as typeof fetch;
  }
  current(key: string) {
    const v = this.keys.get(key)?.[0];
    return v && !v.marker ? v : undefined;
  }
  /** A single-part object (a legacy Bob write or a manifest): a plain 32-hex ETag. */
  single(key: string, body = bytes("x"), meta: Record<string, string> = {}, at = NOW - 1000): string {
    const v = this.put(key, at, md5(body), body);
    this.meta.set(v, meta);
    return v;
  }
  /** The single-part conditional ObjectStore view the legacy writer uses (head / getObject / put). */
  store(): ObjectStore {
    const metaOf = (key: string) => {
      const v = this.current(key);
      return v && { key: objectKey(key), size: v.body?.byteLength ?? 0, lastModified: new Date(v.at), version: { eTag: v.etag, version: v.id }, metadata: { ...(this.meta.get(v.id) ?? {}) } };
    };
    return {
      backend: "s3",
      head: async (k) => metaOf(String(k)),
      getObject: async (k) => {
        const m = metaOf(String(k));
        if (!m) throw new ObjectStoreError("not_found", "s3", "missing", { status: 404 });
        return { meta: m, body: new Blob([this.current(String(k))!.body ?? new Uint8Array()]).stream() };
      },
      put: async (k, body, opts) => {
        const key = String(k);
        await this.parkPut?.(key, opts);
        const cur = this.current(key);
        if (opts?.ifNoneMatch && cur) throw new ObjectStoreError("already_exists", "s3", "exists", { status: 412 });
        if (opts?.ifMatch && (!cur || cur.etag !== opts.ifMatch.eTag)) throw new ObjectStoreError("precondition_failed", "s3", "changed", { status: 412 });
        const etag = md5(body);
        const id = this.put(key, NOW, etag, body);
        this.meta.set(id, { ...(opts?.metadata ?? {}) });
        return { eTag: etag, version: id };
      },
      get: async () => { throw new Error("unused"); },
      list: async () => { throw new Error("unused"); },
      presignGet: async () => { throw new Error("unused"); },
      delete: async () => { throw new Error("unused"); },
    } as ObjectStore;
  }
}

function seed(): SentinelS3 {
  const s = new SentinelS3();
  s.pageSize = 3;
  for (const d of [DIR, DIR2]) {
    s.single(`${d}manifest.json`); s.single(`${d}manifest.json`);
    s.single(`${d}raw/0000000001-0-abcd1234.ndjson.zst`);
  }
  s.single(SHORT, bytes("old-ciphertext-1")); s.single(SHORT, bytes("old-ciphertext-2")); // two summary versions
  s.mark(`${DIR}summary/long.json.enc`, NOW - 500); // a delete marker only
  for (const k of NEIGHBOURS) s.single(k);
  return s;
}

const locks = () => new Locks();
const port = (s: SentinelS3, l: Locks, over: Partial<SummarySentinelPort> = {}): SummarySentinelPort => ({
  summaryLocks: (keys, work) => l.withAll(keys.map((k) => `96bulls:summary:${k}`), work), store: s.eraser(), ...over,
});
const erase = (s: SentinelS3, p: SummarySentinelPort | undefined, extra: Record<string, unknown> = {}) =>
  eraseDiscoveredSessionBytes(s.eraser(), KEY, { keyRoot: ROOT, bucket: "b", now: () => NOW, log: () => {}, ...(p ? { summarySentinels: p } : {}), ...extra });
const keysUnder = (s: SentinelS3, prefix: string) => [...s.keys.keys()].filter((k) => k.startsWith(prefix)).sort();
const neighboursIntact = (s: SentinelS3) => NEIGHBOURS.every((k) => (s.keys.get(k)?.length ?? 0) === 1);

const HEX_A = "a".repeat(64);
const ids = { orgId: ORG, workspaceId: WS };
const record = (over: Partial<SummaryRecord> = {}): SummaryRecord => ({
  v: 1, kind: "short", revision: 3, status: "ready", summary: "LATE-SUMMARY", model: "extractive/v1",
  built_at: "2026-12-08T00:00:00.000Z", source_content_sha256: "c".repeat(64), trace_id: "01a188e1-ef86-7b16-938a-e91b6b78643b", ...over,
});
const current = { revision: 3, manifestSha256: "f".repeat(64) };
const legacyWrite = async (s: SentinelS3, key = SHORT, over: Partial<SummaryRecord> = {}) =>
  writeSummaryObject({ store: s.store(), keyring: await masterKeyring(parseMasterKeys(`k1:${HEX_A}`)), ids, key, record: record(over), current });

function assertFenced(s: SentinelS3, dir: string) {
  expect(keysUnder(s, dir)).toEqual(summarySentinelKeys(dir));
  for (const k of summarySentinelKeys(dir)) {
    const vs = s.keys.get(k)!;
    expect(vs).toHaveLength(1);
    expect(vs[0]!.marker).toBeUndefined();
    expect(vs[0]!.etag).toBe(md5(vs[0]!.body!)); // single-part: the MD5 of the nonce body
    expect(isSummarySentinel(s.meta.get(vs[0]!.id))).toBe(true);
  }
}

describe("legacy writer fixture", () => {
  test("is git blob 07db62f3 byte for byte, except the rewritten import path", () => {
    const text = readFileSync(new URL("./fixtures/legacy-summary-objects-07db62f3.ts", import.meta.url), "utf8")
      .replace('from "../../../shared/vendor.ts"; // fixture: path rewritten', 'from "../shared/vendor.ts";');
    const body = Buffer.from(text, "utf8");
    const sha1 = createHash("sha1").update(Buffer.concat([Buffer.from(`blob ${body.length}\0`), body])).digest("hex");
    expect(sha1).toBe("07db62f3e3b03d20f4134810c7b191c781684c76");
  });
});

describe("summary sentinel: Bob's lock string", () => {
  test("the eraser's per-dir keys are exactly the strings Bob locks: String(summaryObjectKey(sessionLocation(manifest, manifestKey), kind))", () => {
    for (const manifestKey of [`${DIR}manifest.json`,
      `${ROOT}/${ORG}/upload-generations/g=01234567-1234-4234-8234-0123456789ab/v1/ws=${WS}/m=m9/h=${SRC}/d=2026/12/03/s=${SID}/manifest.json`]) {
      const p = parseSessionKey(manifestKey)!;
      // handler.ts sessionLocation: prefix from the manifest key, ids from the manifest session, startDate = started_at's date.
      const loc = { prefix: p.prefix, workspaceId: p.workspaceId, machineId: p.machineId, harness: p.harness, sessionId: p.sessionId, startDate: p.startDate };
      const bob = (["long", "short"] as const).map((kind) => `96bulls:summary:${String(summaryObjectKey(loc, kind))}`);
      const dir = manifestKey.slice(0, manifestKey.length - "manifest.json".length);
      expect(summarySentinelKeys(dir).map((k) => `96bulls:summary:${k}`)).toEqual(bob);
      expect(bob[0]!.startsWith(`96bulls:summary:${ROOT}/${ORG}/`)).toBe(true); // the key root and org are part of the key
    }
  });

  test("summaryLockPort takes only the summary locks, EXCLUSIVE, in C order, on one transaction", async () => {
    const sql: string[] = [];
    const client = { query: async (text: string, params?: unknown[]) => { sql.push(params ? `${text} ${JSON.stringify(params)}` : text); return { rows: [] }; }, release: () => sql.push("release") };
    const out = await summaryLockPort({ connect: async () => client } as never)([SHORT, LONG], async () => "ok");
    expect(out).toBe("ok");
    expect(sql).toEqual([
      "BEGIN ISOLATION LEVEL READ COMMITTED", "SET LOCAL idle_in_transaction_session_timeout = 0",
      `SELECT pg_advisory_xact_lock(hashtextextended($1, 0)) ${JSON.stringify([`96bulls:summary:${LONG}`])}`,
      `SELECT pg_advisory_xact_lock(hashtextextended($1, 0)) ${JSON.stringify([`96bulls:summary:${SHORT}`])}`,
      "COMMIT", "release",
    ]);
    expect(sql.join("\n")).not.toMatch(/961996|operator-write|org-hold|_shared/);
  });
});

describe("summary sentinel: install, purge, verify", () => {
  test("every discovered dir gets both sentinels (absent and marker-only keys too); nothing else survives; neighbours untouched", async () => {
    const s = seed();
    const r = await erase(s, port(s, locks()));
    expect(r.verified).toBe(true);
    expect(r.summarySentinels).toBe(4);
    expect(r.unsettledSentinelDirs).toBe(0);
    assertFenced(s, DIR); assertFenced(s, DIR2);
    expect(neighboursIntact(s)).toBe(true);
    // Idempotent rerun: reinstalls under the locks, purges the previous sentinel versions, still verified.
    const again = await erase(s, port(s, locks()));
    expect(again.verified).toBe(true);
    assertFenced(s, DIR); assertFenced(s, DIR2);
    // The replaced sentinels are not late objects (review MAJOR 1): nothing late landed, so nothing is counted.
    expect(again.versionsDeleted).toBe(0);
    expect(again.transcriptObjects).toBe(0);
    expect(again.summarySentinelsReplaced).toBe(4);
  });

  test("counts: the first erase counts the pre-erase summary versions; a rerun counts only real late objects, never replaced sentinels", async () => {
    const s = seed();
    const first = await erase(s, port(s, locks()));
    // Pre-erase SHORT versions (2) and the LONG delete marker are real objects and count; nothing was replaced yet.
    expect(first.summarySentinelsReplaced).toBe(0);
    expect(first.versionsDeleted).toBe(s.deletes.length);
    // A late transcript object in a fenced dir: exactly 1.
    s.single(`${DIR}raw/0000000002-0-late0001.ndjson.zst`, bytes("late transcript chunk"));
    const one = await erase(s, port(s, locks()));
    expect(one.verified).toBe(true);
    expect(one.versionsDeleted).toBe(1);
    expect(one.transcriptObjects).toBe(1);
    expect(one.summarySentinelsReplaced).toBe(4);
    assertFenced(s, DIR); assertFenced(s, DIR2);
    // A late summary the legacy writer lands over the sentinel (it re-HEADs and If-Matches the sentinel's ETag): 1.
    expect((await legacyWrite(s)).outcome).toBe("written");
    const summary = await erase(s, port(s, locks()));
    expect(summary.verified).toBe(true);
    expect(summary.versionsDeleted).toBe(1);
    expect(summary.transcriptObjects).toBe(1);
    expect(summary.summarySentinelsReplaced).toBe(4);
    assertFenced(s, DIR);
  });

  test("sweep pass (runtime): no late write settles lateObjects 0; one late object settles lateObjects 1", async () => {
    const s = seed();
    expect((await erase(s, port(s, locks()))).verified).toBe(true);
    const work = { ...KEY, bucket: "b", keyRoot: ROOT, storeRef: "a".repeat(64), sessionIds: [SID] };
    const pass: SweepPass = { ...work, requestId: "r", passNo: 1, leaseToken: "t",
      hardStopAt: new Date(Date.now() + 86_400_000).toISOString(), leaseUntil: new Date(Date.now() + 15 * 60_000).toISOString() };
    const settles: string[] = [];
    const sweep = () => sessionEraseWorker({
      ledger: { admission: async () => "worker_transition", next: async () => null, release: async () => {},
        sweepClaim: async () => pass, sweepAuthorize: async () => 600_000,
        sweepSettle: async (_p: SweepPass, o: object) => { settles.push(JSON.stringify(o)); } } as unknown as EraseLedger,
      identity: { bucket: "b", keyRoot: ROOT, storeRef: "a".repeat(64) },
      bytes: { stagesAbsent: async () => true, erase: (_k, authorize, o) => erase(s, o?.summarySentinels ? port(s, locks()) : undefined, { authorize }) },
      search: { erase: async () => {} },
      searchLock: async (_w, fn) => fn(),
    }).scan();
    await sweep();
    expect(settles).toEqual(['{"lateObjects":0}']);
    s.single(`${DIR2}raw/0000000003-0-late0002.ndjson.zst`, bytes("late"));
    await sweep();
    expect(settles).toEqual(['{"lateObjects":0}', '{"lateObjects":1}']);
    assertFenced(s, DIR); assertFenced(s, DIR2);
  });

  test("without the option nothing changes: the dir is emptied and no sentinel is written", async () => {
    const s = seed();
    const r = await erase(s, undefined);
    expect(r.verified).toBe(true);
    expect(r.summarySentinels).toBeUndefined();
    expect(keysUnder(s, DIR)).toEqual([]);
    expect(s.puts).toBe(0);
  });

  test("dry run installs nothing", async () => {
    const s = seed();
    const before = s.count();
    const r = await erase(s, port(s, locks()), { dryRun: true });
    expect(r.verified).toBe(false);
    expect(s.puts).toBe(0);
    expect(s.count()).toBe(before);
  });

  test("a late write landing just before the create-only sentinel: 412, re-list, If-Match it, purge it", async () => {
    const s = new SentinelS3();
    s.single(`${DIR}manifest.json`);
    let raced = false;
    s.beforePut = (key) => { if (key === LONG && !raced) { raced = true; s.single(LONG, bytes("late")); } };
    const r = await erase(s, port(s, locks()));
    expect(raced).toBe(true);
    expect(r.verified).toBe(true);
    assertFenced(s, DIR);
  });

  test("an ambiguous sentinel put never counts as proof: the run fails and the rerun completes", async () => {
    const s = seed();
    let fail = true;
    const store = s.eraser();
    const flaky: SummarySentinelPort["store"] = { putObjectConditional: async (k, b, o) => {
      if (fail) { fail = false; throw Object.assign(new Error("timeout"), { code: "s3_timeout" }); }
      return store.putObjectConditional(k, b, o);
    } };
    await expect(erase(s, port(s, locks(), { store: flaky }))).rejects.toMatchObject({ code: "s3_timeout" });
    const r = await erase(s, port(s, locks()));
    expect(r.verified).toBe(true);
    assertFenced(s, DIR);
  });

  test("restart midway (sentinels installed, purge interrupted): the dir stays discoverable and the rerun completes", async () => {
    const s = seed();
    let cut = true;
    s.onDelete = (key) => (cut && key.startsWith(DIR) && !key.includes("/summary/") ? ((cut = false), "transport-before") : undefined);
    await expect(erase(s, port(s, locks()))).rejects.toBeDefined();
    expect(summarySentinelKeys(DIR).every((k) => isSummarySentinel(s.meta.get(s.current(k)!.id)))).toBe(true);
    const r = await erase(s, port(s, locks()));
    expect(r.verified).toBe(true);
    assertFenced(s, DIR); assertFenced(s, DIR2);
  });

  test("verification fails while any non-sentinel version remains", async () => {
    const s = seed();
    // A version newer than the successor cutoff is kept (never erased): it must keep the run unverified.
    s.single(`${DIR2}raw/0000000002-0-abcd1234.ndjson.zst`, bytes("x"), {}, NOW + 10);
    const r = await erase(s, port(s, locks()), { modifiedBefore: NOW + 5 });
    expect(r.verified).toBe(false);
  });

  test("a removed sentinel fails verification", async () => {
    const s = seed();
    const store = s.eraser();
    // The store loses the sentinel right after the fence settles (e.g. a lifecycle rule): verify must notice.
    const p = port(s, locks());
    const inner = p.summaryLocks;
    p.summaryLocks = async (keys, work) => { const out = await inner(keys, work); for (const k of keys) s.keys.delete(k.replace(/^96bulls:summary:/, "")); return out; };
    void store;
    const r = await erase(s, p);
    expect(r.verified).toBe(false);
  });
});

describe("summary sentinel: requests already sent with a fixed condition", () => {
  test("If-Match on the exact pre-erase single-part ETag, released after completion: 412, sentinel intact", async () => {
    const s = seed();
    const before = s.current(SHORT)!.etag!;
    const r = await erase(s, port(s, locks()));
    expect(r.verified).toBe(true);
    await expect(s.store().put(objectKey(SHORT), bytes("late"), { ifMatch: { eTag: before } })).rejects.toMatchObject({ code: "precondition_failed" });
    // The sentinel's validator is the MD5 of a nonce body: no earlier version of the key carried it.
    const sentinelTag = s.current(SHORT)!.etag!;
    expect([md5(bytes("old-ciphertext-1")), md5(bytes("old-ciphertext-2"))]).not.toContain(sentinelTag);
    // Two installs never share a validator (fresh nonce each time).
    await erase(s, port(s, locks()));
    expect(s.current(SHORT)!.etag).not.toBe(sentinelTag);
    assertFenced(s, DIR);
  });

  test("create-only (If-None-Match) released after completion: 412, sentinel intact", async () => {
    const s = seed();
    expect((await erase(s, port(s, locks()))).verified).toBe(true);
    await expect(s.store().put(objectKey(LONG), bytes("late"), { ifNoneMatch: true })).rejects.toMatchObject({ code: "already_exists" });
    assertFenced(s, DIR);
  });

  test("a request in flight across the whole erase (sent with If-Match <pre-erase ETag> by a process that then went away) gets 412", async () => {
    for (const condition of ["ifMatch", "ifNoneMatch"] as const) {
      const s = seed();
      const target = condition === "ifMatch" ? SHORT : LONG;
      const pre = s.current(target)?.etag;
      let release!: () => void;
      const parked = new Promise<void>((r) => (release = r));
      let arrived!: () => void;
      const atStore = new Promise<void>((r) => (arrived = r));
      s.parkPut = async () => { arrived(); await parked; };
      const inFlight = s.store().put(objectKey(target), bytes("late"), condition === "ifMatch" ? { ifMatch: { eTag: pre! } } : { ifNoneMatch: true })
        .then(() => "landed", (e: ObjectStoreError) => e.code);
      await atStore;
      s.parkPut = undefined;
      expect((await erase(s, port(s, locks()))).verified).toBe(true);
      release();
      expect(await inFlight).toBe(condition === "ifMatch" ? "precondition_failed" : "already_exists");
      assertFenced(s, DIR);
    }
  });
});

describe("summary sentinel: active legacy code (why the lock drain and the DB cutover are required)", () => {
  test("NEGATIVE CONTROL: active legacy writeSummaryObject without the lock HEADs the sentinel and replaces it via its own ETag", async () => {
    const s = seed();
    expect((await erase(s, port(s, locks()))).verified).toBe(true);
    const sentinelTag = s.current(SHORT)!.etag!;
    const w = await legacyWrite(s);
    expect(w.outcome).toBe("written");
    expect(isSummarySentinel(s.meta.get(s.current(SHORT)!.id))).toBe(false); // the sentinel was replaced
    expect(s.keys.get(SHORT)!.some((v) => v.etag === sentinelTag)).toBe(true); // through If-Match on the sentinel's own validator
  });

  test("NEGATIVE CONTROL: active legacy clearSummaryObject without the lock replaces the sentinel too", async () => {
    const s = seed();
    expect((await erase(s, port(s, locks()))).verified).toBe(true);
    const cleared = await clearSummaryObject({ store: s.store(), keyring: await masterKeyring(parseMasterKeys(`k1:${HEX_A}`)), ids, key: SHORT,
      record: record({ status: "disabled", summary: undefined, model: undefined, source_content_sha256: undefined }), current });
    expect(cleared).toBe("cleared");
    expect(isSummarySentinel(s.meta.get(s.current(SHORT)!.id))).toBe(false);
  });

  test("a legacy handler holding the summary lock (parked before HEAD, and again after a failed CAS) blocks the fence; its write is purged", async () => {
    for (const parkAt of ["before-head", "after-failed-cas"] as const) {
      const s = seed();
      const l = locks();
      let release!: () => void;
      const parked = new Promise<void>((r) => (release = r));
      let inside!: () => void;
      const entered = new Promise<void>((r) => (inside = r));
      const keyring = await masterKeyring(parseMasterKeys(`k1:${HEX_A}`));
      const store = s.store();
      let puts = 0;
      const legacyStore: ObjectStore = {
        ...store,
        head: async (k) => { if (parkAt === "before-head" && puts === 0) { inside(); await parked; } return store.head(k); },
        put: async (k, b, o) => {
          puts++;
          if (parkAt === "after-failed-cas" && puts === 1) {
            s.single(SHORT, bytes("concurrent")); // the first CAS fails
            const out = store.put(k, b, o);
            await out.catch(() => {});
            inside(); await parked;
            return out;
          }
          return store.put(k, b, o);
        },
      };
      // Bob: summary lock held from before the HEAD until its transaction ends.
      const bob = l.with(`96bulls:summary:${SHORT}`, () => writeSummaryObject({ store: legacyStore, keyring, ids, key: SHORT, record: record(), current }));
      await entered;
      let fenced = false;
      const run = erase(s, port(s, l)).then((r) => ((fenced = true), r));
      await Bun.sleep(20);
      expect(fenced).toBe(false); // waiting on Bob's lock
      // No sentinel in Bob's dir while Bob is inside its loop (DIR2, which Bob does not hold, may be fenced meanwhile).
      expect(summarySentinelKeys(DIR).some((k) => isSummarySentinel(s.meta.get(s.current(k)?.id ?? "")))).toBe(false);
      release();
      expect((await bob).outcome).toBe("written");
      const r = await run;
      expect(r.verified).toBe(true);
      assertFenced(s, DIR); // Bob's write was replaced by the sentinel and purged by version id
    }
  });
});

describe("summary sentinel: known dirs and preflight", () => {
  test("a known dir (from session_index) with no version at all refuses summary_target_evidence_missing and installs nothing", async () => {
    const s = seed();
    const missing = dirOf("m3", "2026/12/05");
    await expect(erase(s, port(s, locks()), { knownSessionDirs: [missing] })).rejects.toMatchObject({ code: "summary_target_evidence_missing" });
    expect(s.puts).toBe(0);
    expect(s.keys.has(SHORT)).toBe(true);
  });

  test("a known dir that keeps only its sentinels (a rerun) is fine; a neighbour's dir is refused", async () => {
    const s = seed();
    expect((await erase(s, port(s, locks()))).verified).toBe(true);
    expect((await erase(s, port(s, locks()), { knownSessionDirs: [DIR, DIR2] })).verified).toBe(true);
    await expect(erase(s, port(s, locks()), { knownSessionDirs: [dirOf("m1", "2026/12/01", "abcd")] })).rejects.toBeInstanceOf(SessionEraseRefused);
  });

  test("lifecycle preflight refuses any enabled expiry that can reach the key root; unreadable refuses", () => {
    const rule = (body: string, prefix?: string, status = "Enabled") =>
      `<LifecycleConfiguration><Rule><ID>r</ID>${prefix === undefined ? "" : `<Filter><Prefix>${prefix}</Prefix></Filter>`}<Status>${status}</Status>${body}</Rule></LifecycleConfiguration>`;
    const ok = (xml: string) => assertNoExpiryUnderRoot({ status: "rules", xml }, ROOT);
    const code = (f: () => void) => { try { f(); return "ok"; } catch (e) { return (e as SessionEraseRefused).code; } };
    expect(code(() => assertNoExpiryUnderRoot({ status: "none" }, ROOT))).toBe("ok");
    expect(code(() => assertNoExpiryUnderRoot({ status: "unreadable", code: "s3_403" }, ROOT))).toBe("lifecycle_unreadable");
    expect(code(() => ok(rule("<Expiration><Days>30</Days></Expiration>")))).toBe("lifecycle_expires_key_root");
    expect(code(() => ok(rule("<Expiration><Days>30</Days></Expiration>", "")))).toBe("lifecycle_expires_key_root");
    expect(code(() => ok(rule("<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>", `${ROOT}/org-a/`)))).toBe("lifecycle_expires_key_root");
    expect(code(() => ok(rule("<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>", "96")))).toBe("lifecycle_expires_key_root");
    expect(code(() => ok(rule("<Expiration><Days>30</Days></Expiration>", "other/")))).toBe("ok");
    expect(code(() => ok(rule("<Expiration><Days>30</Days></Expiration>", "", "Disabled")))).toBe("ok");
    expect(code(() => ok(rule("<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>")))).toBe("ok");
  });

  test("review R4: lifecycle XML fails CLOSED on a malformed document and on entity-encoded overlapping prefixes", () => {
    const code = (f: () => void) => { try { f(); return "ok"; } catch (e) { return (e as SessionEraseRefused).code; } };
    const exp = "<Expiration><Days>30</Days></Expiration>";
    const doc = (rules: string, rootTag = "LifecycleConfiguration") => `<?xml version="1.0" encoding="UTF-8"?><${rootTag} xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${rules}</${rootTag}>`;
    const rule = (prefixXml: string) => `<Rule><ID>r</ID><Filter>${prefixXml}</Filter><Status>Enabled</Status>${exp}</Rule>`;
    const run = (xml: string) => code(() => assertNoExpiryUnderRoot({ status: "rules", xml }, ROOT));
    // Malformed or foreign roots: the old regex scan found no <Rule> and passed; now refused.
    expect(run(doc(rule(`<Prefix>${ROOT}/</Prefix>`), "Error"))).toBe("lifecycle_unreadable");
    expect(run(`<LifecycleConfiguration>${rule(`<Prefix>${ROOT}/</Prefix>`)}`)).toBe("lifecycle_unreadable");
    expect(run(`<Wrapper>${doc(rule(`<Prefix>${ROOT}/</Prefix>`))}</Wrapper>`)).toBe("lifecycle_unreadable");
    expect(run(`<!DOCTYPE x>${doc("")}`)).toBe("lifecycle_unreadable");
    expect(run("<Error><Code>AccessDenied</Code></Error>")).toBe("lifecycle_unreadable");
    // Review R4 residual: the whole document must be consumed and every element known in its parent.
    expect(run(`${doc("")}${doc("")}`)).toBe("lifecycle_unreadable"); // two roots
    expect(run(doc("<Error><Code>x</Code></Error>"))).toBe("lifecycle_unreadable"); // unknown child of the root
    expect(run(doc(`<Rule><ID>r</ID><Status>Enabled</Status>${exp}`))).toBe("lifecycle_unreadable"); // unclosed child
    expect(run(doc(`<Rule><ID>r</ID><Filter><Bogus>x</Bogus></Filter><Status>Enabled</Status>${exp}</Rule>`))).toBe("lifecycle_unreadable");
    expect(run(doc(`<Rule><ID>r</ID><Filter><Prefix>other/</Prefix></Filter><Status>Enabled</Status>${exp}</Rule>trailing`))).toBe("lifecycle_unreadable");
    expect(run(doc(`<Rule><ID>r</ID><Filter><And><Prefix>other/</Prefix><Tag><Key>k</Key><Value>v</Value></Tag></And></Filter><Status>Enabled</Status>${exp}</Rule>`))).toBe("ok");
    expect(run(doc(`<Rule><ID>r</ID><Filter><Tag><Key>k</Key><Value>v</Value></Tag></Filter><Status>Enabled</Status>${exp}</Rule>`))).toBe("lifecycle_expires_key_root");
    expect(run("")).toBe("lifecycle_unreadable");
    expect(run(doc(`<Rule id="x">${rule("<Prefix>other/</Prefix>").slice(6)}`))).toBe("lifecycle_unreadable");
    // Entity-encoded prefixes are decoded before comparison: each of these covers the key root.
    const encoded = ROOT.replace(ROOT[2]!, `&#${ROOT.charCodeAt(2)};`);
    expect(run(doc(rule(`<Prefix>${encoded}/</Prefix>`)))).toBe("lifecycle_expires_key_root");
    expect(run(doc(rule(`<Prefix>${ROOT.slice(0, 2)}&#x${ROOT.charCodeAt(2).toString(16)};</Prefix>`)))).toBe("lifecycle_expires_key_root");
    expect(run(doc(rule("<Prefix/>")))).toBe("lifecycle_expires_key_root");
    expect(run(doc(rule(`<Prefix>${ROOT}&unknown;</Prefix>`)))).toBe("lifecycle_unreadable");
    // Still accepted: a disjoint prefix (also when entity-encoded), and an empty configuration document.
    expect(run(doc(rule("<Prefix>other&#47;</Prefix>")))).toBe("ok");
    expect(run(doc(""))).toBe("ok");
  });

  test("review R2: directory fences run one at a time, so lock transactions never take every pool connection", async () => {
    const s = seed();
    let held = 0, peak = 0;
    const l = locks();
    const p = port(s, l, {
      summaryLocks: async (keys, work) => {
        held++; peak = Math.max(peak, held);
        try { return await l.withAll(keys.map((k) => `96bulls:summary:${k}`), work); } finally { held--; }
      },
    });
    expect((await erase(s, p, { concurrency: 4 })).verified).toBe(true);
    expect(peak).toBe(1);
  });

  test("encryption preflight: only no default or SSE-S3 (AES256), and no writer KMS; KMS or unreadable refuses", async () => {
    const code = (f: () => void) => { try { f(); return "ok"; } catch (e) { return (e as SessionEraseRefused).code; } };
    expect(code(() => assertSentinelEncryption({ status: "none" }, false))).toBe("ok");
    expect(code(() => assertSentinelEncryption({ status: "algorithms", algorithms: ["AES256"] }, false))).toBe("ok");
    expect(code(() => assertSentinelEncryption({ status: "algorithms", algorithms: ["aws:kms"] }, false))).toBe("summary_sentinel_encryption_unsupported");
    expect(code(() => assertSentinelEncryption({ status: "algorithms", algorithms: ["aws:kms:dsse"] }, false))).toBe("summary_sentinel_encryption_unsupported");
    expect(code(() => assertSentinelEncryption({ status: "unreadable", code: "s3_403" }, false))).toBe("summary_sentinel_encryption_unsupported");
    expect(code(() => assertSentinelEncryption({ status: "none" }, true))).toBe("summary_sentinel_encryption_unsupported");
    const s = seed();
    s.encryption = { status: 200, body: `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>aws:kms</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>` };
    await expect(erase(s, port(s, locks(), { preflight: s3SentinelPreflight(s.eraser(), ROOT, false, "global") }))).rejects.toMatchObject({ code: "summary_sentinel_encryption_unsupported" });
    expect(s.puts).toBe(0);
    s.encryption = { status: 200, body: `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>` };
    expect((await erase(s, port(s, locks(), { preflight: s3SentinelPreflight(s.eraser(), ROOT, false, "global") }))).verified).toBe(true);
  });

  test("the S3 preflight exempts exactly the inbox lifecycle rules only when scoped", async () => {
    const ncv = "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>";
    const inboxRules = `<LifecycleConfiguration><Rule><ID>a</ID><Filter><Prefix>${ROOT}/.admission-inbox/</Prefix></Filter><Status>Enabled</Status>${ncv}</Rule>`
      + `<Rule><ID>u</ID><Filter><Prefix>${ROOT}/.upload-inbox/</Prefix></Filter><Status>Enabled</Status>${ncv}</Rule></LifecycleConfiguration>`;
    const s = seed();
    s.lifecycle = { status: 200, body: inboxRules };
    await expect(erase(s, port(s, locks(), { preflight: s3SentinelPreflight(s.eraser(), ROOT, false, "global") }))).rejects.toMatchObject({ code: "lifecycle_expires_key_root" });
    expect(s.puts).toBe(0);
    expect((await erase(s, port(s, locks(), { preflight: s3SentinelPreflight(s.eraser(), ROOT, false, "scoped") }))).verified).toBe(true);
    // Scoped still refuses anything beyond the exact inbox rules.
    const t = seed();
    t.lifecycle = { status: 200, body: inboxRules.replace("</LifecycleConfiguration>", `<Rule><ID>w</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>${ncv.replace(">1<", ">30<")}</Rule></LifecycleConfiguration>`) };
    await expect(erase(t, port(t, locks(), { preflight: s3SentinelPreflight(t.eraser(), ROOT, false, "scoped") }))).rejects.toMatchObject({ code: "lifecycle_expires_key_root" });
  });

  test("the S3 preflight reads versioning and lifecycle before any sentinel", async () => {
    const s = seed();
    s.lifecycle = { status: 200, body: `<LifecycleConfiguration><Rule><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>` };
    await expect(erase(s, port(s, locks(), { preflight: s3SentinelPreflight(s.eraser(), ROOT, false, "global") }))).rejects.toMatchObject({ code: "lifecycle_expires_key_root" });
    expect(s.puts).toBe(0);
    s.lifecycle = { status: 404, body: "<Error><Code>NoSuchLifecycleConfiguration</Code></Error>" };
    s.versioning = { status: 200, body: `<?xml version="1.0"?><VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>` };
    await expect(erase(s, port(s, locks(), { preflight: s3SentinelPreflight(s.eraser(), ROOT, false, "global") }))).rejects.toMatchObject({ code: "store_not_versioned" });
    s.versioning = { status: 200, body: `<?xml version="1.0"?><VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>` };
    expect((await erase(s, port(s, locks(), { preflight: s3SentinelPreflight(s.eraser(), ROOT, false, "global") }))).verified).toBe(true);
  });
});

describe("conditional put adapters", () => {
  test("S3: single-part conditional PutObject with metadata; 409/412 conflict; key shape refused", async () => {
    const s = new SentinelS3();
    const e = s.eraser();
    const put = (cond: { ifNoneMatch: true } | { ifMatch: string }) =>
      e.putObjectConditional(SHORT, bytes(`{"n":"${Math.random()}"}`), { condition: cond, contentType: "application/json", metadata: { [SUMMARY_SENTINEL_META]: "v1" } });
    expect((await put({ ifNoneMatch: true })).status).toBe("written");
    expect(isSummarySentinel(s.meta.get(s.current(SHORT)!.id))).toBe(true);
    expect(await put({ ifNoneMatch: true })).toEqual({ status: "conflict" });
    expect(await put({ ifMatch: "0".repeat(32) })).toEqual({ status: "conflict" });
    expect((await put({ ifMatch: s.current(SHORT)!.etag! })).status).toBe("written");
    await expect(e.putObjectConditional(`${DIR}`, bytes("{}"), { condition: { ifNoneMatch: true }, contentType: "x", metadata: {} })).rejects.toMatchObject({ code: "erasure_key_shape" });
  });

  test("Azure: conditional Put Blob with '_' metadata names; 409/412 conflict; no version id refuses", async () => {
    const seen: { method: string; headers: Headers }[] = [];
    let answer: Response = new Response(null, { status: 201, headers: { "x-ms-version-id": "2026-12-08T00:00:00.0000000Z" } });
    const e = createAzureBlobEraser({ account: "acct", container: "c", endpoint: "http://127.0.0.1:10000/acct", accountKey: () => btoa("k".repeat(32)),
      fetch: (async (_u: RequestInfo | URL, init?: RequestInit) => { seen.push({ method: init!.method!, headers: new Headers(init!.headers) }); return answer; }) as typeof fetch });
    const put = (cond: { ifNoneMatch: true } | { ifMatch: string }) =>
      e.putObjectConditional(SHORT, bytes("{}"), { condition: cond, contentType: "application/json", metadata: { [SUMMARY_SENTINEL_META]: "v1" } });
    expect(await put({ ifNoneMatch: true })).toEqual({ status: "written", versionId: "2026-12-08T00:00:00.0000000Z" });
    expect(seen[0]!.method).toBe("PUT");
    expect(seen[0]!.headers.get("if-none-match")).toBe("*");
    expect(seen[0]!.headers.get("x-ms-meta-summary_erased")).toBe("v1");
    expect(seen[0]!.headers.get("x-ms-blob-type")).toBe("BlockBlob");
    answer = new Response(null, { status: 412 });
    expect(await put({ ifMatch: "0x8D" })).toEqual({ status: "conflict" });
    expect(seen[1]!.headers.get("if-match")).toBe('"0x8D"');
    answer = new Response(null, { status: 409 });
    expect(await put({ ifNoneMatch: true })).toEqual({ status: "conflict" });
    answer = new Response(null, { status: 201 });
    await expect(put({ ifNoneMatch: true })).rejects.toMatchObject({ code: "store_not_versioned" });
  });
});

test("SUMMARY_SENTINEL_SIZE matches every fresh body and is computed without random values at import", async () => {
  const { spyOn } = await import("bun:test");
  const spy = spyOn(crypto, "getRandomValues");
  try {
    const mod = await import(`../summary-sentinel.ts?startup=${Date.now()}`);
    // The Workers runtime refuses random values in global scope at script startup (Cloudflare
    // rejected the session-ingest upload, private-ingest deploy 53015825175): importing must not call it.
    expect(spy).toHaveBeenCalledTimes(0);
    for (let i = 0; i < 8; i++) expect(mod.newSummarySentinelBody().byteLength).toBe(mod.SUMMARY_SENTINEL_SIZE);
  } finally {
    spy.mockRestore();
  }
});
