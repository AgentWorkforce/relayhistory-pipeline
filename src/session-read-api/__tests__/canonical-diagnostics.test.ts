/**
 * READ_API_CANONICAL_DIAGNOSTICS (canonical-diagnostics.ts, service-canonical.ts): one allowlisted line per canonical
 * read. Grammar; disabled mode is byte-identical (no line, same rows); each concurrent request gets its own line with
 * its own correlation id (one built line carrying the read's phases, the others joined, then hit); failures carry only
 * codes; nothing identifying (ids, keys, generations, hashes, text) ever reaches a line. Synthetic data only.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { sha256Hex } from "../../../packages/object-store/src/crypto.ts";
import { computeContentSha256, manifestKey, objectKey, rawChunkKey, type ChunkEntry, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { serviceCanonicalDeps } from "../service-canonical.ts";
import { createReadApi, type ReadApiDeps } from "../app.ts";
import { readFileSync } from "node:fs";
import { CANONICAL_CACHE_VALUES, canonicalDiagnosticFields, canonicalDiagnosticsEnabled, canonicalErrorFields, canonicalRequestContext } from "../canonical-diagnostics.ts";
import { ALLOWED_LOG_FIELDS, CANONICAL_DETAIL_VALUES, CANONICAL_STORE_ERROR_VALUES, logLine } from "../../shared/log.ts";
import { CanonicalReadError } from "../canonical.ts";
import { ObjectStoreError } from "../../../packages/object-store/src/index.ts";

describe("canonicalDiagnosticsEnabled", () => {
  test("unset, empty and false are off; true is on; anything else fails startup", () => {
    for (const off of [undefined, "", "false"]) expect(canonicalDiagnosticsEnabled({ READ_API_CANONICAL_DIAGNOSTICS: off })).toBe(false);
    expect(canonicalDiagnosticsEnabled({ READ_API_CANONICAL_DIAGNOSTICS: "true" })).toBe(true);
    for (const bad of ["1", "TRUE", " true", "on", "yes"])
      expect(() => canonicalDiagnosticsEnabled({ READ_API_CANONICAL_DIAGNOSTICS: bad })).toThrow("session read api: READ_API_CANONICAL_DIAGNOSTICS must be true or false");
  });
  test("every field the line builds is on the log allowlist; the cache values are the allowlist's closed set", () => {
    const fields = canonicalDiagnosticFields({ cache: "built", ok: false, totalMs: 1, pointerMs: 1, waitMs: 1,
      error: new CanonicalReadError("canonical_projection_incomplete", 503, ["chunk_missing"]),
      read: { manifestMs: 1, chunkMs: 1, projectMs: 1, chunks: 1, rawBytes: 1, chunkCacheHits: 1, chunkCacheMisses: 1 } });
    for (const key of Object.keys(fields)) expect(ALLOWED_LOG_FIELDS.has(key)).toBe(true);
    expect([...CANONICAL_CACHE_VALUES].sort()).toEqual(["absent", "built", "hit", "joined", "uncached", "unserved", "unshared"]);
    expect(Object.keys(canonicalErrorFields(new ObjectStoreError("invalid_argument", "manifest", "x"))).every((k) => ALLOWED_LOG_FIELDS.has(k))).toBe(true);
  });
  test("every literal reason readCanonicalScope records is in the closed detail set", () => {
    const source = readFileSync(new URL("../canonical-projection.ts", import.meta.url), "utf8");
    const literals = [...source.matchAll(/reasons\.push\(\s*"([a-z_]+)"/gu)].map((m) => m[1]!);
    expect(literals.length).toBeGreaterThan(5);
    for (const code of new Set(literals)) expect([code, CANONICAL_DETAIL_VALUES.has(code)]).toEqual([code, true]);
  });
});

const AT = "2026-11-01T10:00:00.000Z";
const location = { prefix: "96bulls/org_diag", workspaceId: "ws_diag", machineId: "srv_diag", harness: "claude", sessionId: "sess_diag", startDate: "2026-11-01" };
const identity = { orgId: "org_diag", workspaceId: "ws_diag", sessionId: "sess_diag", source: "claude" };
const env = {
  LOCKER_BUCKET: "bucket-diag", LOCKER_ENDPOINT: "http://127.0.0.1:9", LOCKER_REGION: "us-east-1",
  LOCKER_ACCESS_KEY_ID: "synthetic-access-key", LOCKER_SECRET_ACCESS_KEY: "synthetic-secret-key",
  PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
};
const on = { ...env, READ_API_CANONICAL_DIAGNOSTICS: "true" };
const cached = { ...on, READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES: "64MiB", READ_API_CANONICAL_CHUNK_CACHE_BYTES: "64MiB" };

describe("serviceCanonicalDeps with READ_API_CANONICAL_DIAGNOSTICS", () => {
  let root: string, store: ObjectStore;
  let chunks: ChunkEntry[], offset: number, manifest: Record<string, any>, pointerRow: Record<string, unknown>;
  const CHUNKS = 6;
  async function addChunk(seq: number) {
    const record = { kind: "session_event", origin_id: "origin", record_id: `r${seq}`, revision: "1", operation: "upsert", received_at: AT,
      payload: { ts_ms: Date.parse(AT) + seq, text: `turn ${seq} secret-looking-content`, role: "assistant", message_id: `msg-${seq}` } };
    const raw = new TextEncoder().encode(JSON.stringify(record) + "\n"), stored = new Uint8Array(zstdCompressSync(raw)), sha = await sha256Hex(raw);
    chunks.push({ seq, epoch: 0, start_offset: offset, bytes: raw.byteLength, stored_bytes: stored.byteLength, sha256: sha, sha256_8: sha.slice(0, 8),
      stored_sha256: await sha256Hex(stored), stored_raw_bytes: raw.byteLength, raw_sha256: sha, compression: "zstd", records: 1 });
    await store.put(rawChunkKey(location, seq, offset, sha, "ndjson"), stored, {});
    offset += raw.byteLength;
  }
  async function publish(revision: number) {
    manifest = {
      schema_v: 1, layout: "v1", trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18", revision, created_at: AT, updated_at: AT,
      session: { workspace_id: "ws_diag", machine_id: "srv_diag", harness: "claude", session_id: "sess_diag", started_at: AT },
      writer: { delivery_instance_id: "srv_diag", plugin_version: "test" },
      raw: { owner: "srv_diag", state: "open", updated_at: AT, format: "ndjson", compression: "zstd", chunk_count: chunks.length, raw_bytes: offset,
        stored_bytes: chunks.reduce((n, c) => n + c.stored_bytes, 0), content_sha256: await computeContentSha256(chunks), epoch: 0,
        epochs: [{ epoch: 0, opened_at: AT, reason: "initial", first_seq: 0, opened_by: "srv_diag" }], next_offset: offset, chunks: [...chunks],
        scrub: { ruleset: "relayhistory-scrub", version: 1 } },
      extensions: { "96bulls": { user_id: "user_diag" } },
    };
    await store.put(objectKey(manifestKey(location)), new TextEncoder().encode(JSON.stringify(manifest)), {});
    pointerRow = { org_id: "org_diag", workspace_id: "ws_diag", harness: "claude", session_id: "sess_diag", machine_id: "srv_diag", user_id: "user_diag",
      storage_provider: "s3", bucket: "bucket-diag", manifest_key: manifestKey(location), content_sha256: manifest.raw.content_sha256, raw_format: "ndjson", revision };
  }
  beforeAll(async () => { root = await mkdtemp(join(tmpdir(), "canonical-diagnostics-")); store = createFsStore({ root }); });
  beforeEach(async () => {
    await rm(join(root, "96bulls"), { recursive: true, force: true });
    chunks = []; offset = 0;
    for (let seq = 0; seq < CHUNKS; seq++) await addChunk(seq);
    await publish(1);
    rowsFor = () => [pointerRow];
  });
  afterAll(async () => { await rm(root, { recursive: true, force: true }); });

  function endpoint(delayMs = 1) {
    const fetcher: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(input instanceof Request ? input.url : String(input));
      const key = url.pathname.split("/").slice(2).map(decodeURIComponent).join("/");
      if (key.endsWith(".zst")) await new Promise((r) => setTimeout(r, delayMs));
      init?.signal?.throwIfAborted();
      const object = await store.getObject(key as never).catch(() => undefined);
      if (!object) return new Response("<Error><Code>NoSuchKey</Code></Error>", { status: 404 });
      const body = new Uint8Array(await new Response(object.body).arrayBuffer());
      return new Response(body, { headers: { "content-length": String(body.byteLength), etag: '"e"', "last-modified": new Date(0).toUTCString() } });
    }) as typeof fetch;
    return fetcher;
  }
  let rowsFor: () => Array<Record<string, unknown>> = () => [pointerRow];
  const run = (async (_org: string, _ws: string, work: (q: unknown) => Promise<unknown>) => work({ query: async () => ({ rows: rowsFor() }) })) as never;
  const signal = () => new AbortController().signal;
  const parsed = (lines: string[]) => lines.map((l) => JSON.parse(l) as Record<string, unknown>);
  /** Nothing identifying may appear anywhere in a line: ids, the key, the bucket, the generation, content. */
  async function expectNoLeak(lines: string[], generation?: string) {
    const forbidden = ["org_diag", "ws_diag", "sess_diag", "srv_diag", "user_diag", "bucket-diag", manifestKey(location), "secret-looking-content", "msg-"];
    if (generation) forbidden.push(generation, generation.slice(0, 8));
    for (const line of lines) for (const f of forbidden) expect(line.includes(f)).toBe(false);
  }

  test("unset: no line at all, and the rows are the same as with it on", async () => {
    const lines: string[] = [];
    const off = (await serviceCanonicalDeps(env, run, endpoint(), (l) => lines.push(l)))!;
    const a = await off.events.source(identity, signal());
    expect(lines).toEqual([]);
    const withOn = (await serviceCanonicalDeps(on, run, endpoint(), () => {}))!;
    expect((await withOn.events.source(identity, signal())).rows).toEqual(a.rows);
  });

  test("caches off: one 'uncached' line per read, with the read's phases and counts, and no identifying value", async () => {
    const lines: string[] = [];
    const deps = (await serviceCanonicalDeps(on, run, endpoint(), (l) => lines.push(l)))!;
    const request = { tag: "0000000a", used: false };
    const snap = await canonicalRequestContext.run(request, () => deps.turns.source(identity, signal()));
    const [line] = parsed(lines);
    expect(line).toMatchObject({ message: "canonical read diagnostics", canonical_request_tag: "0000000a", canonical_cache: "uncached", outcome: "ok",
      chunk_count: CHUNKS, canonical_phase: "done", canonical_read_finished: true });
    expect(request.used).toBe(true);
    expect("correlation_id" in line!).toBe(false);
    for (const k of ["duration_ms", "canonical_manifest_ms", "canonical_chunk_ms", "canonical_project_ms", "bytes_raw"])
      expect(Number.isInteger(line![k])).toBe(true);
    expect(line).toMatchObject({ chunk_cache_hits: 0, chunk_cache_misses: 0 }); // no chunk cache: nothing counted
    await expectNoLeak(lines, snap.generation);
  });

  test("concurrent requests: one built line with the read's phases, the others joined, each with its own correlation id; then hit", async () => {
    const lines: string[] = [];
    const deps = (await serviceCanonicalDeps(cached, run, endpoint(3), (l) => lines.push(l)))!;
    const ids = ["00000001", "00000002", "00000003"];
    const snaps = await Promise.all(ids.map((tag) => canonicalRequestContext.run({ tag, used: false }, () => deps.events.source(identity, signal()))));
    await canonicalRequestContext.run({ tag: "00000004", used: false }, () => deps.turns.source(identity, signal()));
    const got = parsed(lines);
    expect(got.map((l) => l.canonical_request_tag).sort()).toEqual(["00000001", "00000002", "00000003", "00000004"]);
    const byId = Object.fromEntries(got.map((l) => [l.canonical_request_tag as string, l]));
    const first = ids.map((id) => byId[id]!);
    expect(first.filter((l) => l.canonical_cache === "built")).toHaveLength(1);
    expect(first.filter((l) => l.canonical_cache === "joined")).toHaveLength(2);
    const built = first.find((l) => l.canonical_cache === "built")!;
    expect(built).toMatchObject({ outcome: "ok", chunk_count: CHUNKS, chunk_cache_misses: CHUNKS, chunk_cache_hits: 0, canonical_phase: "done", canonical_read_finished: true });
    for (const l of first.filter((l) => l.canonical_cache === "joined")) {
      expect(l.chunk_count).toBeUndefined(); // only the line that ran the read carries its phases
      expect(Number.isInteger(l.canonical_wait_ms)).toBe(true);
    }
    expect(byId["00000004"]).toMatchObject({ canonical_cache: "hit", outcome: "ok" });
    expect(byId["00000004"]!.chunk_count).toBeUndefined();
    await expectNoLeak(lines, snaps[0]!.generation);
  });

  test("a new generation counts its chunk-cache hits and misses", async () => {
    const lines: string[] = [];
    const deps = (await serviceCanonicalDeps(cached, run, endpoint(), (l) => lines.push(l)))!;
    await deps.events.source(identity, signal());
    await addChunk(CHUNKS);
    await publish(2);
    const snap = await deps.events.source(identity, signal());
    const second = parsed(lines)[1]!;
    expect(second).toMatchObject({ canonical_cache: "built", chunk_count: CHUNKS + 1, chunk_cache_hits: CHUNKS, chunk_cache_misses: 1 });
    await expectNoLeak(lines, snap.generation);
  });

  test("no live pointer: an 'absent' line", async () => {
    const lines: string[] = [];
    const deps = (await serviceCanonicalDeps(cached, run, endpoint(), (l) => lines.push(l)))!;
    rowsFor = () => [];
    expect((await deps.events.source(identity, signal())).exists).toBe(false);
    expect(parsed(lines)[0]).toMatchObject({ canonical_cache: "absent", outcome: "ok" });
  });

  test("a failed read: outcome failed with codes only (never text), and the error still reaches the caller unchanged", async () => {
    const lines: string[] = [];
    const deps = (await serviceCanonicalDeps(cached, run, endpoint(), (l) => lines.push(l)))!;
    const victim = rawChunkKey(location, 2, chunks[2]!.start_offset, chunks[2]!.sha256, "ndjson");
    const good = new Uint8Array(await new Response((await store.getObject(victim)).body).arrayBuffer());
    const bad = good.slice(); bad[bad.length - 1] ^= 0xff;
    await store.put(victim, bad, {});
    const error = await deps.events.source(identity, signal()).catch((e) => e);
    expect(error).toMatchObject({ reason: "canonical_projection_incomplete" });
    const line = parsed(lines)[0]!;
    expect(line).toMatchObject({ canonical_cache: "built", outcome: "failed", canonical_reason: "canonical_projection_incomplete",
      canonical_detail: "chunk_digest_mismatch", canonical_detail_count: 1 });
    expect("error_code" in line).toBe(false); // error_code semantics are untouched
    expect("reason_codes" in line).toBe(false);
    await expectNoLeak(lines);
  });

  /** A store endpoint whose manifest and chunk GETs can be delayed. */
  function slowEndpoint(opts: { manifestMs?: number; chunkMs?: number }) {
    return (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(input instanceof Request ? input.url : String(input));
      const key = url.pathname.split("/").slice(2).map(decodeURIComponent).join("/");
      const wait = key.endsWith(".zst") ? opts.chunkMs ?? 0 : opts.manifestMs ?? 0;
      if (wait) await new Promise((r) => setTimeout(r, wait));
      init?.signal?.throwIfAborted();
      const object = await store.getObject(key as never).catch(() => undefined);
      if (!object) return new Response("<Error><Code>NoSuchKey</Code></Error>", { status: 404 });
      const body = new Uint8Array(await new Response(object.body).arrayBuffer());
      return new Response(body, { headers: { "content-length": String(body.byteLength), etag: '"e"', "last-modified": new Date(0).toUTCString() } });
    }) as typeof fetch;
  }

  test("a slow failure in the manifest phase reports that phase's time; later phases are absent, the read unfinished", async () => {
    const lines: string[] = [];
    const deps = (await serviceCanonicalDeps(cached, run, slowEndpoint({ manifestMs: 60 }), (l) => lines.push(l)))!;
    rowsFor = () => [{ ...pointerRow, content_sha256: "0".repeat(64) }]; // the manifest then refuses as manifest_mismatch
    await expect(deps.events.source(identity, signal())).rejects.toMatchObject({ reason: "manifest_mismatch" });
    const line = parsed(lines)[0]!;
    expect(line).toMatchObject({ canonical_cache: "built", outcome: "failed", canonical_reason: "manifest_mismatch", canonical_phase: "manifests", canonical_read_finished: false });
    expect(line.canonical_manifest_ms as number).toBeGreaterThanOrEqual(50);
    expect("canonical_chunk_ms" in line || "canonical_project_ms" in line).toBe(false);
  });

  test("a slow failing pointer lookup reports its time, as unserved", async () => {
    const lines: string[] = [];
    const slow = (async () => { await new Promise((r) => setTimeout(r, 40)); throw new Error("connection reset by org_diag"); }) as never;
    const deps = (await serviceCanonicalDeps(cached, slow, endpoint(), (l) => lines.push(l)))!;
    await expect(deps.events.source(identity, signal())).rejects.toThrow("connection reset");
    const line = parsed(lines)[0]!;
    expect(line).toMatchObject({ canonical_cache: "unserved", outcome: "failed", canonical_reason: "other" });
    expect(line.canonical_pointer_ms as number).toBeGreaterThanOrEqual(30);
    await expectNoLeak(lines);
  });

  test("a caller that aborts while the shared read goes on: its line says the read was unfinished; the retry is a hit", async () => {
    const lines: string[] = [];
    const deps = (await serviceCanonicalDeps({ ...cached, READ_API_CANONICAL_FETCH_CONCURRENCY: "1" }, run, slowEndpoint({ chunkMs: 20 }), (l) => lines.push(l)))!;
    const caller = new AbortController();
    const pending = deps.events.source(identity, caller.signal);
    setTimeout(() => caller.abort(new Error("request deadline")), 30);
    await expect(pending).rejects.toThrow("request deadline");
    const aborted = parsed(lines)[0]!;
    expect(aborted).toMatchObject({ canonical_cache: "built", outcome: "failed", canonical_read_finished: false });
    expect(["manifests", "chunks"]).toContain(aborted.canonical_phase as string);
    await new Promise((r) => setTimeout(r, 250)); // the shared read finishes on its own
    await deps.events.source(identity, signal());
    expect(parsed(lines)[1]).toMatchObject({ canonical_cache: "hit", outcome: "ok" });
  });

  test("a throwing sink changes nothing: a served read still returns, a failed read still throws its own error", async () => {
    const boom = () => { throw new Error("sink down"); };
    const deps = (await serviceCanonicalDeps(cached, run, endpoint(), boom))!;
    expect((await deps.events.source(identity, signal())).exists).toBe(true);
    rowsFor = () => [{ ...pointerRow, content_sha256: "1".repeat(64) }];
    await expect(deps.events.source(identity, signal())).rejects.toMatchObject({ reason: "manifest_mismatch" });
  });

  test("through the real middleware: a caller's x-correlation-id never reaches the line; a server tag joins it to the request line", async () => {
    const lines: string[] = [], requestLines: Record<string, unknown>[] = [];
    const service = (await serviceCanonicalDeps(cached, run, endpoint(), (l) => lines.push(l)))!;
    const deps: ReadApiDeps = {
      verify: async () => ({ orgId: "org_diag", workspaceId: "ws_diag", userId: "user_diag", scopes: ["rth:read"] }),
      adapter: { index: { backend: "opensearch", async query() { return { hits: [] }; } }, state: { async fromMs() { return 0; }, async record() {}, async partials() { return { sessions: [], overflow: false }; } } } as never,
      liveness: { async erased() { return new Set(); }, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: Date.parse(AT) }; }, async livePointerSessions(_o: string, _w: string, ids: string[]) { return new Set(ids); } } as never,
      completeSinceMs: 0, selfhost: { login: async () => { throw Error("not used"); } }, directoryWorkspaces: "*",
      canonicalEvents: service.events, sessionOpenCanonical: true,
      log: (fields: Record<string, unknown>) => void requestLines.push(fields),
    };
    const res = await createReadApi(deps).request("/v1/sessions/sess_diag/events?workspace=ws_diag&source=claude", {
      headers: { authorization: "Bearer synthetic", "x-correlation-id": "customer_name_jane_doe" },
    });
    expect(res.status).toBe(200);
    expect(res.headers.get("X-Correlation-Id")).toBe("customer_name_jane_doe"); // response correlation unchanged
    const [line] = parsed(lines);
    expect(String(line!.canonical_request_tag)).toMatch(/^[0-9a-f]{8}$/u);
    expect("correlation_id" in line!).toBe(false);
    expect(lines.join("\n").includes("jane")).toBe(false);
    const request = requestLines.find((l) => l.route === "/v1/sessions/:sessionId/events")!;
    expect(request.correlation_id).toBe("customer_name_jane_doe"); // the request line keeps its existing correlation
    expect(request.canonical_request_tag).toBe(line!.canonical_request_tag);
    await expectNoLeak(lines);
  });

  test("only closed sets: a valid-looking secret code becomes other, store codes map, unknown errors say nothing more, counts are capped", () => {
    const line = (error: unknown) => JSON.parse(logLine("info", "canonical read diagnostics", canonicalDiagnosticFields({ cache: "built", ok: false, totalMs: 1, error }))) as Record<string, unknown>;
    // snake_case, so a shape rule would have let these through; the closed sets do not.
    const secret = line(new CanonicalReadError("customer_acme_secret" as never, 503, ["customer_name_jane_doe", "chunk_missing"]));
    expect(secret).toMatchObject({ canonical_reason: "other", canonical_detail: "other", canonical_detail_count: 2 });
    expect(JSON.stringify(secret).includes("acme")).toBe(false);
    expect(JSON.stringify(secret).includes("jane")).toBe(false);
    expect(line(new ObjectStoreError("invalid_argument", "manifest", "manifest is larger than the reader accepts")))
      .toMatchObject({ canonical_reason: "other", canonical_store_error: "invalid_argument" });
    const forged = Object.assign(new Error("org_diag leaked"), { name: "ObjectStoreError", code: "tenant_org_diag" });
    expect(line(forged)).toMatchObject({ canonical_store_error: "other" });
    const plain = line(Object.assign(new Error("free text with org_diag"), { code: "customer_secret" }));
    expect(plain).toEqual(expect.objectContaining({ canonical_reason: "other" }));
    expect("canonical_store_error" in plain || "canonical_detail" in plain).toBe(false);
    expect(JSON.stringify(plain).includes("org_diag") || JSON.stringify(plain).includes("customer_secret")).toBe(false);
    const many = line(new CanonicalReadError("canonical_projection_incomplete", 503, Array.from({ length: 100 }, () => "chunk_missing")));
    expect(many.canonical_detail_count).toBe(64);
    expect([...CANONICAL_STORE_ERROR_VALUES]).toContain("other");
  });
});
