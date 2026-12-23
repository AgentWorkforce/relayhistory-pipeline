/**
 * Large-session open benchmark for the self-host canonical reader (service-canonical.ts).
 *
 * Builds a synthetic session of CHUNKS small chunk objects in a fresh fs store (outside every repository), serves it
 * through a path-style S3 endpoint that adds LATENCY_MS to every GET, and times what a dashboard open does: an events
 * snapshot, the message-id snapshot and the turns snapshot (all three call the same canonical `source`). Synthetic
 * data only; no credentials, no network.
 *
 *   bun benchmarks/canonical-open/bench.ts --chunks 2765 --chunk-bytes 22000 --latency-ms 25 --concurrency 16
 */
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { parseArgs } from "node:util";
import { heapSize } from "bun:jsc";
import { createFsStore } from "../../packages/object-store/src/fs.ts";
import { sha256Hex } from "../../packages/object-store/src/crypto.ts";
import { computeContentSha256, manifestKey, objectKey, rawChunkKey, type ChunkEntry } from "../../packages/object-store/src/index.ts";
import { serviceCanonicalDeps } from "../../src/session-read-api/service-canonical.ts";
import { canonicalEventPage } from "../../src/session-read-api/canonical-events.ts";
import { startLoopLag } from "../../src/shared/loop-lag.ts";

const { values: args } = parseArgs({ options: {
  chunks: { type: "string", default: "2765" }, "chunk-bytes": { type: "string", default: "22000" },
  "latency-ms": { type: "string", default: "25" }, concurrency: { type: "string", default: "16" },
  rounds: { type: "string", default: "2" }, append: { type: "string", default: "10" }, env: { type: "string", multiple: true, default: [] },
} });
const CHUNKS = Number(args.chunks), CHUNK_BYTES = Number(args["chunk-bytes"]), LATENCY = Number(args["latency-ms"]);
const AT = Date.parse("2026-11-01T10:00:00.000Z");
const identity = { orgId: "org_1", workspaceId: "ws_1", source: "codex", sessionId: "sess_1" };
const location = { prefix: "96bulls/org_1", workspaceId: "ws_1", machineId: "srv_bb", harness: "codex", sessionId: "sess_1", startDate: "2026-11-01" };
const root = await mkdtemp(join(tmpdir(), "canonical-open-bench-"));
const store = createFsStore({ root });
const chunks: ChunkEntry[] = [];
let offset = 0, records = 0;
const t0 = performance.now();
async function addChunk(seq: number) {
  const lines: string[] = [];
  let size = 0;
  for (let i = 0; size < CHUNK_BYTES; i++) {
    const n = records++;
    const text = `turn ${n} `.padEnd(Math.min(2400, CHUNK_BYTES), "lorem ipsum dolor sit amet ");
    const line = JSON.stringify({ kind: "session_event", origin_id: "origin", record_id: `r${n}`, revision: "1", operation: "upsert",
      received_at: new Date(AT + n).toISOString(), payload: { ts_ms: AT + n, text, role: n % 2 ? "assistant" : "user", message_id: `msg-${n}` } });
    lines.push(line); size += line.length + 1;
  }
  const raw = new TextEncoder().encode(lines.join("\n") + "\n"), stored = new Uint8Array(zstdCompressSync(raw)), sha = await sha256Hex(raw);
  chunks.push({ seq, epoch: 0, start_offset: offset, bytes: raw.byteLength, stored_bytes: stored.byteLength, sha256: sha, sha256_8: sha.slice(0, 8),
    stored_sha256: await sha256Hex(stored), stored_raw_bytes: raw.byteLength, raw_sha256: sha, compression: "zstd", records: lines.length });
  await store.put(rawChunkKey(location, seq, offset, sha, "ndjson"), stored, {});
  offset += raw.byteLength;
}
for (let seq = 0; seq < CHUNKS; seq++) await addChunk(seq);
const ISO = new Date(AT).toISOString();
const manifest: any = {
  schema_v: 1, layout: "v1", trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18", revision: 1, created_at: ISO, updated_at: ISO,
  session: { workspace_id: "ws_1", machine_id: "srv_bb", harness: "codex", session_id: "sess_1", started_at: ISO },
  writer: { delivery_instance_id: "srv_bb", plugin_version: "test" },
  raw: { owner: "srv_bb", state: "open", updated_at: ISO, format: "ndjson", compression: "zstd", chunk_count: CHUNKS, raw_bytes: offset,
    stored_bytes: chunks.reduce((n, c) => n + c.stored_bytes, 0), content_sha256: await computeContentSha256(chunks), epoch: 0,
    epochs: [{ epoch: 0, opened_at: ISO, reason: "initial", first_seq: 0, opened_by: "srv_bb" }], next_offset: offset, chunks,
    scrub: { ruleset: "relayhistory-scrub", version: 1 } },
  extensions: { "96bulls": { user_id: "user_1" } },
};
await store.put(objectKey(manifestKey(location)), new TextEncoder().encode(JSON.stringify(manifest)), {});
const pointerRow: any = { org_id: "org_1", workspace_id: "ws_1", harness: "codex", session_id: "sess_1", machine_id: "srv_bb", user_id: "user_1",
  storage_provider: "s3", bucket: "bucket", manifest_key: manifestKey(location), content_sha256: manifest.raw.content_sha256, raw_format: "ndjson", revision: 1 };
console.log(JSON.stringify({ fixture: { chunks: CHUNKS, records, raw_bytes: offset, stored_bytes: manifest.raw.stored_bytes, build_ms: Math.round(performance.now() - t0) } }));

const gets = { chunk: 0, other: 0 };
const fetcher: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = new URL(input instanceof Request ? input.url : String(input));
  const key = url.pathname.split("/").slice(2).map(decodeURIComponent).join("/");
  if (key.endsWith(".zst")) gets.chunk++; else gets.other++;
  if (LATENCY > 0) await new Promise((r) => setTimeout(r, LATENCY));
  init?.signal?.throwIfAborted();
  const object = await store.getObject(key as never).catch(() => undefined);
  if (!object) return new Response("<Error><Code>NoSuchKey</Code></Error>", { status: 404 });
  const body = new Uint8Array(await new Response(object.body).arrayBuffer());
  return new Response(body, { headers: { "content-length": String(body.byteLength), etag: '"e"', "last-modified": new Date(0).toUTCString() } });
}) as typeof fetch;
const run = (async (_o: string, _w: string, work: (q: unknown) => Promise<unknown>) => work({ query: async () => ({ rows: [pointerRow] }) })) as never;
const extra = Object.fromEntries((args.env as string[]).map((kv) => kv.split("=", 2) as [string, string]));
const env = { LOCKER_BUCKET: "bucket", LOCKER_ENDPOINT: "http://127.0.0.1:9", LOCKER_REGION: "us-east-1", LOCKER_ACCESS_KEY_ID: "synthetic-access-key",
  LOCKER_SECRET_ACCESS_KEY: "synthetic-secret-key", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
  READ_API_CANONICAL_SCOPE_BYTES: "512MiB", READ_API_CANONICAL_SCOPE_EVENTS: "4000000", READ_API_CANONICAL_FETCH_CONCURRENCY: args.concurrency!, ...extra };
const deps = (await serviceCanonicalDeps(env, run, fetcher))!;
// How long the open held the event loop: what every other request on the process waited (shared/loop-lag.ts).
const lag = startLoopLag({ intervalMs: 10, capacity: 100_000 });
try {
  for (let round = 1; round <= Number(args.rounds) + 1; round++) {
    if (round > Number(args.rounds)) {
      // A live session's next upload: APPEND more chunks, a new manifest revision and pointer generation.
      const before = chunks.length;
      for (let i = 0; i < Number(args.append); i++) await addChunk(before + i);
      manifest.revision += 1;
      manifest.raw = { ...manifest.raw, chunk_count: chunks.length, raw_bytes: offset, next_offset: offset, chunks: [...chunks],
        stored_bytes: chunks.reduce((n, c) => n + c.stored_bytes, 0), content_sha256: await computeContentSha256(chunks) };
      await store.put(objectKey(manifestKey(location)), new TextEncoder().encode(JSON.stringify(manifest)), {});
      pointerRow.content_sha256 = manifest.raw.content_sha256; pointerRow.revision = manifest.revision;
      console.log(JSON.stringify({ appended: Number(args.append) }));
    }
    gets.chunk = 0; gets.other = 0;
    const open = performance.now();
    const lagFrom = lag.now();
    const signal = () => new AbortController().signal;
    const timed = async (name: string, work: () => Promise<unknown>) => { const s = performance.now(); await work(); return [name, Math.round(performance.now() - s)] as const; };
    // A dashboard open: events page 1, then its message ids (a second source read), alongside turns.
    const results = await Promise.all([
      (async () => [await timed("events", () => deps.events.source(identity, signal())), await timed("message_ids", () => deps.turns.source(identity, signal()))])(),
      timed("turns", () => deps.turns.source(identity, signal())).then((r) => [r]),
    ]);
    const page = performance.now();
    const events = await canonicalEventPage(deps.events, { erased: async () => new Set() } as never,
      { orgId: "org_1", workspaceId: "ws_1", sessionId: "sess_1", source: "codex", order: "asc", limit: 200, cursor: undefined } as never, undefined, { followGeneration: true });
    const page_ms = Math.round(performance.now() - page);
    console.log(JSON.stringify({ round, page1_after_open_ms: page_ms, page_events: events.events.length }));
    const stall = lag.window(lagFrom);
    console.log(JSON.stringify({ round, open_ms: Math.round(performance.now() - open), loop_lag_max_ms: stall.maxMs, loop_lag_total_ms: stall.totalMs, steps: Object.fromEntries(results.flat()), gets: { ...gets }, rss_mb: Math.round(process.memoryUsage().rss / 1048576), heap_mb: (Bun.gc(true), Math.round(heapSize() / 1048576)) }));
  }
} finally { lag.stop(); await rm(root, { recursive: true, force: true }); }
