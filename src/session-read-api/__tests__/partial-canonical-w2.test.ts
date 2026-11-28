/**
 * W2 visibility on the hosted Lambda's partial-canonical path, end to end and offline: the public Function URL
 * handler (lambda.ts handleUrlEvent) -> createReadApi -> the real partialCanonicalDeps -> the real canonicalSnapshot
 * (canonical.ts, with CanonicalDeps.visibility) over synthetic objects in an fs store, pointer/sources/fence SQL from a
 * fake tenant-bound runner, and a visibility verdict port.
 *
 * History fallback is Cloud's reaction to this API's answer. It is measured here with a synthetic client that follows
 * the contract Cloud must implement (only a 501 is fallback-eligible; 404 session_fenced / session_revoked and every 503
 * are terminal): `historyCalls` counts the reads it would send to History. Real Cloud behaviour is b1's acceptance item.
 */
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { sha256Hex } from "../../../packages/object-store/src/crypto.ts";
import { computeContentSha256, manifestKey, objectKey, rawChunkKey, type ChunkEntry, type ManifestV1, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { createReadApi, type ReadApiDeps } from "../app.ts";
import { handleUrlEvent, type FunctionUrlEvent } from "../lambda.ts";
import type { TenantRunner } from "../liveness.ts";
import { partialCanonicalDeps } from "../partial-canonical.ts";
import { SESSION_POINTERS_SQL } from "../session-timing-source.ts";
import { SESSION_SOURCES_SQL } from "../session-sources.ts";
import type { ClickHouseClient } from "../../session-pipeline/vendor/search-index/clickhouse.ts";
import { memoryLiveness } from "./support.ts";

const AT = "2026-11-20T10:00:00.000Z";
const FLOOR = Date.parse("2026-11-01T00:00:00Z");
const ON = {
  READ_API_PARTIAL_CANONICAL_EVENTS: "true", READ_API_PARTIAL_CANONICAL_BUCKET: "synthetic-canonical", READ_API_PARTIAL_CANONICAL_WORKSPACES: "ws_1",
  AWS_REGION: "us-east-1", PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls",
};
const location = { prefix: "96bulls/org_1", workspaceId: "ws_1", machineId: "srv_bb", harness: "claude", sessionId: "sess_1", startDate: "2026-11-20" };
const CONTENT = ["synthetic-w2-line-one", "synthetic-w2-line-two"];

let root: string, store: ObjectStore, pointerRow: Record<string, unknown>, chunkKey: string;

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "partial-canonical-w2-"));
  store = createFsStore({ root });
  const lines = CONTENT.map((text, i) => ({
    kind: "session_event", origin_id: "origin", record_id: `r${i + 1}`, revision: "1", operation: "upsert", received_at: AT,
    payload: { ts_ms: Date.parse(AT) + i, text, role: "assistant", message_id: `msg-${i + 1}` },
  }));
  const raw = new TextEncoder().encode(lines.map((r) => JSON.stringify(r)).join("\n") + "\n");
  const stored = new Uint8Array(zstdCompressSync(raw));
  const sha = await sha256Hex(raw);
  const chunk: ChunkEntry = {
    seq: 0, epoch: 0, start_offset: 0, bytes: raw.byteLength, stored_bytes: stored.byteLength, sha256: sha, sha256_8: sha.slice(0, 8),
    stored_sha256: await sha256Hex(stored), stored_raw_bytes: raw.byteLength, raw_sha256: sha, compression: "zstd", records: 2,
  };
  const manifest = {
    schema_v: 1, layout: "v1", trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18", revision: 1, created_at: AT, updated_at: AT,
    session: { workspace_id: "ws_1", machine_id: "srv_bb", harness: "claude", session_id: "sess_1", started_at: AT },
    writer: { delivery_instance_id: "srv_bb", plugin_version: "test" },
    raw: {
      owner: "srv_bb", state: "open", updated_at: AT, format: "ndjson", compression: "zstd", chunk_count: 1,
      raw_bytes: raw.byteLength, stored_bytes: stored.byteLength, content_sha256: await computeContentSha256([chunk]), epoch: 0,
      epochs: [{ epoch: 0, opened_at: AT, reason: "initial", first_seq: 0, opened_by: "srv_bb" }],
      next_offset: raw.byteLength, chunks: [chunk], scrub: { ruleset: "relayhistory-scrub", version: 1 },
    },
    extensions: { "96bulls": { user_id: "user_1", canonical_session_id: "sess:1" } },
  } as ManifestV1;
  chunkKey = rawChunkKey(location, 0, 0, sha, "ndjson");
  await store.put(chunkKey, stored, {});
  await store.put(objectKey(manifestKey(location)), new TextEncoder().encode(JSON.stringify(manifest)), {});
  pointerRow = {
    org_id: "org_1", workspace_id: "ws_1", harness: "claude", session_id: "sess:1", machine_id: "srv_bb", user_id: "user_1",
    storage_provider: "s3", bucket: "synthetic-canonical", manifest_key: manifestKey(location),
    content_sha256: Buffer.from(manifest.raw.content_sha256, "hex"), raw_format: "ndjson", revision: 1, deleted_at: null,
  };
});
afterEach(async () => { await rm(root, { recursive: true, force: true }); });

type Verdict = "visible" | "revoked" | "absent" | "throw";

function harness() {
  const state = {
    verdict: "visible" as Verdict,
    /** Verdict to switch to once the chunk object has been fetched (a change committing during the read). */
    duringIo: undefined as Verdict | undefined,
    fenced: false,
    /** The operator fence commits once the chunk object has been fetched. */
    fenceDuringIo: false,
    verdictCalls: 0, chunkGets: 0, indexQueries: 0, historyCalls: 0,
    scopes: [] as unknown[],
  };
  const runner = (async (org: string, ws: string, work: (q: { query: (text: string, params?: unknown[]) => Promise<{ rows: unknown[] }> }) => Promise<unknown>) =>
    work({
      async query(text: string, params: unknown[] = []) {
        if (text === SESSION_POINTERS_SQL) return { rows: [pointerRow].filter((r) => r.org_id === org && r.workspace_id === ws) };
        if (text === SESSION_SOURCES_SQL) return { rows: [{ org_id: org, workspace_id: ws, harness: "claude", session_ids: ["sess:1"], canonical_ids: [] }] };
        if (text.startsWith("SELECT sessions.ingest_operator_runtime_erased(")) return { rows: [{ erased: state.fenced && params[3] === "sess:1" }] };
        throw new Error("unexpected SQL");
      },
    })) as unknown as TenantRunner;
  const audited = new Proxy(store, {
    get(t, k) {
      const v = Reflect.get(t, k);
      if (k !== "getObject") return v;
      return async (key: unknown, ...a: unknown[]) => {
        const got = await (v as (...x: unknown[]) => Promise<unknown>).call(t, key, ...a);
        if (String(key).includes("/raw/")) { state.chunkGets++; if (state.duringIo) state.verdict = state.duringIo; if (state.fenceDuringIo) state.fenced = true; }
        return got;
      };
    },
  });
  const pc = partialCanonicalDeps(ON, "lambda", runner, {
    credentials: async () => ({ accessKeyId: "AKIASYNTHETIC", secretAccessKey: "synthetic" }),
    makeStore: (() => audited) as never,
    visibility: async (keys, scope) => {
      state.verdictCalls++;
      state.scopes.push(scope);
      if (state.verdict === "throw") throw new Error("synthetic authority outage");
      return new Map(keys.map((k) => [k, state.verdict as "visible" | "revoked" | "absent"]));
    },
  })!;
  const ch: ClickHouseClient = {
    database: "relay_search", async command() {}, async insert() {},
    async select<T>(query: string) {
      if (query.includes("search_ingest_session_state")) return [{ session_id: "sess:1" }] as T[]; // partial
      state.indexQueries++;
      return [] as T[];
    },
  };
  const mem = memoryLiveness({ createdAt: { "claude\u0000sess:1": FLOOR + 86_400_000 } });
  const deps: ReadApiDeps = {
    verify: async () => ({ orgId: "org_1", workspaceId: "ws_1", userId: "u", scopes: ["rth:read"] }),
    ch, liveness: mem.liveness, completeSinceMs: FLOOR, canonicalEventsPartial: pc, log: () => {},
  };
  const app = createReadApi(deps);
  const read = async (query: string) => {
    const event: FunctionUrlEvent = {
      rawPath: "/v1/sessions/sess%3A1/events", rawQueryString: `workspace=ws_1&source=claude${query}`,
      headers: { authorization: "Bearer synthetic", "x-correlation-id": "corr-w2" }, requestContext: { http: { method: "GET" } },
    };
    const r = await handleUrlEvent(app, event);
    // The contract client: only a 501 is fallback-eligible.
    if (r.statusCode === 501) state.historyCalls++;
    return { status: r.statusCode, headers: r.headers, body: JSON.parse(r.body) as Record<string, any>, raw: r.body };
  };
  return { state, read };
}

const noContent = (raw: string) => CONTENT.every((c) => !raw.includes(c));
const REVOKED = { code: "session_revoked", message: "Session not found", reason: "scope_revoked" };
const PENDING = { code: "backend_unavailable", message: "read backend unavailable", reason: "scope_not_yet_visible" };
const OUTAGE = { code: "backend_unavailable", message: "read backend unavailable", reason: "visibility_unavailable" };
const FENCED = { code: "session_fenced", message: "Session not found", reason: "session_fenced" };

describe("W2 visibility on GET /v1/sessions/{sessionId}/events (hosted Lambda, partial-canonical path)", () => {
  test("W0 visible control: 200 with the canonical events; verdict bound to the scope; no History, no index query", async () => {
    const h = harness();
    const r = await h.read("");
    expect(r.status).toBe(200);
    expect(r.body.events.map((e: any) => e.content)).toEqual(CONTENT);
    expect(r.headers["x-relayhistory-workspace-id"]).toBe("ws_1");
    expect(h.state.scopes[0]).toEqual({ orgId: "org_1", workspaceId: "ws_1", harness: "claude", sessionId: "sess:1" });
    expect(h.state.verdictCalls).toBeGreaterThanOrEqual(2); // per manifest before IO, and the scope-level final verdict
    expect([h.state.chunkGets, h.state.historyCalls, h.state.indexQueries]).toEqual([1, 0, 0]);
  });

  test.each([
    ["W1 revoked (erased): terminal 404 session_revoked", "revoked", 404, REVOKED],
    ["W2 pending (not yet visible): retryable 503 scope_not_yet_visible", "absent", 503, PENDING],
    ["W3 authority outage: retryable 503 visibility_unavailable", "throw", 503, OUTAGE],
  ] as const)("%s before any chunk fetch; no content; zero History calls", async (_name, verdict, status, error) => {
    const h = harness();
    h.state.verdict = verdict;
    const r = await h.read("");
    expect([r.status, r.body.error, noContent(r.raw)]).toEqual([status, error, true]);
    expect(r.headers["x-relayhistory-workspace-id"]).toBe("ws_1");
    expect([h.state.chunkGets, h.state.historyCalls, h.state.indexQueries]).toEqual([0, 0, 0]);
  });

  test.each([
    ["W4 revoked while the chunk is read", "revoked", 404, REVOKED],
    ["W5 pending again while the chunk is read", "absent", 503, PENDING],
    ["W6 authority fails while the chunk is read", "throw", 503, OUTAGE],
  ] as const)("%s: the scope-level final verdict refuses; no content; zero History calls", async (_name, during, status, error) => {
    const h = harness();
    h.state.duringIo = during;
    const r = await h.read("");
    expect([r.status, r.body.error, noContent(r.raw)]).toEqual([status, error, true]);
    expect([h.state.chunkGets, h.state.historyCalls]).toEqual([1, 0]);
  });

  test("W7 cursor pages map the same way: issued while visible, then revoked / pending / outage", async () => {
    for (const [verdict, status, error] of [["revoked", 404, REVOKED], ["absent", 503, PENDING], ["throw", 503, OUTAGE]] as const) {
      const h = harness();
      const first = await h.read("&limit=1");
      expect(first.status).toBe(200);
      const cursor = first.body.nextCursor as string;
      expect(cursor.startsWith("b96c1:")).toBe(true);
      h.state.verdict = verdict;
      const page = await h.read(`&limit=1&cursor=${encodeURIComponent(cursor)}`);
      expect([verdict, page.status, page.body.error, noContent(page.raw)]).toEqual([verdict, status, error, true]);
      expect(h.state.historyCalls).toBe(0);
    }
  });

  test("W8 the operator fence still wins over a W2 refusal, before the read and after the IO", async () => {
    // Fenced before the read (and pending): the fence answers first; no verdict asked, no chunk fetched.
    const before = harness();
    before.state.fenced = true;
    before.state.verdict = "absent";
    const a = await before.read("");
    expect([a.status, a.body.error, noContent(a.raw), before.state.verdictCalls, before.state.chunkGets]).toEqual([404, FENCED, true, 0, 0]);
    // Fence and revocation both commit during the IO: the post-IO fence verdict precedes the W2 mapping.
    const during = harness();
    during.state.duringIo = "revoked";
    during.state.fenceDuringIo = true;
    const b = await during.read("");
    expect([b.status, b.body.error, noContent(b.raw), during.state.historyCalls]).toEqual([404, FENCED, true, 0]);
    // Revocation alone during the IO: session_revoked (control for the line above).
    const alone = harness();
    alone.state.duringIo = "revoked";
    expect((await alone.read("")).body.error).toEqual(REVOKED);
  });

  test("W9 a W2 refusal is never the 501: across every case, the contract client made zero History calls", async () => {
    let total = 0;
    for (const v of ["revoked", "absent", "throw"] as const) for (const during of [false, true]) {
      const h = harness();
      if (during) h.state.duringIo = v; else h.state.verdict = v;
      const r = await h.read("");
      expect(r.status).not.toBe(501);
      total += h.state.historyCalls;
    }
    expect(total).toBe(0);
  });
});
