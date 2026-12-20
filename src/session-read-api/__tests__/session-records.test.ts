/** GET /v1/sessions/:id/records over chunks and manifests the real ingest writer stored (fs object store). */
import { afterEach, describe, expect, test } from "bun:test";
import { zstdDecompressSync } from "node:zlib";
import { createReadApi, type ReadApiDeps } from "../app.ts";
import type { CanonicalDeps, CanonicalIdentity, CanonicalPointer } from "../canonical.ts";
import { LiveSlots } from "../live-stream.ts";
import { LIVE_CURSOR_PREFIX, sharedManifests } from "../live-tail.ts";
import type { Liveness } from "../page.ts";
import { RECORDS_CURSOR_PREFIX, recordsJson, SessionRecords, type SessionRecord } from "../session-records.ts";
import type { SearchServiceBinding } from "../../session-pipeline/search-adapter.ts";
import { canonicalManifestIdentity } from "../../shared/manifest-identity.ts";
import { objectKey, readAll, type ManifestV1 } from "../../shared/vendor.ts";
import { prepareDelivery } from "../../session-ingest/vendor/delivery/prepare.ts";
import { writeBatchObjects } from "../../session-ingest/writer.ts";
import { TENANT, batch, record, scratchStore } from "../../session-ingest/__tests__/support.ts";

const cleanup: Array<() => void> = [];
afterEach(() => cleanup.splice(0).forEach((f) => f()));
const ID: CanonicalIdentity = { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, source: "claude", sessionId: "sess-1" };
const T0 = 1_761_955_200_000;
const PATH = "/v1/sessions/sess-1/records?workspace=ws-a&source=claude";

async function fixture() {
  const fs = scratchStore();
  cleanup.push(fs.done);
  let n = 0;
  const put = async (over: Record<string, unknown>, origin?: string) => {
    const p = await prepareDelivery(TENANT, await batch([record(over as never)], { batch_id: `b-${++n}`, ...(origin ? { origin_id: origin } : {}) } as never));
    await writeBatchObjects({ store: fs.store, keyRoot: "96bulls", sleep: async () => {} },
      { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, userId: TENANT.userId, originId: p.originId, batchDigest: p.batchDigest, records: p.records });
  };
  const say = (id: string, text: string, origin?: string) => put({ record_id: id, payload: { role: "assistant", kind: "text", text, ts_ms: T0 + n * 1000 } }, origin);
  const state = { pointers: [] as CanonicalPointer[], fenced: false, erased: false, onPointers: () => {} };
  const index = async () => {
    const listed = await fs.store.list(objectKey("96bulls/org-a/v1"));
    state.pointers = await Promise.all(listed.items.filter((x) => String(x.key).endsWith("manifest.json")).map(async (x) => {
      const m = JSON.parse(new TextDecoder().decode(await readAll((await fs.store.getObject(x.key)).body))) as ManifestV1;
      const c = canonicalManifestIdentity(m);
      return { org_id: ID.orgId, workspace_id: ID.workspaceId, harness: m.session.harness, session_id: c.sessionId, machine_id: c.machineId, user_id: TENANT.userId,
        storage_provider: "s3", bucket: "fixture", manifest_key: String(x.key), content_sha256: m.raw.content_sha256, raw_format: "ndjson", revision: m.revision, deleted_at: null };
    }));
  };
  const canonical: CanonicalDeps = {
    pointers: async () => { state.onPointers(); return state.pointers; }, store: fs.store, provider: "s3", bucket: "fixture",
    prefix: { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" },
    decompress: (b, max) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: max })),
  };
  const manifests = sharedManifests(canonical, 0);
  const limits = { bytes: 4 * 1024 * 1024, chunks: 256 };
  const get = async (path = PATH, over: Partial<ReadApiDeps> = {}, userId: string | undefined = TENANT.userId) => {
    const deps: ReadApiDeps = {
      verify: async () => ({ orgId: ID.orgId, workspaceId: ID.workspaceId, userId, scopes: ["rth:read"] }) as never,
      adapter: { index: { backend: "postgres" } } as unknown as SearchServiceBinding, completeSinceMs: 0, directoryWorkspaces: "*",
      liveness: { async erased() { return new Set(state.erased ? ["claude\u0000sess-1"] : []); } } as unknown as Liveness,
      operatorErased: async () => state.fenced, log: () => {},
      live: { tail: () => { throw new Error("unused"); }, slots: new LiveSlots(), records: (id, user) => new SessionRecords({ canonical: () => canonical, manifests }, id, user, limits) }, ...over,
    };
    const res = await createReadApi(deps).request(path, { headers: { authorization: "Bearer synthetic" } });
    const json = await res.json() as { records: SessionRecord[]; nextCursor: string | null; error?: { code: string; reason?: string } };
    return { status: res.status, cache: res.headers.get("cache-control"), json };
  };
  const all = async (between: () => Promise<void> = async () => {}) => {
    const records: SessionRecord[] = [];
    let cursor: string | null = null, pages = 0;
    do {
      const page = await get(cursor ? `${PATH}&cursor=${encodeURIComponent(cursor)}` : PATH);
      expect(page.status).toBe(200);
      records.push(...page.json.records); cursor = page.json.nextCursor; pages++;
      await between();
    } while (cursor);
    return { records, pages };
  };
  return { put, say, index, state, get, all, limits };
}
const texts = (records: SessionRecord[]) => records.map((r) => r.payload?.text);

describe("GET /v1/sessions/:id/records", () => {
  test("the owner gets a tool call whole: its id and every argument, which /events leaves out", async () => {
    const f = await fixture();
    const args = JSON.stringify({ command: "printf 'one\ntwo'", description: "x".repeat(5000) });
    await f.put({ kind: "tool_call", record_id: "c1", payload: { tool_use_id: "toolu_1", name: "Bash", target: "printf", args_json: args, ts_ms: T0 } });
    await f.index();
    const { status, cache, json } = await f.get();
    expect([status, cache, json.nextCursor]).toEqual([200, "private, no-store", null]);
    expect(json.records).toHaveLength(1);
    expect(json.records[0]).toMatchObject({ kind: "tool_call", recordId: "c1", operation: "upsert", payload: { tool_use_id: "toolu_1", name: "Bash", args_json: args } });
  });

  test("pages in upload order, each record once, and keeps to the session as it was when the download began", async () => {
    const f = await fixture();
    for (let i = 0; i < 7; i++) await f.say(`r${i}`, `t${i}`);
    await f.index();
    f.limits.chunks = 3;
    let later = 0;
    const { records, pages } = await f.all(async () => { await f.say(`later-${later++}`, "later"); });
    expect(texts(records)).toEqual(["t0", "t1", "t2", "t3", "t4", "t5", "t6"]);
    expect(pages).toBe(3);
    // A chunk over the page size still goes out, alone.
    f.limits.bytes = 1;
    expect((await f.get()).json.records).toHaveLength(1);
  });

  test("a second machine's copy is downloaded too, named by its machine", async () => {
    const f = await fixture();
    await f.say("r1", "one"); await f.say("r2", "two", "origin-2"); await f.index();
    f.limits.chunks = 1;
    const { records } = await f.all();
    expect(texts(records).sort()).toEqual(["one", "two"]);
    expect(new Set(records.map((r) => r.machineId)).size).toBe(2);
  });

  test("every stored revision and delete is sent, in order: the client folds them", async () => {
    const f = await fixture();
    await f.say("r1", "draft"); await f.put({ record_id: "r1", revision: 2, revision_id: "r1:2", payload: { role: "assistant", kind: "text", text: "final", ts_ms: T0 } });
    await f.put({ record_id: "r1", revision: 3, revision_id: "r1:3", operation: "delete", payload: null });
    await f.index();
    const { records } = await f.all();
    expect(records.map((r) => [r.recordId, String(r.revision), r.operation])).toEqual([["r1", "1", "upsert"], ["r1", "2", "upsert"], ["r1", "3", "delete"]]);
  });

  test("a workspace member who did not upload it is refused, also when only one of two copies is somebody else's", async () => {
    const f = await fixture();
    await f.say("r1", "one"); await f.say("r2", "two", "origin-2"); await f.index();
    const refused = await f.get(PATH, {}, "colleague");
    expect([refused.status, refused.json.error?.reason, refused.json.records]).toEqual([403, "not_session_owner", undefined]);
    expect((await f.get(PATH, {}, "")).status).toBe(403);
    f.state.pointers[1]!.user_id = "colleague";
    expect((await f.get()).status).toBe(403);
  });

  test("refuses: other workspace, no source, unknown, fenced, erased, not wired, not enabled", async () => {
    const f = await fixture();
    await f.say("r1", "one"); await f.index();
    expect((await f.get(PATH.replace("ws-a", "ws-b"))).status).toBe(403);
    expect((await f.get("/v1/sessions/sess-1/records?workspace=ws-a")).status).toBe(400);
    expect((await f.get(PATH, { live: undefined })).json.error?.reason).toBe("records_not_configured");
    expect((await f.get(PATH, { directoryWorkspaces: new Set() })).json.error?.reason).toBe("records_workspace_not_enabled");
    f.state.fenced = true; expect((await f.get()).status).toBe(404); f.state.fenced = false;
    f.state.erased = true; expect((await f.get()).status).toBe(404); f.state.erased = false;
    f.state.pointers = []; expect((await f.get()).status).toBe(404);
  });

  test("an erase or a lost copy that lands while the page is read keeps it from leaving", async () => {
    const f = await fixture();
    await f.say("r1", "one"); await f.say("r2", "two", "origin-2"); await f.index();
    let asked = 0;
    f.state.onPointers = () => { if (++asked === 2) f.state.erased = true; };
    expect((await f.get()).status).toBe(404);
    f.state.erased = false; asked = 0;
    f.state.onPointers = () => { if (++asked === 2) f.state.pointers = f.state.pointers.slice(1); };
    const lost = await f.get();
    expect([lost.status, lost.json.error?.code, lost.json.error?.reason]).toEqual([409, "records_changed", "source_removed"]);
  });

  test("a cursor that is forged, another session's, or no longer in the manifest is refused", async () => {
    const f = await fixture();
    await f.say("r1", "one"); await f.say("r2", "two"); await f.index();
    f.limits.chunks = 1;
    const cursor = (await f.get()).json.nextCursor!;
    const [scope, parts] = JSON.parse(Buffer.from(cursor.slice(RECORDS_CURSOR_PREFIX.length), "base64url").toString()) as [string, Array<[string, number, string, number]>];
    const using = async (v: unknown, prefix = RECORDS_CURSOR_PREFIX) =>
      (await f.get(`${PATH}&cursor=${encodeURIComponent(prefix + Buffer.from(JSON.stringify(v)).toString("base64url"))}`)).status;
    const [tag, end, chain, next] = parts[0]!;
    expect(await using([scope, parts])).toBe(200);
    expect(await using([scope, parts], LIVE_CURSOR_PREFIX)).toBe(400);
    for (const bad of [["0".repeat(32), parts], [scope, []], [scope, [[tag, end, chain, end + 1]]], [scope, [[tag, end, chain, -1]]], [scope, [parts[0], parts[0]]], [scope, [[tag, end, "x", next]]]])
      expect(await using(bad)).toBe(400);
    expect(await using([scope, [[tag, end, "0".repeat(64), next]]])).toBe(409);
    expect(await using([scope, [[tag, end + 5, chain, next]]])).toBe(409);
    expect(await using([scope, [["0".repeat(16), end, chain, next]]])).toBe(409);
  });

  test("a whole number too large for JSON is sent as a string, not refused", () => {
    expect(recordsJson({ a: 12345678901234567890n, b: 1 })).toBe('{"a":"12345678901234567890","b":1}');
  });
});
