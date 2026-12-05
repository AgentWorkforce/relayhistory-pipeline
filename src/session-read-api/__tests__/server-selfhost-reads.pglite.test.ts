/**
 * The self-host SERVICE (server.ts) with its real assembly (lambda.ts
 * readAppFromSecret, entry "service"), flags on, over real loopback HTTP:
 *
 *   - GET /v1/sessions/:id/timing, /turns, /metadata and /catalog served from
 *     canonical S3 (an S3-API stub on loopback standing in for MinIO, LOCKER_*)
 *     through pointer rows read AS bulls96_read_api (every Supabase migration +
 *     the role bootstrap in PGlite, tenant-bound RLS);
 *   - READ_API_AUTH_MODE=relaycontrol_only against a real relaycontrol
 *     introspection stub (node:http): valid token, wrong audience, wrong
 *     workspace, outage (5xx, dropped connection, timeout) fail closed,
 *     refusal, and a non-`sh_at_` bearer refused with zero outbound fetches;
 *   - GET /v1/relayfacts and /v1/relayfacts/:topic: flag off, empty, rows written by the
 *     real writer (scoped to the caller's workspace and org), EXECUTE revoked, and a
 *     workspace outside the canary allowlist.
 *
 * pg.Pool is replaced by a PGlite-backed pool (one client at a time). Every id,
 * token and secret here is synthetic.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { readdirSync, readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import pg from "pg";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { resetSharedRelaycontrolIntrospectors } from "@rhc/auth/relaycontrol.ts";
import { sha256Hex } from "../../../packages/object-store/src/crypto.ts";
import { computeContentSha256, manifestKey, objectKey, rawChunkKey, type ChunkEntry, type ManifestV1 } from "../../../packages/object-store/src/index.ts";
import { legacyMachineId } from "../../shared/legacy-export-machine.ts";
import { AuthError } from "../app.ts";
import { readApiVerifier } from "../auth.ts";
import { readApiDepsFromSecret, readAppFromSecret } from "../lambda.ts";
import { startReadApiService, type ReadApiService } from "../server.ts";
import { readerLoginAnswer } from "./reader-login-support.ts";
import { postgresDecisionRecordsSink } from "../../session-analysis/decision-records.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { buildLockerStore, lockerStorageNamespace } from "../../shared/locker.ts";
import { keyringFromEnv } from "../../shared/keyring.ts";
import { summaryObjectKey, writeSummaryObject } from "../../bob-costas/summary-objects.ts";

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const psql = (path: string) => read(path).split("\n").filter((l) => !l.startsWith("\\")).join("\n");

const ORIGIN = "https://read.selfhost.test";
const INTROSPECT_SECRET = "synthetic-introspect-secret";
const AT = Date.parse("2026-11-01T10:00:00.000Z");
const TRACE = "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18";
const ORG = "org_1", WS = "ws_1", SOURCE = "codex", SESSION = "sess_1";
const locationFor = (org: string) => ({ prefix: `96bulls/${org}`, workspaceId: WS, machineId: "srv_bb", harness: SOURCE, sessionId: SESSION, startDate: "2026-11-01" });
const legacyLocationFor = (org: string) => ({ ...locationFor(org), machineId: legacyMachineId(WS, "user_1") });

// ---------------------------------------------------------------------------
// Loopback stubs: S3 (MinIO stand-in), relaycontrol introspection, a JWKS.

interface Stub { server: Server; port: number; hits: string[] }
async function listen(handler: (req: IncomingMessage, res: ServerResponse, body: string) => void): Promise<Stub> {
  const hits: string[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      hits.push(`${req.method} ${req.url}`);
      handler(req, res, Buffer.concat(chunks).toString("utf8"));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { server, port: (server.address() as AddressInfo).port, hits };
}

const objects = new Map<string, Uint8Array>();
let s3: Stub;
let azure: Stub;
const blobObjects = new Map<string, { body: string; metadata: Record<string, string>; etag: string }>();
let blobVersion = 0;
let introspect: Stub;
let jwks: Stub;
let gcsToken: Stub;
/** EKS Pod Identity agent stand-in: answers container credentials for POD_TOKEN only, with `podExpiresInMs`. */
let podCreds: Stub;
const POD_TOKEN = "synthetic-pod-identity-token";
let podExpiresInMs = 6 * 60 * 60 * 1000;
let podIssued = 0;
let podTokenDir = "";
const GCS_ACCESS_TOKEN = "synthetic-gcs-access-token";
/** The Authorization header of every object request (S3 SigV4 or the GCS bearer). */
const objectAuth: string[] = [];
/** What the introspection stub answers, by token. */
const answers = new Map<string, (body: { token: string; aud: string; workspace?: string }, res: ServerResponse) => void>();
const introspectBodies: Array<{ token: string; aud: string; workspace?: string; authorization?: string }> = [];

function active(over: Record<string, unknown> = {}) {
  const now = Math.floor(Date.now() / 1000);
  return { active: true, sub: "user_1", email: "a@example.test", principal_type: "desktop-user", org: ORG, workspace: WS, scopes: ["rth:read"], machine_id: null, aud: ORIGIN, iat: now, exp: now + 600, token_id: "tokid_1", ...over };
}
const json = (res: ServerResponse, status: number, value: unknown) => {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(value));
};

// ---------------------------------------------------------------------------
// Supabase side in PGlite: every migration, the read role, pointer rows.

let supa: PGlite;
let lock: Promise<void> = Promise.resolve();
let connects = 0;
/** One PGlite session, so one client at a time: a pool whose clients run AS bulls96_read_api. */
async function exclusive(): Promise<() => void> {
  let unlock!: () => void;
  const prev = lock;
  lock = new Promise<void>((r) => (unlock = r));
  await prev;
  return unlock;
}
class PglitePool {
  static created = 0;
  constructor() { PglitePool.created++; }
  on() { return this; }
  async query(text: string, params?: unknown[]) {
    // Reader admission (lambda.ts assertReaderRole) needs a real login, which PGlite cannot make:
    // answer it with the production login rows (the decision is tested in reader-login.test.ts).
    const admission = readerLoginAnswer(text);
    if (admission) return { rows: admission };
    const unlock = await exclusive();
    try {
      await supa.exec("SET ROLE bulls96_read_api");
      return await supa.query(text, params as unknown[]);
    } finally {
      await supa.exec("RESET ROLE");
      unlock();
    }
  }
  async connect() {
    const unlock = await exclusive();
    connects++;
    await supa.exec("SET ROLE bulls96_read_api");
    return {
      query: (text: string, params?: unknown[]) => supa.query(text, params as unknown[]) as Promise<{ rows: unknown[] }>,
      release: () => void supa.exec("RESET ROLE").finally(unlock),
    };
  }
  async end() {}
}

/** A pointer row of `org` naming the objects written under `objectsOrg`'s key prefix (default org_1). */
async function pointerRow(manifest: ManifestV1, over: { org?: string; ws?: string; deleted?: boolean; provider?: string; objectsOrg?: string; legacy?: boolean } = {}) {
  const location = over.legacy ? legacyLocationFor(over.objectsOrg ?? ORG) : locationFor(over.objectsOrg ?? ORG);
  await supa.query(
    `INSERT INTO sessions.session_index
       (org_id, workspace_id, harness, session_id, canonical_session_id, machine_id, user_id, created_at, last_activity_at,
        storage_provider, bucket, manifest_key, content_sha256, raw_format, trace_id, revision, deleted_at)
     VALUES ($1, $2, 'codex', 'sess_1', NULL, $9, 'user_1', $3::timestamptz, $3::timestamptz, $8, 'bucket', $4, decode($5, 'hex'), 'ndjson', $6, 1,
             CASE WHEN $7 THEN now() END)`,
    [over.org ?? ORG, over.ws ?? WS, new Date(AT).toISOString(), manifestKey(location), manifest.raw.content_sha256, TRACE, over.deleted ?? false, over.provider ?? "s3", manifest.session.machine_id],
  );
}

/** A normal delivery stream with events, markers and a catalog record. */
function deliveryLines() {
  const line = (record_id: string, kind: string, origin_id: string, payload: Record<string, unknown>, at = AT) => ({
    kind, origin_id, record_id, revision: "1", operation: "upsert", received_at: new Date(at).toISOString(), payload,
  });
  return [
    line("u1", "session_event", "origin-1", { ts_ms: AT + 1_000, role: "user", text: "please fix it", message_id: "m-u1" }),
    line("a1", "session_event", "origin-1", { ts_ms: AT + 9_000, role: "assistant", text: "done", message_id: "m-a1" }),
    line("k1", "session_marker", "origin-1", { marker_uid: "mk1", kind: "task_started", turn_id: "turn-1", ts_ms: AT + 900 }),
    line("k2", "session_marker", "origin-1", { marker_uid: "mk2", kind: "task_complete", turn_id: "turn-1", ts_ms: AT + 9_500 }),
    line("c1", "session", "origin-1", { title: "Fix the flaky test", cwd: "/repo", git_branch: "main", agent_name: "Ada" }),
  ];
}

/** The dedicated legacy export stream: coverage plus turns and no live delivery rows. */
function legacyLines(org = ORG) {
  return [
    { kind: "legacy_scope", origin_id: "legacy:scope", record_id: "legacy:scope:coverage", revision: "1", operation: "upsert", received_at: new Date(AT).toISOString(),
      payload: { version: 1, org_id: org, workspace_id: WS, source: SOURCE, session_id: SESSION, tables: ["conversation_turns", "session_links", "session_outcomes"] } },
    {
      kind: "legacy_conversation_turn", origin_id: "legacy:conversation_turns", record_id: "legacy:conversation_turns:7f1c6a52-6a43-4c2e-9b44-1d3c2a6b9e01", revision: "1793000000000000", operation: "upsert", received_at: "2026-11-01T10:00:10.000Z",
      payload: { id: "7f1c6a52-6a43-4c2e-9b44-1d3c2a6b9e01", org_id: org, workspace_id: WS, source: SOURCE, session_id: SESSION, turn_index: 0, session_owner: "user_1", role: "assistant",
        content: "live turn 0", actor_name: "Ada", actor_role: "owner", metadata: { nativeCli: "codex" }, ts: "2026-11-01T10:00:09.000Z", tagged: true },
    },
  ];
}

async function writeManifest(location: ReturnType<typeof locationFor>, lines: Array<Record<string, unknown>>, legacy = false): Promise<ManifestV1> {
  const raw = new TextEncoder().encode(lines.map((r) => JSON.stringify(r)).join("\n") + "\n");
  const stored = new Uint8Array(zstdCompressSync(raw));
  const sha = await sha256Hex(raw);
  const chunk: ChunkEntry = {
    seq: 0, epoch: 0, start_offset: 0, bytes: raw.byteLength, stored_bytes: stored.byteLength, sha256: sha, sha256_8: sha.slice(0, 8),
    stored_sha256: await sha256Hex(stored), stored_raw_bytes: raw.byteLength, raw_sha256: sha, compression: "zstd", records: lines.length,
  };
  const iso = new Date(AT).toISOString();
  const manifest = {
    schema_v: 1, layout: "v1", trace_id: TRACE, revision: 1, created_at: iso, updated_at: iso,
    session: { workspace_id: WS, machine_id: location.machineId, harness: SOURCE, session_id: SESSION, started_at: iso },
    writer: { delivery_instance_id: legacy ? "migration:test-grant" : "srv_bb", plugin_version: "test" },
    raw: {
      owner: legacy ? "migration:test-grant" : "srv_bb", state: "open", updated_at: iso, format: "ndjson", compression: "zstd", chunk_count: 1,
      raw_bytes: raw.byteLength, stored_bytes: stored.byteLength, content_sha256: await computeContentSha256([chunk]), epoch: 0,
      epochs: [{ epoch: 0, opened_at: iso, reason: "initial", first_seq: 0, opened_by: legacy ? "migration:test-grant" : "srv_bb" }],
      next_offset: raw.byteLength, chunks: [chunk], scrub: { ruleset: "relayhistory-scrub", version: 1 },
    },
    extensions: {
      "96bulls": { user_id: "user_1", canonical_session_id: SESSION },
      ...(legacy ? { "client.relayhistory_export": {
        version: 1, source: "neon.delivery_records", grant_id: "test-grant", plan_digest: "a".repeat(64), source_user_id: "user_1",
      } } : {}),
    },
  } as ManifestV1;
  objects.set(String(rawChunkKey(location, 0, 0, sha, "ndjson")), stored);
  objects.set(String(objectKey(manifestKey(location))), new TextEncoder().encode(JSON.stringify(manifest)));
  return manifest;
}

async function writeSession(location = locationFor(ORG)): Promise<ManifestV1> {
  return writeManifest(location, deliveryLines());
}

async function writeLegacySession(org = ORG): Promise<ManifestV1> {
  return writeManifest(legacyLocationFor(org), legacyLines(org), true);
}

/** Invalid by design: a delivery writer cannot smuggle legacy evidence beside its live rows. */
async function writeMixedDeliverySession(org: string): Promise<ManifestV1> {
  return writeManifest(locationFor(org), [...deliveryLines(), ...legacyLines(org)]);
}

/**
 * org_4: the session above, then one more chunk (an extra assistant event) CAS'd to revision 2
 * after the reconcile indexed revision 1, so the pointer row lags the manifest
 * (READ_API_CANONICAL_PIN_LAGGING_POINTER). Returns the revision-1 manifest the pointer names.
 */
async function writeLaggingSession(): Promise<ManifestV1> {
  const location = locationFor("org_4");
  const first = await writeSession(location);
  const line = { kind: "session_event", origin_id: "origin-1", record_id: "a2", revision: "1", operation: "upsert", received_at: new Date(AT).toISOString(), payload: { ts_ms: AT + 9_200, role: "assistant", text: "later", message_id: "m-a2" } };
  const raw = new TextEncoder().encode(JSON.stringify(line) + "\n");
  const stored = new Uint8Array(zstdCompressSync(raw));
  const sha = await sha256Hex(raw);
  const prev = first.raw.chunks[0]!;
  const chunk: ChunkEntry = {
    seq: 1, epoch: 0, start_offset: prev.bytes, bytes: raw.byteLength, stored_bytes: stored.byteLength, sha256: sha, sha256_8: sha.slice(0, 8),
    stored_sha256: await sha256Hex(stored), stored_raw_bytes: raw.byteLength, raw_sha256: sha, compression: "zstd", records: 1,
  };
  const chunks = [prev, chunk];
  const second = {
    ...first, revision: 2,
    raw: { ...first.raw, chunks, chunk_count: 2, raw_bytes: prev.bytes + raw.byteLength, stored_bytes: prev.stored_bytes + stored.byteLength, next_offset: prev.bytes + raw.byteLength, content_sha256: await computeContentSha256(chunks) },
  } as ManifestV1;
  objects.set(String(rawChunkKey(location, 1, prev.bytes, sha, "ndjson")), stored);
  objects.set(String(objectKey(manifestKey(location))), new TextEncoder().encode(JSON.stringify(second)));
  return first;
}

// ---------------------------------------------------------------------------
// Outbound fetch accounting: every fetch this process makes, bar the test's own calls to the service.

const realFetch = globalThis.fetch;
let outbound: string[] = [];
let servicePorts = new Set<number>();
const RealPool = pg.Pool;

beforeAll(async () => {
  supa = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await supa.exec(read("supabase/tests/supabase_shim.sql"));
  // Single-sourced bootstrap chain: the grant migration FAILs closed without the bare consumer grantee.
  for (const f of SESSION_BOOTSTRAP_FILES) await supa.exec(read(f));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort()) await supa.exec(read(`supabase/migrations/${file}`));
  await supa.exec(psql("supabase/bootstrap/session_read_api_role.sql"));
  await supa.exec(psql("supabase/bootstrap/session_read_api_role_verify.sql"));
  const manifest = await writeSession();
  await pointerRow(manifest);
  await pointerRow(await writeLegacySession(), { legacy: true });
  // Another org's and another workspace's pointer to the same objects: RLS must keep them out.
  await pointerRow(manifest, { org: "org_2" });
  // org_3 keeps its session in a GCS Locker (served by the same loopback stub as a GCS emulator).
  const gcsManifest = await writeSession(locationFor("org_3"));
  await pointerRow(gcsManifest, { org: "org_3", objectsOrg: "org_3", provider: "gcs" });
  await pointerRow(await writeLegacySession("org_3"), { org: "org_3", objectsOrg: "org_3", provider: "gcs", legacy: true });
  // org_4: a pointer at revision 1 whose manifest is already at revision 2.
  await pointerRow(await writeLaggingSession(), { org: "org_4", objectsOrg: "org_4" });
  await pointerRow(await writeLegacySession("org_4"), { org: "org_4", objectsOrg: "org_4", legacy: true });
  // org_5 proves a normal delivery manifest cannot make legacy rows authoritative.
  await pointerRow(await writeMixedDeliverySession("org_5"), { org: "org_5", objectsOrg: "org_5" });

  s3 = await listen((req, res) => {
    objectAuth.push(req.headers.authorization ?? "");
    const url = new URL(req.url ?? "/", "http://s3.test");
    const key = decodeURIComponent(url.pathname).replace(/^\/bucket\//u, "");
    const body = url.pathname.startsWith("/bucket/") ? objects.get(key) : undefined;
    if (!body) return json(res, 404, { error: "NoSuchKey" });
    res.writeHead(200, { "content-type": "application/octet-stream", "content-length": String(body.byteLength), etag: `"${key.length}"`, "last-modified": new Date(AT).toUTCString() });
    res.end(req.method === "HEAD" ? undefined : Buffer.from(body));
  });
  // Native Blob wire contract on loopback, not an S3 endpoint or an injected
  // SummaryFallback. The production Azure adapter signs every request.
  azure = await listen((req, res, body) => {
    if (!req.headers.authorization?.startsWith("SharedKey summaryfixture:")) return json(res, 403, {});
    const key = decodeURIComponent(new URL(req.url ?? "/", "http://blob.test").pathname).replace(/^\/bucket\//u, "");
    const prior = blobObjects.get(key);
    if (req.method === "PUT") {
      if (req.headers["if-none-match"] === "*" && prior) return json(res, 412, {});
      if (req.headers["if-match"] && req.headers["if-match"] !== prior?.etag) return json(res, 412, {});
      const metadata = Object.fromEntries(Object.entries(req.headers).filter(([k]) => k.startsWith("x-ms-meta-")).map(([k, v]) => [k, String(v)]));
      const etag = `"blob-${++blobVersion}"`;
      blobObjects.set(key, { body, metadata, etag });
      res.writeHead(201, { etag }); return res.end();
    }
    if (!prior) return json(res, 404, {});
    res.writeHead(200, { ...prior.metadata, etag: prior.etag, "content-length": Buffer.byteLength(prior.body), "last-modified": new Date(AT).toUTCString() });
    res.end(req.method === "HEAD" ? undefined : prior.body);
  });
  introspect = await listen((req, res, text) => {
    if (req.method !== "POST" || req.url !== "/internal/v1/auth/introspect") return json(res, 404, {});
    const body = JSON.parse(text) as { token: string; aud: string; workspace?: string };
    introspectBodies.push({ ...body, authorization: req.headers.authorization });
    const answer = answers.get(body.token);
    if (!answer) return json(res, 200, { active: false, reason: "unknown" });
    answer(body, res);
  });
  jwks = await listen((_req, res) => json(res, 200, { keys: [] }));
  podCreds = await listen((req, res) => {
    if (req.headers.authorization !== POD_TOKEN) return json(res, 403, {});
    podIssued++;
    json(res, 200, { AccessKeyId: `ASIAPOD${podIssued}`, SecretAccessKey: `synthetic-secret-${podIssued}`, Token: `synthetic-session-${podIssued}`, Expiration: new Date(Date.now() + podExpiresInMs).toISOString() });
  });
  podTokenDir = await mkdtemp(join(tmpdir(), "pod-identity-"));
  await writeFile(join(podTokenDir, "token"), `${POD_TOKEN}\n`);
  gcsToken = await listen((req, res) => {
    if (req.headers["metadata-flavor"] !== "Google") return json(res, 403, {});
    json(res, 200, { access_token: GCS_ACCESS_TOKEN, expires_in: 3600, token_type: "Bearer" });
  });

  pg.Pool = PglitePool as unknown as typeof pg.Pool;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(input instanceof Request ? input.url : String(input));
    if (!(url.hostname === "127.0.0.1" && servicePorts.has(Number(url.port)))) outbound.push(`${url.protocol}//${url.host}${url.pathname}`);
    return realFetch(input, init);
  }) as typeof fetch;
}, 180_000);

afterAll(async () => {
  pg.Pool = RealPool;
  globalThis.fetch = realFetch;
  for (const stub of [s3, azure, introspect, jwks, gcsToken, podCreds]) stub?.server.closeAllConnections?.();
  await Promise.all([s3, azure, introspect, jwks, gcsToken, podCreds].map((stub) => stub && new Promise<void>((r) => stub.server.close(() => r()))));
  if (podTokenDir) await rm(podTokenDir, { recursive: true, force: true });
  await supa?.close();
});

const running: ReadApiService[] = [];
afterEach(async () => {
  for (const s of running.splice(0)) await s.close();
  servicePorts = new Set();
  resetSharedRelaycontrolIntrospectors();
  answers.clear();
  for (const stub of [s3, azure, introspect, jwks, gcsToken]) stub.hits.length = 0;
  objectAuth.length = 0;
});

function baseEnv(over: Record<string, string | undefined> = {}): NodeJS.ProcessEnv {
  return {
    RELAYHISTORY_SELFHOST_READ_API: "true",
    RELAYHISTORY_READ_API_SECRET: JSON.stringify({
      supabase_url: "postgresql://bulls96_read_api:synthetic@db.selfhost.invalid:5432/postgres",
      clickhouse: { url: "https://ch.selfhost.invalid:8443", user: "reader", password: "synthetic", database: "relay_search" },
    }),
    SEARCH_INDEX_BACKEND: "clickhouse",
    SESSION_POSTGRES_TLS_PROFILE: "supabase",
    READ_API_COMPLETE_SINCE: "epoch",
    READ_API_ORIGIN: ORIGIN,
    READ_API_DIRECTORY_WORKSPACES: "ws_1,ws_2",
    READ_API_TIMING_ASSUME_NO_TURNS: "true",
    READ_API_AUTH_MODE: "relaycontrol_only",
    RELAYHISTORY_ACCEPT_RELAYCONTROL_TOKENS: "true",
    RELAYCONTROL_INTROSPECT_URL: `http://127.0.0.1:${introspect.port}`,
    RELAYCONTROL_INTROSPECT_SECRET: INTROSPECT_SECRET,
    LOCKER_BUCKET: "bucket",
    LOCKER_ENDPOINT: `http://127.0.0.1:${s3.port}`,
    LOCKER_REGION: "us-east-1",
    LOCKER_ACCESS_KEY_ID: "synthetic-access-key",
    LOCKER_SECRET_ACCESS_KEY: "synthetic-secret-key",
    PIPELINE_KEY_PREFIX: "96bulls",
    PIPELINE_ORG_FROM_PREFIX: "true",
    ...over,
  };
}

async function start(env: NodeJS.ProcessEnv) {
  const service = await startReadApiService(env, { host: "127.0.0.1", port: 0 });
  running.push(service);
  servicePorts.add(service.port);
  // Startup traffic (none expected) is not a request's.
  outbound = [];
  introspectBodies.length = 0;
  for (const stub of [s3, azure, introspect, jwks, gcsToken]) stub.hits.length = 0;
  objectAuth.length = 0;
  connects = 0;
  return (path: string, token?: string) =>
    fetch(`http://127.0.0.1:${service.port}${path}`, token === undefined ? {} : { headers: { authorization: `Bearer ${token}` } });
}

const code = async (r: Response) => ((await r.json()) as { error?: { code: string; reason?: string } }).error;
const SESSION_PATH = `/v1/sessions/${SESSION}`;
const ROUTES = [`${SESSION_PATH}/timing?workspace=ws_1&source=codex`, `${SESSION_PATH}/turns?workspace=ws_1`, `${SESSION_PATH}/metadata?workspace=ws_1`, `${SESSION_PATH}/catalog?workspace=ws_1&source=codex`];

describe("relaycontrol_only, canonical reads wired (server.ts, real assembly)", () => {
  test("a valid sh_at_ token reads timing, turns, metadata and catalog from canonical S3; nothing reaches RelayAuth", async () => {
    const token = "sh_at_synthetic-valid";
    answers.set(token, (_b, res) => json(res, 200, active()));
    const get = await start(baseEnv());

    const health = await get("/healthz");
    expect(await health.json()).toEqual({ ok: true, enabled: true });

    const timing = await get(ROUTES[0]!, token);
    expect(timing.status).toBe(200);
    expect(timing.headers.get("x-relayhistory-workspace-id")).toBe(WS);
    const t = (await timing.json()) as { coverage: { eventCount: number; markerCount: number } };
    expect(t.coverage.eventCount).toBeGreaterThan(0);
    expect(t.coverage.markerCount).toBe(2);

    const turns = await get(ROUTES[1]!, token);
    expect(turns.status).toBe(200);
    const body = (await turns.json()) as { sessionId: string; turns: Array<{ turnIndex: number; content: string }> };
    expect(body.sessionId).toBe(SESSION);
    expect(body.turns.map((x) => [x.turnIndex, x.content])).toEqual([[0, "live turn 0"]]);

    const metadata = await get(ROUTES[2]!, token);
    expect(metadata.status).toBe(200);
    expect(await metadata.json()).toMatchObject({ nativeCli: "codex", sessionOwner: "user_1" });

    const catalog = await get(ROUTES[3]!, token);
    expect(catalog.status).toBe(200);
    const c = (await catalog.json()) as { workspaceId: string; catalog: { title: string; agentName: string } | null; parents: unknown[] };
    expect(c.workspaceId).toBe(WS);
    expect(c.catalog).toMatchObject({ title: "Fix the flaky test", agentName: "Ada" });
    expect(c.parents).toEqual([]);

    // Introspection: aud = READ_API_ORIGIN, the request's workspace, the service secret.
    expect(introspectBodies.length).toBeGreaterThan(0);
    for (const b of introspectBodies) expect(b).toEqual({ token, aud: ORIGIN, workspace: WS, authorization: `Bearer ${INTROSPECT_SECRET}` });
    // Objects came from the Locker stub; the only other egress is the introspection stub.
    expect(s3.hits.some((h) => h.startsWith("GET /bucket/96bulls/org_1/"))).toBe(true);
    const allowed = new Set([`http://127.0.0.1:${introspect.port}`, `http://127.0.0.1:${s3.port}`]);
    for (const url of outbound) expect([url, allowed.has(new URL(url).origin)]).toEqual([url, true]);
    expect(jwks.hits).toEqual([]);
  }, 60_000);

  test("a delivery-owned mixed manifest keeps live rows but cannot authorize legacy turns", async () => {
    const token = "sh_at_synthetic-mixed";
    answers.set(token, (_b, res) => json(res, 200, active({ org: "org_5", token_id: "tokid_mixed" })));
    const get = await start(baseEnv());
    expect((await get(ROUTES[0]!, token)).status).toBe(200);
    const turns = await get(ROUTES[1]!, token);
    expect(turns.status).toBe(501);
    expect(await code(turns)).toMatchObject({ reason: "turns_unknown" });
  });

  test("wrong audience is 401 before any SQL or object read", async () => {
    const token = "sh_at_synthetic-wrong-aud";
    answers.set(token, (_b, res) => json(res, 200, active({ aud: "https://history.other.test" })));
    const get = await start(baseEnv());
    for (const path of ROUTES) {
      const r = await get(path, token);
      expect([path, r.status]).toEqual([path, 401]);
    }
    expect(connects).toBe(0);
    expect(s3.hits).toEqual([]);
  });

  test("wrong workspace: a token of ws_1 asking for ws_2 is 401; a ws_2 token never sees ws_1's session", async () => {
    const mine = "sh_at_synthetic-ws1";
    // Relaycontrol answers with the token's real workspace, whatever was asked.
    answers.set(mine, (_b, res) => json(res, 200, active()));
    const other = "sh_at_synthetic-ws2";
    answers.set(other, (_b, res) => json(res, 200, active({ workspace: "ws_2", token_id: "tokid_2" })));
    const get = await start(baseEnv());
    for (const path of ROUTES) {
      const r = await get(path.replace("workspace=ws_1", "workspace=ws_2"), mine);
      expect([path, r.status]).toEqual([path, 401]);
    }
    expect(connects).toBe(0);
    // A legitimately authenticated other workspace (on the allowlist): no pointer under RLS, no object read.
    const ws2 = (path: string) => path.replace("workspace=ws_1", "workspace=ws_2");
    const timing = await get(ws2(ROUTES[0]!), other);
    expect(timing.status).toBe(501);
    expect((await code(timing))?.reason).toBe("timing_no_pointers");
    const turns = await get(ws2(ROUTES[1]!), other);
    expect(turns.status).toBe(501);
    expect((await code(turns))?.reason).toBe("turns_no_pointers");
    const catalog = await get(ws2(ROUTES[3]!), other);
    expect(catalog.status).toBe(404);
    // Workspace attestation: a ws_2 token without workspace= cannot fall into ws_1 either.
    const noWs = await get(`${SESSION_PATH}/turns`, other);
    expect(noWs.status).toBe(501);
    expect((await code(noWs))?.reason).toBe("org_scope");
    expect(s3.hits).toEqual([]);
  });

  test("another org's pointer row naming this org's objects is refused, never served", async () => {
    // org_2 holds a (forged) pointer in ws_1 to org_1's manifest: the key prefix binds the org.
    const token = "sh_at_synthetic-org2";
    answers.set(token, (_b, res) => json(res, 200, active({ org: "org_2", token_id: "tokid_3" })));
    const get = await start(baseEnv());
    const reasons = [];
    for (const path of ROUTES) {
      const r = await get(path, token);
      expect([path, r.status]).toEqual([path, 501]);
      reasons.push((await code(r))?.reason);
    }
    expect(reasons).toEqual(["timing_canonical_prefix_mismatch", "turns_canonical_prefix_mismatch", "turns_canonical_prefix_mismatch", "catalog_canonical_prefix_mismatch"]);
  });

  test.each([
    ["5xx", (res: ServerResponse) => json(res, 500, { error: "boom" })],
    ["dropped connection", (res: ServerResponse) => res.socket?.destroy()],
    ["timeout (never answers)", (_res: ServerResponse) => {}],
  ])("introspection outage (%s) fails closed: 503 relaycontrol_unavailable, nothing read", async (_name, answer) => {
    const token = `sh_at_synthetic-outage-${_name.replace(/\W+/gu, "-")}`;
    answers.set(token, (_b, res) => answer(res));
    const get = await start(baseEnv());
    const r = await get(ROUTES[1]!, token);
    expect(r.status).toBe(503);
    expect(r.headers.get("retry-after")).toBe("1");
    expect((await code(r))?.code).toBe("relaycontrol_unavailable");
    expect(connects).toBe(0);
    expect(s3.hits).toEqual([]);
  }, 20_000);

  test("introspection refusal (inactive, wrong principal, no rth:read) is refused, nothing read", async () => {
    const cases: Array<[string, Record<string, unknown>, number]> = [
      ["sh_at_synthetic-revoked", { active: false, reason: "revoked" }, 401],
      ["sh_at_synthetic-agent", active({ principal_type: "agent" }), 401],
      ["sh_at_synthetic-noscope", active({ scopes: ["cli:auth"] }), 403],
    ];
    for (const [token, answer] of cases) answers.set(token, (_b, res) => json(res, 200, answer));
    const get = await start(baseEnv());
    for (const [token, , status] of cases) {
      const r = await get(ROUTES[3]!, token);
      expect([token, r.status]).toEqual([token, status]);
    }
    expect(connects).toBe(0);
    expect(s3.hits).toEqual([]);
  });

  test("a non-sh_at_ bearer is 401 invalid_token with zero outbound fetches (no JWKS, no introspection)", async () => {
    const get = await start(baseEnv());
    const jwt = [{ alg: "RS256", kid: "k1", typ: "JWT" }, { iss: "https://relayauth.test", aud: ORIGIN, sub: "u" }]
      .map((p) => Buffer.from(JSON.stringify(p)).toString("base64url")).join(".") + ".c2ln";
    for (const token of [jwt, "opaque-token", "sh_at", "SH_AT_upper", "relay_sh_at_x"]) {
      for (const path of ROUTES) {
        const r = await get(path, token);
        expect([token, path, r.status]).toEqual([token, path, 401]);
        expect((await code(r))?.code).toBe("invalid_token");
      }
    }
    expect(outbound).toEqual([]);
    expect(introspect.hits).toEqual([]);
    expect(jwks.hits).toEqual([]);
    expect(s3.hits).toEqual([]);
    expect(connects).toBe(0);
  });

  test("contrast: the default mode sends the same JWT-shaped bearer to the RelayAuth JWKS (what relaycontrol_only removes)", async () => {
    const get = await start(baseEnv({
      READ_API_AUTH_MODE: undefined,
      RELAYAUTH_JWKS_URL: `http://127.0.0.1:${jwks.port}/.well-known/jwks.json`,
      RELAYAUTH_ISSUER: "https://relayauth.test",
    }));
    const jwt = [{ alg: "RS256", kid: "contrast-kid", typ: "JWT" }, { iss: "https://relayauth.test", aud: ORIGIN }]
      .map((p) => Buffer.from(JSON.stringify(p)).toString("base64url")).join(".") + ".c2ln";
    const r = await get(ROUTES[1]!, jwt);
    expect(r.status).toBe(401);
    expect(jwks.hits.length).toBeGreaterThan(0);
    expect(outbound).toContain(`http://127.0.0.1:${jwks.port}/.well-known/jwks.json`);
    jwks.hits.length = 0;
  });
});

describe("startup and wiring rules", () => {
  test.each([
    [{ RELAYAUTH_JWKS_URL: "https://relayauth.test/.well-known/jwks.json" }, "refuses RELAYAUTH_JWKS_URL"],
    [{ RELAYAUTH_ISSUER: "https://relayauth.test" }, "refuses RELAYAUTH_ISSUER"],
    [{ READ_API_AUTH_MODE: "relaycontrol-only" }, "READ_API_AUTH_MODE must be"],
    [{ READ_API_AUTH_MODE: "RELAYCONTROL_ONLY" }, "READ_API_AUTH_MODE must be"],
    [{ RELAYHISTORY_ACCEPT_RELAYCONTROL_TOKENS: undefined }, "needs RELAYHISTORY_ACCEPT_RELAYCONTROL_TOKENS=true"],
    [{ RELAYCONTROL_INTROSPECT_URL: undefined }, "needs RELAYCONTROL_INTROSPECT_URL"],
    [{ RELAYCONTROL_INTROSPECT_SECRET: " " }, "needs RELAYCONTROL_INTROSPECT_SECRET"],
    [{ READ_API_ORIGIN: undefined }, "needs READ_API_ORIGIN"],
    [{ RELAYCONTROL_INTROSPECT_URL: "http://relaycontrol.example.com" }, "RELAYCONTROL_INTROSPECT_URL"],
    [{ LOCKER_ACCESS_KEY_ID: undefined }, "no Locker credentials"],
    [{ LOCKER_ACCESS_KEY_ID: undefined, LOCKER_SECRET_ACCESS_KEY: undefined, AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://169.254.169.254/latest/creds" }, "not a trusted credentials endpoint"],
    [{ LOCKER_ACCESS_KEY_ID: undefined, LOCKER_SECRET_ACCESS_KEY: undefined, AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://creds.example.com/v1" }, "not a trusted credentials endpoint"],
    [{ LOCKER_PROVIDER: "minio" }, "LOCKER_PROVIDER must be s3 or gcs"],
  ] as Array<[Record<string, string | undefined>, string]>)("%p refuses startup", async (over, message) => {
    const before = PglitePool.created;
    await expect(startReadApiService(baseEnv(over), { host: "127.0.0.1", port: 0 })).rejects.toThrow(message);
    // Auth settings refuse before the read pool is opened.
    if (!Object.keys(over).some((k) => k.startsWith("LOCKER_"))) expect(PglitePool.created).toBe(before);
    expect(podCreds.hits).toEqual([]);
  });

  test("an empty RELAYAUTH_* value is not a setting (relaycontrol_only still starts)", async () => {
    const get = await start(baseEnv({ RELAYAUTH_JWKS_URL: "", RELAYAUTH_ISSUER: "  " }));
    expect((await get("/healthz")).status).toBe(200);
  });

  test("LOCKER_BUCKET unset: the routes keep their 501 *_not_configured, exactly as before", async () => {
    const token = "sh_at_synthetic-nolocker";
    answers.set(token, (_b, res) => json(res, 200, active()));
    const get = await start(baseEnv({ LOCKER_BUCKET: undefined }));
    const reasons = [];
    for (const path of ROUTES) reasons.push((await code(await get(path, token)))?.reason);
    expect(reasons).toEqual(["timing_not_configured", "turns_not_configured", "turns_not_configured", "catalog_not_configured"]);
    expect(s3.hits).toEqual([]);
  });

  test.each([[undefined], [""], ["false"], ["TRUE"]])(
    "static key layout (PIPELINE_ORG_FROM_PREFIX=%p) refuses startup: the forged org_2 pointer to org_1's objects is never served",
    async (flag) => {
      // org_2's session_index row names org_1's manifest (beforeAll). With a static layout only the
      // shared base prefix would be checked, so the service must not start at all.
      const before = PglitePool.created;
      await expect(startReadApiService(baseEnv({ PIPELINE_ORG_FROM_PREFIX: flag }), { host: "127.0.0.1", port: 0 })).rejects.toThrow(
        "LOCKER_BUCKET needs PIPELINE_ORG_FROM_PREFIX=true",
      );
      expect(PglitePool.created).toBe(before + 1); // the pool opened for reader admission, then closed
      expect(s3.hits).toEqual([]);
      expect(introspect.hits).toEqual([]);
    },
  );

  /** EKS Pod Identity: no static keys, the agent's URI and token file only. */
  const podEnv = () => baseEnv({
    LOCKER_ACCESS_KEY_ID: undefined,
    LOCKER_SECRET_ACCESS_KEY: undefined,
    AWS_CONTAINER_CREDENTIALS_FULL_URI: `http://127.0.0.1:${podCreds.port}/v1/credentials`,
    AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: join(podTokenDir, "token"),
  });
  const accessKeys = () => objectAuth.map((a) => /Credential=([^/]+)\//u.exec(a)?.[1]);

  test("EKS Pod Identity (no static keys) starts and serves all four routes; credentials are fetched once and cached", async () => {
    podIssued = 0;
    podExpiresInMs = 6 * 60 * 60 * 1000;
    const token = "sh_at_synthetic-pod";
    answers.set(token, (_b, res) => json(res, 200, active()));
    const get = await start(podEnv());
    // Startup validates the source but fetches nothing.
    expect(podIssued).toBe(0);
    for (const path of ROUTES) {
      const r = await get(path, token);
      expect([path, r.status]).toEqual([path, 200]);
    }
    // One credentials fetch for the whole process, sent the token file's token (the stub refuses otherwise).
    expect(podCreds.hits).toEqual(["GET /v1/credentials"]);
    expect(accessKeys().length).toBeGreaterThan(0);
    for (const key of accessKeys()) expect(key).toBe("ASIAPOD1");
    const allowed = new Set([`http://127.0.0.1:${introspect.port}`, `http://127.0.0.1:${s3.port}`, `http://127.0.0.1:${podCreds.port}`]);
    for (const url of outbound) expect([url, allowed.has(new URL(url).origin)]).toEqual([url, true]);
  }, 60_000);

  test("EKS Pod Identity credentials near expiry are refreshed before the next object read", async () => {
    podIssued = 0;
    // Inside the 5-minute refresh window: every read must fetch fresh credentials.
    podExpiresInMs = 60_000;
    const token = "sh_at_synthetic-pod-refresh";
    answers.set(token, (_b, res) => json(res, 200, active()));
    const get = await start(podEnv());
    expect((await get(ROUTES[0]!, token)).status).toBe(200);
    const first = new Set(accessKeys());
    objectAuth.length = 0;
    expect((await get(ROUTES[3]!, token)).status).toBe(200);
    const second = new Set(accessKeys());
    expect(podIssued).toBeGreaterThanOrEqual(2);
    expect([...first].some((k) => second.has(k))).toBe(false); // the later read signed with the refreshed key
    podExpiresInMs = 6 * 60 * 60 * 1000;
  }, 60_000);

  test("GCS Locker: every object read and token fetch goes only to the configured loopback endpoints", async () => {
    const token = "sh_at_synthetic-gcs";
    answers.set(token, (_b, res) => json(res, 200, active({ org: "org_3", token_id: "tokid_gcs" })));
    const get = await start(baseEnv({
      LOCKER_PROVIDER: "gcs",
      LOCKER_ENDPOINT: `http://127.0.0.1:${s3.port}`,
      LOCKER_GCS_TOKEN_URI: `http://127.0.0.1:${gcsToken.port}/computeMetadata/v1/instance/service-accounts/default/token`,
      LOCKER_ACCESS_KEY_ID: undefined,
      LOCKER_SECRET_ACCESS_KEY: undefined,
      LOCKER_REGION: undefined,
    }));
    for (const path of ROUTES) {
      const r = await get(path, token);
      expect([path, r.status]).toEqual([path, 200]);
    }
    expect(s3.hits.some((h) => h.startsWith("GET /bucket/96bulls/org_3/"))).toBe(true);
    expect(gcsToken.hits.length).toBeGreaterThan(0);
    // Objects were fetched with the token the configured token URI issued.
    expect(objectAuth.length).toBeGreaterThan(0);
    for (const auth of objectAuth) expect(auth).toBe(`Bearer ${GCS_ACCESS_TOKEN}`);
    // Zero calls anywhere else: no storage.googleapis.com, no 169.254.169.254, no JWKS.
    const allowed = new Set([`http://127.0.0.1:${introspect.port}`, `http://127.0.0.1:${s3.port}`, `http://127.0.0.1:${gcsToken.port}`]);
    expect(outbound.length).toBeGreaterThan(0);
    for (const url of outbound) expect([url, allowed.has(new URL(url).origin)]).toEqual([url, true]);
  }, 60_000);

  test.each([
    [{ LOCKER_ENDPOINT: "https://storage.example.com" }, "GCS LOCKER_ENDPOINT must be the official HTTPS API or loopback emulator"],
    [{ LOCKER_GCS_TOKEN_URI: "http://metadata.example.com/token" }, "LOCKER_GCS_TOKEN_URI is not the GKE metadata server or loopback"],
    [{ LOCKER_ACCESS_KEY_ID: "synthetic" }, "GCS Locker uses Workload Identity"],
  ] as Array<[Record<string, string | undefined>, string]>)("GCS Locker with %p refuses startup", async (over, message) => {
    const env = baseEnv({ LOCKER_PROVIDER: "gcs", LOCKER_ENDPOINT: `http://127.0.0.1:${s3.port}`, LOCKER_ACCESS_KEY_ID: undefined, LOCKER_SECRET_ACCESS_KEY: undefined, ...over });
    await expect(startReadApiService(env, { host: "127.0.0.1", port: 0 })).rejects.toThrow(message);
    expect(s3.hits).toEqual([]);
  });

  test("the hosted Lambda assembly never wires canonical S3, even with LOCKER_* present", async () => {
    const env = baseEnv({ READ_API_AUTH_MODE: undefined, RELAYHISTORY_ACCEPT_RELAYCONTROL_TOKENS: undefined, RELAYHISTORY_SELFHOST_READ_API: undefined });
    const { deps, close } = await readApiDepsFromSecret(env.RELAYHISTORY_READ_API_SECRET!, env, undefined, { entry: "lambda" });
    try {
      expect(deps.turns).toBeUndefined();
      expect(deps.timing).toBeUndefined();
      expect(deps.selfhost).toBeUndefined();
      // The same assembly as a full app: the route exists and authentication runs first.
      const app = (await readAppFromSecret(env.RELAYHISTORY_READ_API_SECRET!, env, undefined, { entry: "lambda" }));
      expect((await app.app.fetch(new Request(`https://read.internal${ROUTES[1]}`))).status).toBe(401);
      await app.close();
    } finally {
      await close();
    }
  });

  test("the hosted Lambda assembly ignores READ_API_CANONICAL_PIN_LAGGING_POINTER: nothing canonical is wired", async () => {
    const env = baseEnv({ READ_API_AUTH_MODE: undefined, RELAYHISTORY_ACCEPT_RELAYCONTROL_TOKENS: undefined, RELAYHISTORY_SELFHOST_READ_API: undefined, READ_API_CANONICAL_PIN_LAGGING_POINTER: "true", READ_API_EVENT_MESSAGE_IDS: "true" });
    const { deps, close } = await readApiDepsFromSecret(env.RELAYHISTORY_READ_API_SECRET!, env, undefined, { entry: "lambda" });
    try {
      for (const k of ["timing", "turns", "canonicalEvents", "eventMessageIds", "selfhost"] as const) expect([k, deps[k as keyof typeof deps]]).toEqual([k, undefined]);
      expect(s3.hits).toEqual([]);
    } finally {
      await close();
    }
    // The flag is read in exactly one place, the self-host service's canonical source, which the
    // Lambda entry never builds (lambda.ts: `entry === "service" ? await serviceCanonicalDeps(...)`).
    const readers = (await Array.fromAsync(new Bun.Glob("src/**/*.ts").scan({ cwd: root })))
      .filter((f) => !f.includes("/__tests__/") && read(f).replace(/^\s*(?:\*|\/\/).*$/gmu, "").includes("READ_API_CANONICAL_PIN_LAGGING_POINTER"));
    expect(readers).toEqual(["src/session-read-api/service-canonical.ts"]);
    expect(read("src/session-read-api/lambda.ts")).toContain('const canonical = entry === "service" ? await serviceCanonicalDeps(');
  });

  test("READ_API_CANONICAL_PIN_LAGGING_POINTER on the service: off a lagging pointer is 501 manifest_mismatch, on it serves the indexed generation", async () => {
    const token = "sh_at_synthetic-lag";
    answers.set(token, (_b, res) => json(res, 200, active({ org: "org_4", token_id: "tokid_lag" })));
    for (const flag of [undefined, "", "1", "TRUE"]) {
      const get = await start(baseEnv(flag === undefined ? {} : { READ_API_CANONICAL_PIN_LAGGING_POINTER: flag }));
      const r = await get(ROUTES[0]!, token);
      expect([flag, r.status]).toEqual([flag, 501]);
      expect(await code(r)).toMatchObject({ code: "unsupported_by_backend", reason: "timing_canonical_manifest_mismatch" });
      for (const s of running.splice(0)) await s.close();
    }
    const get = await start(baseEnv({ READ_API_CANONICAL_PIN_LAGGING_POINTER: "true" }));
    const timing = await get(ROUTES[0]!, token);
    expect(timing.status).toBe(200);
    // Revision 1's two events only: the third (chunk 1, revision 2) waits for the next reconcile.
    expect(((await timing.json()) as { coverage: { eventCount: number } }).coverage.eventCount).toBe(2);
    for (const path of ROUTES.slice(1)) expect([path, (await get(path, token)).status]).toEqual([path, 200]);
    // The same session's pointer at the manifest's revision (as after the next tick) serves all three.
    await supa.query(`UPDATE sessions.session_index SET revision = 2, content_sha256 = decode($1, 'hex') WHERE org_id = 'org_4' AND machine_id = 'srv_bb'`, [
      (JSON.parse(new TextDecoder().decode(objects.get(String(objectKey(manifestKey(locationFor("org_4"))))))) as ManifestV1).raw.content_sha256,
    ]);
    const healed = await get(ROUTES[0]!, token);
    expect([healed.status, healed.status === 200 ? null : await healed.text()]).toEqual([200, null]);
    expect(((await healed.json()) as { coverage: { eventCount: number } }).coverage.eventCount).toBe(3);
  });

  test("READ_API_SESSION_QUERY on the service: q over the real directory SQL; unset keeps 501 param_q", async () => {
    const token = "sh_at_synthetic-query";
    answers.set(token, (_b, res) => json(res, 200, active({ token_id: "tokid_query" })));
    // Two synthetic directory rows of org_1/ws_1 (no other test lists the directory).
    for (const [id, title, last] of [["sess_q1", "Quokka ledger migration", "2026-10-05T12:00:00Z"], ["sess_q2", "Unrelated cleanup", "2026-10-04T12:00:00Z"]] as const) {
      await supa.query(
        `INSERT INTO sessions.session_directory (org_id, workspace_id, harness, session_id, created_at, last_activity_at, title, agent_names, state, search_text)
         VALUES ('org_1', 'ws_1', 'codex', $1, $2::timestamptz, $2::timestamptz, $3::text, ARRAY['Ada'], 'active',
                 sessions.session_directory_search_text($3::text, NULL, 'Ada', NULL, NULL, NULL, NULL, NULL))`,
        [id, last, title],
      );
    }
    const list = (q: string) => `/v1/sessions?workspace=ws_1&q=${encodeURIComponent(q)}`;
    const activity = (q: string) => `/v1/sessions/activity?workspace=ws_1&since=2026-10-01T00:00:00Z&until=2026-10-07T00:00:00Z&q=${encodeURIComponent(q)}`;
    for (const flag of [undefined, ""]) {
      const off = await start(baseEnv(flag === undefined ? {} : { READ_API_SESSION_QUERY: flag }));
      for (const path of [list("quokka"), activity("quokka")]) {
        const r = await off(path, token);
        expect([path, r.status]).toEqual([path, 501]);
        expect(await code(r)).toMatchObject({ code: "unsupported_by_backend", reason: "param_q" });
      }
      for (const s of running.splice(0)) await s.close();
    }
    await expect(startReadApiService(baseEnv({ READ_API_SESSION_QUERY: "1" }), { host: "127.0.0.1", port: 0 })).rejects.toThrow("READ_API_SESSION_QUERY");

    const get = await start(baseEnv({ READ_API_SESSION_QUERY: "true" }));
    const hit = await get(list("quokka harness:codex @ada"), token);
    expect([hit.status, hit.status === 200 ? null : await hit.text()]).toEqual([200, null]);
    const page = (await hit.json()) as { sessions: Array<{ sessionId: string; title: string }>; nextCursor: string | null };
    expect(page.sessions.map((s) => [s.sessionId, s.title])).toEqual([["sess_q1", "Quokka ledger migration"]]);
    expect(page.nextCursor).toBeNull();
    const miss = await get(list("platypus"), token);
    expect(miss.status).toBe(200);
    expect(((await miss.json()) as { sessions: unknown[] }).sessions).toEqual([]);
    const negated = await get(list("-quokka is:active"), token);
    expect(((await negated.json()) as { sessions: Array<{ sessionId: string }> }).sessions.map((s) => s.sessionId)).toEqual(["sess_q2"]);
    const days = await get(activity("quokka"), token);
    expect(days.status).toBe(200);
    const d = (await days.json()) as { days: Array<{ date: string; total: number }> };
    expect(d.days.filter((x) => x.total > 0)).toEqual([expect.objectContaining({ date: "2026-10-05", total: 1 })]);
    expect((await code(await get(list("path:/repo"), token)))?.reason).toBe("q_filter_path");
    expect((await get(list("ab"), token)).status).toBe(400);
  });

  test("readApiVerifier relaycontrol_only never calls the RelayAuth verifier", async () => {
    const calls: string[] = [];
    const verify = (async (t: string) => {
      calls.push(t);
      throw new Error("must not be called");
    }) as never;
    const verifier = readApiVerifier({ origin: ORIGIN, mode: "relaycontrol_only", relaycontrol: { url: "http://127.0.0.1:1", secret: "s" } }, { verify });
    for (const token of ["eyJ.a.b", "anything"]) {
      const error = await verifier(token, { workspace: WS }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(AuthError);
      expect([(error as AuthError).status, (error as AuthError).code]).toEqual([401, "invalid_token"]);
    }
    expect(calls).toEqual([]);
    expect(() => readApiVerifier({ origin: ORIGIN, mode: "relaycontrol_only", jwksUrl: "https://x.test/jwks", relaycontrol: { url: "http://127.0.0.1:1", secret: "s" } })).toThrow();
    expect(() => readApiVerifier({ origin: ORIGIN, mode: "relaycontrol_only" })).toThrow();
  });
});

// ---------------------------------------------------------------------------
// Relayfacts read side through the self-host SERVICE (docs/relayfacts.md "Self-host read side").

describe("relayfacts through the self-host service (server.ts, real assembly)", () => {
  const FX_ORG = "fx-org-a", FX_OTHER_ORG = "fx-org-b";
  const FX_WS = "fx-ws-a", FX_WS_B = "fx-ws-b", FX_WS_EMPTY = "fx-ws-empty", FX_WS_OFF = "fx-ws-off";
  const TOPIC = "fx-topic";
  const fxEnv = (over: Record<string, string | undefined> = {}) =>
    baseEnv({ READ_API_DIRECTORY_WORKSPACES: [FX_WS, FX_WS_B, FX_WS_EMPTY].join(","), READ_API_RELAYFACTS_ENABLED: "true", ...over });
  const tokenFor = (workspace: string, org = FX_ORG) => {
    const token = `sh_at_fx-${org}-${workspace}`;
    answers.set(token, (_b, res) => json(res, 200, active({ org, workspace })));
    return token;
  };
  const topics = (ws: string) => `/v1/relayfacts?workspace=${ws}`;
  const page = (ws: string, topic = TOPIC) => `/v1/relayfacts/${topic}?workspace=${ws}`;
  const record = (title: string, statement: string) => ({
    topic: TOPIC, title, statement, status: "decided" as const,
    evidence: [{ source: "codex", session_id: "fx-session-1", turn_start: 0, turn_end: 1, claim: statement, ref: null }],
  });
  /** The writer the session-analysis runner uses, over PGlite AS service_role (the function's only grantee). */
  const sink = postgresDecisionRecordsSink({
    async query<R>(text: string, params?: unknown[]) {
      const unlock = await exclusive();
      try {
        await supa.exec("SET ROLE service_role");
        return (await supa.query(text, params)) as { rows: R[] };
      } finally {
        await supa.exec("RESET ROLE");
        unlock();
      }
    },
  });

  test("(a) flag unset or not exactly \"true\": both routes answer 501 relayfacts_disabled", async () => {
    const token = tokenFor(FX_WS);
    for (const flag of [undefined, "TRUE", "1", "true ", " true", "True", "yes", ""]) {
      const get = await start(fxEnv({ READ_API_RELAYFACTS_ENABLED: flag }));
      for (const path of [topics(FX_WS), page(FX_WS)]) {
        const r = await get(path, token);
        expect([flag, path, r.status]).toEqual([flag, path, 501]);
        expect(await r.text()).toBe('{"error":"relayfacts_disabled"}');
      }
      for (const s of running.splice(0)) await s.close();
    }
  });

  test("(b) flag on, migrated, workspace enabled, no rows: 200 with an empty list", async () => {
    const get = await start(fxEnv());
    const token = tokenFor(FX_WS_EMPTY);
    const r = await get(topics(FX_WS_EMPTY), token);
    expect(r.status).toBe(200);
    expect(await r.json()).toEqual({ topics: [] });
    const one = await get(page(FX_WS_EMPTY), token);
    expect(one.status).toBe(200);
    const body = (await one.json()) as { topic: string; records: number; nextCursor: string | null; markdown: string };
    expect([body.topic, body.records, body.nextCursor]).toEqual([TOPIC, 0, null]);
    expect(body.markdown).toContain("No decisions recorded.");
  });

  test("(c) rows written by the real writer are read back, scoped to the caller's workspace and org", async () => {
    expect(await sink({ orgId: FX_ORG, workspaceId: FX_WS }, [record("Use keyset paging.", "Pages use a created_at, id keyset.")]))
      .toEqual({ inserted: 1, merged: 0, evidence_added: 1 });
    expect(await sink({ orgId: FX_ORG, workspaceId: FX_WS_B }, [record("Workspace B only.", "Only workspace B sees this.")]))
      .toEqual({ inserted: 1, merged: 0, evidence_added: 1 });
    // Same workspace id under another org: the org binding must keep it out too.
    expect(await sink({ orgId: FX_OTHER_ORG, workspaceId: FX_WS }, [record("Other org only.", "Only the other org sees this.")]))
      .toEqual({ inserted: 1, merged: 0, evidence_added: 1 });
    const get = await start(fxEnv());
    const token = tokenFor(FX_WS);

    const list = await get(topics(FX_WS), token);
    expect(list.status).toBe(200);
    const l = (await list.json()) as { topics: Array<{ topic: string; records: number; decided: number }> };
    expect(l.topics.map(({ topic, records, decided }) => ({ topic, records, decided }))).toEqual([{ topic: TOPIC, records: 1, decided: 1 }]);

    const one = await get(page(FX_WS), token);
    expect(one.status).toBe(200);
    const body = (await one.json()) as { topic: string; records: number; markdown: string };
    expect([body.topic, body.records]).toEqual([TOPIC, 1]);
    expect(body.markdown).toContain("## Use keyset paging.");
    expect(body.markdown).toContain("- session:fx-session-1 refs 0-1: Pages use a created\\_at, id keyset.");
    expect(body.markdown).not.toContain("Workspace B only");
    expect(body.markdown).not.toContain("Other org only");

    // The second workspace reads only its own row; the other org only its own.
    const b = await get(page(FX_WS_B), tokenFor(FX_WS_B));
    const bm = ((await b.json()) as { markdown: string }).markdown;
    expect([b.status, bm.includes("Workspace B only."), bm.includes("Use keyset paging")]).toEqual([200, true, false]);
    const o = await get(page(FX_WS), tokenFor(FX_WS, FX_OTHER_ORG));
    const om = ((await o.json()) as { markdown: string }).markdown;
    expect([o.status, om.includes("Other org only."), om.includes("Use keyset paging")]).toEqual([200, true, false]);
    // A's token naming B's workspace is refused at introspection (as for the session reads), before any read.
    expect((await get(topics(FX_WS_B), token)).status).toBe(401);
    expect((await get(page(FX_WS_B), token)).status).toBe(401);
  });

  test("(d) EXECUTE revoked from the read role: 503 backend_unavailable", async () => {
    const fns = "sessions.relayfacts_topics_v1(text,text), sessions.relayfacts_list_v1(text,text,text,timestamptz,uuid,integer)";
    const get = await start(fxEnv());
    const token = tokenFor(FX_WS);
    await supa.exec(`REVOKE EXECUTE ON FUNCTION ${fns} FROM bulls96_read_api`);
    try {
      for (const path of [topics(FX_WS), page(FX_WS)]) {
        const r = await get(path, token);
        expect([path, r.status]).toEqual([path, 503]);
        expect((await code(r))?.code).toBe("backend_unavailable");
      }
    } finally {
      await supa.exec(`GRANT EXECUTE ON FUNCTION ${fns} TO bulls96_read_api`);
    }
    expect((await get(topics(FX_WS), token)).status).toBe(200);
  });

  test("(e) workspace not in READ_API_DIRECTORY_WORKSPACES: 501 relayfacts_workspace_not_enabled", async () => {
    const get = await start(fxEnv());
    const token = tokenFor(FX_WS_OFF);
    for (const path of [topics(FX_WS_OFF), page(FX_WS_OFF)]) {
      const r = await get(path, token);
      expect([path, r.status]).toEqual([path, 501]);
      expect(await code(r)).toMatchObject({ code: "unsupported_by_backend", reason: "relayfacts_workspace_not_enabled" });
    }
  });
});


describe("self-host Bob summary fallback, packaged HTTP assembly + native Blob adapter", () => {
  const BOB_SESSION = "bob_fixture";
  const BOB_HASH = "e".repeat(64);
  // Synthetic test key only. The mounted-file test uses this temporary fixture,
  // never operator key material; afterAll removes the entire fixture directory.
  const SUMMARY_KEYS = `fixture:${"a".repeat(64)}`;
  const bobLocation = () => ({ ...locationFor(ORG), sessionId: BOB_SESSION });
  const bobEnv = (over: Record<string, string | undefined> = {}) => baseEnv({
    LOCKER_PROVIDER: "azure", LOCKER_AZURE_ACCOUNT: "summaryfixture",
    LOCKER_AZURE_ACCOUNT_KEY: Buffer.alloc(32).toString("base64"),
    LOCKER_ENDPOINT: `http://127.0.0.1:${azure.port}`,
    LOCKER_ACCESS_KEY_ID: undefined, LOCKER_SECRET_ACCESS_KEY: undefined,
    READ_API_SUMMARY_FALLBACK_ENABLED: "true", SUMMARY_MASTER_KEYS: SUMMARY_KEYS, ...over,
  });
  const path = (kind = "short") => `/v1/sessions/${BOB_SESSION}/summary?workspace=${WS}&source=${SOURCE}&kind=${kind}`;
  /** The Azure pointer, written like the indexer writes it: the qualified RPC with the configured Locker's namespace
   *  (`stamp` "configured"), or a legacy unstamped row (null) / another account's stamp for the negatives. */
  async function seed(stamp: "configured" | null | string = "configured") {
    // Test-only cleanup: a stamped pointer is retained outside an erase run (174327's trigger), so the fixture
    // reset disables that trigger around its own DELETE (superuser, isolated PGlite).
    await supa.exec("ALTER TABLE sessions.session_index DISABLE TRIGGER session_index_namespace_changed");
    await supa.query("DELETE FROM sessions.session_index WHERE session_id=$1", [BOB_SESSION]);
    await supa.exec("ALTER TABLE sessions.session_index ENABLE TRIGGER session_index_namespace_changed");
    const row = { org_id: ORG, workspace_id: WS, harness: SOURCE, session_id: BOB_SESSION, machine_id: "srv_bb", user_id: "user_1",
      created_at: new Date(AT).toISOString(), last_activity_at: new Date(AT).toISOString(), storage_provider: "azure", bucket: "bucket",
      manifest_key: String(manifestKey(bobLocation())), content_sha256: `\\x${BOB_HASH}`, raw_format: "ndjson", trace_id: TRACE, revision: 1 };
    if (stamp === null) await supa.query("SELECT * FROM sessions.upsert_session_index($1::jsonb)", [JSON.stringify([row])]);
    else await supa.query("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)",
      [JSON.stringify([row]), stamp === "configured" ? lockerStorageNamespace(bobEnv())!.storageNamespaceSha256 : stamp]);
    const env = bobEnv();
    const raw = buildLockerStore(env);
    const keyring = await keyringFromEnv(env);
    for (const kind of ["short", "long"] as const) {
      const key = String(summaryObjectKey(bobLocation(), kind));
      const written = await writeSummaryObject({ store: raw.store, keyring, ids: { orgId: ORG, workspaceId: WS }, key,
        current: { revision: 1, manifestSha256: "f".repeat(64) },
        record: { v: 1, kind, revision: 1, status: "ready", summary: `Azure Bob ${kind} fixture`, model: "extractive/v1",
          source_content_sha256: BOB_HASH, built_at: new Date(AT).toISOString(), trace_id: TRACE } });
      expect(written.outcome).toBe("written");
      expect(blobObjects.get(key)?.body).not.toContain(`Azure Bob ${kind} fixture`);
    }
    answers.set("sh_at_bob-fixture", (_body, res) => json(res, 200, active()));
  }
  test("exact flag on, no native brief: actual encrypted Bob artifacts through packaged HTTP and mounted key file", async () => {
    await seed();
    const file = join(podTokenDir, "synthetic-summary-master");
    await writeFile(file, SUMMARY_KEYS, { mode: 0o600 });
    const get = await start(bobEnv({ SUMMARY_MASTER_KEYS: undefined, SUMMARY_MASTER_KEYS_FILE: file }));
    for (const kind of ["short", "long"]) {
      const response = await get(path(kind), "sh_at_bob-fixture");
      expect(response.status).toBe(200);
      expect(await response.json()).toEqual({
        summary: { status: "ready", kind, summary: `Azure Bob ${kind} fixture`, model: "extractive/v1", builtAt: new Date(AT).toISOString(), state: null },
        provenance: { source: "session_summary", kind, generatedAt: new Date(AT).toISOString(), revision: 1, truncated: false },
      });
    }
    expect(azure.hits.filter(h => h.startsWith("GET "))).toHaveLength(2);
    expect(s3.hits).toEqual([]);
  }, 60_000);
  test("default and nonexact flags preserve the native-only response without Blob reads", async () => {
    await seed();
    for (const flag of [undefined, "", "false", "1", "TRUE", " true", "true "]) {
      const get = await start(bobEnv({ READ_API_SUMMARY_FALLBACK_ENABLED: flag, SUMMARY_MASTER_KEYS: "malformed-fixture" }));
      const response = await get(path(), "sh_at_bob-fixture");
      expect(response.status).toBe(200);
      expect(await response.json()).toEqual({ summary: { status: "empty", kind: "short", state: null } });
      expect((await get(path("long"), "sh_at_bob-fixture")).status).toBe(501);
      expect(azure.hits).toEqual([]);
    }
  }, 60_000);
  test("a current native brief wins short without Blob IO; long still reads Bob", async () => {
    await seed();
    await supa.query(`INSERT INTO sessions.session_briefs
      (org_id,workspace_id,harness,session_id,status,revision,source_revisions,title,description,
       brief_revision,brief_source_revisions,brief_fingerprint,scrub_ruleset,scrub_version,prompt_version,
       engine_version,model,generated_at,state)
      VALUES ($1,$2,$3,$4,'ready',1,'{"srv_bb":1}','Native title','Native brief fixture',
        1,'{"srv_bb":1}',$5,'relayhistory-scrub',1,'fixture','fixture-v1','fixture-model',$6,'completed')`,
      [ORG,WS,SOURCE,BOB_SESSION,"b".repeat(64),new Date(AT).toISOString()]);
    const get = await start(bobEnv());
    const response = await get(path(), "sh_at_bob-fixture");
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ summary: { status: "ready", summary: "Native brief fixture" }, provenance: { source: "session_brief" } });
    expect(azure.hits).toEqual([]);
    const long = await get(path("long"), "sh_at_bob-fixture");
    expect(await long.json()).toMatchObject({ summary: { status: "ready", summary: "Azure Bob long fixture" }, provenance: { source: "session_summary" } });
    expect(azure.hits.filter(h => h.startsWith("GET "))).toHaveLength(1);
  }, 60_000);
  test("another org/workspace and tombstoned pointers never reach the encrypted artifact", async () => {
    await seed();
    answers.set("sh_at_bob-other-org", (_body, res) => json(res, 200, active({ org: "org_bob_other", token_id: "bob_other" })));
    const get = await start(bobEnv());
    const foreign = await get(path(), "sh_at_bob-other-org");
    expect(foreign.status).toBe(200);expect(await foreign.text()).not.toContain("Azure Bob");
    expect((await get(path().replace(`workspace=${WS}`, "workspace=ws_2"), "sh_at_bob-fixture")).status).toBe(401);
    await supa.query("UPDATE sessions.session_index SET deleted_at=now() WHERE session_id=$1", [BOB_SESSION]);
    const erased = await get(path(), "sh_at_bob-fixture");
    expect(erased.status).toBe(200);expect(await erased.text()).not.toContain("Azure Bob");
    expect(azure.hits).toEqual([]);
  }, 60_000);
  test("Azure namespace gate: a legacy NULL or another account's stamp never reaches the encrypted artifact (503, zero Blob requests)", async () => {
    for (const stamp of [null, "0".repeat(64)]) {
      await seed(stamp);
      for (const stub of [s3, azure]) stub.hits.length = 0;
      const get = await start(bobEnv());
      for (const kind of ["short", "long"]) {
        const response = await get(path(kind), "sh_at_bob-fixture");
        expect(response.status).toBe(503);
        expect(await response.text()).not.toContain("Azure Bob");
      }
      expect(azure.hits).toEqual([]);
    }
  }, 60_000);
  test("enabled fallback refuses missing/malformed key custody at startup without echoing it", async () => {
    for (const over of [{ SUMMARY_MASTER_KEYS: undefined }, { SUMMARY_MASTER_KEYS: "private-fixture-not-a-key" },
      { SUMMARY_MASTER_KEYS_FILE: "/nonexistent/private-fixture-file" }]) {
      const error = await startReadApiService(bobEnv(over), { host: "127.0.0.1", port: 0 }).then(s => { running.push(s); return null; }, (e: Error) => e);
      expect(error?.message).toContain("valid SUMMARY_MASTER_KEYS or SUMMARY_MASTER_KEYS_FILE");
      expect(error?.message).not.toContain("private-fixture");
    }
  }, 60_000);
  test("the packaged operator fence refuses a live pointer before any summary Blob read", async () => {
    await seed();
    await supa.query("INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES($1,$2,$3,$4)", [ORG,WS,SOURCE,BOB_SESSION]);
    // Fences are intentionally append-only. Closing this isolated PGlite in
    // afterAll disposes the fixture; do not bypass its DELETE refusal to tidy it.
    const get = await start(bobEnv({ SESSION_ERASE_FENCE_ENFORCED: "1" }));
    const response = await get(path(), "sh_at_bob-fixture");
    expect(response.status).toBe(404);expect(await response.text()).not.toContain("Azure Bob");
    expect(azure.hits).toEqual([]);
  }, 60_000);
});
