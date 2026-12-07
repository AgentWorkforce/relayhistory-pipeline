import { afterAll, beforeAll, beforeEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { zstdCompressSync } from "node:zlib";
import type { PGlite } from "@electric-sql/pglite";
import {
  computeContentSha256, manifestKey as rawManifestKey, publicationManifestKey, rawChunkKey, uploadGenerationPrefix, type ChunkEntry, type ManifestV1,
} from "../../../packages/object-store/src/index.ts";
import { handle, type Env } from "../../../packages/session-read-worker/src/index.ts";
import { database, read } from "../../session-brief/__tests__/harness.ts";
import vector from "../../session-ingest/__tests__/fixtures/relayhistory-turn-batch.json";
import { admittedIdentity, nextManifest } from "../../session-ingest/writer.ts";
import { TENANT_SETTINGS_SQL, type TenantRunner } from "../liveness.ts";
import { canonicalTurnsProofGeneration } from "../canonical.ts";
import { sqlTurnsNeonFree, TURNS_NEON_FREE_PROOF_SQL } from "../session-turns-source.ts";
import { legacyMachineId } from "../../shared/legacy-export-machine.ts";
import { SESSION_POINTERS_SQL, sqlCanonicalPointer } from "../session-timing-source.ts";

const { payload, ...record } = vector.batch.records[0]!;
const ORG = payload.org_id;
const WS = payload.workspace_id;
const SESSION = payload.session_id;
const USER = payload.session_owner;
const SOURCE = payload.source;
const AT = "2026-11-07T10:00:00.000Z";
const TRACE = "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18";
const ORIGIN = "https://read-proof.example.test";
const ISSUER = "https://relay-auth.example.test";
const JWKS = ISSUER + "/jwks";
const GENERATION = "00000000-0000-4000-8000-000000000001";
const loc = { prefix: uploadGenerationPrefix(`96bulls/${ORG}`, GENERATION), workspaceId: WS, machineId: "srv_fixture",
  harness: SOURCE, sessionId: SESSION, startDate: AT.slice(0, 10) };
const manifestKey = String(publicationManifestKey(loc, "00000000-0000-4000-8000-000000000002"));
const env = {
  READ_API_ORIGIN: ORIGIN, READ_API_DIRECTORY_WORKSPACES: WS, READ_API_COMPLETE_SINCE: "epoch",
  RELAYAUTH_JWKS_URL: JWKS, RELAYAUTH_ISSUER: ISSUER,
  CLICKHOUSE_URL: "https://ch.example.test", CLICKHOUSE_USER: "reader", CLICKHOUSE_PASSWORD: "fixture", CLICKHOUSE_DATABASE: "test",
  PIPELINE_RAW_S3_BUCKET: "bucket", PIPELINE_RAW_S3_ENDPOINT: "https://s3.example.test", PIPELINE_RAW_S3_REGION: "us-east-1",
  PIPELINE_RAW_S3_ACCESS_KEY_ID: "test", PIPELINE_RAW_S3_SECRET_ACCESS_KEY: "fixture",
  PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
} as Env;

const hash = (bytes: Uint8Array, algorithm = "sha256") => createHash(algorithm).update(bytes).digest("hex");
const roleSql = (file: string) => read(`supabase/bootstrap/${file}.sql`).split("\n").filter((l) => !l.startsWith("\\")).join("\n");
const proofCall = "SELECT sessions.session_neon_free_for($1,$2) AS free";
const migration = "20261207050751_hosted_turns_neon_free";
let db: PGlite;
let token: string;
let objects: Map<string, Buffer>;
let beforeProof: (() => Promise<void>) | undefined;
const netFetch = globalThis.fetch;

beforeAll(async () => {
  db = await database({ hoop: false });
  await db.exec(roleSql("session_read_api_role"));
  const algo = { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" };
  const key = await crypto.subtle.generateKey(algo, true, ["sign", "verify"]) as CryptoKeyPair;
  const jwk = { ...await crypto.subtle.exportKey("jwk", key.publicKey), alg: "RS256", kid: "fixture", use: "sig" };
  globalThis.fetch = (async (url: RequestInfo | URL) => {
    if (String(url) !== JWKS) throw new Error("unexpected external fetch");
    return Response.json({ keys: [jwk] });
  }) as typeof fetch;
  const enc = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const now = Math.floor(Date.now() / 1000);
  const header = enc({ alg: "RS256", typ: "JWT", kid: jwk.kid });
  const claims = enc({ iss: ISSUER, aud: [ORIGIN], sub: "agent_relayhistory_assertion", iat: now, exp: now + 60,
    org: ORG, wks: WS, sponsorId: USER, scopes: ["rth:read"], meta: { tokenClass: "relayhistory_assertion" } });
  const signed = `${header}.${claims}`;
  const sig = await crypto.subtle.sign(algo.name, key.privateKey, new TextEncoder().encode(signed));
  token = `${signed}.${Buffer.from(sig).toString("base64url")}`;
}, 15000);

afterAll(async () => {
  globalThis.fetch = netFetch;
  await db?.close();
});
beforeEach(async () => {
  await db.exec(`TRUNCATE sessions.session_index, sessions.session_neon_census, sessions.session_neon_census_seal,
    sessions.ingest_frozen_source_completeness, sessions.ingest_fence_owners,
    sessions.ingest_publication_heads, sessions.ingest_publication_generations CASCADE`);
  beforeProof = undefined;
  objects = new Map();
});

const s3: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = new URL(input instanceof Request ? input.url : input.toString());
  if (url.origin !== env.PIPELINE_RAW_S3_ENDPOINT) throw new Error("unexpected upstream");
  const bytes = objects.get(decodeURIComponent(url.pathname.replace(/^\/bucket\//, "")));
  if (!bytes) return new Response(null, { status: 404 });
  const headers = { etag: `"${hash(bytes, "md5")}"`, "content-length": String(bytes.length), "last-modified": new Date(AT).toUTCString() };
  return new Response(init?.method === "HEAD" ? null : new Uint8Array(bytes), { headers });
}) as typeof fetch;

async function get(route = "turns", query = "", stalledProof?: {
  query(): Promise<never>;
  end(): void;
  waitUntil(pending: Promise<unknown>): void;
}) {
  let pointerReads = 0;
  let closed = false;
  return handle(
    new Request(`${ORIGIN}/v1/sessions/${SESSION}/${route}?workspace=${WS}${query}`, { headers: { authorization: `Bearer ${token}` } }),
    env,
    { waitUntil: (pending: Promise<unknown>) => stalledProof?.waitUntil(pending), passThroughOnException: () => {} } as never,
    {
      fetcher: s3,
      connect: async () => ({
        async query(sql: string, params?: unknown[]) {
          if (closed) throw new Error("fixture connection closed");
          if (sql === "BEGIN READ ONLY") {
            await db.exec("BEGIN READ ONLY; SET LOCAL ROLE bulls96_read_api");
            return { rows: [] };
          }
          if (sql === TURNS_NEON_FREE_PROOF_SQL && stalledProof) return stalledProof.query();
          const result = await db.query(sql, params);
          if (sql === SESSION_POINTERS_SQL) pointerReads++;
          if (sql === "COMMIT" && pointerReads === 2 && beforeProof) {
            const move = beforeProof;
            beforeProof = undefined;
            await move();
          }
          return result;
        },
        async end() {
          closed = true;
          if (stalledProof) {
            await db.exec("ROLLBACK");
            stalledProof.end();
          }
        },
      }) as never,
    },
  );
}

async function seal({ census = true, match = false } = {}) {
  await db.exec(`INSERT INTO sessions.ingest_frozen_source_completeness
    (source_identity_sha256, control_epoch, privacy_baseline_sha256, org_count, record_rows, manifest_sha256, neon_snapshot, sealed_at)
    VALUES (repeat('a',64),repeat('b',64),repeat('c',64),1,0,repeat('d',64),'{}',now() - interval '1 hour')`);
  if (match) {
    await db.query("INSERT INTO sessions.session_neon_census (org_id,workspace_id,session_id) VALUES ($1,'older-workspace',$2)", [ORG, SESSION]);
  }
  if (census) {
    await db.query("INSERT INTO sessions.session_neon_census_seal (census_rows,census_sha256,neon_snapshot) VALUES ($1,repeat('e',64),'{}')", [Number(match)]);
  }
}

/** The live stream record and canonical writer's manifest inside a managed publication. */
async function publish(provenance: "live" | "missing" | "neon" | "covered" = "live") {
  let rows: Record<string, unknown>[] = [{ ...record, revision: String(record.revision), received_at: AT, payload }];
  const legacy = provenance === "covered";
  const location = legacy ? { ...loc, prefix: `96bulls/${ORG}`, machineId: legacyMachineId(WS, USER) } : loc;
  const key = legacy ? String(rawManifestKey(location)) : manifestKey;
  if (legacy) {
    const receipt = { revision: "1", operation: "upsert", received_at: AT };
    rows = [{
      ...receipt, kind: "legacy_scope", origin_id: "legacy:scope", record_id: "legacy:scope:coverage",
      payload: { version: 1, org_id: ORG, workspace_id: WS, source: SOURCE, session_id: SESSION,
        tables: ["conversation_turns", "session_links", "session_outcomes"] },
    }, {
      ...receipt, kind: "legacy_conversation_turn", origin_id: "legacy:conversation_turns",
      record_id: `legacy:conversation_turns:${payload.id}`, payload: { ...payload, metadata: JSON.parse(payload.metadata_json) },
    }];
  }
  const raw = Buffer.from(rows.map((row) => JSON.stringify(row)).join("\n") + "\n");
  const stored = zstdCompressSync(raw);
  const sha = hash(raw);
  const chunk: ChunkEntry = { seq: 0, epoch: 0, start_offset: 0, bytes: raw.length, stored_bytes: stored.length,
    sha256: sha, sha256_8: sha.slice(0, 8), stored_sha256: hash(stored), stored_raw_bytes: raw.length, raw_sha256: sha,
    compression: "zstd", records: rows.length };
  const manifest = nextManifest({ prev: null, batches: [["d".repeat(64), 0]], location, startedAt: AT, traceId: TRACE, entry: chunk,
    now: AT, scrubVersion: 1, chunks: [chunk], contentSha256: await computeContentSha256([chunk]), identity: admittedIdentity(null, USER, SESSION),
    sessionFields: { workspace_id: WS, machine_id: location.machineId, harness: SOURCE, session_id: SESSION, started_at: AT },
  });
  manifest.writer.plugin_version = "96bulls-background-publisher/1";
  manifest.extensions = { ...manifest.extensions, "96bulls.upload_publication": { v: 1, generation: 1 } };
  if (provenance === "missing") delete manifest.extensions.relayhistory_live;
  if (provenance === "neon" || legacy) {
    manifest.raw.owner = "migration:fixture";
    manifest.raw.epochs[0]!.opened_by = "migration:fixture";
    manifest.extensions["client.relayhistory_export"] = {
      version: 1, source: "neon.delivery_records", grant_id: "fixture", plan_digest: "e".repeat(64), source_user_id: USER,
    };
  }
  const bytes = Buffer.from(JSON.stringify(manifest));
  objects.set(String(rawChunkKey(location, 0, 0, sha, "ndjson")), stored);
  objects.set(key, bytes);
  if (!legacy) {
    const tenant = [ORG, WS, USER, record.origin_id, SOURCE, SESSION];
    await db.query("INSERT INTO sessions.ingest_fence_owners (org_id,workspace_id,user_id) VALUES ($1,$2,$3)", tenant.slice(0, 3));
    await db.query(
      `INSERT INTO sessions.ingest_publication_heads
         (org_id,workspace_id,user_id,origin_id,source,session_id,physical_workspace,physical_source,physical_session,
          machine_id,generation,fence_epoch,reset_epoch,pointer_revision,current_key,current_raw_sha256,state)
       VALUES ($1,$2,$3,$4,$5,$6,$2,$5,$6,$7,$8,0,0,1,$9,$10,'live')`,
      [...tenant, loc.machineId, GENERATION, manifestKey, manifest.raw.content_sha256],
    );
    await db.query(
      `INSERT INTO sessions.ingest_publication_generations
         (org_id,workspace_id,user_id,origin_id,source,session_id,generation,prefix,fence_epoch,reset_epoch,state,target_bucket,target_region,key_root)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,0,0,'live','bucket','us-east-1','96bulls')`,
      [...tenant, GENERATION, loc.prefix],
    );
  }
  const inserted = await db.query(
    `INSERT INTO sessions.session_index
       (org_id, workspace_id, harness, session_id, machine_id, user_id, created_at, last_activity_at,
        storage_provider, bucket, manifest_key, manifest_etag, content_sha256, raw_format, trace_id, revision)
     VALUES ($1,$2,$3,$4,$5,$6,now(),now(),'s3','bucket',$7,$8,decode($9,'hex'),'ndjson',$10,1) RETURNING session_id`,
    [ORG, WS, SOURCE, SESSION, location.machineId, USER, key, hash(bytes, "md5"), manifest.raw.content_sha256, TRACE],
  );
  expect(inserted.rows).toEqual([{ session_id: SESSION }]);
  return manifest;
}

async function expectUnknown(response: Response, reason = "turns_unknown") {
  expect(response.status).toBe(501);
  expect(await response.json()).toMatchObject({ error: { reason } });
}

test("first managed S3 turn is immediately readable through the authenticated, source-free hosted GET", async () => {
  await seal();
  await expectUnknown(await get(), "turns_no_pointers");
  await publish();
  const response = await get();
  expect(response.status).toBe(200);
  expect(response.headers.get("x-relayhistory-workspace-id")).toBe(WS);
  expect(await response.json()).toMatchObject({ sessionId: SESSION, turns: [{ id: payload.id, content: payload.content }] });
  const metadata = await get("metadata", `&source=${SOURCE}`);
  expect(metadata.status).toBe(200);
  expect(await metadata.json()).toMatchObject({ sessionOwner: USER, nativeCli: SOURCE });
});

test("an unsealed census and a census match in an older workspace each refuse a live-only read", async () => {
  await seal({ census: false, match: true });
  await publish();
  await expectUnknown(await get());
  await db.exec("INSERT INTO sessions.session_neon_census_seal (census_rows,census_sha256,neon_snapshot) VALUES (1,repeat('e',64),'{}')");
  await expectUnknown(await get());
});

for (const provenance of ["missing", "neon"] as const) {
  test(`${provenance} object provenance refuses even with both database seals`, async () => {
    await seal();
    await publish(provenance);
    await expectUnknown(await get());
  });
}

test("a manifest that moved at the same key is never used as proof of its indexed version", async () => {
  await seal();
  const manifest = await publish();
  const changed: ManifestV1 = { ...manifest, updated_at: "2026-11-07T11:00:00.000Z" };
  objects.set(manifestKey, Buffer.from(JSON.stringify(changed)));
  await expectUnknown(await get());
});

test("a pointer moved between the S3 snapshot and the census check refuses the old snapshot", async () => {
  await seal();
  await publish();
  beforeProof = async () => { await db.exec("UPDATE sessions.session_index SET manifest_etag = 'moved'"); };
  await expectUnknown(await get());
  expect(beforeProof).toBeUndefined();
});

test("the hosted Worker closes its connection when the proof outlives the turns deadline", async () => {
  await seal();
  await publish();
  const stalled = Promise.withResolvers<never>();
  const closed: Promise<unknown>[] = [];
  let timeoutMs = 0;
  let ended = false;
  const response = await get("turns", "", {
    async query() {
      const { rows } = await db.query<{ setting: string }>(
        "SELECT setting FROM pg_catalog.pg_settings WHERE name='statement_timeout'",
      );
      timeoutMs = Number(rows[0]?.setting);
      return stalled.promise;
    },
    end() {
      ended = true;
      stalled.reject(new Error("fixture connection ended during the proof"));
    },
    waitUntil(pending) { closed.push(pending); },
  });
  await expectUnknown(response, "turns_canonical_deadline");
  expect(timeoutMs).toBeGreaterThan(0);
  expect(timeoutMs).toBeLessThan(3000);
  expect(closed).toHaveLength(1);
  await Promise.all(closed);
  expect(ended).toBe(true);
  const { rows } = await db.query("SELECT current_setting('transaction_read_only') AS read_only, current_user AS login");
  expect(rows).toEqual([{ read_only: "off", login: "postgres" }]);
}, 10000);

test("the SQL proof uses the remaining budget and distinguishes adjacent bigint revisions", async () => {
  await seal();
  await publish();
  const exact = "9007199254740993";
  await db.query("UPDATE sessions.ingest_publication_heads SET pointer_revision=$1::bigint", [exact]);
  await db.query("UPDATE sessions.session_index SET revision=$1::bigint", [exact]);
  const pointerRow = (await db.query<Record<string, unknown>>(
    "SELECT *, revision::text AS revision FROM sessions.session_index",
  )).rows[0]!;
  expect(pointerRow.revision).toBe(exact);
  const observed = sqlCanonicalPointer(pointerRow);
  let timeoutMs = 0;
  let configuredTimeout = 0;
  const runner: TenantRunner = async (orgId, workspaceId, work) => {
    await db.exec("BEGIN READ ONLY; SET LOCAL ROLE bulls96_read_api");
    try {
      await db.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]);
      await db.query("SELECT set_config('statement_timeout', $1, true)", [String(configuredTimeout)]);
      return await work({
        async query<R>(sql: string, params?: unknown[]) {
          if (sql === TURNS_NEON_FREE_PROOF_SQL) {
            const { rows } = await db.query<{ setting: string }>(
              "SELECT setting FROM pg_catalog.pg_settings WHERE name='statement_timeout'",
            );
            timeoutMs = Number(rows[0]?.setting);
          }
          return db.query<R>(sql, params);
        },
      });
    } finally {
      await db.exec("ROLLBACK");
    }
  };
  const proof = sqlTurnsNeonFree(runner);
  const scope = { orgId: ORG, workspaceId: WS, sessionId: SESSION };
  const identity = { ...scope, source: SOURCE };
  for (const revision of [exact, "9007199254740992"]) {
    configuredTimeout = revision === exact ? 0 : 75;
    const generation = canonicalTurnsProofGeneration([{ ...observed, revision }], identity)!;
    const budget = { signal: new AbortController().signal, deadline: performance.now() + 500 };
    expect(await proof(scope, SOURCE, [{ source: SOURCE, generation }], budget)).toBe(revision === exact);
    expect(timeoutMs).toBeGreaterThan(0);
    expect(timeoutMs).toBeLessThan(500);
    if (configuredTimeout) expect(timeoutMs).toBe(configuredTimeout);
  }
});

test("existing legacy coverage still works without the census or indexed manifest ETag", async () => {
  await publish("covered");
  await db.exec("UPDATE sessions.session_index SET manifest_etag = NULL");
  const response = await get();
  expect(response.status).toBe(200);
  expect(await response.json()).toMatchObject({ sessionId: SESSION, turns: [{ id: payload.id }] });
});

test("proof RPC pins org and workspace and is read-role only", async () => {
  await seal();
  await publish();
  for (const check of [
    { role: "bulls96_read_api", org: ORG, ws: WS, arg: WS, free: true },
    { role: "bulls96_read_api", org: "other-org", ws: WS, arg: WS, free: false },
    { role: "bulls96_read_api", org: ORG, ws: WS, arg: "other-workspace" },
    { role: "bulls96_read_api", org: ORG, ws: "", arg: WS },
    { role: "service_role", org: ORG, ws: WS, arg: WS },
    { role: "authenticated", org: ORG, ws: WS, arg: WS },
    { role: "anon", org: ORG, ws: WS, arg: WS },
  ]) {
    await db.exec(`BEGIN READ ONLY; SET LOCAL ROLE ${check.role}`);
    try {
      await db.query(TENANT_SETTINGS_SQL, [check.org, check.ws]);
      const result = db.query(proofCall, [check.arg, SESSION]);
      if (check.free === undefined) await expect(result).rejects.toMatchObject({ code: "42501" });
      else expect((await result).rows).toEqual([{ free: check.free }]);
    } finally {
      await db.exec("ROLLBACK");
    }
  }
});

test("role boundary verification and rollback recognize the RPC and its column grant", async () => {
  await db.exec(roleSql("session_read_api_role_verify"));
  await db.exec("BEGIN");
  try {
    await db.exec(read(`supabase/rollbacks/${migration}.down.sql`));
    const { rows } = await db.query(`SELECT
      to_regprocedure('sessions.session_neon_free_for(text,text)') AS rpc,
      has_column_privilege('bulls96_read_api','sessions.session_index','manifest_etag','SELECT') AS etag`);
    expect(rows).toEqual([{ rpc: null, etag: false }]);
    await db.exec(roleSql("session_read_api_role_verify"));
  } finally {
    await db.exec("ROLLBACK");
  }
});
