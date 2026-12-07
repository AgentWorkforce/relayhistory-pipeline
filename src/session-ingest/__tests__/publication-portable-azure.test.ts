/** Synthetic native Blob wire tests; no network, cloud or live database. */
import { expect, test, spyOn } from "bun:test";
import * as fs from "node:fs";
import { createHash } from "node:crypto";
import { objectKey, rawChunkKey, uploadGenerationPrefix } from "../../../packages/object-store/src/index.ts";
import { portablePublicationConfig, portablePublicationSecrets, portablePublicationStore, runPortablePublicationRuntime } from "../publication-portable.ts";
import { azurePublicationEraser } from "../publication-portable-azure.ts";
import { collectPublicationObject, publicationGcLedger, type PublicationGcTicket } from "../publication-gc.ts";
import { FakeAzureBlob, FAKE_ENDPOINT, type FakeAzureOptions } from "../../migration/__tests__/fake-azure-blob.ts";
import { INGEST_LOGIN_IDENTITY_SQL, INGEST_LOGIN_PG16_SQL } from "../ingest-login.ts";

const GENERATION = "10000000-0000-4000-8000-000000000001";
const PREFIX = uploadGenerationPrefix("96bulls/fx-org", GENERATION);
const KEY = String(rawChunkKey({ prefix: PREFIX, workspaceId: "fx-ws", machineId: "fx-machine", harness: "claude", sessionId: "fx-session", startDate: "2026-11-01" }, 0, 0, "abcdef12", "jsonl"));
const code = (fn: () => unknown) => { try { fn(); return "none"; } catch (e) { return (e as { code?: string }).code; } };
const sha = (text: string) => createHash("sha256").update(text).digest("hex");

async function fixture(run: (f: { fake: FakeAzureBlob; env: NodeJS.ProcessEnv; keyFile: string; setKey: (value: string) => void }) => Promise<void>, options: FakeAzureOptions = {}) {
  const fake = new FakeAzureBlob(options), keyFile = "/run/secrets/portable-azure-fixture/account-key";
  // Only the mounted Secret boundary is virtual: no credential-like fixture reaches disk.
  let contents = fake.accountKey + "\n";
  const realStat = fs.statSync, realRead = fs.readFileSync;
  const statSpy = spyOn(fs, "statSync").mockImplementation(((path: unknown, opts?: unknown) =>
    path === keyFile ? ({ isFile: () => true, size: Buffer.byteLength(contents) } as fs.Stats) : (realStat as (p: unknown, o?: unknown) => fs.Stats)(path, opts)) as typeof fs.statSync);
  const readSpy = spyOn(fs, "readFileSync").mockImplementation(((path: unknown, opts?: unknown) =>
    path === keyFile ? contents : (realRead as (p: unknown, o?: unknown) => string | Buffer)(path, opts)) as typeof fs.readFileSync);
  const env: NodeJS.ProcessEnv = {
    INGEST_PUBLICATION_TARGET: "portable", INGEST_PUBLISH_EXPECT_GENERATION: "a".repeat(64),
    INGEST_PUBLISH_DATABASE_URL: "postgresql://bulls96_session_ingest:fixture-only@pg.example.test:5432/sessions",
    HOOPDB_DB_MODE: "selfhosted", SESSION_POSTGRES_TLS_PROFILE: "supabase",
    LOCKER_PROVIDER: "azure", LOCKER_REGION: "eastus2", LOCKER_BUCKET: fake.container,
    LOCKER_AZURE_ACCOUNT: fake.account, LOCKER_ENDPOINT: FAKE_ENDPOINT,
    INGEST_PUBLISH_AZURE_ACCOUNT: fake.account, INGEST_PUBLISH_AZURE_CONTAINER: fake.container,
    INGEST_PUBLISH_AZURE_ENDPOINT: FAKE_ENDPOINT, INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE: keyFile,
  };
  try { await run({ fake, env, keyFile, setKey: value => { contents = value; } }); }
  finally { readSpy.mockRestore(); statSpy.mockRestore(); }
}

test("Azure config uses the shared parser, exact writer target and file-only key; no S3 secret required", async () => fixture(async ({ fake, env }) => {
  const config = portablePublicationConfig(env), secrets = portablePublicationSecrets(config, env);
  expect(config).toMatchObject({ provider: "azure", bucket: fake.container, region: "eastus2", endpoint: FAKE_ENDPOINT });
  expect(config.sources).toEqual({ databaseUrl: { env: "INGEST_PUBLISH_DATABASE_URL" } });
  expect(secrets.credentials).toBeUndefined();expect(secrets.accountKey?.()).toBe(fake.accountKey);
  expect(JSON.stringify(config)).not.toContain(fake.accountKey);
  const publicEndpoint = { ...env, LOCKER_ENDPOINT: undefined, INGEST_PUBLISH_AZURE_ENDPOINT: undefined };
  expect(portablePublicationConfig(publicEndpoint).endpoint).toBe(`https://${fake.account}.blob.core.windows.net`);
}));

test("Azure config refuses mixed families, mismatched writer, malformed settings and missing region", async () => fixture(async ({ env }) => {
  for (const name of ["INGEST_PUBLISH_S3_REGION", "INGEST_PUBLISH_S3_ENDPOINT", "INGEST_PUBLISH_S3_ACCESS_KEY_ID", "INGEST_PUBLISH_S3_SECRET_ACCESS_KEY_FILE", "INGEST_PUBLISH_S3_SSE"])
    expect(code(() => portablePublicationConfig({ ...env, [name]: "" }))).toBe("publication_azure_s3_settings_conflict");
  for (const patch of [{ LOCKER_AZURE_ACCOUNT: "different" }, { LOCKER_BUCKET: "other-container" },
    { LOCKER_ENDPOINT: "https://different.example.test" }, { LOCKER_ENDPOINT: FAKE_ENDPOINT + "?ignored=true" },
    { INGEST_PUBLISH_BUCKET: "other-container" }])
    expect(code(() => portablePublicationConfig({ ...env, ...patch }))).toBe("publication_azure_target_not_writer_store");
  for (const patch of [{ INGEST_PUBLISH_AZURE_ACCOUNT: "BAD" }, { INGEST_PUBLISH_AZURE_CONTAINER: "Bad_Container" },
    { INGEST_PUBLISH_AZURE_ENDPOINT: "http://untrusted.example.test" }, { INGEST_PUBLISH_AZURE_ENDPOINT: FAKE_ENDPOINT + "/bad" }])
    expect(code(() => portablePublicationConfig({ ...env, ...patch }))).toMatch(/^publication_azure_(account|container|endpoint)_invalid$/);
  expect(code(() => portablePublicationConfig({ ...env, INGEST_PUBLISH_AZURE_ACCOUNT_KEY: "do-not-echo" }))).toBe("publication_azure_account_key_plaintext");
  expect(code(() => portablePublicationConfig({ ...env, LOCKER_REGION: undefined }))).toBe("publication_config_required");
  // Credential-agnostic: no key file is fine for the default chain (workload / managed identity); shared-key needs one;
  // an explicit Entra mode refuses one (no silent Shared Key fallback).
  expect(code(() => portablePublicationConfig({ ...env, INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE: undefined }))).toBe("none");
  expect(code(() => portablePublicationConfig({ ...env, INGEST_PUBLISH_AZURE_AUTH: "shared-key", INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE: undefined }))).toBe("publication_azure_account_key_missing");
  for (const mode of ["workload-identity", "managed-identity"])
    expect(code(() => portablePublicationConfig({ ...env, INGEST_PUBLISH_AZURE_AUTH: mode }))).toBe("publication_azure_auth_conflict");
  expect(code(() => portablePublicationConfig({ ...env, INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE: "relative" }))).toBe("publication_azure_account_key_invalid");
}));

test("shared key errors are coded and no plaintext or path is echoed", async () => fixture(async ({ env, keyFile, setKey }) => {
  setKey("not-a-valid-fixture-key");
  expect(code(() => portablePublicationSecrets(portablePublicationConfig(env), env))).toBe("publication_azure_account_key_invalid");
  const missing = { ...env, INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE: keyFile + "-missing" };
  expect(code(() => portablePublicationSecrets(portablePublicationConfig(missing), missing))).toBe("publication_azure_account_key_unreadable");
}));

test("native Shared Key factory preserves version IDs, create-only writes and generation scope", async () => fixture(async ({ fake, env }) => {
  const config = portablePublicationConfig(env), secrets = portablePublicationSecrets(config, env);
  const store = portablePublicationStore(config, secrets, fake.fetch);
  const body = new TextEncoder().encode("synthetic payload");
  const first = await store.put(objectKey(KEY), body, { ifNoneMatch: true });
  expect(first.version.version).toBeTruthy();
  expect((await store.head(objectKey(KEY)))?.version.version).toBe(first.version.version);
  expect((await store.put(objectKey(KEY), body, { ifNoneMatch: true })).created).toBe(false);
  await expect(store.put(objectKey(KEY), new TextEncoder().encode("different"), { ifNoneMatch: true })).rejects.toMatchObject({ code: "already_exists" });
  const before = fake.requests.length;
  await expect(store.put(objectKey("96bulls/fx-org/not-a-generation.json"), body)).rejects.toMatchObject({ code: "publication_store_scope" });
  for (const call of [() => store.delete(objectKey(KEY)), () => store.list(objectKey(PREFIX)), () => store.presignGet(objectKey(KEY), 60)])
    await expect(call()).rejects.toMatchObject({ code: "publication_store_operation_refused" });
  expect(fake.requests).toHaveLength(before);
  expect(fake.requests.every(r => r.redirect === "manual")).toBe(true);
  expect(fake.requests.filter(r => r.method === "PUT").every(r => r.headers.get("if-none-match") === "*")).toBe(true);
}));

test("native store never follows a redirect with Shared Key", async () => fixture(async ({ env }) => {
  let calls = 0;
  const fetcher = (async (_input, init) => { calls++;expect(init?.redirect).toBe("manual");return new Response(null, { status: 307, headers: { location: "https://outside.example.test" } }); }) as typeof fetch;
  const store = portablePublicationStore(portablePublicationConfig(env), portablePublicationSecrets(portablePublicationConfig(env), env), fetcher);
  await expect(store.head(objectKey(KEY))).rejects.toMatchObject({ code: "transient", cause: { code: "azure_redirect" } });
  expect(calls).toBe(1);
}));

function gcFixture(fake: FakeAzureBlob, env: NodeJS.ProcessEnv) {
  const config = portablePublicationConfig(env), secrets = portablePublicationSecrets(config, env);
  const store = portablePublicationStore(config, secrets, fake.fetch);
  const signal = new AbortController().signal;
  return { store, eraser: azurePublicationEraser({ settings: config.azure!, accountKey: secrets.accountKey!, store, fetcher: fake.fetch, signal, deadline: Date.now() + 30_000 }), signal };
}

test("GC removes only old exact-key versions/snapshots, retaining the current barrier and siblings", async () => fixture(async ({ fake, env }) => {
  fake.put(KEY, "old-a");fake.snapshot(KEY);fake.put(KEY, "old-b");
  const barrier = fake.put(KEY, "barrier"), sibling = KEY + "-sibling";
  fake.put(sibling, "keep sibling");
  const { eraser } = gcFixture(fake, env);
  expect(await eraser.eraseObjectExcept(KEY, barrier)).toEqual({ deleted: 3, kept: 1 });
  expect(fake.copies(KEY).map(v => v.id)).toEqual([barrier]);
  expect(fake.copies(sibling)).toHaveLength(1);
  const deletes = fake.requests.filter(r => r.method === "DELETE");
  expect(deletes).toHaveLength(3);
  expect(deletes.every(r => r.url.searchParams.has("versionid") || r.url.searchParams.has("snapshot"))).toBe(true);
  expect(deletes.every(r => r.url.searchParams.get("versionid") !== barrier)).toBe(true);
}));

test("GC refuses a stale/unversioned barrier or out-of-generation key before any delete", async () => {
  await fixture(async ({ fake, env }) => {
    const old = fake.put(KEY, "old");fake.put(KEY, "current");
    const { eraser } = gcFixture(fake, env);
    await expect(eraser.eraseObjectExcept(KEY, old)).rejects.toMatchObject({ code: "publication_azure_gc_barrier_changed" });
    await expect(eraser.eraseObjectExcept("outside/key", old)).rejects.toMatchObject({ code: "publication_azure_gc_scope" });
    expect(fake.requests.some(r => r.method === "DELETE")).toBe(false);
  });
  await fixture(async ({ fake, env }) => {
    fake.put(KEY, "barrier");
    await expect(gcFixture(fake, env).eraser.eraseObjectExcept(KEY, "unknown-version")).rejects.toMatchObject({ code: "publication_azure_gc_barrier_changed" });
    expect(fake.requests.some(r => r.method === "DELETE")).toBe(false);
  }, { versioning: false });
});

test("GC preserves the barrier across strict inventory page boundaries", async () => fixture(async ({ fake, env }) => {
  for (let i = 0; i < 1001; i++) fake.put(KEY, `old-${i}`);
  const barrier = fake.put(KEY, "barrier");
  expect(await gcFixture(fake, env).eraser.eraseObjectExcept(KEY, barrier)).toEqual({ deleted: 1001, kept: 1 });
  expect(fake.copies(KEY).map(v => v.id)).toEqual([barrier]);
  expect(fake.requests.filter(r => r.url.searchParams.get("comp") === "list").length).toBeGreaterThan(2);
}), 30_000);

test("GC current-copy race is refused; neither barrier nor successor is deleted", async () => fixture(async ({ fake, env }) => {
  fake.put(KEY, "old");const barrier = fake.put(KEY, "barrier");
  let successor = "";
  fake.hook = request => { if (!successor && request.method === "GET" && request.url.searchParams.get("comp") === "list") successor = fake.put(KEY, "successor");return undefined; };
  await expect(gcFixture(fake, env).eraser.eraseObjectExcept(KEY, barrier)).rejects.toMatchObject({ code: "publication_azure_gc_barrier_changed" });
  expect(fake.copies(KEY).some(v => v.id === barrier)).toBe(true);
  expect(fake.copies(KEY).some(v => v.id === successor)).toBe(true);
  expect(fake.requests.some(r => r.method === "DELETE")).toBe(false);
}));

test("GC refuses inventory that omits the HEAD-proven barrier", async () => fixture(async ({ fake, env }) => {
  const barrier = fake.put(KEY, "barrier");
  fake.hook = request => request.url.searchParams.get("comp") === "list"
    ? new Response("<EnumerationResults><Blobs></Blobs><NextMarker></NextMarker></EnumerationResults>") : undefined;
  await expect(gcFixture(fake, env).eraser.eraseObjectExcept(KEY, barrier)).rejects.toMatchObject({ code: "publication_azure_gc_barrier_missing" });
  expect(fake.requests.some(r => r.method === "DELETE")).toBe(false);
}));

test("a successor during historical deletion survives and prevents a successful GC outcome", async () => fixture(async ({ fake, env }) => {
  fake.put(KEY, "old");const barrier = fake.put(KEY, "barrier");let successor = "";
  fake.hook = request => { if (!successor && request.method === "DELETE") successor = fake.put(KEY, "successor");return undefined; };
  await expect(gcFixture(fake, env).eraser.eraseObjectExcept(KEY, barrier)).rejects.toMatchObject({ code: "publication_azure_gc_barrier_changed" });
  expect(fake.copies(KEY).map(v => v.id).sort()).toEqual([barrier, successor].sort());
  expect(fake.requests.filter(r => r.method === "DELETE").every(r => r.url.searchParams.get("versionid") !== barrier)).toBe(true);
}));

test("collection creates a physical barrier version and finishes only after old copies are verified gone", async () => fixture(async ({ fake, env }) => {
  const original = "original synthetic data";
  fake.put(KEY, original);fake.snapshot(KEY);
  const { store, eraser, signal } = gcFixture(fake, env);
  const ticket: PublicationGcTicket = { key: KEY, sha256: sha(original), bytes: Buffer.byteLength(original), kind: "raw", uploadGeneration: GENERATION,
    leaseToken: "20000000-0000-4000-8000-000000000002", rowVersion: "1", schemaGeneration: "a".repeat(64), bucket: fake.container, region: "eastus2", keyRoot: "96bulls" };
  let finished = "";
  const result = await collectPublicationObject(ticket, { store, eraser, target: { bucket: fake.container, region: "eastus2", keyRoot: "96bulls", generation: "a".repeat(64), provider: "azure" },
    ledger: { async claim() { return []; }, async finish(_ticket, version) { finished = version;return true; } } }, signal);
  expect(result).toBe(true);expect(finished).toBeTruthy();
  expect(fake.copies(KEY)).toHaveLength(1);expect(fake.copies(KEY)[0]?.id).toBe(finished);
  expect(new TextDecoder().decode(fake.copies(KEY)[0]!.bytes)).toContain("upload-generation-redaction");
}));

test("Shared Key DISABLED + workload identity: GC writes the barrier and erases old versions with an Entra bearer; the key is refused", async () => fixture(async ({ env }) => {
  const TOKEN = "synthetic-entra-access-token";
  const fake = new FakeAzureBlob({ sharedKey: false, bearerToken: TOKEN });
  const original = "original synthetic data";
  fake.put(KEY, original); fake.snapshot(KEY);
  const config = portablePublicationConfig(env);
  const entra = { kind: "bearer" as const, token: { accessToken: TOKEN } };
  const store = portablePublicationStore(config, { entra, entraSource: "workload-identity", pool: {} } as any, fake.fetch);
  const signal = new AbortController().signal;
  const eraser = azurePublicationEraser({ settings: config.azure!, auth: entra, store, fetcher: fake.fetch, signal, deadline: Date.now() + 30_000 });
  const ticket: PublicationGcTicket = { key: KEY, sha256: sha(original), bytes: Buffer.byteLength(original), kind: "raw", uploadGeneration: GENERATION,
    leaseToken: "20000000-0000-4000-8000-000000000002", rowVersion: "1", schemaGeneration: "a".repeat(64), bucket: fake.container, region: "eastus2", keyRoot: "96bulls" };
  let finished = "";
  expect(await collectPublicationObject(ticket, { store, eraser, target: { bucket: fake.container, region: "eastus2", keyRoot: "96bulls", generation: "a".repeat(64), provider: "azure" },
    ledger: { async claim() { return []; }, async finish(_t, version) { finished = version; return true; } } }, signal)).toBe(true);
  expect(fake.copies(KEY)).toHaveLength(1);
  expect(fake.copies(KEY)[0]?.id).toBe(finished);
  expect(new TextDecoder().decode(fake.copies(KEY)[0]!.bytes)).toContain("upload-generation-redaction");
  // Every request carried the bearer; none carried Shared Key.
  expect(fake.requests.every((r) => r.headers.get("authorization") === `Bearer ${TOKEN}`)).toBe(true);
  // The account key is refused on this account, with Azure's code.
  const keyed = portablePublicationStore(config, portablePublicationSecrets(config, env), fake.fetch);
  await expect(keyed.get(objectKey(KEY))).rejects.toThrow("KeyBasedAuthenticationNotPermitted");
}));

test("GC retention refusal remains incomplete and never finishes its ledger", async () => fixture(async ({ fake, env }) => {
  const original = "retained synthetic data";fake.put(KEY, original);
  const { store, eraser, signal } = gcFixture(fake, env);
  let finished = false;
  const ticket: PublicationGcTicket = { key: KEY, sha256: sha(original), bytes: Buffer.byteLength(original), kind: "raw", uploadGeneration: GENERATION,
    leaseToken: "20000000-0000-4000-8000-000000000002", rowVersion: "1", schemaGeneration: "a".repeat(64), bucket: fake.container, region: "eastus2", keyRoot: "96bulls" };
  await expect(collectPublicationObject(ticket, { store, eraser, target: { bucket: fake.container, region: "eastus2", keyRoot: "96bulls", generation: "a".repeat(64), provider: "azure" },
    ledger: { async claim() { return []; }, async finish() { finished = true;return true; } } }, signal)).rejects.toBeDefined();
  expect(finished).toBe(false);
  expect(fake.copies(KEY).some(v => v.deleted)).toBe(true);
}, { softDelete: true, permanentDelete: false }));

test("disabled Azure runtime does not touch config, secret, pool or factories", async () => {
  let calls = 0;
  expect(await runPortablePublicationRuntime({ LOCKER_PROVIDER: "azure" }, "publish", { assets: async () => { calls++;throw new Error("unexpected"); } })).toEqual({ enabled: false });
  expect(calls).toBe(0);
});

test("174330: Azure GC sends its own namespace origin; a second account sharing the container/root gets no ticket and is never touched", async () => fixture(async ({ fake, env }) => {
  const original = "original bytes in the first physical account";
  fake.put(KEY, original);
  const other = new FakeAzureBlob({ account: "otheracct", container: fake.container, accountKey: fake.accountKey });
  const ticket: PublicationGcTicket = { key: KEY, sha256: sha(original), bytes: Buffer.byteLength(original), kind: "raw", uploadGeneration: GENERATION,
    leaseToken: "20000000-0000-4000-8000-000000000002", rowVersion: "1", schemaGeneration: "a".repeat(64), bucket: fake.container, region: "eastus2", keyRoot: "96bulls" };
  const before = structuredClone(fake.records);
  const targetOf = (selected: FakeAzureBlob) => ({ ...env, LOCKER_AZURE_ACCOUNT: selected.account, INGEST_PUBLISH_AZURE_ACCOUNT: selected.account,
    LOCKER_ENDPOINT: `http://127.0.0.1:1/${selected.account}`, INGEST_PUBLISH_AZURE_ENDPOINT: `http://127.0.0.1:1/${selected.account}`, INGEST_PUBLICATION_GC_ENABLED: "true",
    // This test counts Blob requests exactly; the publisher's startup self-check has its own suite (azure-self-check.test.ts).
    AZURE_STORAGE_SELF_CHECK: "off" });
  // The generation was born in the FIRST account: its stored origin is that account's namespace digest.
  const born = portablePublicationConfig(targetOf(fake)).storageNamespaceSha256!;
  const sent: Array<[unknown, unknown]> = [];
  const run = async (selected: FakeAzureBlob) => {
    const target = targetOf(selected);
    const calls = { claims: 0, finishes: 0 };
    const pool = () => ({ options: { connectionTimeoutMillis: 1000 }, on() { return this; }, async end() {},
      connect(cb: any) { cb(undefined, { on() {}, removeListener() {}, release() {}, query(q: any) { queueMicrotask(() => {
        if (q.text === INGEST_LOGIN_IDENTITY_SQL) q.emit("row", { session_user: "bulls96_session_ingest", current_user: "bulls96_session_ingest", role_setting: "none", server_version: 160015, backend_user: "bulls96_session_ingest" });
        else if (q.text === INGEST_LOGIN_PG16_SQL) q.emit("row", { system_user: "scram-sha-256:bulls96_session_ingest" });
        else if (q.text.includes("ingest_publication_gc_claim")) {
          // Emulates 174330: a ticket only when the caller's provider and origin equal the generation's stored origin.
          calls.claims++; sent.push([q.values?.[1], q.values?.[2]]);
          q.emit("row", { result: { tickets: q.values?.[1] === "azure" && q.values?.[2] === born ? [ticket] : [] } });
        }
        else if (q.text.includes("ingest_publication_gc_finish")) { calls.finishes++; q.emit("row", { result: { finished: true } }); }
        q.emit("end");
      }); } }); } } as any);
    const result = await runPortablePublicationRuntime(target, "gc", {
      assets: async () => ({ expected: { names: ["fixture"], generation: "a".repeat(64) }, verifiers: { searchWorker: "SELECT 1", tokenVerifier: "SELECT 1", ingestSeeder: "SELECT 1", ingest: "SELECT 1" } } as any),
      pool,
      azureStore: () => portablePublicationStore(portablePublicationConfig(target), portablePublicationSecrets(portablePublicationConfig(target), target), selected.fetch),
      fetcher: selected.fetch,
    });
    return { result, calls };
  };
  const b = await run(other);
  expect(b.calls).toEqual({ claims: 1, finishes: 0 });
  expect(b.result).toMatchObject({ enabled: true, examined: 0, finished: 0 });
  expect(sent[0]![0]).toBe("azure");
  expect(sent[0]![1]).toBe(portablePublicationConfig(targetOf(other)).storageNamespaceSha256);
  expect(sent[0]![1]).not.toBe(born);
  // Refused before any mutation: no Blob request in either account, the first account's object untouched.
  expect(other.requests).toEqual([]);
  expect(fake.requests).toEqual([]);
  expect(fake.records).toEqual(before);
  expect(other.records).toEqual([]);
}));

test("publication GC ledger without a process-trusted origin refuses before issuing a claim SQL call (every provider)", async () => {
  let queries = 0;
  for (const provider of ["azure", "s3"] as const)
    expect(code(() => publicationGcLedger({ queryBounded: async () => { queries++; return { rows: [] }; } } as any,
      { bucket: "same-container", region: "eastus2", keyRoot: "96bulls", generation: "a".repeat(64), provider,
        ...(provider === "azure" ? { storageNamespaceSha256: "b".repeat(64) } : {}) }))).toBe("publication_gc_origin_required");
  expect(queries).toBe(0);
});

test("enabled runtime reaches only native Azure factory after ingest login verification, then closes its pool", async () => fixture(async ({ fake, env }) => {
  let closed = false, stores = 0;
  const pool = () => ({ options: { connectionTimeoutMillis: 1000 }, on() { return this; }, async end() { closed = true; },
    connect(cb: any) { cb(undefined, { on() {}, removeListener() {}, release() {}, query(q: any) { queueMicrotask(() => {
      if (q.text === INGEST_LOGIN_IDENTITY_SQL) q.emit("row", { session_user: "bulls96_session_ingest", current_user: "bulls96_session_ingest", role_setting: "none", server_version: 160015, backend_user: "bulls96_session_ingest" });
      else if (q.text === INGEST_LOGIN_PG16_SQL) q.emit("row", { system_user: "scram-sha-256:bulls96_session_ingest" });
      q.emit("end"); }); } }); } }) as any;
  await expect(runPortablePublicationRuntime({ ...env, INGEST_PUBLISH_ENABLED: "true" }, "publish", {
    assets: async () => ({ expected: { names: ["fixture"], generation: "a".repeat(64) }, verifiers: { searchWorker: "SELECT 1", tokenVerifier: "SELECT 1", ingestSeeder: "SELECT 1", ingest: "SELECT 1" } }) as any,
    pool, fetcher: fake.fetch, store: () => { throw new Error("unexpected S3 factory"); },
    azureStore: config => { stores++;expect(config).toMatchObject({ account: fake.account, container: fake.container, endpoint: FAKE_ENDPOINT, versionIds: true, auth: { kind: "sharedKey", accountKey: fake.accountKey } });throw Object.assign(new Error("stop"), { code: "fixture_after_azure_factory" }); },
  })).rejects.toMatchObject({ code: "fixture_after_azure_factory" });
  expect(stores).toBe(1);expect(closed).toBe(true);expect(fake.requests).toEqual([]);
}));

test("INGEST_PUBLISH_AZURE_AUTH=sas-socket: exclusive with the key file, never reads a key, the store authenticates with the leased SAS, GC refuses", async () => fixture(async ({ fake, env }) => {
  const sasEnv: NodeJS.ProcessEnv = { ...env, INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE: undefined, INGEST_PUBLISH_AZURE_AUTH: "sas-socket", INGEST_PUBLISH_AZURE_SAS_SOCKET: "/run/azure-sas/lease.sock" };
  const config = portablePublicationConfig(sasEnv);
  expect(config).toMatchObject({ provider: "azure", azureSasSocket: "/run/azure-sas/lease.sock" });
  const reads = spyOn(fs, "readFileSync");
  const secrets = portablePublicationSecrets(config, sasEnv);
  expect(reads.mock.calls.some(([p]) => String(p).includes("account-key"))).toBe(false);
  reads.mockRestore();
  expect([secrets.accountKey, typeof secrets.sas]).toEqual([undefined, "function"]);
  let auth: unknown;
  portablePublicationStore(config, secrets, fake.fetch, { azureStore: (c) => { auth = c.auth; return {} as never; } });
  expect((auth as { kind: string }).kind).toBe("sas");
  // No socket answers here: the lease fails closed (retryable), never a Shared Key fallback.
  await expect((auth as { token: () => Promise<unknown> }).token()).rejects.toMatchObject({ code: "credentials_unavailable" });
  // Exclusive, explicit and well-formed.
  expect(code(() => portablePublicationConfig({ ...sasEnv, INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE: "/run/secrets/k" }))).toBe("publication_azure_auth_conflict");
  expect(code(() => portablePublicationConfig({ ...env, INGEST_PUBLISH_AZURE_SAS_SOCKET: "/run/azure-sas/lease.sock" }))).toBe("publication_azure_auth_conflict");
  for (const bad of [undefined, "lease.sock", "/run/../lease.sock", "/run/a b"])
    expect(code(() => portablePublicationConfig({ ...sasEnv, INGEST_PUBLISH_AZURE_SAS_SOCKET: bad }))).toBe("publication_azure_sas_socket_invalid");
  expect(code(() => portablePublicationConfig({ ...sasEnv, INGEST_PUBLISH_AZURE_AUTH: "entra" }))).toBe("publication_azure_auth_invalid");
  // GC deletes versions: refused under SAS before any database or store work.
  await expect(runPortablePublicationRuntime({ ...sasEnv, INGEST_PUBLICATION_GC_ENABLED: "true" }, "gc")).rejects.toMatchObject({ code: "publication_azure_sas_gc_unqualified" });
}));
