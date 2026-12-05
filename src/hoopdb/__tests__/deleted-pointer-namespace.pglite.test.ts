/** Actual pointer-deletion SQL and directory propagation, synthetic in-process PostgreSQL only. */
import { afterAll, beforeAll, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { SESSION_BOOTSTRAP_FILES } from "../session-bootstrap-chain.ts";
import { hoopDbSessionIndex, type IndexDeps } from "../index.ts";
import { projectSessionDirectory } from "../session-directory-projector.ts";
import { azureStorageNamespace } from "../../shared/storage-namespace.ts";
import type { HoopDb } from "../../shared/db.ts";
import type { RawPointer, TraceContext } from "../../shared/vendor.ts";

const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8");
const namespace = azureStorageNamespace({ account: "fixturestore", container: "fixture-container" }, "fixture-root");
const other = azureStorageNamespace({ account: "otherstore", container: "fixture-container" }, "fixture-root");
const pointer: RawPointer = { traceId: "00000000-0000-4000-8000-000000000001", workspaceId: "fixture-ws", harness: "codex", sessionId: "fixture-session", machineId: "fixture-machine", manifestKey: "fixture-root/fixture-org/v1/ws=fixture-ws/m=fixture-machine/h=codex/d=2026/11/01/s=fixture-session/manifest.json", deleted: true };
const ctx: TraceContext = { ...pointer, orgId: "fixture-org" };
let db: PGlite;
let writes: number;
const q = (sql: string, params: unknown[] = []) => db.query<any>(sql, params as never);
const hoop = { query: async (sql: string, params?: unknown[]) => { writes++; return q(sql, params); } } as unknown as HoopDb;
function index(ns = namespace, provider = "azure", bucket = "fixture-container") {
  return hoopDbSessionIndex({ db: hoop, reader: { provider, bucket, storageNamespace: ns, async read() { throw Error("deleted_pointer_must_not_read_manifest"); } }, queue: { backend: "memory", async send() { throw Error("deleted_pointer_must_not_fanout"); }, async sendBatch() { throw Error("deleted_pointer_must_not_fanout"); } }, current: () => undefined, brief: null });
}
async function database(until?: string) {
  const instance = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await instance.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await instance.exec(read(f));
  for (const path of ["supabase/migrations", "src/hoopdb/migrations"])
    for (const f of readdirSync(join(root, path)).filter(f => f.endsWith(".sql") && (path !== "supabase/migrations" || !until || f <= until)).sort()) await instance.exec(read(`${path}/${f}`));
  return instance;
}
beforeAll(async () => { db = await database(); }, 240_000);
afterAll(async () => { await db?.close(); });
async function seed(provider = "azure", stamp: string | null = namespace.storageNamespaceSha256, bucket = "fixture-container", key = pointer.manifestKey) {
  await db.exec("TRUNCATE sessions.session_index, sessions.session_directory CASCADE");
  const row = { org_id: ctx.orgId, workspace_id: pointer.workspaceId, harness: pointer.harness, session_id: pointer.sessionId, machine_id: pointer.machineId, user_id: "fixture-user", created_at: "2026-11-01T00:00:00Z", last_activity_at: "2026-11-01T00:00:00Z", storage_provider: provider, bucket, manifest_key: key, revision: 1, trace_id: pointer.traceId };
  if (stamp === null) await q("SELECT * FROM sessions.upsert_session_index($1::jsonb)", [JSON.stringify([row])]);
  else await q("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([row]), stamp]);
  await projectSessionDirectory(hoop, { orgId: ctx.orgId, workspaceId: pointer.workspaceId, harness: pointer.harness!, sessionId: pointer.sessionId! });
  writes = 0;
}
async function state() {
  const tables = ["session_index", "session_directory", "session_directory_users", "session_directory_machines"];
  return Promise.all(tables.map(async table => (await q(`SELECT to_jsonb(t) AS row FROM sessions.${table} t`)).rows));
}
async function skipped(p = pointer, instance = index()) {
  const before = await state();
  expect(await instance.upsertRawPointer(p, ctx)).toEqual({ status: "skipped", reason: "row_names_another_key" });
  expect(writes).toBe(1); // The single atomic UPDATE admits nothing; no directory propagation.
  expect(await state()).toEqual(before);
}
test("same logical identity/key/container but another Azure account namespace cannot tombstone the pointer or directory", async () => {
  await seed(); await skipped(pointer, index(other));
  await seed(); await skipped({ ...pointer, storageNamespace: namespace, storageNamespaceSha256: namespace.storageNamespaceSha256 } as RawPointer, index(other));
});
test("a legacy NULL Azure pointer cannot be deleted by a configured stamped namespace", async () => {
  await seed("azure", null); await skipped();
});
test("provider, container and moved-key mismatches remain untouched", async () => {
  await seed("azure", namespace.storageNamespaceSha256, "other-container"); await skipped();
  await seed("s3", null); await skipped();
  await seed("azure", namespace.storageNamespaceSha256, "fixture-container", pointer.manifestKey.replace("2026/11/01", "2026/11/02")); await skipped();
});
test("an event cannot override the trusted reader even when the stored row agrees with the event", async () => {
  for (const configured of ["azure", "s3"]) {
    const eventProvider = configured === "azure" ? "s3" : "azure";
    await seed(eventProvider, eventProvider === "azure" ? namespace.storageNamespaceSha256 : null);
    const before = await state();
    await expect(index(namespace, configured).upsertRawPointer({ ...pointer, provider: eventProvider }, ctx))
      .rejects.toMatchObject({ code: "storage_namespace_invalid" });
    expect(writes).toBe(0);
    expect(await state()).toEqual(before);
  }
});
test("a matching configured Azure namespace tombstones and propagates to the directory", async () => {
  await seed(); expect((await q("SELECT deleted_at FROM sessions.session_directory")).rows[0].deleted_at).toBeNull();
  await index().upsertRawPointer(pointer, ctx);
  expect((await q("SELECT deleted_at FROM sessions.session_index")).rows[0].deleted_at).not.toBeNull();
  expect((await q("SELECT deleted_at FROM sessions.session_directory")).rows[0].deleted_at).not.toBeNull();
  expect((await q("SELECT count(*)::int n FROM sessions.session_directory_machines")).rows[0].n).toBe(0);
});
test("legacy S3 still deletes through the configured reader fallback or explicit matching provider/container", async () => {
  for (const p of [pointer, { ...pointer, provider: "s3", bucket: "fixture-container" }]) {
    await seed("s3", null); await index(namespace, "s3").upsertRawPointer(p, ctx);
    expect((await q("SELECT deleted_at FROM sessions.session_index")).rows[0].deleted_at).not.toBeNull();
    expect((await q("SELECT deleted_at FROM sessions.session_directory")).rows[0].deleted_at).not.toBeNull();
  }
  // Existing non-Azure callers may omit the optional container on both reader/message.
  await seed("s3", null); await index(namespace, "s3", "").upsertRawPointer(pointer, ctx);
  expect((await q("SELECT deleted_at FROM sessions.session_index")).rows[0].deleted_at).not.toBeNull();
  expect((await q("SELECT deleted_at FROM sessions.session_directory")).rows[0].deleted_at).not.toBeNull();
  await seed("s3", null);
  const legacy = hoopDbSessionIndex({ db: hoop, reader: {} as never, queue: {} as never, current: () => undefined, brief: null });
  await legacy.upsertRawPointer({ ...pointer, provider: "s3" }, ctx);
  expect((await q("SELECT deleted_at FROM sessions.session_index")).rows[0].deleted_at).not.toBeNull();
  expect((await q("SELECT deleted_at FROM sessions.session_directory")).rows[0].deleted_at).not.toBeNull();
});
test("missing, malformed or foreign-container configured Azure capability refuses before any SQL or manifest read", async () => {
  await seed();
  for (const ns of [undefined, null, { ...namespace, storageNamespaceSha256: undefined }, { ...namespace, storageNamespaceSha256: "z".repeat(64) }, { ...namespace, container: "other-container" }]) {
    const deps: IndexDeps = { db: hoop, reader: { provider: "azure", bucket: "fixture-container", storageNamespace: ns as never, async read() { throw Error("manifest_read"); } }, queue: { backend: "memory", async send() {}, async sendBatch() {} }, current: () => undefined, brief: null };
    const before = await state();
    await expect(hoopDbSessionIndex(deps).upsertRawPointer(pointer, ctx)).rejects.toMatchObject({ code: "storage_namespace_invalid" });
    expect(writes).toBe(0); expect(await state()).toEqual(before);
  }
});

test("S3 deletes and projects on the legitimate 062530 prefix without the Azure stamp column, but cannot delete a legacy Azure row", async () => {
  const current = db;
  db = await database("20261205062530_ingest_publication_azure_provider.sql");
  try {
    expect((await q("SELECT count(*)::int n FROM information_schema.columns WHERE table_schema='sessions' AND table_name='session_index' AND column_name='storage_namespace_sha256'")).rows[0].n).toBe(0);
    await seed("s3", null);
    await index(namespace, "s3", "").upsertRawPointer(pointer, ctx);
    expect((await q("SELECT deleted_at FROM sessions.session_index")).rows[0].deleted_at).not.toBeNull();
    expect((await q("SELECT deleted_at FROM sessions.session_directory")).rows[0].deleted_at).not.toBeNull();
    expect((await q("SELECT count(*)::int n FROM sessions.session_directory_machines")).rows[0].n).toBe(0);
    await seed("azure", null);
    await skipped({ ...pointer, provider: "s3" }, index(namespace, "s3", ""));
  } finally { await db.close(); db = current; }
}, 60_000);
