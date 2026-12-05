/**
 * S2c: the Azure canonical read is bound to the configured Locker's physical namespace (slot 20261205062550).
 * Over PGlite (every migration, the real read role bulls96_read_api) with the real writer (deliverBatch) and the
 * consumer's indexPointer -> hoopDbSessionIndex, which now writes Azure pointers only through
 * sessions.upsert_session_index_azure with the namespace as a separate argument:
 *   - the read role's namespaced projection returns storage_namespace_sha256 for a stamped row and NULL for a legacy one;
 *   - same namespace: the canonical read is served (object GETs happen);
 *   - same container and keys under ANOTHER storage account: refused `pointer_namespace_mismatch`, zero object calls;
 *   - a legacy NULL (unqualified) Azure pointer: refused `pointer_namespace_unqualified`, zero object calls;
 *   - an Azure pointer is never indexed without the configured capability (or for another container).
 * The store is an in-memory test store addressed as provider "azure": this proves the pointer gate, not a storage
 * account (native qualification is separate).
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { zstdDecompressSync } from "node:zlib";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import type { ObjectStore } from "../../../packages/object-store/src/index.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { canonicalSnapshot, CanonicalReadError, type CanonicalDeps } from "../canonical.ts";
import { poolTenantRunner } from "../liveness.ts";
import { SESSION_POINTERS_NAMESPACED_SQL, SESSION_POINTERS_SQL, sqlCanonicalPointers } from "../session-timing-source.ts";
import { assertAzurePointerNamespaces, namespaceCheckedPointers, type NamespacedPointer } from "../pointer-namespace.ts";
import { indexPointer, droppedFanout } from "../../session-pipeline/pointer.ts";
import { objectStoreManifestReader, prefixOrgResolver, prefixAllowed } from "../../shared/vendor.ts";
import { azureStorageNamespace } from "../../shared/storage-namespace.ts";
import { lockerStorageNamespace } from "../../shared/locker.ts";
import { deliverBatch } from "../../session-ingest/deliver.ts";
import { MemoryLedger, TENANT, batch, record, scratchStore } from "../../session-ingest/__tests__/support.ts";

const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8");
const psql = (p: string) => read(p).split("\n").filter((l) => !l.startsWith("\\")).join("\n");
const BINDINGS = { PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true" };
const ID = { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, source: "claude", sessionId: "sess-1" };
const CONTAINER = "sessions";
const HERE = azureStorageNamespace({ account: "accounthere", container: CONTAINER }, "96bulls");
const OTHER = azureStorageNamespace({ account: "accountthere", container: CONTAINER }, "96bulls");

let supa: PGlite;
beforeAll(async () => {
  supa = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await supa.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await supa.exec(read(f));
  for (const f of readdirSync(join(root, "supabase/migrations")).sort()) await supa.exec(read(`supabase/migrations/${f}`));
  for (const f of readdirSync(join(root, "src/hoopdb/migrations")).filter((f) => f.endsWith(".sql")).sort()) await supa.exec(read(`src/hoopdb/migrations/${f}`));
  await supa.exec(psql("supabase/bootstrap/session_read_api_role.sql"));
}, 240_000);
afterAll(async () => {
  await supa?.close();
});

const asRead = () => ({
  async connect() {
    await supa.exec("SET ROLE bulls96_read_api");
    return { query: (t: string, p?: unknown[]) => supa.query(t, p as unknown[]) as Promise<{ rows: unknown[] }>, release: () => void supa.exec("RESET ROLE") };
  },
});
const db = { query: (t: string, p?: unknown[]) => supa.query(t, p as never) } as never;
const readPointers = () => sqlCanonicalPointers(poolTenantRunner(asRead() as never), { namespace: true });

/** Every object-store call, counted (get/head/list/range...), so a refusal can be shown to precede any Blob request. */
function counted(store: ObjectStore) {
  const calls: string[] = [];
  const proxy = new Proxy(store as object, {
    get(target, prop, recv) {
      const v = Reflect.get(target, prop, recv);
      return typeof v === "function" ? (...a: unknown[]) => { calls.push(String(prop)); return (v as (...x: unknown[]) => unknown).apply(target, a); } : v;
    },
  }) as ObjectStore;
  return { proxy, calls };
}

async function world() {
  await supa.exec("TRUNCATE sessions.session_index CASCADE; TRUNCATE sessions.session_index_ext CASCADE");
  const s = scratchStore();
  const base = objectStoreManifestReader(s.store, { provider: "azure", bucket: CONTAINER, maxBytes: 1024 * 1024 });
  const deps = { ledger: new MemoryLedger(), acceptanceMode: "canonical", target: { store: s.store, keyRoot: "96bulls", sleep: async () => {} } } as never;
  await deliverBatch(deps, TENANT, (await batch([record({ record_id: "r1" }), record({ record_id: "r2" })])) as never);
  const page = (await s.store.list("96bulls/org-a" as never)) as { items: Array<{ key: unknown }> };
  const key = page.items.map((o) => String(o.key)).find((k) => k.endsWith("/manifest.json"))!;
  const index = (reader: typeof base & { storageNamespace?: typeof HERE }) =>
    indexPointer(
      { provider: "azure", bucket: CONTAINER, key },
      { db, lock: (_s, w) => w(), reader, exists: async (k) => !!(await s.store.head(k as never)), orgs: prefixOrgResolver, allowPrefix: (p, o) => prefixAllowed(BINDINGS, p, o), fanout: droppedFanout },
    );
  async function snapshot(configured: typeof HERE) {
    const c = counted(s.store);
    const cd = {
      store: c.proxy, provider: "azure", bucket: CONTAINER, prefix: BINDINGS,
      pointers: namespaceCheckedPointers(readPointers().pointers, configured),
      decompress: (b: Uint8Array) => new Uint8Array(zstdDecompressSync(b)),
    } as CanonicalDeps;
    try {
      const r = await canonicalSnapshot(cd, ID);
      return { ok: true as const, rows: r.rows.length, calls: c.calls };
    } catch (e) {
      if (e instanceof CanonicalReadError) return { ok: false as const, reason: e.reason, calls: c.calls };
      throw e;
    }
  }
  return { s, base, index, snapshot };
}

describe("Azure canonical read bound to the configured physical namespace", () => {
  test("the namespaced projection is the shared one plus storage_namespace_sha256 only", () => {
    expect(SESSION_POINTERS_NAMESPACED_SQL).toBe(SESSION_POINTERS_SQL.replace("p.deleted_at\n", "p.deleted_at, p.storage_namespace_sha256\n"));
    expect(SESSION_POINTERS_SQL).not.toContain("storage_namespace_sha256");
  });

  test("indexed through the qualified RPC: the read role returns the stamp; same namespace is served", async () => {
    const w = await world();
    expect((await w.index(Object.assign(w.base, { storageNamespace: HERE }))).status).toBe("indexed");
    const [p] = (await readPointers().pointers(ID)) as NamespacedPointer[];
    expect([p!.storage_provider, p!.bucket, p!.storage_namespace_sha256]).toEqual(["azure", CONTAINER, HERE.storageNamespaceSha256]);
    const served = await w.snapshot(HERE);
    expect(served.ok).toBe(true);
    expect(served.calls.length).toBeGreaterThan(0);
    w.s.done();
  });

  test("same container and keys under another storage account: refused before any object call", async () => {
    const w = await world();
    await w.index(Object.assign(w.base, { storageNamespace: HERE }));
    expect(HERE.container).toBe(OTHER.container);
    expect(HERE.storageNamespaceSha256).not.toBe(OTHER.storageNamespaceSha256);
    const refused = await w.snapshot(OTHER);
    expect(refused).toEqual({ ok: false, reason: "pointer_namespace_mismatch", calls: [] });
    w.s.done();
  });

  test("a legacy NULL Azure pointer is unqualified: refused before any object call, never guessed", async () => {
    const w = await world();
    await w.index(Object.assign(w.base, { storageNamespace: HERE }));
    // A pre-062550 row: no stamp (simulated by clearing it with the namespace trigger off, as superuser).
    await supa.exec("ALTER TABLE sessions.session_index DISABLE TRIGGER USER; UPDATE sessions.session_index SET storage_namespace_sha256 = NULL; ALTER TABLE sessions.session_index ENABLE TRIGGER USER");
    const [p] = (await readPointers().pointers(ID)) as NamespacedPointer[];
    expect(p!.storage_namespace_sha256).toBeNull();
    expect(await w.snapshot(HERE)).toEqual({ ok: false, reason: "pointer_namespace_unqualified", calls: [] });
    w.s.done();
  });

  test("an Azure pointer is never indexed without the configured capability, or for another container", async () => {
    const w = await world();
    await expect(w.index(w.base)).rejects.toThrow("no configured storage namespace");
    const elsewhere = azureStorageNamespace({ account: "accounthere", container: "othercontainer" }, "96bulls");
    await expect(w.index(Object.assign(w.base, { storageNamespace: elsewhere }))).rejects.toThrow("no configured storage namespace");
    expect((await supa.query<{ n: number }>("SELECT count(*)::int n FROM sessions.session_index")).rows[0]!.n).toBe(0);
    w.s.done();
  });
});

describe("assertAzurePointerNamespaces / lockerStorageNamespace", () => {
  const row = (over: Partial<NamespacedPointer>) => ({ storage_provider: "azure", storage_namespace_sha256: HERE.storageNamespaceSha256, ...over }) as NamespacedPointer;
  const reason = (f: () => void) => { try { f(); return "ok"; } catch (e) { return (e as CanonicalReadError).reason; } };

  test("non-Azure Lockers are unchanged; non-Azure rows are left to canonical's provider check", () => {
    expect(reason(() => assertAzurePointerNamespaces([row({ storage_namespace_sha256: null })], undefined))).toBe("ok");
    expect(reason(() => assertAzurePointerNamespaces([row({ storage_provider: "s3", storage_namespace_sha256: null })], HERE))).toBe("ok");
    expect(reason(() => assertAzurePointerNamespaces([row({}), row({ storage_namespace_sha256: undefined })], HERE))).toBe("pointer_namespace_unqualified");
    expect(reason(() => assertAzurePointerNamespaces([row({ storage_namespace_sha256: HERE.storageNamespaceSha256.toUpperCase() })], HERE))).toBe("pointer_namespace_mismatch");
    expect(reason(() => assertAzurePointerNamespaces([row({})], { storageNamespaceSha256: "nope" }))).toBe("storage_namespace_invalid");
  });

  test("the Locker builds it from its own settings and key root, and needs PIPELINE_KEY_PREFIX on azure", () => {
    const env = { LOCKER_PROVIDER: "azure", LOCKER_BUCKET: CONTAINER, LOCKER_AZURE_ACCOUNT: "accounthere", LOCKER_AZURE_ACCOUNT_KEY: Buffer.from("k").toString("base64"), PIPELINE_KEY_PREFIX: "96bulls" };
    expect(lockerStorageNamespace(env)?.storageNamespaceSha256).toBe(HERE.storageNamespaceSha256);
    expect(lockerStorageNamespace({ ...env, PIPELINE_KEY_PREFIX: "/96bulls/" })?.storageNamespaceSha256).toBe(HERE.storageNamespaceSha256);
    expect(lockerStorageNamespace({ ...env, LOCKER_AZURE_ACCOUNT: "accountthere" })?.storageNamespaceSha256).toBe(OTHER.storageNamespaceSha256);
    expect(() => lockerStorageNamespace({ ...env, PIPELINE_KEY_PREFIX: "" })).toThrow("needs PIPELINE_KEY_PREFIX");
    expect(lockerStorageNamespace({ LOCKER_BUCKET: "b", LOCKER_ACCESS_KEY_ID: "a", LOCKER_SECRET_ACCESS_KEY: "b" })).toBeUndefined();
  });
});
