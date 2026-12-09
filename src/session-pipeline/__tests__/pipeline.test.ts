import { afterEach, beforeEach, describe, expect, spyOn, test } from "bun:test";
import { createHash } from "node:crypto";
import { zstdCompressSync } from "node:zlib";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { sha256Hex } from "../../../packages/object-store/src/crypto.ts";
import {
  computeContentSha256,
  manifestKey,
  objectKey,
  objectStoreManifestReader,
  prefixAllowed,
  prefixOrgResolver,
  rawChunkKey,
  type ChunkEntry,
  type ManifestReader,
  type ManifestV1,
  type ObjectStore,
  type RelayhistoryStreamRecord,
  type SessionLocation,
} from "../../shared/vendor.ts";
import type { HoopDb } from "../../shared/db.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { ClickHouseClient } from "../vendor/search-index/clickhouse.ts";
import type { IndexRow } from "../vendor/search-index/rows.ts";
import { EVENTS_TABLE, SESSION_STATE_TABLE } from "../vendor/search-index/schema.ts";
import { indexSearchScope, type SearchIndexDeps } from "../search-index.ts";
import { processBatch, type ConsumerDeps } from "../consumer.ts";
import * as pointerModule from "../pointer.ts";
import * as searchIndexModule from "../search-index.ts";
import { droppedFanout, type SessionScope } from "../pointer.ts";
import { memoryLock } from "./support.ts";
import { RECONCILE_DEADLINE_MS, createPipelineLambdaHandler, lambdaEnv, reconcileRecent, runtimeFromSecret, type Runtime } from "../lambda.ts";
import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { createSearchIndexRegistry } from "@rhc/adapters/defaults.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import { createPostgresSearchIndex, TENANT_SETTINGS_SQL, type TenantSqlRunner } from "@rhc/search-index/postgres.ts";
import { writerTransactionSql } from "../transaction-sql.ts";
import { createReadApi, AuthError } from "../../session-read-api/app.ts";
import type { SearchProjectionState } from "../search-adapter.ts";
import { postgresOutputFactsStore, type OutputFactsStore } from "../output-facts-store.ts";
import { lockerProvider } from "../../shared/locker-selection.ts";
import { requeueBody } from "../s3-events.ts";
import { latencyDigestWorkspacesFromEnv } from "../../shared/latency-digest.ts";

const TRACE = "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18";
const NOW = new Date("2026-11-01T12:00:00.000Z");
const AT = "2026-11-01T10:00:00.000Z";
const PREFIX = "96bulls/org_1";
const scope: SessionScope = { orgId: "org_1", workspaceId: "ws_1", harness: "claude", sessionId: "sess_1" };
const loc = (machineId: string): SessionLocation => ({
  prefix: PREFIX,
  workspaceId: scope.workspaceId,
  machineId,
  harness: scope.harness,
  sessionId: scope.sessionId,
  startDate: "2026-11-01",
});
const event = (record_id: string, revision: string, ts_ms: number, text: string, overrides: Partial<RelayhistoryStreamRecord> = {}): RelayhistoryStreamRecord => ({
  kind: "session_event",
  origin_id: "desktop-origin",
  record_id,
  revision,
  operation: "upsert",
  received_at: AT,
  payload: { ts_ms, text, role: "assistant" },
  ...overrides,
});

let root: string;
let store: ObjectStore;
let reader: ManifestReader;

beforeEach(async () => {
  const base = join(homedir(), ".agent-tmp");
  await mkdir(base, { recursive: true });
  root = await mkdtemp(join(base, "96bulls-session-pipeline-"));
  store = createFsStore({ root });
  reader = objectStoreManifestReader(store, { provider: "s3", bucket: "bucket" });
});

afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

/** Write one manifest (one chunk) for `machine` and return its key. */
async function writeSession(
  machine: string,
  records: RelayhistoryStreamRecord[],
  revision = 1,
  opts: { scrubbed?: boolean; extensions?: Record<string, unknown>; declaredRecords?:number|null; physicalSessionId?:string } = {},
) {
  const location = {...loc(machine),...(opts.physicalSessionId?{sessionId:opts.physicalSessionId}:{})};
  const source = new TextEncoder().encode(`${records.map((r) => JSON.stringify(r)).join("\n")}\n`);
  const stored = new Uint8Array(zstdCompressSync(source));
  const sha = await sha256Hex(source);
  const chunk: ChunkEntry = {
    seq: 0,
    epoch: 0,
    start_offset: 0,
    bytes: source.byteLength,
    stored_bytes: stored.byteLength,
    sha256: sha,
    sha256_8: sha.slice(0, 8),
    stored_sha256: await sha256Hex(stored),
    stored_raw_bytes: source.byteLength,
    raw_sha256: sha,
    compression: "zstd",
    records: opts.declaredRecords===null?undefined:opts.declaredRecords??records.length,
  };
  await store.put(rawChunkKey(location, chunk.seq, 0, sha, "ndjson"), stored, {});
  const manifest: ManifestV1 = {
    schema_v: 1,
    layout: "v1",
    trace_id: TRACE,
    revision,
    created_at: AT,
    updated_at: AT,
    session: { workspace_id: scope.workspaceId, machine_id: machine, harness: scope.harness, session_id: location.sessionId, started_at: AT },
    writer: { delivery_instance_id: machine, plugin_version: "test" },
    raw: {
      owner: machine,
      state: "open",
      updated_at: AT,
      format: "ndjson",
      compression: "zstd",
      chunk_count: 1,
      raw_bytes: chunk.bytes,
      stored_bytes: chunk.stored_bytes,
      content_sha256: await computeContentSha256([chunk]),
      epoch: 0,
      epochs: [{ epoch: 0, opened_at: AT, reason: "initial", first_seq: chunk.seq, opened_by: machine }],
      next_offset: source.byteLength,
      chunks: [chunk],
      ...(opts.scrubbed === false ? {} : { scrub: { ruleset: "relayhistory-scrub", version: 1 } }),
    },
    extensions: {
      "96bulls": { user_id: "user_1" },
      ...(opts.extensions ?? {}),
    },
  } as ManifestV1;
  const key = manifestKey(location);
  await store.put(objectKey(key), new TextEncoder().encode(JSON.stringify(manifest)), { contentType: "application/json" });
  return key;
}

/** An in-memory transcript_events table speaking the four statements the indexer sends. */
function fakeClickHouse() {
  const rows: IndexRow[] = [];
  const tsMs = (r: IndexRow) => Date.parse(`${r.ts.replace(" ", "T")}Z`);
  const identity = (r: IndexRow) => [r.org_id, r.workspace_id, tsMs(r), r.session_id, r.source, r.machine_id, r.kind, r.event_id].join("|");
  const final = () => {
    const latest = new Map<string, IndexRow>();
    for (const r of rows) {
      const held = latest.get(identity(r));
      if (!held || r.version >= held.version) latest.set(identity(r), r);
    }
    return [...latest.values()];
  };
  let failInsert = false;
  const commands: string[] = [];
  const state: { session_id: string; needs_full: number }[] = [];
  const sha = (v: string) => createHash("sha256").update(v).digest("hex");
  const ch: ClickHouseClient = {
    database: "test",
    async command(query, options?: { params?: Record<string, unknown> }) {
      commands.push(query);
      if (!query.startsWith("DELETE FROM")) throw new Error(`unexpected command ${query.slice(0, 30)}`);
      if (query.includes("{org:String}")) {
        const p = options!.params!;
        for (let i = rows.length - 1; i >= 0; i--) {
          const r = rows[i]!;
          if (r.org_id === p.org && r.workspace_id === p.workspace && r.source === p.source && (r.session_id === p.session || r.session_id === p.canonical)) rows.splice(i, 1);
        }
        return;
      }
      const tuples = [...query.matchAll(/\(('(?:[^'\\]|\\.)*'(?:,'(?:[^'\\]|\\.)*')*),(\d+)\)/g)].map((m) =>
        [...m[1]!.matchAll(/'((?:[^'\\]|\\.)*)'/g)].map((s) => s[1]!).concat(m[2]!),
      );
      for (const [org, session, ws, machine, source, kind, eventId, ms] of tuples) {
        for (let i = rows.length - 1; i >= 0; i--) {
          const r = rows[i]!;
          if (r.org_id === org && r.session_id === session && r.workspace_id === ws && r.machine_id === machine && r.source === source && r.kind === kind && sha(r.event_id) === eventId && tsMs(r) === Number(ms))
            rows.splice(i, 1);
        }
      }
    },
    async select<T>(query: string, options?: { params?: Record<string, unknown> }) {
      if (query.includes("search_ingest_state")) return [] as T[];
      const p = options!.params!;
      return final()
        .filter((r) => r.org_id === p.org && (r.session_id === p.session || r.session_id === p.canonical) && r.workspace_id === p.workspace && r.source === p.source && tsMs(r) >= Number(p.from))
        .slice(0, Number(p.limit))
        .map((r) => ({ workspace_id: r.workspace_id, session_id:r.session_id, machine_id: r.machine_id, source: r.source, kind: r.kind, event_id: r.event_id, ts_ms: tsMs(r), fingerprint: r.fingerprint })) as T[];
    },
    async insert(table, batch) {
      if (table === SESSION_STATE_TABLE) {
        state.push(...(batch as { session_id: string; needs_full: number }[]));
        return;
      }
      if (failInsert) throw Object.assign(new Error("boom"), { code: "241" });
      expect(table).toBe(EVENTS_TABLE);
      rows.push(...(batch as IndexRow[]));
    },
  };
  return { ch, rows, final, commands, state, fail: (on: boolean) => (failInsert = on) };
}

/** Supabase as the indexer sees it: the live pointer keys of the scope, plus a call log. */
function fakeSupabase(live: () => string[], busy: () => boolean = () => false, canonicalId:()=>string=()=>scope.sessionId) {
  const calls: string[] = [];
  const tx: SqlExecutor = {
    async query<R>(text: string) {
      calls.push(text.trim().replace(/\s+/g, " "));
      // This fake models the pre-recorded-title and pre-registration-ref catalog
      // schemas explicitly. Metadata denial/malformed rows remain production
      // errors, not a legacy fallback.
      if (text.includes("pg_catalog.pg_attribute") &&
          (text.includes("recorded_catalog_title") || text.includes("registration_ref")))
        return { rows: [{ supported: false }] as R[] };
      if (text.includes("pg_catalog.pg_attribute") && text.includes("task_title_event"))
        return { rows: [{ supported: false }] as R[] };
      if (text.includes("pg_catalog.pg_attribute") && text.includes("work_group_spawn_evidence_version"))
        return { rows: [{ version: false, projected_at: false }] as R[] };
      if (text.includes("pg_try_advisory_xact_lock")) return { rows: [{ ok: !busy() }] as R[] };
      if (text.includes("event_projection_sources")) return { rows: [{ written: true }] as R[] };
      if (text.includes("FROM sessions.session_index") && text.includes("deleted_at IS NULL"))
        return { rows: live().map((manifest_key) => ({ manifest_key, canonical_id:canonicalId() })) as R[] };
      if(text.includes("AS canonical_id FROM sessions.session_index"))return {rows:[{canonical_id:canonicalId()}] as R[]};
      if (text.includes("upsert_session_index")) return { rows: [{ applied: true, revision: "1" }] as R[] };
      return { rows: [] as R[] };
    },
  };
  return { tx, calls, transact: async <T>(work: (tx: SqlExecutor) => Promise<T>) => work(tx) };
}

/** The in-process PGlite as a superuser test database: one transaction per tenant call. */
const pgliteTenants = (db: PGlite): TenantSqlRunner => (orgId, workspaceId, work) =>
  db.transaction(async tx => { await tx.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]); return work(tx); });

function searchDeps(ch: ClickHouseClient, transact: SearchIndexDeps["transact"], limits?: SearchIndexDeps["limits"]): SearchIndexDeps {
  return { transact, reader, store, ch, prefixFor: (org) => `96bulls/${org}`, now: () => NOW, ...(limits ? { limits } : {}) };
}

test("registered Postgres projection serves the actual read API, fences stale writes, refuses partials and erases only its tenant", async () => {
  const db = new PGlite({ extensions: { pg_trgm } });
  await db.exec("CREATE EXTENSION pg_trgm");
  let keys = [await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "İstanbul hello"), event("r2", "1", Date.parse(AT) + 1, "hello two")])];
  const sb = fakeSupabase(() => keys);
  let complete = false, at = NOW;
  const state: SearchProjectionState = {
    async fromMs() { return 0; },
    async record(tx, actual, value) { expect(tx).toBe(sb.tx); expect(actual).toEqual(scope); complete = value.complete; },
    async partials(tenant) { expect(tenant).toEqual({ orgId: scope.orgId, workspaceId: scope.workspaceId }); return { sessions: complete ? [] : [scope.sessionId], overflow: false }; },
  };
  const registry = createSearchIndexRegistry();
  const adapter = composeSearchService({ registry, state: () => state }, { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: db }, "writer", pgliteTenants(db));
  const index = adapter.index;
  await index.ensureSchema(); // explicit test bootstrap, never service startup
  const deps: SearchIndexDeps = { transact: sb.transact, reader, store, adapter, prefixFor: org => `96bulls/${org}`, now: () => at };
  const tenant = { orgId: scope.orgId, workspaceId: scope.workspaceId };
  const query = () => index.query({ tenant, order: "asc", limit: 100 });
  const app = createReadApi({ adapter, completeSinceMs: 0,
    verify: async token => { if (token !== "fixture") throw new AuthError(401, "invalid_token", "invalid token"); return { ...tenant, userId: "user_1", scopes: ["rth:read"] }; },
    liveness: { async erased() { return new Set(); }, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: Date.parse(AT) }; }, async livePointerSessions(_o, _w, ids) { return new Set(ids); } },
  });
  const get = (path: string, auth = true) => app.request(path, { headers: auth ? { authorization: "Bearer fixture" } : {} });
  try {
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, inserted: 2 });
    expect((await query()).hits).toHaveLength(2);
    expect((await get(`/v1/events?workspace=${scope.workspaceId}&q=hello`, false)).status).toBe(401);
    expect((await get("/v1/events?workspace=other&q=hello")).status).toBe(403);
    const first = await get(`/v1/sessions/${scope.sessionId}/events?workspace=${scope.workspaceId}&limit=1`);
    expect(first.status).toBe(200);
    const page = await first.json() as any;
    expect(page.events).toHaveLength(1); expect(page.nextCursor).toBeString();
    const second = await get(`/v1/sessions/${scope.sessionId}/events?workspace=${scope.workspaceId}&limit=1&cursor=${encodeURIComponent(page.nextCursor)}`);
    expect((await second.json() as any).events[0].eventId).not.toBe(page.events[0].eventId);
    const search = await get(`/v1/events?workspace=${scope.workspaceId}&q=${encodeURIComponent("i̇stanbul")}&limit=10&org=other`);
    expect(search.status).toBe(200); expect((await search.json() as any).events).toHaveLength(1);
    const stored = await index.scanFingerprints({ ...tenant, source: scope.harness, sessionIds: [scope.sessionId] }, { fromMs: 0, limit: 100 });
    const original = (await query()).hits[0]!;
    await index.upsert([{ ...original, fingerprint: "newer", version: NOW.getTime() + 1, content: "newer", taskRefId: "", deliveryRecordId: "" }]);
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: false, inserted: 0, deleted: 0, reasons: ["search_version_conflict"] });
    expect((await get(`/v1/events?workspace=${scope.workspaceId}&q=hello`)).status).toBe(501);
    expect((await index.scanFingerprints({ ...tenant, source: scope.harness, sessionIds: [scope.sessionId] }, { fromMs: 0, limit: 100 })).rows).toHaveLength(stored.rows.length);
    at = new Date(NOW.getTime() + 2);
    keys = [await writeSession("srv_bb", [event("r1", "2", Date.parse(AT), "hello edited")], 2)];
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, inserted: 1, deleted: 1 });
    const current = (await query()).hits[0]!;
    await index.upsert([{ ...current, workspaceId: "other", fingerprint: "other", version: at.getTime(), taskRefId: "", deliveryRecordId: "" }]);
    keys = [await writeSession("srv_bb", [event("r1", "3", Date.parse(AT), "not scrubbed")], 3, { scrubbed: false })];
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: false, deleted: 0 });
    expect((await query()).hits).toHaveLength(1);
    keys = [];
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, reasons: ["erased"] });
    expect((await query()).hits).toHaveLength(0);
    expect((await index.query({ tenant: { ...tenant, workspaceId: "other" }, order: "asc", limit: 100 })).hits).toHaveLength(1);
  } finally { await db.close(); }
}, 30_000);

test("self-host output facts (RELAYHISTORY_SELFHOST_OUTPUT_FACTS): off calls no facts function; on writes them through the store on the pass's own transaction", async () => {
  const db = new PGlite({ extensions: { pg_trgm } });
  await db.exec("CREATE EXTENSION pg_trgm");
  let keys = [await writeSession("srv_of", [event("r1", "1", Date.parse(AT), "hello facts")])];
  const state: SearchProjectionState = { async fromMs() { return 0; }, async record() {}, async partials() { return { sessions: [], overflow: false }; } };
  const adapter = composeSearchService({ registry: createSearchIndexRegistry(), state: () => state }, { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: db }, "writer", pgliteTenants(db));
  await adapter.index.ensureSchema();
  const calls: Array<[string, SqlExecutor]> = [];
  const spy = (tx: SqlExecutor): OutputFactsStore => ({
    async previousState() { calls.push(["previousState", tx]); return { range: null, version: 0 }; },
    async reconcile(_s, input, v) { calls.push(["reconcile", tx]); expect(v).toBe(0); return { inserted: input.eventFacts.length + input.outputFacts.length, deleted: 0, complete: input.complete, reasons: input.reasons, applied: true }; },
    async recordState(_s, st) { calls.push(["recordState", tx]); expect(st.sourceVersion).toBe(0); return true; },
    async erase() { calls.push(["erase", tx]); },
    async schemaReady() { calls.push(["schemaReady", tx]); return { ready: true, present: true }; },
  });
  try {
    // Off (no store): no facts SQL at all, and no facts in the result.
    const off = fakeSupabase(() => keys);
    const offResult = await indexSearchScope(scope, { transact: off.transact, reader, store, adapter, prefixFor: org => `96bulls/${org}`, now: () => NOW });
    expect(offResult).toMatchObject({ complete: true });
    expect(offResult.outputFacts).toBeUndefined();
    expect(off.calls.some((c) => c.includes("output_facts"))).toBe(false);
    // On: the store is built from, and every call runs on, the pass's own transaction.
    const on = fakeSupabase(() => keys);
    const onResult = await indexSearchScope(scope, { transact: on.transact, reader, store, adapter, prefixFor: org => `96bulls/${org}`, now: () => NOW, outputFactsStore: spy });
    expect(onResult).toMatchObject({ complete: true, outputFacts: { complete: true } });
    expect(calls.map(([name]) => name)).toEqual(["previousState", "reconcile", "recordState"]);
    expect(calls.every(([, tx]) => tx === on.tx)).toBe(true);
    // The real Postgres store sends its SQL to that same executor.
    const real = fakeSupabase(() => keys);
    const realResult = await indexSearchScope(scope, { transact: real.transact, reader, store, adapter, prefixFor: org => `96bulls/${org}`, now: () => NOW, outputFactsStore: postgresOutputFactsStore });
    expect(real.calls.some((c) => c.includes("sessions.output_facts_reconcile("))).toBe(true);
    // The fake database answers no row: the store reads that as a stale refusal and records no state.
    expect(realResult.outputFacts?.reasons).toContain("output_facts_stale_source_version");
    expect(real.calls.some((c) => c.includes("sessions.output_facts_record_state("))).toBe(false);
    // Erasure deletes the scope's facts on the same transaction.
    calls.length = 0;
    keys = [];
    const gone = fakeSupabase(() => keys);
    expect(await indexSearchScope(scope, { transact: gone.transact, reader, store, adapter, prefixFor: org => `96bulls/${org}`, now: () => NOW, outputFactsStore: spy })).toMatchObject({ complete: true, reasons: ["erased"] });
    expect(calls.map(([name]) => name)).toEqual(["erase"]);
    expect(calls[0]![1]).toBe(gone.tx);
    // The ClickHouse flag and the Postgres store are exclusive.
    await expect(indexSearchScope(scope, { transact: gone.transact, reader, store, adapter, prefixFor: org => `96bulls/${org}`, outputFacts: true, outputFactsStore: spy })).rejects.toThrow();
  } finally { await db.close(); }
}, 30_000);

test("forced tenant RLS on transcript_events: a non-superuser writer's scope pass still writes and erases; readers see only their tenant; a tampered policy refuses bootstrap", async () => {
  const db = new PGlite({ extensions: { pg_trgm } });
  // Synthetic isolated roles only: PGlite's default login is a superuser,
  // which RLS never binds, so every bound statement below runs as one of these.
  await db.exec(`CREATE EXTENSION pg_trgm; CREATE ROLE search_owner; CREATE ROLE search_reader;
    DO $$ BEGIN EXECUTE format('GRANT CREATE ON DATABASE %I TO search_owner', current_database()); END $$`);
  const asOwner = async <T>(work: () => Promise<T>) => { await db.exec("SET ROLE search_owner"); try { return await work(); } finally { await db.exec("RESET ROLE"); } };
  const bootstrap = createPostgresSearchIndex({ client: db });
  await asOwner(async () => {
    await bootstrap.ensureSchema(); // the owner bootstrap: FORCE binds this owner too
    await bootstrap.ensureSchema(); // idempotent
    await db.exec("GRANT USAGE ON SCHEMA search_index TO search_reader; GRANT SELECT ON search_index.transcript_events TO search_reader");
  });
  let keys = [await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "hello one"), event("r2", "1", Date.parse(AT) + 1, "hello two")])];
  const sb = fakeSupabase(() => keys);
  const state: SearchProjectionState = {
    async fromMs() { return 0; },
    async record() {},
    async partials() { return { sessions: [], overflow: false }; },
  };
  // The writer runtime's binding (lambda.ts): index SQL joins the pass's one
  // transaction, here as the non-superuser owner. Metadata SQL stays on the fake.
  const writer = writerTransactionSql(db);
  const adapter = composeSearchService({ registry: createSearchIndexRegistry(), state: () => state }, { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: writer.sql }, "writer");
  const pass = <T>(work: () => Promise<T>) => db.transaction(async tx => { await tx.exec("SET LOCAL ROLE search_owner"); return writer.run(tx, work); });
  const deps: SearchIndexDeps = { transact: work => pass(() => sb.transact(work)), reader, store, adapter, prefixFor: org => `96bulls/${org}`, now: () => NOW };
  // The read service's runner (liveness.ts poolTenantRunner) as the read role.
  const tenantRunner: TenantSqlRunner = (orgId, workspaceId, work) => db.transaction(async tx => {
    await tx.exec("SET LOCAL ROLE search_reader");
    await tx.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]);
    return work(tx);
  });
  const readerIndex = createPostgresSearchIndex({ client: db, tenantRunner });
  const tenant = { orgId: scope.orgId, workspaceId: scope.workspaceId };
  const other = { orgId: "org_2", workspaceId: scope.workspaceId };
  const hits = async (t: typeof tenant) => (await readerIndex.query({ tenant: t, order: "asc", limit: 100 })).hits.map(h => [h.orgId, h.eventId]);
  const unfiltered = (role: string, settings?: typeof tenant) => db.transaction(async tx => {
    await tx.exec(`SET LOCAL ROLE ${role}`);
    if (settings) await tx.query(TENANT_SETTINGS_SQL, [settings.orgId, settings.workspaceId]);
    return (await tx.query<{ org_id: string }>("SELECT org_id FROM search_index.transcript_events ORDER BY org_id")).rows.map(r => r.org_id);
  });
  try {
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, inserted: 2 });
    const [first] = (await readerIndex.query({ tenant, order: "asc", limit: 1 })).hits;
    // One writer transaction, two tenants: each statement binds its own tenant.
    expect(await pass(() => adapter.index.upsert([
      { ...first!, ...other, eventId: "b1", fingerprint: "b1", version: 1, taskRefId: "", deliveryRecordId: "" },
      { ...first!, eventId: "a3", fingerprint: "a3", version: 1, taskRefId: "", deliveryRecordId: "" },
    ]))).toEqual({ written: 2 });
    expect((await hits(tenant)).map(([org]) => org)).toEqual([scope.orgId, scope.orgId, scope.orgId]);
    expect(await hits(other)).toEqual([["org_2", "b1"]]);
    // Without any WHERE clause the policy alone isolates: the reader sees only the
    // bound tenant, nothing with no settings, and FORCE binds the owner as well.
    expect(await unfiltered("search_reader", other)).toEqual(["org_2"]);
    expect(await unfiltered("search_reader")).toEqual([]);
    expect(await unfiltered("search_owner")).toEqual([]);
    expect(await unfiltered("search_reader", { ...tenant, workspaceId: "ws_other" })).toEqual([]);
    // A writer with no open transaction cannot carry the settings to its
    // statement. Every call throws rather than writing, reading or erasing
    // nothing: an erase that matched no row under RLS would lose the erasure.
    const unbound = { code: "unavailable", detail: "tenant_unbound" };
    const stored = async () => (await db.query<{ org_id: string }>("SELECT org_id FROM search_index.transcript_events ORDER BY org_id")).rows.length;
    const before = await stored();
    await expect(asOwner(() => bootstrap.upsert([{ ...first!, eventId: "loose", fingerprint: "loose", version: 1, taskRefId: "", deliveryRecordId: "" }]))).rejects.toMatchObject(unbound);
    await expect(asOwner(() => bootstrap.query({ tenant, order: "asc", limit: 10 }))).rejects.toMatchObject(unbound);
    await expect(asOwner(() => bootstrap.eraseScope({ ...tenant, source: scope.harness, sessionIds: [scope.sessionId] }))).rejects.toMatchObject(unbound);
    await expect(asOwner(() => bootstrap.deleteEvents(tenant, [first!]))).rejects.toMatchObject(unbound);
    expect(await stored()).toBe(before);
    // Settings bound to one tenant never admit a write that moves a row to another.
    await expect(db.transaction(async tx => {
      await tx.exec("SET LOCAL ROLE search_owner");
      await tx.query(TENANT_SETTINGS_SQL, [tenant.orgId, tenant.workspaceId]);
      await tx.query("UPDATE search_index.transcript_events SET org_id = 'org_2'");
    })).rejects.toMatchObject({ code: "42501" });
    // Erasure through the pass removes only this tenant's scope.
    keys = [];
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, reasons: ["erased"] });
    expect(await hits(tenant)).toEqual([]);
    expect(await hits(other)).toEqual([["org_2", "b1"]]);
    // Drift is refused at bootstrap: an added permissive policy, a rewritten
    // tenant_only, a narrowed command. Lifting FORCE is re-forced, then verified.
    for (const [tamper, undo] of [
      ["CREATE POLICY extra ON search_index.transcript_events USING (true)", "DROP POLICY extra ON search_index.transcript_events"],
      ["ALTER POLICY tenant_only ON search_index.transcript_events USING (true)", "DROP POLICY tenant_only ON search_index.transcript_events"],
      ["DROP POLICY tenant_only ON search_index.transcript_events; CREATE POLICY tenant_only ON search_index.transcript_events FOR SELECT USING (org_id = current_setting('bulls96_read.org_id', true) AND workspace_id = current_setting('bulls96_read.workspace_id', true))", "DROP POLICY tenant_only ON search_index.transcript_events"],
    ] as const) {
      await db.exec(tamper);
      await expect(asOwner(() => bootstrap.ensureSchema())).rejects.toMatchObject({ code: "schema_missing", detail: "tenant_policy_mismatch" });
      await db.exec(undo);
      await asOwner(() => bootstrap.ensureSchema());
    }
    await db.exec("ALTER TABLE search_index.transcript_events NO FORCE ROW LEVEL SECURITY");
    await asOwner(() => bootstrap.ensureSchema());
    expect((await db.query("SELECT relforcerowsecurity AS forced FROM pg_class WHERE oid = 'search_index.transcript_events'::regclass")).rows).toEqual([{ forced: true }]);
    expect(await hits(other)).toEqual([["org_2", "b1"]]);
    // The reason the read service refuses a superuser login: RLS never binds it.
    expect(await unfiltered("postgres")).toEqual(["org_2"]);
  } finally { await db.close(); }
}, 30_000);

for (const failure of ["none", "throw", "invalid count"] as const) {
  test(`portable reconciliation batches 5001 stale positions with second-batch failure: ${failure}`, async () => {
    const db = new PGlite({ extensions: { pg_trgm } });
    await db.exec("CREATE EXTENSION pg_trgm");
    const keys = [await writeSession("srv_bb", [event("current", "1", Date.parse(AT), "current")])];
    const sb = fakeSupabase(() => keys);
    const records: boolean[] = [];
    let metadataWrites = 0;
    const state: SearchProjectionState = {
      async fromMs() { return 0; },
      async record(_tx, _scope, value) { records.push(value.complete); },
      async partials() { return { sessions: records.at(-1) === true ? [] : [scope.sessionId], overflow: false }; },
    };
    const adapter = composeSearchService({ registry: createSearchIndexRegistry(), state: () => state }, { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: db }, "writer", pgliteTenants(db));
    const tenant = { orgId: scope.orgId, workspaceId: scope.workspaceId };
    const deps: SearchIndexDeps = {
      transact: sb.transact, reader, store, adapter, prefixFor: org => `96bulls/${org}`, now: () => NOW,
      async writeEvents() { metadataWrites++; return { written: true }; },
      async writeCatalog() { return { written: true }; },
    };
    try {
      await adapter.index.ensureSchema(); // in-process test database only
      expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, inserted: 1 });
      const current = (await adapter.index.query({ tenant, order: "asc", limit: 1 })).hits[0]!;
      const stale = Array.from({ length: 5001 }, (_, i) => ({ ...current, eventId: `stale-${i}`, fingerprint: `stale-${i}`, version: NOW.getTime(), taskRefId: "", deliveryRecordId: "" }));
      await adapter.index.upsert(stale.slice(0, 5000));
      await adapter.index.upsert(stale.slice(5000));
      records.length = 0;
      metadataWrites = 0;
      const deleteEvents = adapter.index.deleteEvents.bind(adapter.index);
      const sizes: number[] = [];
      adapter.index.deleteEvents = async (actualTenant, positions) => {
        expect(actualTenant).toEqual(tenant);
        sizes.push(positions.length);
        if (sizes.length === 2 && failure === "throw") throw new Error("second batch failed");
        const result = await deleteEvents(actualTenant, positions);
        if (sizes.length === 2 && failure === "invalid count") return { deleted: positions.length + 1 };
        return result;
      };
      const scan = () => adapter.index.scanFingerprints({ ...tenant, source: scope.harness, sessionIds: [scope.sessionId] }, { fromMs: 0, limit: 10_000 });
      if (failure === "none") {
        expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, inserted: 0, deleted: 5001 });
        expect(sizes).toEqual([5000, 1]);
        expect(records).toEqual([true]);
        expect(metadataWrites).toBe(1);
        expect((await scan()).rows.map(row => row.eventId)).toEqual([current.eventId]);
        return;
      }
      await expect(indexSearchScope(scope, deps)).rejects.toThrow(failure === "throw" ? "second batch failed" : "search delete result invalid");
      expect(sizes).toEqual([5000, 1]);
      // Index calls may commit independently of metadata. A failed later batch
      // must never advance completeness; a fresh retry rescans what remains.
      expect(records).toEqual([]);
      expect(metadataWrites).toBe(0);
      expect(await state.partials(tenant, { limit: 10 })).toEqual({ sessions: [scope.sessionId], overflow: false });
      expect((await scan()).rows).toHaveLength(failure === "throw" ? 2 : 1);
      expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true, inserted: 0, deleted: failure === "throw" ? 1 : 0 });
      expect(sizes).toEqual(failure === "throw" ? [5000, 1, 1] : [5000, 1]);
      expect(records).toEqual([true]);
      expect(metadataWrites).toBe(1);
      expect((await scan()).rows.map(row => row.eventId)).toEqual([current.eventId]);
    } finally { await db.close(); }
  }, 30_000);
}

describe("search index from S3", () => {
  test("direct canonical machine identity survives physical key encoding",async()=>{
    const machine="machine:1";
    const key=await writeSession("machine_1",[event("e1","1",Date.parse(AT),"direct",{kind:"convergence_event",origin_id:"machine:"+machine,payload:{source:scope.harness,session_id:scope.sessionId,machine_id:machine,user_id:"user_1",event_id:"e1",kind:"prompt",ts:AT,content:"direct"}})],1,{extensions:{"96bulls":{user_id:"user_1",canonical_machine_id:machine}}});
    const sb=fakeSupabase(()=>[key]),ch=fakeClickHouse();
    expect(await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).toMatchObject({complete:true,inserted:1});
    expect(ch.final()[0]?.machine_id).toBe(machine);
    expect(await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).toMatchObject({complete:true,inserted:0,deleted:0});
  });
  test.each([null,0])("actual record counts enforce the scope bound when declared records is %s",async declaredRecords=>{
    const key=await writeSession("srv_bb",[event("r1","1",Date.parse(AT),"one"),event("r2","1",Date.parse(AT),"two")],1,{declaredRecords});
    const sb=fakeSupabase(()=>[key]),ch=fakeClickHouse();
    expect(await indexSearchScope(scope,searchDeps(ch.ch,sb.transact,{maxScopeEvents:1}))).toMatchObject({complete:false,partial:true,reasons:["scope_too_large"],inserted:0});
    expect(ch.final()).toHaveLength(0);
  });

  test("migrates encoded physical delivery IDs to public canonical IDs and reconciles/erases both exactly", async () => {
    const ch=fakeClickHouse();
    let keys=[await writeSession("srv_bb",[event("r1","1",Date.parse(AT),"canonical transcript")])];
    let canonicalId=scope.sessionId;
    const sb=fakeSupabase(()=>keys,()=>false,()=>canonicalId);
    await indexSearchScope(scope,searchDeps(ch.ch,sb.transact));
    expect(ch.final().map(r=>r.session_id)).toEqual([scope.sessionId]);
    canonicalId="sess:1"; // layoutComponent("sess:1") === "sess_1"
    keys=[await writeSession("srv_bb",[event("r1","1",Date.parse(AT),"canonical transcript")],2,{extensions:{"96bulls":{user_id:"user_1",canonical_session_id:canonicalId}}})];
    expect(await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).toMatchObject({inserted:1,deleted:1,complete:true});
    expect(ch.final().filter(r=>r.session_id===canonicalId).map(r=>r.content)).toEqual(["canonical transcript"]);
    expect(ch.final().filter(r=>r.session_id===scope.sessionId)).toHaveLength(0);
    expect(await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).toMatchObject({inserted:0,deleted:0,complete:true});
    // A stale physical copy must be removed even when its canonical copy is current.
    ch.rows.push({...ch.final()[0]!,session_id:scope.sessionId});
    expect(await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).toMatchObject({inserted:0,deleted:1,complete:true});
    expect(ch.final()).toHaveLength(1);
    keys=[];
    expect(await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).toMatchObject({complete:true,reasons:["erased"]});
    expect(ch.final()).toHaveLength(0);
    expect(ch.state.filter(r=>r.session_id===canonicalId).at(-1)?.needs_full).toBe(0);
    expect(ch.state.filter(r=>r.session_id===scope.sessionId).at(-1)?.needs_full).toBe(0);
  });

  test("writes complete canonical event metadata once across duplicate manifest copies", async () => {
    const a = await writeSession("export", [
      event("r1", "1", Date.parse(AT), "text"),
    ]);
    const b = await writeSession("live", [
      event("r1", "1", Date.parse(AT), "text"),
    ]);
    const sb = fakeSupabase(() => [a, b]);
    const ch = fakeClickHouse();
    const writes: unknown[] = [];
    const deps = {
      ...searchDeps(ch.ch, sb.transact),
      writeEvents: async (_tx: unknown, _key: unknown, input: unknown) => {
        writes.push(input);
        return { written: true };
      },
    };
    expect(await indexSearchScope(scope, deps)).toMatchObject({
      complete: true,
    });
    expect(writes).toHaveLength(1);
    expect(writes[0]).toMatchObject({
      events: {
        eventCount: "1",
        kinds: ["session_event"],
        reasoningTokens: "0",
      },
      sources: [
        { manifestKey: a, revision: "1" },
        { manifestKey: b, revision: "1" },
      ],
    });
    await store.delete(objectKey(b));
    writes.length = 0;
    expect(await indexSearchScope(scope, deps)).toMatchObject({
      complete: false,
    });
    expect(writes).toHaveLength(0);
  });
  test("conflicting pointer aliases never bypass admitted canonical manifest identity", async () => {
    const manifest = await writeSession("srv_bb", [event("r1","1",Date.parse(AT),"text")]);
    const sb=fakeSupabase(()=>[manifest],undefined,()=>"unrelated-canonical");const ch=fakeClickHouse();
    const writes:unknown[]=[];
    const deps={...searchDeps(ch.ch,sb.transact),writeEvents:async(_db:unknown,_key:unknown,input:unknown)=>{writes.push(input);return {written:true};}};
    expect(await indexSearchScope(scope,deps)).toMatchObject({complete:false});expect(writes).toHaveLength(0);
  });
  test("writes project/repository catalog only after a complete canonical scope projection", async () => {
    const sessionRecord: RelayhistoryStreamRecord = {
      kind: "session",
      origin_id: "desktop-origin",
      record_id: "session-1",
      revision: "1",
      operation: "upsert",
      received_at: AT,
      payload: {
        project_key: "github.com/acme/widgets",
        project_key_method: "git_remote",
        repo_url: "git@github.com:acme/widgets.git",
        git_branch: "main",
        agent_name: "codex",
        models_json: ["gpt-5"],
      },
    };
    let keys = [
      await writeSession("srv_bb", [sessionRecord], 1, {
        extensions: {
          "96bulls": {
            user_id: "user_1",
            canonical_session_id: "sess:1",
          },
        },
      }),
    ];
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => keys,undefined,()=>"sess:1");
    const writes: Array<{
      key: Parameters<NonNullable<SearchIndexDeps["writeCatalog"]>>[1];
      catalog: Parameters<NonNullable<SearchIndexDeps["writeCatalog"]>>[2];
    }> = [];
    const deps: SearchIndexDeps = {
      ...searchDeps(ch.ch, sb.transact),
      writeCatalog: async (_db, key, catalog) => {
        writes.push({ key, catalog });
        return { written: true };
      },
    };
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: true });
    expect(writes).toHaveLength(1);
    expect(writes[0]).toMatchObject({
      key: { sessionId: "sess:1" },
      catalog: {
        projectKey: "github.com/acme/widgets",
        projectId: "acme/widgets",
        gitRepo: "git@github.com:acme/widgets.git",
        gitBranch: "main",
        agentNames: ["codex"],
      },
    });

    keys = [...keys, manifestKey(loc("srv_missing"))];
    expect(await indexSearchScope(scope, deps)).toMatchObject({ complete: false });
    expect(writes).toHaveLength(1);
  });

  test("two manifests carrying the same delivery records index each event once, by its Neon identity", async () => {
    const records = [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "first"), event("r2", "1", Date.parse("2026-11-01T10:00:02Z"), "second")];
    const exporter = await writeSession("delivery_aa", records);
    const live = await writeSession("srv_bb", [...records, event("r3", "1", Date.parse("2026-11-01T10:00:03Z"), "third")]);
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => [exporter, live]);

    const first = await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    expect(first).toMatchObject({ manifests: 2, rows: 3, inserted: 3, deleted: 0, complete: true });
    const machines = new Set(ch.final().map((r) => r.machine_id));
    expect(machines.size).toBe(1);
    expect([...machines][0]).toMatch(/^delivery:[0-9a-f]{32}$/);
    expect(ch.final().map((r) => r.content).sort()).toEqual(["first", "second", "third"]);
    expect(ch.final().every((r) => r.org_id === "org_1" && r.user_id === "user_1" && r.fingerprint.startsWith("s3"))).toBe(true);
    // The pointer listing ran under the scope's advisory lock.
    expect(sb.calls.some((c) => c.startsWith("SELECT pg_try_advisory_xact_lock"))).toBe(true);

    // Replay: nothing changes.
    expect(await indexSearchScope(scope, searchDeps(ch.ch, sb.transact))).toMatchObject({ inserted: 0, deleted: 0, complete: true });
  });

  test("rows of kinds S3 never carries survive a complete pass; erasure still removes them", async () => {
    const ch = fakeClickHouse();
    let keys = [await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "one")])];
    const sb = fakeSupabase(() => keys);
    await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    // A row written by another ingest path (Neon tail) in a kind the exported stream never carries.
    const base = ch.final()[0]!;
    ch.rows.push({ ...base, kind: "tool_result", event_id: "tail:tr1", fingerprint: "neon-x" });
    // A stale activity-kind row S3 no longer has is still removed.
    ch.rows.push({ ...base, event_id: "tail:stale", fingerprint: "neon-y" });
    expect(await indexSearchScope(scope, searchDeps(ch.ch, sb.transact))).toMatchObject({ complete: true, deleted: 1 });
    expect(ch.final().some((r) => r.kind === "tool_result" && r.event_id === "tail:tr1")).toBe(true);
    expect(ch.final().some((r) => r.event_id === "tail:stale")).toBe(false);
    keys = [];
    expect(await indexSearchScope(scope, searchDeps(ch.ch, sb.transact))).toMatchObject({ complete: true, reasons: ["erased"] });
    expect(ch.final()).toHaveLength(0);
  });

  test("a retracted record, an edit and an erasure propagate; an incomplete read never deletes", async () => {
    const t = (s: number) => Date.parse(`2026-11-01T10:00:0${s}Z`);
    let keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one"), event("r2", "1", t(2), "two")])];
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => keys);
    await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    expect(ch.final()).toHaveLength(2);

    // Revision 2: r1 edited, r2 deleted at the source.
    keys = [
      await writeSession(
        "srv_bb",
        [event("r1", "1", t(1), "one"), event("r2", "1", t(2), "two"), event("r1", "2", t(1), "one, edited"), event("r2", "2", t(2), "two", { operation: "delete", payload: null })],
        2,
      ),
    ];
    expect(await indexSearchScope(scope, searchDeps(ch.ch, sb.transact))).toMatchObject({ inserted: 1, deleted: 1, complete: true });
    expect(ch.final().map((r) => r.content)).toEqual(["one, edited"]);

    // A live pointer whose manifest is gone (its delete is in flight): no deletes.
    const ghost = manifestKey(loc("srv_gone"));
    keys = [...keys, ghost];
    const beforeMissing = sb.calls.length;
    expect(await indexSearchScope(scope, searchDeps(ch.ch, sb.transact))).toMatchObject({ complete: false, deleted: 0, reasons: ["manifest_missing"] });
    expect(ch.final()).toHaveLength(1);
    const missingCalls = sb.calls.slice(beforeMissing);
    expect(missingCalls.some((sql) => sql.includes("event_projection_ready=false"))).toBe(true);
    expect(ch.state.at(-1)?.needs_full).toBe(1);

    // Erasure: no live pointer left, every row of the scope goes.
    keys = [];
    expect(await indexSearchScope(scope, searchDeps(ch.ch, sb.transact))).toMatchObject({ complete: true, reasons: ["erased"] });
    expect(ch.final()).toHaveLength(0);
  });

  test("an erasure removes every row of the scope however large it is, without listing (review M2)", async () => {
    const t = (s: number) => Date.parse(`2026-11-01T10:00:0${s}Z`);
    let keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one"), event("r2", "1", t(2), "two"), event("r3", "1", t(3), "three")])];
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => keys);
    await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    // An old row outside the index window, as the Neon backfill may have left.
    ch.rows.push({ ...ch.final()[0]!, event_id: "old", ts: "2026-08-01 00:00:00.000" });
    // Another session's rows are untouched.
    ch.rows.push({ ...ch.final()[0]!, session_id: "other" });
    keys = [];
    const result = await indexSearchScope(scope, searchDeps(ch.ch, sb.transact, { maxRows: 1 }));
    expect(result).toMatchObject({ complete: true, reasons: ["erased"] });
    expect(ch.final().map((r) => r.session_id)).toEqual(["other"]);
  });

  test("an unscrubbed manifest is an incomplete read: rows from an earlier revision stay (review M1)", async () => {
    const t = (s: number) => Date.parse(`2026-11-01T10:00:0${s}Z`);
    let keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one")])];
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => keys);
    await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one")], 2, { scrubbed: false })];
    expect(await indexSearchScope(scope, searchDeps(ch.ch, sb.transact))).toMatchObject({ complete: false, deleted: 0, reasons: ["manifest_unscrubbed"] });
    expect(ch.final()).toHaveLength(1);
  });

  test("a manifest whose body names another session is not read and deletes nothing (review L1)", async () => {
    const t = (s: number) => Date.parse(`2026-11-01T10:00:0${s}Z`);
    let keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one")])];
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => keys);
    await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    // Overwrite the manifest at srv_bb's key with a body naming machine srv_other.
    const key = keys[0]!;
    const body = JSON.parse(new TextDecoder().decode(await new Response((await store.getObject(objectKey(key))).body).arrayBuffer()));
    body.session.machine_id = "srv_other";
    await store.put(objectKey(key), new TextEncoder().encode(JSON.stringify(body)), { contentType: "application/json" });
    const result = await indexSearchScope(scope, { ...searchDeps(ch.ch, sb.transact), reader: { ...reader, read: async (k) => ({ manifest: JSON.parse(new TextDecoder().decode(await new Response((await store.getObject(objectKey(k))).body).arrayBuffer())) }) } });
    expect(result).toMatchObject({ complete: false, deleted: 0, inserted: 0, reasons: ["manifest_key_mismatch"] });
    expect(ch.final()).toHaveLength(1);
  });

  test("unscrubbed raw is never read or indexed; events outside the window are skipped", async () => {
    const quarantined = await writeSession("srv_q", [event("q1", "1", Date.parse("2026-11-01T10:00:01Z"), "secret-ish")], 1, { scrubbed: false });
    const old = await writeSession("delivery_old", [event("o1", "1", Date.parse("2026-09-01T10:00:00Z"), "too old")]);
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => [quarantined, old]);
    const result = await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    expect(result).toMatchObject({ inserted: 0, reasons: ["manifest_unscrubbed"] });
    expect(ch.final()).toHaveLength(0);
  });
});

describe("search index: a bad read never deletes (review #2 L-a)", () => {
  const t = (s: number) => Date.parse(`2026-11-01T10:00:0${s}Z`);
  /** Index r1 + r2, then rewrite the session so that r2 is retracted; `spoil` makes that read bad. */
  async function retractedAfter(spoil: (key: string) => Promise<void>, limits?: SearchIndexDeps["limits"]) {
    let keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one"), event("r2", "1", t(2), "two")])];
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => keys);
    await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    expect(ch.final()).toHaveLength(2);
    keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one")], 2)];
    await spoil(keys[0]!);
    const result = await indexSearchScope(scope, searchDeps(ch.ch, sb.transact, limits));
    return { result, ch };
  }
  const chunkKeyOf = async (key: string) => {
    const listed = await store.list(objectKey(key.replace(/\/manifest\.json$/, "/raw")));
    return listed.items.map((i) => i.key)[listed.items.length - 1]!;
  };

  test("control: a good read deletes the retracted row", async () => {
    const { result, ch } = await retractedAfter(async () => {});
    expect(result).toMatchObject({ complete: true, deleted: 1 });
    expect(ch.final()).toHaveLength(1);
    expect(ch.state.at(-1)).toMatchObject({ needs_full: 0 });
  });

  test("an unreadable manifest (a chunk with the wrong digest)", async () => {
    const { result, ch } = await retractedAfter(async (key) => {
      await store.put(await chunkKeyOf(key), new Uint8Array(zstdCompressSync(new TextEncoder().encode("tampered\n"))), {});
    });
    expect(result).toMatchObject({ complete: false, deleted: 0, reasons: ["chunk_digest_mismatch"] });
    expect(ch.final()).toHaveLength(2);
    expect(ch.state.at(-1)).toMatchObject({ needs_full: 1 });
  });

  test("a projection error (a convergence_event line that is not this session's)", async () => {
    const { result, ch } = await retractedAfter(async () => {
      await writeSession("srv_bb", [event("r1", "1", t(1), "one"), event("x", "1", t(3), "x", { kind: "convergence_event", origin_id: "machine:elsewhere", payload: { source: "claude", session_id: "other", machine_id: "elsewhere", user_id: "u", event_id: "x", ts: AT } })], 2);
    });
    expect(result).toMatchObject({ complete: false, deleted: 0 });
    expect(result.reasons).toContain("relayhistory_event_identity");
    expect(ch.final()).toHaveLength(2);
  });

  test("a fold error (two copies of one revision that differ)", async () => {
    let keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one"), event("r2", "1", t(2), "two")])];
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => keys);
    await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    keys = [await writeSession("srv_bb", [event("r1", "1", t(1), "one")], 2), await writeSession("delivery_aa", [event("r1", "1", t(1), "one, but different")])];
    const result = await indexSearchScope(scope, searchDeps(ch.ch, sb.transact));
    expect(result).toMatchObject({ complete: false, deleted: 0, reasons: ["relayhistory_revision_conflict"] });
    expect(ch.final().map((r) => r.event_id)).toContain(ch.final().find((r) => r.content === "two")!.event_id);
  });

  test("a truncated ClickHouse read of a live session", async () => {
    const { result, ch } = await retractedAfter(async () => {}, { maxRows: 1 });
    expect(result).toMatchObject({ complete: false, deleted: 0, reasons: ["clickhouse_truncated"] });
    expect(ch.final()).toHaveLength(2);
  });

  test("a session over the size bounds is marked partial: nothing read, written or deleted (new requirement)", async () => {
    for (const limits of [{ maxScopeBytes: 64 }, { maxScopeEvents: 0 }]) {
      const { result, ch } = await retractedAfter(async () => {}, limits);
      expect(result).toMatchObject({ partial: true, complete: false, inserted: 0, deleted: 0, reasons: ["scope_too_large"] });
      expect(ch.final()).toHaveLength(2);
      expect(ch.state.at(-1)).toMatchObject({ session_id: "sess_1", needs_full: 1 });
    }
  });
});

describe("search index: a busy session is requeued, not waited on (review #2 N2)", () => {
  test("a pass that finds the session's search lock held does nothing and re-enqueues its manifest", async () => {
    const key = await writeSession("srv_bb", [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "hello")]);
    const ch = fakeClickHouse();
    let busy = true;
    const sb = fakeSupabase(() => [key], () => busy);
    const requeued: string[] = [];
    const db = { ...sb.tx, pool: undefined, end: async () => {} } as unknown as HoopDb;
    const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
    const deps: ConsumerDeps = {
      pointer: { db, lock: memoryLock(), reader, exists: async (k) => (await store.head(objectKey(k))) !== undefined, orgs: prefixOrgResolver, allowPrefix: (prefix, org) => prefixAllowed(bindings, prefix, org), fanout: droppedFanout },
      search: searchDeps(ch.ch, sb.transact),
      requeue: async (k) => void requeued.push(k),
    };
    const put = JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", eventTime: AT, s3: { bucket: { name: "bucket" }, object: { key, eTag: "e", sequencer: "01" } } }] });
    expect((await processBatch([{ messageId: "m", body: put }], deps)).batchItemFailures).toEqual([]);
    expect(requeued).toEqual([key]);
    expect(ch.final()).toHaveLength(0);
    busy = false;
    await processBatch([{ messageId: "m2", body: put }], deps);
    expect(ch.final()).toHaveLength(1);
  });
});

describe("low-priority lane: a superseded event's passes leave the live lane (ConsumerDeps.lowPriority)", () => {
  const put = (key: string, eTag: string, sequencer = "01") =>
    JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", eventTime: AT, s3: { bucket: { name: "bucket" }, object: { key, eTag, sequencer } } }] });
  async function lane(opts: { lowPriority?: boolean; failHandoff?: boolean } = {}) {
    const key = await writeSession("srv_bb", [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "hello")]);
    const etag = (await reader.read(key))!.etag!;
    const ch = fakeClickHouse();
    const sb = fakeSupabase(() => [key]);
    const handedOff: string[] = [];
    const db = { ...sb.tx, pool: undefined, end: async () => {} } as unknown as HoopDb;
    const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
    const deps: ConsumerDeps = {
      pointer: { db, lock: memoryLock(), reader, exists: async (k) => (await store.head(objectKey(k))) !== undefined, orgs: prefixOrgResolver, allowPrefix: (prefix, org) => prefixAllowed(bindings, prefix, org), fanout: droppedFanout },
      search: searchDeps(ch.ch, sb.transact),
      requeue: async () => { throw new Error("no requeue expected"); },
      ...(opts.lowPriority === false ? {} : { lowPriority: async (k: string) => { if (opts.failHandoff) throw new Error("sqs down"); handedOff.push(k); } }),
    };
    const upserts = () => sb.calls.filter((c) => c.includes("upsert_session_index")).length;
    return { key, etag, ch, deps, handedOff, upserts };
  }

  test("superseded (the manifest was rewritten since the event): pointer written here, search handed off, message done", async () => {
    const l = await lane();
    expect(l.etag).not.toBe("stale");
    expect((await processBatch([{ messageId: "m", body: put(l.key, "stale") }], l.deps)).batchItemFailures).toEqual([]);
    expect(l.handedOff).toEqual([l.key]);
    expect(l.upserts()).toBe(1);
    expect(l.ch.final()).toHaveLength(0);
  });

  test("the current event (its ETag is the manifest's, quoted or not) runs on the live lane and hands nothing off", async () => {
    for (const quoted of [false, true]) {
      const l = await lane();
      await processBatch([{ messageId: "m", body: put(l.key, quoted ? `"${l.etag}"` : l.etag) }], l.deps);
      expect(l.handedOff).toEqual([]);
      expect(l.ch.final()).toHaveLength(1);
    }
  });

  test("one current event of the scope in the batch keeps the whole scope on the live lane", async () => {
    const l = await lane();
    await processBatch([{ messageId: "a", body: put(l.key, "stale", "01") }, { messageId: "b", body: put(l.key, l.etag, "02") }], l.deps);
    expect(l.handedOff).toEqual([]);
    expect(l.ch.final()).toHaveLength(1);
  });

  test("a busy requeue (key-only), a current or a stale-ETag reconcile coalesced with a stale sequenced PUT keeps the pass live, in either order", async () => {
    const reconcile = (key: string, etag?: string) => JSON.stringify({ reconcile: { key, ...(etag ? { etag } : {}) } });
    for (const etagOf of [() => undefined, (l: { etag: string }) => l.etag, () => "older"] as const)
      for (const reconcileFirst of [false, true]) {
        const l = await lane();
        const stale = { messageId: "put", body: put(l.key, "stale", "05") };
        const rec = { messageId: "rec", body: reconcile(l.key, etagOf(l)) };
        const res = await processBatch(reconcileFirst ? [rec, stale] : [stale, rec], l.deps);
        expect(res.batchItemFailures).toEqual([]);
        expect(l.handedOff).toEqual([]);
        expect(l.upserts()).toBe(1);
        expect(l.ch.final()).toHaveLength(1);
      }
  });

  test("a scheduled reconcile body stays live even when its listed ETag is stale (the safety net never moves)", async () => {
    const l = await lane();
    expect((await processBatch([{ messageId: "rec", body: JSON.stringify({ reconcile: { key: l.key, etag: "older", version: "v1" } }) }], l.deps)).batchItemFailures).toEqual([]);
    expect(l.handedOff).toEqual([]);
    expect(l.ch.final()).toHaveLength(1);
  });

  test("control: two stale sequenced PUTs for the key are handed off together, in either order", async () => {
    for (const newerFirst of [false, true]) {
      const l = await lane();
      const a = { messageId: "a", body: put(l.key, "stale-a", "05") }, b = { messageId: "b", body: put(l.key, "stale-b", "06") };
      expect((await processBatch(newerFirst ? [b, a] : [a, b], l.deps)).batchItemFailures).toEqual([]);
      expect(l.handedOff).toEqual([l.key]);
      expect(l.upserts()).toBe(1);
      expect(l.ch.final()).toHaveLength(0);
    }
  });

  test("never handed off: an event without an ETag (requeue, reconcile) or without the lane", async () => {
    const l = await lane();
    await processBatch([{ messageId: "m", body: JSON.stringify({ reconcile: { key: l.key } }) }], l.deps);
    expect(l.handedOff).toEqual([]);
    expect(l.ch.final()).toHaveLength(1);
    const off = await lane({ lowPriority: false });
    expect((await processBatch([{ messageId: "m", body: put(off.key, "stale") }], off.deps)).batchItemFailures).toEqual([]);
    expect(off.ch.final()).toHaveLength(1);
  });

  test("a failed handoff runs the pass on the live lane instead (never worse than without the lane)", async () => {
    const l = await lane({ failHandoff: true });
    expect((await processBatch([{ messageId: "m", body: put(l.key, "stale") }], l.deps)).batchItemFailures).toEqual([]);
    expect(l.ch.final()).toHaveLength(1);
  });

  test("a superseded event whose pointer stage failed is retried, not handed off", async () => {
    const l = await lane();
    const failing = { ...l.deps, pointer: { ...l.deps.pointer, orgs: { orgFor: async () => { throw new Error("db down"); } } } } as unknown as ConsumerDeps;
    expect((await processBatch([{ messageId: "m", body: put(l.key, "stale") }], failing)).batchItemFailures).toEqual([{ itemIdentifier: "m" }]);
    expect(l.handedOff).toEqual([]);
  });
});

describe("streamed reconcile on the Lambda: one streamed scope per invocation, within the context's deadline (issue 610 L3 D1)", () => {
  const T0 = Date.parse("2026-11-01T10:00:01Z");
  const put = (key: string) => JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", eventTime: AT, s3: { bucket: { name: "bucket" }, object: { key, eTag: "e", sequencer: "01" } } }] });
  /** sess_1 and sess_2 past the whole-read bound (3 events > 2), sess_3 within it; SEARCH_INDEX_STREAMING_CH armed, 60 s margin. */
  async function lambda() {
    const keys: Record<string, string> = {
      sess_1: await writeSession("srv_s1", [1, 2, 3].map((i) => event(`a${i}`, "1", T0 + i, `a${i}`))),
      sess_2: await writeSession("srv_s2", [1, 2, 3].map((i) => event(`b${i}`, "1", T0 + i, `b${i}`)), 1, { physicalSessionId: "sess_2" }),
      sess_3: await writeSession("srv_s3", [event("c1", "1", T0, "c1")], 1, { physicalSessionId: "sess_3" }),
    };
    const ch = fakeClickHouse();
    // As fakeSupabase, but each scope sees only its own live pointer ($4 is the session).
    const tx: SqlExecutor = {
      async query<R>(text: string, params: unknown[] = []) {
        if (text.includes("pg_catalog.pg_attribute") &&
            (text.includes("recorded_catalog_title") || text.includes("registration_ref")))
          return { rows: [{ supported: false }] as R[] };
        if (text.includes("pg_catalog.pg_attribute") && text.includes("task_title_event"))
          return { rows: [{ supported: false }] as R[] };
        if (text.includes("pg_catalog.pg_attribute") && text.includes("work_group_spawn_evidence_version"))
          return { rows: [{ version: false, projected_at: false }] as R[] };
        if (text.includes("pg_try_advisory_xact_lock")) return { rows: [{ ok: true }] as R[] };
        if (text.includes("event_projection_sources")) return { rows: [{ written: true }] as R[] };
        const session = String(params[3]);
        if (text.includes("FROM sessions.session_index") && text.includes("deleted_at IS NULL"))
          return { rows: (keys[session] ? [{ manifest_key: keys[session], canonical_id: session }] : []) as R[] };
        if (text.includes("AS canonical_id FROM sessions.session_index")) return { rows: [{ canonical_id: session }] as R[] };
        if (text.includes("upsert_session_index")) return { rows: [{ applied: true, revision: "1" }] as R[] };
        return { rows: [] as R[] };
      },
    };
    const transact = async <T>(work: (t: SqlExecutor) => Promise<T>) => work(tx);
    const requeued: string[] = [];
    const db = { ...tx, pool: undefined, end: async () => {} } as unknown as HoopDb;
    const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
    const deps: ConsumerDeps = {
      pointer: { db, lock: memoryLock(), reader, exists: async (k) => (await store.head(objectKey(k))) !== undefined, orgs: prefixOrgResolver, allowPrefix: (prefix, org) => prefixAllowed(bindings, prefix, org), fanout: droppedFanout },
      search: { ...searchDeps(ch.ch, transact, { maxScopeEvents: 2 }), stream: { maxReadBytes: 1 << 30, maxReadEvents: 1 << 24 } },
      requeue: async (k) => void requeued.push(k),
    };
    const rt = { env: { searchStreamCh: { maxReadBytes: 1 << 30, maxReadEvents: 1 << 24, deadlineMarginMs: 60_000 } }, deps } as unknown as Runtime;
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => rt });
    let reads = 0;
    const context = (remainingMs: number) => ({ getRemainingTimeInMillis: () => { reads++; return remainingMs; } });
    const invoke = (sessions: string[], ctx?: ReturnType<typeof context>) =>
      handler({ Records: sessions.map((s, i) => ({ messageId: `m${i}`, body: put(keys[s]!) })) } as never, ctx as never) as Promise<{ batchItemFailures: unknown[] }>;
    const indexed = () => [...new Set(ch.final().map((r) => r.session_id))].sort();
    return { keys, ch, requeued, invoke, indexed, reads: () => reads, context };
  }

  test("a batch with two too-large scopes streams the first, requeues the second, and still indexes the small one", async () => {
    const l = await lambda();
    expect((await l.invoke(["sess_1", "sess_2", "sess_3"], l.context(300_000))).batchItemFailures).toEqual([]);
    expect(l.reads()).toBe(1); // the context's remaining time is read once per invocation
    expect(l.requeued).toEqual([l.keys.sess_2]);
    expect(l.indexed()).toEqual(["sess_1", "sess_3"]); // sess_1 only by streaming: its whole read is refused
    expect(l.ch.state.map((s) => [s.session_id, s.needs_full])).toEqual([["sess_1", 0], ["sess_3", 0]]); // sess_2: no state written
    // The redelivered event is the next invocation's one streamed scope.
    expect((await l.invoke(["sess_2"], l.context(300_000))).batchItemFailures).toEqual([]);
    expect(l.indexed()).toEqual(["sess_1", "sess_2", "sess_3"]);
    expect(l.requeued).toEqual([l.keys.sess_2]);
  }, 60_000);

  test("the Lambda context's remaining time less the margin is the deadline; the slot is taken even when the deadline stops the stream", async () => {
    const l = await lambda();
    // 30 s left, 60 s margin: the deadline has passed before the first chunk.
    expect((await l.invoke(["sess_1", "sess_2"], l.context(30_000))).batchItemFailures).toEqual([]);
    expect(l.reads()).toBe(1);
    expect(l.indexed()).toEqual([]);
    expect(l.ch.state.map((s) => [s.session_id, s.needs_full])).toEqual([["sess_1", 1]]);
    expect(l.requeued).toEqual([l.keys.sess_2]);
  }, 60_000);

  test("no Lambda context: no deadline and no per-invocation slot, so both scopes stream as before", async () => {
    const l = await lambda();
    expect((await l.invoke(["sess_1", "sess_2"])).batchItemFailures).toEqual([]);
    expect(l.indexed()).toEqual(["sess_1", "sess_2"]);
    expect(l.requeued).toEqual([]);
  }, 60_000);
});

describe("consumer events carry the Locker's provider into session_index (GCS self-host)", () => {
  // The row the pointer stage hands to upsert_session_index, for one body read through a
  // reader built the way consumer-service does it (lockerManifestReader: the provider is
  // lockerProvider(env)) and the Lambda does it (provider pinned to s3).
  async function stampedProvider(provider: ReturnType<typeof lockerProvider>, body: (key: string) => string) {
    const key = await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "hello")]);
    const rows: { storage_provider: string; bucket: string }[] = [];
    const sb = fakeSupabase(() => [key]);
    const tx: SqlExecutor = {
      async query<R>(text: string, params?: unknown[]) {
        if (text.includes("upsert_session_index")) rows.push(...(JSON.parse(String(params![0])) as typeof rows));
        return sb.tx.query<R>(text, params);
      },
    };
    const db = { ...tx, pool: undefined, end: async () => {} } as unknown as HoopDb;
    const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
    const located = objectStoreManifestReader(store, { provider, bucket: "bucket" });
    const deps: ConsumerDeps = {
      pointer: { db, lock: memoryLock(), reader: located, exists: async (k) => (await store.head(objectKey(k))) !== undefined, orgs: prefixOrgResolver, allowPrefix: (prefix, org) => prefixAllowed(bindings, prefix, org), fanout: droppedFanout },
    };
    expect((await processBatch([{ messageId: "m", body: body(key) }], deps)).batchItemFailures).toEqual([]);
    expect(rows).toHaveLength(1);
    expect(rows[0]!.bucket).toBe("bucket");
    return rows[0]!.storage_provider;
  }
  const reconcile = (key: string) => JSON.stringify({ reconcile: { key, etag: "e" } });
  const s3Record = (key: string) =>
    JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", eventTime: AT, s3: { bucket: { name: "bucket" }, object: { key, eTag: "e", sequencer: "01" } } }] });

  test("LOCKER_PROVIDER=gcs: a reconcile body (the self-host consumer's only input) is stamped gcs", async () => {
    expect(await stampedProvider(lockerProvider({ LOCKER_PROVIDER: "gcs" }), reconcile)).toBe("gcs");
  });

  test("LOCKER_PROVIDER=gcs: an S3-shaped record read through the GCS Locker is stamped gcs too", async () => {
    expect(await stampedProvider(lockerProvider({ LOCKER_PROVIDER: "gcs" }), s3Record)).toBe("gcs");
  });

  test("LOCKER_PROVIDER unset or s3 (MinIO, EKS self-host): still s3", async () => {
    for (const env of [{}, { LOCKER_PROVIDER: "s3" }, { LOCKER_PROVIDER: " s3 " }]) {
      expect(await stampedProvider(lockerProvider(env), reconcile)).toBe("s3");
      expect(await stampedProvider(lockerProvider(env), s3Record)).toBe("s3");
    }
  });

  test("the AWS Lambda runtime's reader stays pinned to s3", () => {
    const env = lambdaEnv({
      AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "bucket", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
      SESSION_PIPELINE_SECRET_ARN: "arn", SESSION_PIPELINE_QUEUE_URL: "https://sqs", LOCKER_PROVIDER: "gcs",
    });
    const rt = runtimeFromSecret(env, JSON.stringify({ hoopdb_url: "postgresql://synthetic.invalid/fixture" }), "synthetic-generation");
    expect(rt.deps.pointer.reader.provider).toBe("s3");
  });

  test("an unknown LOCKER_PROVIDER is refused, never stamped", () => {
    expect(() => lockerProvider({ LOCKER_PROVIDER: "minio" })).toThrow("LOCKER_PROVIDER must be s3 or gcs");
  });
});

describe("SQS consumer", () => {
  const s3Put = (key: string, sequencer: string) =>
    JSON.stringify({
      Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", eventTime: AT, s3: { bucket: { name: "bucket" }, object: { key: encodeURIComponent(key).replace(/%2F/g, "/"), eTag: "e", sequencer } } }],
    });

  function consumer(ch: ClickHouseClient, live: () => string[]) {
    const sb = fakeSupabase(live);
    const db = { ...sb.tx, pool: undefined, end: async () => {} } as unknown as HoopDb;
    const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
    const deps: ConsumerDeps = {
      pointer: { db, lock: memoryLock(), reader, exists: async (k) => (await store.head(objectKey(k))) !== undefined, orgs: prefixOrgResolver, allowPrefix: (prefix, org) => prefixAllowed(bindings, prefix, org), fanout: droppedFanout },
      search: searchDeps(ch, sb.transact),
    };
    return { deps, sb };
  }

  // SEARCH_INDEX_ENABLED=1 and SESSION_DESKTOP_CATALOG_ENABLED as lambda.ts wires them into the search deps.
  // Every statement the search stage sends is captured raw (SQL text and parameters).
  function searchOnConsumer(ch: ClickHouseClient, live: () => string[], desktopCatalogEnv: string | undefined) {
    const { deps, sb } = consumer(ch, live);
    const env = lambdaEnv({
      AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "bucket", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
      SESSION_PIPELINE_SECRET_ARN: "arn", SESSION_PIPELINE_QUEUE_URL: "https://sqs", SEARCH_INDEX_ENABLED: "1",
      ...(desktopCatalogEnv === undefined ? {} : { SESSION_DESKTOP_CATALOG_ENABLED: desktopCatalogEnv }),
    });
    expect(env.searchEnabled).toBe(true);
    const raw: { text: string; params: unknown[] }[] = [];
    const transact: SearchIndexDeps["transact"] = (work) =>
      sb.transact((tx) => work({ query: (text: string, params?: unknown[]) => (raw.push({ text, params: params ?? [] }), tx.query(text, params)) } as SqlExecutor));
    deps.search = { ...deps.search!, transact, ...(env.desktopCatalogEnabled ? { desktopCatalog: true as const } : {}) };
    return { deps, sb, raw };
  }

  /** The columns a catalog statement writes: the directory UPDATE's SET targets and each companion INSERT's column list. */
  function catalogWrite(raw: { text: string; params: unknown[] }[]) {
    const writes = raw.filter((q) => q.text.includes("INSERT INTO sessions.session_directory_agents"));
    expect(writes).toHaveLength(1);
    const { text, params } = writes[0]!;
    const sql = text.replace(/--[^\n]*/g, "");
    const set = /UPDATE sessions\.session_directory AS d\s+SET([\s\S]*?)\s+FROM live AS l/.exec(sql)![1]!;
    const targets: string[] = [];
    let depth = 0, part = "";
    for (const c of `${set},`) {
      if (c === "(") depth++;
      if (c === ")") depth--;
      if (c === "," && depth === 0) { targets.push(part.split("=")[0]!.trim()); part = ""; } else part += c;
    }
    const insert = (table: string) => new RegExp(`INSERT INTO sessions\\.${table}\\s*\\(([^)]*)\\)`).exec(sql)![1]!.split(",").map((s) => s.trim());
    return { sql, params, directory: targets, agents: insert("session_directory_agents"), relationships: insert("session_directory_relationships") };
  }

  // Pinned from 0c12036's src/hoopdb/session-directory-catalog.ts (unchanged until a49219d^1, the main before #182).
  const PRE_182_DIRECTORY_COLUMNS = ["agent_names", "catalog_models", "project_key", "project_key_method", "initial_commit", "originator", "agent_version", "project_id", "git_repo", "git_branch", "agent_name", "agent_name_normalized", "search_text", "catalog_projected_at"];
  const PRE_182_AGENT_COLUMNS = ["org_id", "workspace_id", "harness", "session_id", "agent_name", "agent_name_normalized", "last_activity_at"];
  const PRE_182_RELATIONSHIP_COLUMNS = ["org_id", "workspace_id", "harness", "parent_session_id", "relationship_uid", "child_session_id"];
  // #182's writer adds only migration 20261105022000 columns.
  const MIGRATION_022000_DIRECTORY_COLUMNS = ["catalog_read_projected_at", "catalog_read_version", "catalog_read_epoch", "catalog_models_complete", "catalog_relationships_complete"];
  const MIGRATION_022000_RELATIONSHIP_COLUMNS = ["child_model", "child_agent_name", "child_agent_type"];
  const WORK_GROUP_RELATIONSHIP_COLUMNS = ["relationship_kind", "evidence_kind", "evidence_event_id", "evidence_observed_at"];
  const MIGRATION_031000_DIRECTORY_COLUMNS = ["catalog_forgotten_child_edges"];

  const catalogSession = (): RelayhistoryStreamRecord[] => [
    event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "hello"),
    { kind: "session", origin_id: "desktop-origin", record_id: "session-1", revision: "1", operation: "upsert", received_at: AT,
      payload: { project_key: "github.com/acme/widgets", project_key_method: "git_remote", repo_url: "git@github.com:acme/widgets.git", git_branch: "main", agent_name: "codex", models_json: ["gpt-5"] } },
  ];

  test("desktop catalog off: SEARCH_INDEX_ENABLED=1 indexes and runs the pre-#182 catalog writer, column for column", async () => {
    const key = await writeSession("srv_bb", catalogSession());
    for (const flag of [undefined, "0", "true", " 1"]) {
      const ch = fakeClickHouse();
      const { deps, raw } = searchOnConsumer(ch.ch, () => [key], flag);
      expect("desktopCatalog" in deps.search!).toBe(false);
      expect((await processBatch([{ messageId: "m1", body: s3Put(key, "01") }], deps)).batchItemFailures).toEqual([]);
      expect(ch.final().map((r) => r.content)).toEqual(["hello"]);
      expect(ch.state.at(-1)?.needs_full).toBe(0);
      const w = catalogWrite(raw);
      expect(w.directory).toEqual(PRE_182_DIRECTORY_COLUMNS);
      expect(w.agents).toEqual(PRE_182_AGENT_COLUMNS);
      expect(w.relationships).toEqual(PRE_182_RELATIONSHIP_COLUMNS);
      expect(w.sql).toContain("DO UPDATE SET child_session_id = excluded.child_session_id\n");
      for (const column of [...MIGRATION_022000_DIRECTORY_COLUMNS, ...MIGRATION_022000_RELATIONSHIP_COLUMNS, "event_projection_epoch"]) expect(w.sql).not.toContain(column);
      // The pre-#182 parameters, followed by the identity migration's null name/ref compatibility slots.
      expect(w.params).toEqual(["org_1", "ws_1", "claude", "sess_1", ["codex"], ["gpt-5"], "github.com/acme/widgets", "git_remote", null, null, null, "acme/widgets", "git@github.com:acme/widgets.git", "main", ["codex"], [], [], null, null]);
    }
  });

  test("desktop catalog on: SESSION_DESKTOP_CATALOG_ENABLED=1 runs the current evidenced relationship writer", async () => {
    const key = await writeSession("srv_bb", catalogSession());
    const ch = fakeClickHouse();
    const { deps, raw } = searchOnConsumer(ch.ch, () => [key], "1");
    expect(deps.search!.desktopCatalog).toBe(true);
    expect((await processBatch([{ messageId: "m1", body: s3Put(key, "01") }], deps)).batchItemFailures).toEqual([]);
    expect(ch.final().map((r) => r.content)).toEqual(["hello"]);
    const w = catalogWrite(raw);
    expect(w.directory).toEqual([...PRE_182_DIRECTORY_COLUMNS, ...MIGRATION_022000_DIRECTORY_COLUMNS, ...MIGRATION_031000_DIRECTORY_COLUMNS]);
    expect(w.agents).toEqual(PRE_182_AGENT_COLUMNS);
    expect(w.relationships).toEqual([...PRE_182_RELATIONSHIP_COLUMNS, ...MIGRATION_022000_RELATIONSHIP_COLUMNS, ...WORK_GROUP_RELATIONSHIP_COLUMNS]);
    expect(w.params).toHaveLength(30);
    expect(w.params.slice(0, 17)).toEqual(["org_1", "ws_1", "claude", "sess_1", ["codex"], ["gpt-5"], "github.com/acme/widgets", "git_remote", null, null, null, "acme/widgets", "git@github.com:acme/widgets.git", "main", ["codex"], [], []]);
    // The catalog writer's $28 epoch is the same value as writeDirectoryEvents' $24 fence.
    const events = raw.filter((q) => q.text.includes("d.event_projection_epoch=$24::bigint") && q.text.includes("session_directory_event_times"));
    expect(events).toHaveLength(1);
    expect(w.params.slice(17)).toEqual([[], [], [], [], [], [], [], 1, true, true, events[0]!.params[23], null, null]);
    expect(w.sql).toContain("d.event_projection_epoch = $28::bigint");
  });

  test("a manifest put upserts the pointer, then indexes its session; duplicates in a batch collapse", async () => {
    const key = await writeSession("srv_bb", [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "hello")]);
    const ch = fakeClickHouse();
    const { deps, sb } = consumer(ch.ch, () => [key]);
    const out = await processBatch(
      [
        { messageId: "m1", body: s3Put(key, "01") },
        { messageId: "m2", body: s3Put(key, "02") },
        { messageId: "m3", body: JSON.stringify({ Event: "s3:TestEvent" }) },
        { messageId: "m4", body: s3Put(`${PREFIX}/v1/ws=ws_1/m=srv_bb/h=claude/d=2026/11/01/s=sess_1/raw/0000000000-0-aaaaaaaa.ndjson.zst`, "03") },
      ],
      deps,
    );
    expect(out.batchItemFailures).toEqual([]);
    expect(sb.calls.filter((c) => c.includes("upsert_session_index"))).toHaveLength(1);
    expect(ch.final().map((r) => r.content)).toEqual(["hello"]);
  });

  test("a delete is checked against S3: an old version deleted keeps the pointer, a gone manifest tombstones it", async () => {
    const key = await writeSession("srv_bb", [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "hello")]);
    const s3Delete = (k: string) =>
      JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectRemoved:Delete", eventTime: AT, s3: { bucket: { name: "bucket" }, object: { key: k, versionId: "old", sequencer: "05" } } }] });
    let { deps, sb } = consumer(fakeClickHouse().ch, () => [key]);
    expect((await processBatch([{ messageId: "d1", body: s3Delete(key) }], deps)).batchItemFailures).toEqual([]);
    expect(sb.calls.some((c) => c.includes("upsert_session_index"))).toBe(true);
    expect(sb.calls.some((c) => c.includes("SET deleted_at"))).toBe(false);

    const gone = manifestKey(loc("srv_gone"));
    ({ deps, sb } = consumer(fakeClickHouse().ch, () => []));
    expect((await processBatch([{ messageId: "d2", body: s3Delete(gone) }], deps)).batchItemFailures).toEqual([]);
    expect(sb.calls.some((c) => c.includes("SET deleted_at"))).toBe(true);
    expect(sb.calls.some((c) => c.includes("upsert_session_index"))).toBe(false);
  });

  test("a key outside the deployment prefix is ignored; a failed index fails only its messages", async () => {
    const key = await writeSession("srv_bb", [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "hello")]);
    const ch = fakeClickHouse();
    const { deps } = consumer(ch.ch, () => [key]);
    ch.fail(true);
    const out = await processBatch(
      [
        { messageId: "ok", body: s3Put("other/org_1/v1/ws=ws_1/m=x/h=claude/d=2026/11/01/s=s/manifest.json", "01") },
        { messageId: "bad", body: s3Put(key, "02") },
        { messageId: "junk", body: "{" },
      ],
      deps,
    );
    expect(out.batchItemFailures.map((f) => f.itemIdentifier).sort()).toEqual(["bad", "junk"]);
  });
});

describe("reconcile", () => {
  test("enqueues only recent manifests whose pointer is missing or stale", async () => {
    const indexed = await writeSession("srv_ok", [event("r1", "1", 1, "x")]);
    const missing = await writeSession("srv_new", [event("r2", "1", 1, "y")]);
    const listed = await store.list(objectKey(PREFIX));
    const etagOf = (k: string) => listed.items.find((i) => String(i.key) === k)!.version.eTag!.replace(/^"|"$/g, "");
    const sent: string[] = [];
    const db: SqlExecutor = {
      async query<R>(text: string) {
        if (text.includes("indexed_at >=")) return { rows: [] as R[] };
        return { rows: [{ manifest_key: indexed, manifest_etag: etagOf(indexed), deleted: false }] as R[] };
      },
    };
    const summary = await reconcileRecent({ store, db, keyPrefix: "96bulls", since: new Date(Date.now() - 60 * 60_000), send: async (b) => void sent.push(b) });
    expect(summary).toMatchObject({ listed: 2, recent: 2, enqueued: 1, complete: true });
    expect(JSON.parse(sent[0]!).reconcile.key).toBe(missing);
  });

  test("a live pointer whose manifest is gone is enqueued, so a lost or raced delete is repaired (review H1)", async () => {
    const live = await writeSession("srv_ok", [event("r1", "1", 1, "x")]);
    const gone = manifestKey(loc("srv_gone"));
    const sent: string[] = [];
    const db: SqlExecutor = {
      async query<R>(text: string) {
        if (text.includes("indexed_at >=")) return { rows: [{ manifest_key: live }, { manifest_key: gone }] as R[] };
        return { rows: [{ manifest_key: live, manifest_etag: "whatever", deleted: false }] as R[] };
      },
    };
    const summary = await reconcileRecent({ store, db, keyPrefix: "96bulls", since: new Date(0), send: async (b) => void sent.push(b) });
    expect(summary).toMatchObject({ pointersChecked: 2, pointersGone: 1 });
    expect(sent.map((b) => JSON.parse(b).reconcile.key)).toContain(gone);
  });

  test("stops at its deadline, under the function timeout, and returns the cursor for the next link (review M5)", async () => {
    for (const m of ["a", "b", "c"]) await writeSession(`srv_${m}`, [event("r", "1", 1, m)]);
    let clock = 0;
    const pages: (string | undefined)[] = [];
    const paged = {
      head: store.head.bind(store),
      async list(prefix: Parameters<ObjectStore["list"]>[0], cursor?: string) {
        pages.push(cursor);
        clock += 200_000; // each page "takes" 200 s
        const all = await store.list(prefix);
        const at = cursor ? Number(cursor) : 0;
        return { items: all.items.slice(at, at + 1), ...(at + 1 < all.items.length ? { nextCursor: String(at + 1) } : {}) };
      },
    };
    const db: SqlExecutor = { async query<R>() { return { rows: [] as R[] }; } };
    const first = await reconcileRecent({ store: paged, db, keyPrefix: "96bulls", since: new Date(0), send: async () => {}, now: () => clock });
    expect(RECONCILE_DEADLINE_MS).toBeLessThan(300_000);
    expect(first.complete).toBe(false);
    expect(first.nextCursor).toBe("2");
    const second = await reconcileRecent({ store: paged, db, keyPrefix: "96bulls", since: new Date(0), cursor: first.nextCursor, send: async () => {}, now: () => clock });
    expect(pages).toEqual([undefined, "1", "2", "3", "4", "5"].slice(0, pages.length));
    expect(second.pages).toBeGreaterThan(0);
  });
});

const canonical='sess:1';
function aliasDb(liveA:()=>string[],siblings:()=>string[]){
 const base=fakeSupabase(liveA,()=>false,()=>canonical);
 const tx={...base.tx,async query(text:string,params?:unknown[]){
  if(text.includes('FROM sessions.session_index')&&text.includes('deleted_at IS NULL')){
   const selected=text.includes('p.session_id=$4')?liveA():siblings();
   return{rows:selected.map(manifest_key=>({manifest_key,canonical_id:canonical,event_epoch:'0'}))};
  }
  return base.tx.query(text,params);
 }};
 return{tx,transact:async(work:any)=>work(tx)};
}
test('independent: valid same-physical two-machine group survives one machine removal',async()=>{
 const a=await writeSession('machine_a',[event('ra','1',Date.parse(AT),'source A',{origin_id:'origin-a'})],1,{extensions:{'96bulls':{user_id:'user_1',canonical_session_id:canonical}}});
 const b=await writeSession('machine_b',[event('rb','1',Date.parse(AT),'source B',{origin_id:'origin-b'})],1,{extensions:{'96bulls':{user_id:'user_1',canonical_session_id:canonical}}});
 let keys=[a,b];const sb=fakeSupabase(()=>keys,()=>false,()=>canonical),ch=fakeClickHouse();
 expect((await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).complete).toBe(true);
 keys=[b];expect((await indexSearchScope(scope,searchDeps(ch.ch,sb.transact))).complete).toBe(true);
 expect(ch.final().map(r=>r.content)).toEqual(['source B']);
});
test('independent: malformed stale physical alias reconcile must preserve valid canonical sibling',async()=>{
 const b=await writeSession('machine_b',[event('rb','1',Date.parse(AT),'source B',{origin_id:'origin-b'})],1,{extensions:{'96bulls':{user_id:'user_1',canonical_session_id:canonical}}});
 const seed=fakeSupabase(()=>[b],()=>false,()=>canonical),ch=fakeClickHouse();
 expect((await indexSearchScope(scope,searchDeps(ch.ch,seed.transact))).complete).toBe(true);
 const a=await writeSession('machine_a',[event('ra','1',Date.parse(AT),'source A',{origin_id:'origin-a'})],1,{physicalSessionId:'alias_a',extensions:{'96bulls':{user_id:'user_1',canonical_session_id:canonical}}});
 const sb=aliasDb(()=>[a],()=>[a,b]);
 const result=await indexSearchScope({...scope,sessionId:'alias_a'},searchDeps(ch.ch,sb.transact));
 expect(result.complete).toBe(false);
 expect(ch.final().map(r=>r.content)).toContain('source B');
});
test('independent: erased stale physical alias must preserve live canonical sibling',async()=>{
 const b=await writeSession('machine_b',[event('rb','1',Date.parse(AT),'source B',{origin_id:'origin-b'})],1,{extensions:{'96bulls':{user_id:'user_1',canonical_session_id:canonical}}});
 const seed=fakeSupabase(()=>[b],()=>false,()=>canonical),ch=fakeClickHouse();
 expect((await indexSearchScope(scope,searchDeps(ch.ch,seed.transact))).complete).toBe(true);
 const sb=aliasDb(()=>[],()=>[b]);
 await indexSearchScope({...scope,sessionId:'alias_a'},searchDeps(ch.ch,sb.transact));
 expect(ch.final().map(r=>r.content)).toContain('source B');
});

// SEARCH_INDEX_OUTPUT_FACTS: the same pass writes the Output facts; erasure removes them.
const OUTPUT_CH_URL = process.env.READ_API_TEST_CLICKHOUSE_URL;
(OUTPUT_CH_URL ? describe : describe.skip)("search index with outputFacts on a real ClickHouse", () => {
  test("facts follow the pass (insert once, idempotent re-pass) and erasure; off writes none", async () => {
    const { freshClickHouse } = await import("../../session-read-api/__tests__/support.ts");
    const { outputFactsSchemaStatements, OUTPUT_FACTS_TABLE, EVENT_FACTS_TABLE } = await import("../output-facts-schema.ts");
    const { readSessionOutput } = await import("../../session-read-api/output-query.ts");
    const ch = await freshClickHouse();
    try {
      for (const s of outputFactsSchemaStatements()) await ch.command(s);
      const count = async (t: string) => Number((await ch.select<{ n: string }>(`SELECT count() AS n FROM ${t} FINAL`))[0]!.n);
      let keys = [await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "first answer"), event("r2", "1", Date.parse(AT) + 1000, "second answer")])];
      const sb = fakeSupabase(() => keys);
      // Off: transcript_events only.
      expect(await indexSearchScope(scope, searchDeps(ch, sb.transact))).toMatchObject({ complete: true, inserted: 2 });
      expect(await count(EVENT_FACTS_TABLE) + await count(OUTPUT_FACTS_TABLE)).toBe(0);
      const on = { ...searchDeps(ch, sb.transact), outputFacts: true };
      const first = await indexSearchScope(scope, on);
      expect(first).toMatchObject({ complete: true, outputFacts: { inserted: 4, deleted: 0 } });
      expect(await indexSearchScope(scope, on)).toMatchObject({ complete: true, outputFacts: { inserted: 0, deleted: 0 } });
      expect(await readSessionOutput(ch, { orgId: scope.orgId, workspaceIds: [scope.workspaceId] })).toMatchObject({ agentMessages: 2, commits: 0 });
      const facts = async () => (await ch.select<{ complete: number }>("SELECT complete FROM output_facts_session_state FINAL")).map((r) => Number(r.complete));
      expect(await facts()).toEqual([1]);
      // A partial read records the facts as owed, separately from search's needs_full.
      expect(await indexSearchScope(scope, { ...on, limits: { maxScopeEvents: 1 } })).toMatchObject({ complete: false, partial: true });
      expect(await facts()).toEqual([0]);
      expect(await indexSearchScope(scope, on)).toMatchObject({ complete: true, outputFacts: { complete: true } });
      expect(await facts()).toEqual([1]);
      keys = [];
      expect(await indexSearchScope(scope, on)).toMatchObject({ complete: true, reasons: ["erased"] });
      expect(await count(EVENT_FACTS_TABLE) + await count(OUTPUT_FACTS_TABLE)).toBe(0);
    } finally {
      await ch.drop();
    }
  }, 120_000);

  test("P1-e: erasure purges existing fact tables even with the flag OFF", async () => {
    const { freshClickHouse } = await import("../../session-read-api/__tests__/support.ts");
    const { outputFactsSchemaStatements, OUTPUT_FACTS_TABLE, EVENT_FACTS_TABLE } = await import("../output-facts-schema.ts");
    const ch = await freshClickHouse();
    try {
      for (const st of outputFactsSchemaStatements()) await ch.command(st);
      const count = async (t: string) => Number((await ch.select<{ n: string }>(`SELECT count() AS n FROM ${t} FINAL`))[0]!.n);
      let keys = [await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "answer")])];
      const sb = fakeSupabase(() => keys);
      await indexSearchScope(scope, { ...searchDeps(ch, sb.transact), outputFacts: true });
      expect(await count(EVENT_FACTS_TABLE) + await count(OUTPUT_FACTS_TABLE)).toBeGreaterThan(0);
      keys = [];
      expect(await indexSearchScope(scope, searchDeps(ch, sb.transact))).toMatchObject({ complete: true, reasons: ["erased"] });
      expect(await count(EVENT_FACTS_TABLE) + await count(OUTPUT_FACTS_TABLE)).toBe(0);
    } finally {
      await ch.drop();
    }
  }, 120_000);

  test("P1-d: a pass that dies between its fact writes and its final state leaves the scope incomplete", async () => {
    const { freshClickHouse } = await import("../../session-read-api/__tests__/support.ts");
    const { outputFactsSchemaStatements, OUTPUT_FACTS_TABLE } = await import("../output-facts-schema.ts");
    const ch = await freshClickHouse();
    try {
      for (const st of outputFactsSchemaStatements()) await ch.command(st);
      const keys = [await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "answer")])];
      const sb = fakeSupabase(() => keys);
      const torn: ClickHouseClient = {
        database: ch.database,
        command: (q, o) => ch.command(q, o),
        select: (q, o) => ch.select(q, o),
        insert: async (table, rows, o) => {
          if (table === OUTPUT_FACTS_TABLE) throw new Error("crash after event facts were written");
          return ch.insert(table, rows, o);
        },
      };
      await expect(indexSearchScope(scope, { ...searchDeps(torn, sb.transact), outputFacts: true })).rejects.toThrow("crash");
      const state = await ch.select<{ complete: number }>("SELECT complete FROM output_facts_session_state FINAL");
      expect(state.map((r) => Number(r.complete))).toEqual([0]);
      // The next good pass makes it complete again.
      expect(await indexSearchScope(scope, { ...searchDeps(ch, sb.transact), outputFacts: true })).toMatchObject({ outputFacts: { complete: true } });
      expect((await ch.select<{ complete: number }>("SELECT complete FROM output_facts_session_state FINAL")).map((r) => Number(r.complete))).toEqual([1]);
      // P3: every pass here runs at the same fixed `now`; versions still strictly increase.
      const v1 = Number((await ch.select<{ v: string }>("SELECT max(version) AS v FROM output_facts_session_state"))[0]!.v);
      await indexSearchScope(scope, { ...searchDeps(ch, sb.transact), outputFacts: true });
      const v2 = Number((await ch.select<{ v: string }>("SELECT max(version) AS v FROM output_facts_session_state"))[0]!.v);
      expect(v2).toBeGreaterThan(v1);
    } finally {
      await ch.drop();
    }
  }, 120_000);

  test("flag on before the DDL: no fact write, a clear reason, and search is unaffected", async () => {
    const { freshClickHouse } = await import("../../session-read-api/__tests__/support.ts");
    const ch = await freshClickHouse();
    try {
      const keys = [await writeSession("srv_bb", [event("r1", "1", Date.parse(AT), "answer")])];
      const sb = fakeSupabase(() => keys);
      expect(await indexSearchScope(scope, { ...searchDeps(ch, sb.transact), outputFacts: true })).toMatchObject({
        complete: true, inserted: 1, outputFacts: { inserted: 0, complete: false, reasons: ["output_facts_schema_missing"] },
      });
    } finally {
      await ch.drop();
    }
  }, 120_000);
});

describe("latency fields (s3_event_age_ms, event_age_ms, queue_origin) on the pointer and search pass lines", () => {
  type Line = Record<string, unknown>;
  const T0 = Date.parse(AT);
  const LAG = ["event_age_ms", "queue_origin", "s3_event_age_ms"];
  // Each line's keys before the fields existed (reason is absent on a complete pass).
  const RECONCILED_KEYS = ["count", "deleted", "deployment", "deployment_id", "duration_ms", "harness", "index_scan_ms", "inserted", "level", "locked_apply_ms", "manifests",
    "message", "ok", "org_id", "service", "session_id", "source_read_ms", "stage", "ts", "workspace_id", "write_batches", "write_calls"];
  const POINTER_KEYS = ["deployment", "deployment_id", "duration_ms", "harness", "level", "message", "org_id", "outcome", "revision", "service", "session_id", "stage", "ts", "workspace_id"];
  const keysOf = (l: Line | undefined) => Object.keys(l!).sort();
  const lagOf = (l: Line | undefined) => Object.fromEntries(LAG.filter((k) => k in l!).map((k) => [k, l![k]]));

  /** The real logger's JSON lines (log.info / log.warn through logLine and its allowlist) while `work` runs. */
  async function captured(work: () => Promise<unknown>): Promise<Line[]> {
    const lines: Line[] = [];
    const out = process.stdout.write.bind(process.stdout);
    const err = process.stderr.write.bind(process.stderr);
    const grab = (chunk: unknown) => {
      for (const l of String(chunk).split("\n")) if (l.startsWith("{")) lines.push(JSON.parse(l) as Line);
      return true;
    };
    process.stdout.write = grab as typeof process.stdout.write;
    process.stderr.write = grab as typeof process.stderr.write;
    try {
      await work();
    } finally {
      process.stdout.write = out;
      process.stderr.write = err;
    }
    return lines;
  }
  const reconciled = (lines: Line[]) => lines.filter((l) => l.message === "search index reconciled");
  const pointers = (lines: Line[]) => lines.filter((l) => l.message === "pointer indexed");

  // eventTime null: the record has none.
  const put = (key: string, sequencer: string, eventTime: string | null = AT, eventName = "ObjectCreated:Put") =>
    JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName, ...(eventTime === null ? {} : { eventTime }), s3: { bucket: { name: "bucket" }, object: { key, eTag: "e", sequencer } } }] });
  const sweep = (key: string) => JSON.stringify({ reconcile: { key, etag: "e", version: "v1" } });
  /** An SQS record as the Lambda hands it on: SentTimestamp an epoch-ms decimal string. */
  const msg = (messageId: string, body: string, sentMs?: number | string) =>
    sentMs === undefined ? { messageId, body } : { messageId, body, sentTimestamp: typeof sentMs === "number" ? String(sentMs) : sentMs };

  function consumer(live: () => string[], now: () => number, busy: () => boolean = () => false, limits?: SearchIndexDeps["limits"]) {
    const ch = fakeClickHouse();
    const sb = fakeSupabase(live, busy);
    const db = { ...sb.tx, pool: undefined, end: async () => {} } as unknown as HoopDb;
    const bindings = { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
    const requeued: { key: string; time?: string; noUploads?: true }[] = [];
    const deps: ConsumerDeps = {
      pointer: { db, lock: memoryLock(), reader, exists: async (k) => (await store.head(objectKey(k))) !== undefined, orgs: prefixOrgResolver, allowPrefix: (prefix, org) => prefixAllowed(bindings, prefix, org), fanout: droppedFanout },
      search: searchDeps(ch.ch, sb.transact, limits),
      requeue: async (key, time, none) => void requeued.push({ key, ...(time === undefined ? {} : { time }), ...(none === true ? { noUploads: true as const } : {}) }),
      now,
    };
    return { deps, requeued, ch };
  }
  const one = () => writeSession("srv_bb", [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "hello")]);

  test("one S3 put: both ages at the injected clock and queue_origin s3, on the pointer and the reconciled line; otherwise the same field sets", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 5_000);
    const lines = await captured(() => processBatch([msg("m1", put(key, "01"), T0 + 2_000)], deps));
    const [line, ...rest] = reconciled(lines);
    expect(rest).toEqual([]);
    expect(line).toMatchObject({ ok: true, s3_event_age_ms: 5_000, event_age_ms: 3_000, queue_origin: "s3" });
    expect(keysOf(line)).toEqual([...RECONCILED_KEYS, ...LAG].sort());
    const [pointer, ...more] = pointers(lines);
    expect(more).toEqual([]);
    expect(lagOf(pointer)).toEqual({ s3_event_age_ms: 5_000, event_age_ms: 3_000, queue_origin: "s3" });
    expect(keysOf(pointer)).toEqual([...POINTER_KEYS, ...LAG].sort());
  });

  test("pointer indexed carries the fields for an S3 event, a sweep body and a requeued body", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 8_000);
    const pointerLag = async (body: string, sentMs: number) => {
      const [line, ...rest] = pointers(await captured(() => processBatch([msg("m1", body, sentMs)], deps)));
      expect(rest).toEqual([]);
      expect(keysOf(line).filter((k) => !LAG.includes(k))).toEqual(POINTER_KEYS);
      return lagOf(line);
    };
    // S3 notification: upload age from its eventTime, queue wait from SentTimestamp.
    expect(await pointerLag(put(key, "01"), T0 + 3_000)).toEqual({ s3_event_age_ms: 8_000, event_age_ms: 5_000, queue_origin: "s3" });
    // Sweep body: no upload time to report, the queue wait and origin only.
    expect(await pointerLag(sweep(key), T0 + 6_000)).toEqual({ event_age_ms: 2_000, queue_origin: "sweep" });
    // Requeued body: the carried upload time keeps the age end to end; its own (newer) enqueue for the wait.
    expect(await pointerLag(requeueBody(key, AT), T0 + 7_000)).toEqual({ s3_event_age_ms: 8_000, event_age_ms: 1_000, queue_origin: "requeue" });
    // Requeued without a known time: the origin and wait only.
    expect(await pointerLag(requeueBody(key), T0 + 7_500)).toEqual({ event_age_ms: 500, queue_origin: "requeue" });
  });

  test("several messages: each age is the oldest of its own clock, per key on the pointer line and per scope on the reconciled line", async () => {
    const a = await one();
    const b = await writeSession("delivery_aa", [event("r2", "1", Date.parse("2026-11-01T10:00:02Z"), "two")]);
    const { deps } = consumer(() => [a, b], () => T0 + 60_000);
    const lines = await captured(() =>
      processBatch(
        [
          // The oldest upload is m3 (key b); the oldest enqueue is m1 (key a): the two ages need not come from one message.
          msg("m1", put(a, "01", "2026-11-01T10:00:30.000Z"), T0 + 30_000),
          // The later sequencer wins the key, but the earlier message is still covered.
          msg("m2", put(a, "02", "2026-11-01T10:00:50.000Z"), T0 + 55_000),
          msg("m3", put(b, "03", "2026-11-01T09:59:58.000Z"), T0 + 45_000),
        ],
        deps,
      ),
    );
    const [line, ...rest] = reconciled(lines);
    expect(rest).toEqual([]);
    expect(line).toMatchObject({ ok: true, manifests: 2 });
    expect(lagOf(line)).toEqual({ s3_event_age_ms: 62_000, event_age_ms: 30_000, queue_origin: "s3" });
    expect(pointers(lines).map(lagOf)).toEqual([
      { s3_event_age_ms: 30_000, event_age_ms: 30_000, queue_origin: "s3" },
      { s3_event_age_ms: 62_000, event_age_ms: 15_000, queue_origin: "s3" },
    ]);
  });

  test("s3_event_age_ms is omitted when an upload time is unknown: a sweep body, a requeue body without a time, a put without or with a bad eventTime, or any of them in the scope", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 5_000);
    const batches: string[][] = [
      [sweep(key)],
      [requeueBody(key)],
      [JSON.stringify({ reconcile: { key } })],
      [put(key, "01", null)],
      [put(key, "02", "not a time")],
      [put(key, "03"), JSON.stringify({ reconcile: { key } })],
    ];
    for (const bodies of batches) {
      const lines = await captured(() => processBatch(bodies.map((body, i) => msg(`m${i}`, body, T0 + 1_000)), deps));
      const [line, ...rest] = reconciled(lines);
      expect(rest).toEqual([]);
      expect(keysOf(line)).toEqual([...RECONCILED_KEYS, "event_age_ms", "queue_origin"].sort());
      expect(line!.event_age_ms).toBe(4_000);
      expect("s3_event_age_ms" in pointers(lines)[0]!).toBe(false);
    }
  });

  test("event_age_ms is omitted when a covered message has no SentTimestamp that is a positive integer; s3_event_age_ms is unaffected", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 5_000);
    for (const bad of [undefined, "", "abc", "0", "-1000", "1.5", "1e12", " 1000", "9".repeat(17)]) {
      const lines = await captured(() => processBatch([msg("m1", put(key, "01"), bad)], deps));
      for (const l of [...reconciled(lines), ...pointers(lines)]) expect(lagOf(l)).toEqual({ s3_event_age_ms: 5_000, queue_origin: "s3" });
    }
    // Garbage that is not a string (a hand-built record): omitted too.
    for (const bad of [Number.NaN, -1, 1.5, null, { at: 1 }]) {
      const [line] = reconciled(await captured(() => processBatch([{ messageId: "m1", body: put(key, "02"), sentTimestamp: bad }], deps)));
      expect("event_age_ms" in line!).toBe(false);
    }
    // One good and one missing in a scope: omitted, never the good one alone.
    const lines = await captured(() => processBatch([msg("m1", put(key, "03"), T0 + 1_000), msg("m2", put(key, "04"))], deps));
    expect("event_age_ms" in reconciled(lines)[0]!).toBe(false);
    expect("event_age_ms" in pointers(lines)[0]!).toBe(false);
  });

  test("queue_origin: s3, requeue and sweep, and the mixed rule (s3 only when every message is s3, else requeue if any is, else sweep)", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 5_000);
    const cases: [string[], string][] = [
      [[put(key, "01")], "s3"],
      [[requeueBody(key)], "requeue"],
      [[requeueBody(key, AT)], "requeue"],
      // A requeue written with a time before the marker existed.
      [[JSON.stringify({ reconcile: { key, oldest_event_time: AT } })], "requeue"],
      [[sweep(key)], "sweep"],
      // The body every build before the marker requeued: indistinguishable from the sweep's.
      [[JSON.stringify({ reconcile: { key } })], "sweep"],
      [[put(key, "02"), put(key, "03")], "s3"],
      [[put(key, "04"), sweep(key)], "sweep"],
      [[put(key, "05"), requeueBody(key, AT)], "requeue"],
      [[sweep(key), requeueBody(key)], "requeue"],
      [[put(key, "06"), sweep(key), requeueBody(key)], "requeue"],
    ];
    for (const [bodies, origin] of cases) {
      const lines = await captured(() => processBatch(bodies.map((body, i) => msg(`m${i}`, body, T0)), deps));
      expect([origin, reconciled(lines).map((l) => l.queue_origin)]).toEqual([origin, [origin]]);
      expect([origin, pointers(lines).map((l) => l.queue_origin)]).toEqual([origin, [origin]]);
    }
  });

  test("the partial warn carries the same fields as its reconciled line", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 7_000, undefined, { maxScopeEvents: 0 });
    const lines = await captured(() => processBatch([msg("m1", put(key, "01"), T0 + 1_000)], deps));
    const partial = lines.filter((l) => l.message === "search index partial");
    expect(partial).toHaveLength(1);
    expect(partial[0]).toMatchObject({ level: "warn", reason: "scope_too_large" });
    expect(lagOf(partial[0])).toEqual({ s3_event_age_ms: 7_000, event_age_ms: 6_000, queue_origin: "s3" });
    expect(lagOf(reconciled(lines)[0])).toEqual(lagOf(partial[0]));
  });

  test("a delete carries no upload: a delete-only scope logs no s3 age, and a delete beside a put does not change the put's", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 9_000);
    const only = reconciled(await captured(() => processBatch([msg("d", put(key, "05", "2026-11-01T09:00:00.000Z", "ObjectRemoved:Delete"), T0)], deps)))[0]!;
    expect(lagOf(only)).toEqual({ event_age_ms: 9_000, queue_origin: "s3" });
    const both = reconciled(
      await captured(() =>
        processBatch([msg("p", put(key, "06", "2026-11-01T10:00:01.000Z"), T0 + 2_000), msg("d", put(key, "07", "2026-11-01T09:00:00.000Z", "ObjectRemoved:DeleteMarkerCreated"), T0 + 4_000)], deps),
      ),
    )[0]!;
    expect(lagOf(both)).toEqual({ s3_event_age_ms: 8_000, event_age_ms: 7_000, queue_origin: "s3" });
  });

  test("carried across a busy requeue: the body holds the oldest time; the later pass reports the full s3 age, its own queue wait, origin requeue", async () => {
    const key = await one();
    let busy = true;
    let clock = T0 + 1_000;
    const { deps, requeued } = consumer(() => [key], () => clock, () => busy);
    const first = await captured(() => processBatch([msg("m1", put(key, "01"), T0 + 500)], deps));
    expect(reconciled(first)).toEqual([]);
    expect(requeued).toEqual([{ key, time: AT }]);
    // The requeued line itself is unchanged.
    const busyLine = first.find((l) => l.reason === "scope_busy")!;
    for (const k of LAG) expect(k in busyLine).toBe(false);
    busy = false;
    clock = T0 + 31_000;
    const [line] = reconciled(await captured(() => processBatch([msg("m2", requeueBody(key, requeued[0]!.time), T0 + 21_000)], deps)));
    expect(lagOf(line)).toEqual({ s3_event_age_ms: 31_000, event_age_ms: 10_000, queue_origin: "requeue" });
    // A newer put beside the carried body does not hide the older carried time.
    const [both] = reconciled(await captured(() => processBatch([msg("m3", requeueBody(key, AT), T0 + 29_000), msg("m4", put(key, "02", "2026-11-01T10:00:20.000Z"), T0 + 25_000)], deps)));
    expect(lagOf(both)).toEqual({ s3_event_age_ms: 31_000, event_age_ms: 6_000, queue_origin: "requeue" });
  });

  test("carried across a stream-deferred requeue too: the body holds the oldest upload time, and the deferral line is unchanged", async () => {
    const key = await one();
    const { deps, requeued } = consumer(() => [key], () => T0 + 1_000);
    const spy = spyOn(searchIndexModule, "indexSearchScope").mockResolvedValue({
      manifests: 1, rows: 0, inserted: 0, deleted: 0, complete: false, deferred: true, reasons: ["stream_deferred"],
    });
    try {
      const lines = await captured(() => processBatch([msg("m1", put(key, "01", "2026-11-01T09:59:50.000Z"), T0 + 500), msg("m2", put(key, "02"), T0 + 600)], deps));
      expect(spy).toHaveBeenCalledTimes(1);
      expect(requeued).toEqual([{ key, time: "2026-11-01T09:59:50.000Z" }]);
      expect(reconciled(lines)).toEqual([]);
      const deferred = lines.find((l) => l.reason === "stream_deferred")!;
      expect(deferred.message).toBe("search index stream deferred, requeued");
      for (const k of LAG) expect(k in deferred).toBe(false);
    } finally {
      spy.mockRestore();
    }
  });

  test("search debounce: the debounced requeue carries the oldest upload time AND the mark, its line the lag fields; a marked busy retry carries both again", async () => {
    const key = await one();
    const MARK = "2026-11-01T10:00:30.123456Z";
    const calls: unknown[][] = [];
    const { deps } = consumer(() => [key], () => T0 + 9_000);
    const debounced: ConsumerDeps = { ...deps, searchDebounceSeconds: 300, requeue: async (...args) => void calls.push(args) };
    const spy = spyOn(searchIndexModule, "indexSearchScope").mockResolvedValue({
      manifests: 1, rows: 0, inserted: 0, deleted: 0, complete: false, debounced: { retryAfterSeconds: 240, at: MARK }, reasons: ["debounced"],
    });
    try {
      const lines = await captured(() => processBatch([msg("m1", put(key, "01"), T0 + 4_000)], debounced));
      expect(calls).toEqual([[key, AT, undefined, { delaySeconds: 240, debouncedAt: MARK }]]);
      const line = lines.find((l) => l.message === "search index debounced")!;
      expect(line.remaining_s).toBe(240);
      expect(lagOf(line)).toEqual({ s3_event_age_ms: 9_000, event_age_ms: 5_000, queue_origin: "s3" });
      // The retry comes back marked with the time, its pointer unchanged (the fake upsert always applies, so the
      // pointer stage's answer is pinned), and finds the scope busy: it goes back with both again.
      const original = pointerModule.indexPointer;
      const pointerSpy = spyOn(pointerModule, "indexPointer").mockImplementation((async (...a: Parameters<typeof original>) =>
        ({ ...(await original(...a)), status: "unchanged" })) as never);
      spy.mockResolvedValue({ manifests: 1, rows: 0, inserted: 0, deleted: 0, complete: false, busy: true, reasons: [] });
      calls.length = 0;
      try {
        await captured(() => processBatch([msg("m2", requeueBody(key, AT, undefined, MARK), T0 + 8_000)], debounced));
      } finally {
        pointerSpy.mockRestore();
      }
      expect(spy.mock.calls.at(-1)![1].debounce).toEqual({ seconds: 300, retry: true });
      expect(calls).toEqual([[key, AT, undefined, { debouncedAt: MARK }]]);
    } finally {
      spy.mockRestore();
    }
  });

  test("a debounce_covered skip carries no lag fields (its ages would be the debounce wait); an already_current skip keeps them", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 9_000);
    const spy = spyOn(searchIndexModule, "indexSearchScope");
    try {
      for (const [reason, lag] of [["debounce_covered", {}], ["already_current", { s3_event_age_ms: 9_000, event_age_ms: 5_000, queue_origin: "s3" }]] as const) {
        spy.mockResolvedValue({ manifests: 1, rows: 0, inserted: 0, deleted: 0, complete: true, skipped: true, reasons: [reason] });
        const lines = await captured(() => processBatch([msg("m1", put(key, "01"), T0 + 4_000)], deps));
        const [skipped, ...more] = lines.filter((l) => l.message === "search index skipped");
        expect(more).toEqual([]);
        expect(skipped!.reason).toBe(reason);
        expect(lagOf(skipped)).toEqual(lag);
      }
    } finally {
      spy.mockRestore();
    }
  });

  test("the low-priority handoff line carries the lag fields", async () => {
    const key = await one();
    const handedOff: string[] = [];
    const { deps } = consumer(() => [key], () => T0 + 9_000);
    // put() names the ETag "e", never the manifest's: a superseded S3 notification.
    const lines = await captured(() => processBatch([msg("m1", put(key, "01"), T0 + 4_000)], { ...deps, lowPriority: async (k) => void handedOff.push(k) }));
    expect(handedOff).toEqual([key]);
    const [line, ...more] = lines.filter((l) => l.message === "search index superseded, moved to low priority");
    expect(more).toEqual([]);
    expect(lagOf(line)).toEqual({ s3_event_age_ms: 9_000, event_age_ms: 5_000, queue_origin: "s3" });
    expect(reconciled(lines)).toEqual([]);
  });

  test("the carried upload time never reaches the pointer stage: indexPointer gets the event without it", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 5_000);
    const spy = spyOn(pointerModule, "indexPointer");
    try {
      const [line] = reconciled(await captured(() => processBatch([msg("m1", requeueBody(key, AT), T0 + 1_000)], deps)));
      expect(lagOf(line)).toEqual({ s3_event_age_ms: 5_000, event_age_ms: 4_000, queue_origin: "requeue" });
      expect(spy).toHaveBeenCalledTimes(1);
      expect(spy.mock.calls[0]![0]).toEqual({ provider: "s3", key });
      expect("oldestEventTime" in spy.mock.calls[0]![0]).toBe(false);
      // Nor does the no-uploads marker.
      spy.mockClear();
      await captured(() => processBatch([msg("m2", requeueBody(key, undefined, true), T0 + 1_000)], deps));
      expect(spy.mock.calls.map((c) => c[0])).toEqual([{ provider: "s3", key }]);
      // Nor does the search debounce mark.
      spy.mockClear();
      await captured(() => processBatch([msg("m3", requeueBody(key, AT, undefined, "2026-11-01T10:00:30.123456Z"), T0 + 1_000)], deps));
      expect(spy.mock.calls.map((c) => c[0])).toEqual([{ provider: "s3", key }]);
    } finally {
      spy.mockRestore();
    }
  });

  test("a delete-only busy pass requeues with no_uploads; coalesced with a PUT on the retry, the PUT's age is reported (10000 ms)", async () => {
    const key = await one();
    let busy = true;
    let clock = T0;
    const { deps, requeued } = consumer(() => [key], () => clock, () => busy);
    // Delete only: no upload covered, which is not the same as an unknown upload.
    await captured(() => processBatch([msg("d", put(key, "05", "2026-11-01T09:00:00.000Z", "ObjectRemoved:Delete"), T0)], deps));
    expect(requeued).toEqual([{ key, noUploads: true }]);
    const body = requeueBody(key, undefined, true);
    expect(body).toBe(JSON.stringify({ reconcile: { key, requeued: true, no_uploads: true } }));
    busy = false;
    clock = T0 + 10_000;
    // The retry coalesces with a real PUT whose upload time is known: the PUT's age alone.
    const lines = await captured(() => processBatch([msg("r", body, T0 + 5_000), msg("p", put(key, "06", AT), T0 + 6_000)], deps));
    expect(lagOf(reconciled(lines)[0])).toEqual({ s3_event_age_ms: 10_000, event_age_ms: 5_000, queue_origin: "requeue" });
    expect(lagOf(pointers(lines)[0])).toEqual({ s3_event_age_ms: 10_000, event_age_ms: 5_000, queue_origin: "requeue" });
    // Alone, the retry reports no s3 age (it covers no upload), the queue wait and origin only.
    expect(lagOf(reconciled(await captured(() => processBatch([msg("r2", body, T0 + 9_000)], deps)))[0])).toEqual({ event_age_ms: 1_000, queue_origin: "requeue" });
    // A body without the marker (an older build's requeue) still counts as an unknown upload: omitted, never guessed.
    const legacy = await captured(() => processBatch([msg("r3", requeueBody(key), T0 + 5_000), msg("p2", put(key, "07", AT), T0 + 6_000)], deps));
    expect("s3_event_age_ms" in reconciled(legacy)[0]!).toBe(false);
    // A scope with a known upload beside the delete requeues the time, not the marker.
    busy = true;
    requeued.length = 0;
    await captured(() => processBatch([msg("d2", put(key, "08", AT, "ObjectRemoved:Delete"), T0), msg("p3", put(key, "09", AT), T0)], deps));
    expect(requeued).toEqual([{ key, time: AT }]);
  });

  test("an implausible upload time (the epoch, before it, before S3 existed) is unusable, direct or carried; a future time still clamps to 0", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 5_000);
    for (const at of ["1970-01-01T00:00:00.000Z", "1969-12-31T23:59:59.000Z", "1970-01-01T00:00:00.001Z", "2006-03-13T23:59:59.999Z"]) {
      for (const bodies of [[put(key, "01", at)], [requeueBody(key, at)], [put(key, "02", AT), requeueBody(key, at)]]) {
        const lines = await captured(() => processBatch(bodies.map((b, i) => msg(`m${i}`, b, T0 + 1_000)), deps));
        for (const l of [...reconciled(lines), ...pointers(lines)]) {
          expect([at, "s3_event_age_ms" in l]).toEqual([at, false]);
          expect(l.event_age_ms).toBe(4_000);
        }
      }
    }
    // The floor itself is usable.
    const [floor] = reconciled(await captured(() => processBatch([msg("f", put(key, "03", "2006-03-14T00:00:00.000Z"), T0 + 1_000)], deps)));
    expect(floor!.s3_event_age_ms).toBe(T0 + 5_000 - Date.UTC(2006, 2, 14));
    // A future upload time (clock skew), direct or carried: usable, clamped to 0.
    const future = new Date(T0 + 60_000).toISOString();
    for (const body of [put(key, "04", future), requeueBody(key, future)]) {
      const [line] = reconciled(await captured(() => processBatch([msg("x", body, T0 + 1_000)], deps)));
      expect(line!.s3_event_age_ms).toBe(0);
    }
    // An epoch SentTimestamp is no queue wait either: omitted.
    const [sent] = reconciled(await captured(() => processBatch([msg("s", put(key, "05"), 1)], deps)));
    expect(lagOf(sent)).toEqual({ s3_event_age_ms: 5_000, queue_origin: "s3" });
  });

  test("a scope with an unknown upload time requeues the key and the marker only", async () => {
    const key = await one();
    const { deps, requeued } = consumer(() => [key], () => T0, () => true);
    await captured(() => processBatch([msg("m1", put(key, "01")), msg("m2", JSON.stringify({ reconcile: { key } }))], deps));
    expect(requeued).toEqual([{ key }]);
    expect(requeueBody(requeued[0]!.key, requeued[0]!.time)).toBe(JSON.stringify({ reconcile: { key, requeued: true } }));
  });

  test("clamped at 0 when an event or enqueue time is ahead of the clock (skew); a non-finite clock omits both ages", async () => {
    const key = await one();
    const ahead = consumer(() => [key], () => T0 - 2_500);
    const [line] = reconciled(await captured(() => processBatch([msg("m1", put(key, "01"), T0 + 1_000)], ahead.deps)));
    expect(lagOf(line)).toEqual({ s3_event_age_ms: 0, event_age_ms: 0, queue_origin: "s3" });
    const broken = consumer(() => [key], () => Number.NaN);
    const [none] = reconciled(await captured(() => processBatch([msg("m2", put(key, "02"), T0)], broken.deps)));
    expect(keysOf(none)).toEqual([...RECONCILED_KEYS, "queue_origin"].sort());
  });

  test("the fields carry no ids, keys or times: only integers and the three origin words, and nothing else of the message is logged", async () => {
    const key = await one();
    const { deps } = consumer(() => [key], () => T0 + 5_000);
    const messageId = "059f36b3-02ba-4e7d-a2c1-8f1e1c0d9a77";
    const lines = await captured(() =>
      processBatch([{ messageId, body: put(key, "01"), sentTimestamp: String(T0 + 1_000) }, msg("m2", requeueBody(key, AT), T0 + 2_000), msg("m3", sweep(key), T0 + 3_000)], deps),
    );
    const tagged = lines.filter((l) => LAG.some((k) => k in l));
    expect(tagged.map((l) => l.message).sort()).toEqual(["pointer indexed", "search index reconciled"]);
    for (const l of tagged) {
      for (const k of ["event_age_ms", "s3_event_age_ms"]) if (k in l) expect(Number.isSafeInteger(l[k]) && (l[k] as number) >= 0).toBe(true);
      expect(["s3", "requeue", "sweep"]).toContain(l.queue_origin as string);
    }
    const text = JSON.stringify(lines);
    for (const secret of [messageId, key, AT, String(T0 + 1_000), "oldest_event_time", "requeued"]) expect(text).not.toContain(secret);
  });

  describe("content_sha256 on pointer indexed (LATENCY_DIGEST_WORKSPACE_IDS, latency correlation digest v3)", () => {
    // Obviously fake workspace ids; the fixture's own workspace is scope.workspaceId ("ws_1").
    const OTHER = "00000000-0000-4000-8000-00000000000a";
    const allow = (value: string | undefined) => latencyDigestWorkspacesFromEnv(value === undefined ? {} : { LATENCY_DIGEST_WORKSPACE_IDS: value });
    async function pointerLine(deps: ConsumerDeps, key: string, seq: string): Promise<Line> {
      const [line, ...rest] = pointers(await captured(() => processBatch([msg("m1", put(key, seq), T0 + 2_000)], deps)));
      expect(rest).toEqual([]);
      return line!;
    }

    test("allow-listed workspace: the read manifest's digest, lowercase 64 hex; every other field as before", async () => {
      const key = await one();
      const digest = (await reader.read(key))!.manifest.raw.content_sha256;
      expect(digest).toMatch(/^[0-9a-f]{64}$/);
      const { deps } = consumer(() => [key], () => T0 + 5_000);
      // Trimmed, lowercased, empties ignored; the scope's id is compared lowercased.
      const listed = { ...deps, latencyDigestWorkspaces: allow(` ${OTHER} , ${scope.workspaceId.toUpperCase()} ,, `) };
      const line = await pointerLine(listed, key, "01");
      expect(line.content_sha256).toBe(digest);
      expect(keysOf(line)).toEqual([...POINTER_KEYS, ...LAG, "content_sha256"].sort());
      expect(lagOf(line)).toEqual({ s3_event_age_ms: 5_000, event_age_ms: 3_000, queue_origin: "s3" });
      expect(line).toMatchObject({ outcome: "indexed", revision: 1, workspace_id: scope.workspaceId });
      // The same revision again: still the digest of what was read.
      expect((await pointerLine(listed, key, "02")).content_sha256).toBe(digest);
    });

    test("a workspace not in the list, the variable unset or blank, or no set at all: absent, the line exactly as before", async () => {
      const key = await one();
      const { deps } = consumer(() => [key], () => T0 + 5_000);
      // A plain Set naming the workspace is not an allow-list (latency-digest.ts): it fails closed too.
      const cases: unknown[] = [allow(OTHER), allow(undefined), allow(""), allow(" , ,"), new Set([scope.workspaceId]), undefined];
      for (const [i, set] of cases.entries()) {
        const line = await pointerLine(set === undefined ? deps : { ...deps, latencyDigestWorkspaces: set as never }, key, `1${i}`);
        expect("content_sha256" in line).toBe(false);
        expect(keysOf(line)).toEqual([...POINTER_KEYS, ...LAG].sort());
      }
    });

    test("a malformed digest is omitted (never thrown, the line otherwise unchanged); a \\x-prefixed or uppercase one is normalized", async () => {
      const key = await one();
      const { deps } = consumer(() => [key], () => T0 + 5_000);
      const listed = { ...deps, latencyDigestWorkspaces: allow(scope.workspaceId) };
      const spy = spyOn(pointerModule, "indexPointer");
      try {
        const outcome = (contentSha256: unknown) => ({ status: "indexed" as const, scope, manifestKey: key, revision: 1, contentSha256: contentSha256 as string });
        const bad: unknown[] = ["z".repeat(64), "a".repeat(63), "a".repeat(65), "", "\\x", `0x${"a".repeat(64)}`, ` ${"a".repeat(64)}`, 42, null, undefined];
        for (const [i, digest] of bad.entries()) {
          spy.mockResolvedValueOnce(outcome(digest));
          const line = await pointerLine(listed, key, `2${i}`);
          expect([digest, "content_sha256" in line]).toEqual([digest, false]);
          expect(keysOf(line)).toEqual([...POINTER_KEYS, ...LAG].sort());
        }
        spy.mockResolvedValueOnce(outcome(`\\x${"AB".repeat(32)}`));
        expect((await pointerLine(listed, key, "30")).content_sha256).toBe("ab".repeat(32));
      } finally {
        spy.mockRestore();
      }
    });

    test("a delete carries no digest even for an allow-listed workspace", async () => {
      const key = await one();
      let live = [key];
      const { deps } = consumer(() => live, () => T0 + 5_000);
      const listed = { ...deps, latencyDigestWorkspaces: allow(scope.workspaceId) };
      expect((await pointerLine(listed, key, "40")).content_sha256).toMatch(/^[0-9a-f]{64}$/);
      await store.delete(objectKey(key));
      live = [];
      const [line, ...rest] = pointers(await captured(() => processBatch([msg("m2", put(key, "41", AT, "ObjectRemoved:Delete"), T0 + 2_000)], listed)));
      expect(rest).toEqual([]);
      expect(line!.outcome).toBe("deleted");
      expect("content_sha256" in line!).toBe(false);
    });

    test("a correlation aid, not a unique upload id: two sessions uploading identical bytes at revision 1 share (content_sha256, revision)", async () => {
      // The ambiguity the measurement contract must reject (docs/local-stack.md "Latency correlation digest").
      const records = [event("r1", "1", Date.parse("2026-11-01T10:00:01Z"), "identical bytes")];
      const a = await writeSession("srv_bb", records, 1, { physicalSessionId: "sess_dup_a" });
      const b = await writeSession("srv_bb", records, 1, { physicalSessionId: "sess_dup_b" });
      expect(a).not.toBe(b);
      const { deps } = consumer(() => [a, b], () => T0 + 5_000);
      const listed = { ...deps, latencyDigestWorkspaces: allow(scope.workspaceId) };
      const lines = pointers(await captured(() => processBatch([msg("m1", put(a, "50"), T0 + 2_000), msg("m2", put(b, "51"), T0 + 2_000)], listed)));
      expect(lines.map((l) => l.session_id).sort()).toEqual(["sess_dup_a", "sess_dup_b"]);
      expect(lines.map((l) => l.revision)).toEqual([1, 1]);
      expect(lines[0]!.content_sha256).toMatch(/^[0-9a-f]{64}$/);
      expect(lines[1]!.content_sha256).toBe(lines[0]!.content_sha256);
    });

    test("the Lambda reads LATENCY_DIGEST_WORKSPACE_IDS once into the consumer deps; unset or blank: no field", async () => {
      const base = {
        AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "b", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
        SESSION_PIPELINE_SECRET_ARN: "synthetic", SESSION_PIPELINE_QUEUE_URL: "https://sqs.invalid/q",
      };
      const secret = JSON.stringify({ hoopdb_url: "postgresql://synthetic.invalid/fixture", clickhouse: { url: "http://127.0.0.1:1", user: "u", password: "p", database: "d" } });
      for (const [value, expected] of [[undefined, undefined], ["", undefined], [" , ", undefined], [` ${OTHER.toUpperCase()} ,`, [OTHER]]] as const) {
        const env = lambdaEnv({ ...base, ...(value === undefined ? {} : { LATENCY_DIGEST_WORKSPACE_IDS: value }) });
        expect(env.latencyDigestWorkspaces?.ids()).toEqual(expected === undefined ? undefined : [...expected]);
        const rt = runtimeFromSecret(env, secret, "synthetic-generation");
        try {
          expect(rt.deps.latencyDigestWorkspaces?.ids()).toEqual(expected === undefined ? undefined : [...expected]);
        } finally {
          await (rt.deps.pointer.db as unknown as { end(): Promise<void> }).end();
        }
      }
    });
  });
});
