/**
 * D2 (SEARCH_INDEX_LAG_CERTIFY, search-index.ts lagComplete): a large session that keeps being written to never
 * completes today, because each upload moves the directory epoch under the pass and its directory write fails
 * (directory_event_sources_changed). With lagComplete, a pass whose pointers since only appended plain inserts is
 * recorded complete at the epoch it read, with the digests it read, and certified lag-safe for the current epoch,
 * so the read API can serve it as lagging. A retraction appended meanwhile, or the flag off, leaves the pass
 * incomplete exactly as before. On a migrated HoopDb (PGlite) with the registered Postgres search adapter; the
 * append lands inside the pass's own transaction, just before its directory write, as a concurrent pointer stage
 * would. Synthetic data only.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { createSearchIndexRegistry } from "@rhc/adapters/defaults.ts";
import { TENANT_SETTINGS_SQL, type TenantSqlRunner } from "@rhc/search-index/postgres.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { contentSha256Chain, type ManifestV1 } from "../../../packages/object-store/src/manifest.ts";
import { objectKey } from "../../../packages/object-store/src/index.ts";
import type { ManifestReader } from "../../../packages/pipeline/src/lib/pipeline/adapter.ts";
import { prefixAllowed, prefixOrgResolver } from "../../shared/vendor.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import { writeDirectoryEvents } from "../../hoopdb/session-directory-events.ts";
import { processBatch } from "../consumer.ts";
import { lagCertifyIo, lagCompleteFor } from "../consumer-service.ts";
import { droppedFanout } from "../pointer.ts";
import { postgresSearchState } from "../postgres-search-state.ts";
import { indexSearchScope, LAG_COMPLETE, type SearchIndexDeps } from "../search-index.ts";
import type { SearchServiceBinding } from "../search-adapter.ts";
import { SCOPE, T0, direct, exportStreamScope, prefixFor, type ExportedScope, type Line } from "../../session-read-api/__tests__/stream-fixture.ts";
import { clonedReplayDatabase, closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";

const bindings = { PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true" };
const NOW = new Date("2026-11-01T12:00:00.000Z");
const K = 3; // the pass reads the first K chunks; the rest are the append that lands mid-pass

beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

/** `full` cut to its first `k` chunks: the revision the pass reads before the append. */
async function truncated(full: ManifestV1, k: number): Promise<ManifestV1> {
  const chunks = full.raw.chunks.slice(0, k);
  let i = 0, sha = "";
  for await (const step of contentSha256Chain(full.raw.chunks)) if (++i === k) { sha = step; break; }
  const last = chunks[chunks.length - 1]!;
  return {
    ...full, revision: full.revision,
    raw: { ...full.raw, chunks, chunk_count: k, content_sha256: sha, raw_bytes: chunks.reduce((n, c) => n + c.bytes, 0),
      stored_bytes: chunks.reduce((n, c) => n + c.stored_bytes, 0), next_offset: last.start_offset + last.bytes },
  };
}

async function rig(lines: Line[], opts: { lag: boolean; stream?: boolean }) {
  const x: ExportedScope = await exportStreamScope(lines, 400);
  const key = x.keys[0]!;
  const full = (await x.reader.read(key))!.manifest;
  const old = await truncated(full, K);
  let phase: "old" | "new" = "old";
  const reader: ManifestReader = {
    provider: x.reader.provider, bucket: x.reader.bucket,
    async read(k, o) { const r = await x.reader.read(k, o); return r && k === key && phase === "old" ? { ...r, manifest: old } : r; },
  };
  const hoop = await clonedReplayDatabase();
  const pointer = {
    db: { ...hoop.db, pool: undefined, end: async () => {} } as never,
    lock: (async (_s: unknown, work: () => Promise<unknown>) => work()) as never,
    reader, exists: async (k: string) => (await x.store.head(objectKey(k as never))) !== undefined,
    orgs: prefixOrgResolver, allowPrefix: (p: string, o: string) => prefixAllowed(bindings, p, o), fanout: droppedFanout,
  } as never;
  expect((await processBatch([{ messageId: "m", body: JSON.stringify({ reconcile: { key } }) }], { pointer })).batchItemFailures).toEqual([]);
  const tenant = <T,>(orgId: string, workspaceId: string, work: (tx: SqlExecutor) => Promise<T>) =>
    hoop.pg.transaction(async (tx) => {
      await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
      return work(tx as unknown as SqlExecutor);
    }) as Promise<T>;
  const state = postgresSearchState({ backendId: "lag-pg", fromMs: 0, lagCertify: true, reader: tenant });
  await state.ensureSchema(hoop.pg as unknown as SqlExecutor);
  const searchDb = new PGlite({ extensions: { pg_trgm } });
  await searchDb.exec("CREATE EXTENSION pg_trgm");
  const runner: TenantSqlRunner = (orgId, workspaceId, work) => searchDb.transaction(async (tx) => { await tx.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]); return work(tx); });
  const composed = composeSearchService({ registry: createSearchIndexRegistry(), state: () => state }, { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: searchDb }, "writer", runner);
  await composed.index.ensureSchema();
  const adapter: SearchServiceBinding = { index: composed.index, state };
  const io = lagCertifyIo(hoop.pg as unknown as SqlExecutor, { lastComplete: state.lastComplete!.bind(state), certify: state.certify!.bind(state) }, tenant as never,
    { reader, store: x.store, prefixFor });
  const deps: SearchIndexDeps = {
    transact: (work) => hoop.pg.transaction((tx) => work(tx as unknown as SqlExecutor)) as never,
    reader, store: x.store, adapter, prefixFor, now: () => NOW,
    ...(opts.lag ? { lagComplete: lagCompleteFor(state.recordLagged!.bind(state), io) } : {}),
    // The in-transaction streamed reconcile (staging's large-scope path): too large for one whole read, streaming on.
    ...(opts.stream ? { limits: { maxScopeBytes: 1, maxScopeEvents: 1, insertBatch: 4 }, stream: { maxReadBytes: 1 << 30, maxReadEvents: 1 << 24 } } : {}),
    // The append lands mid-pass: the pointer stage names the full revision (the trigger moves the epoch) just before the directory write.
    writeEvents: async (tx, k, input) => {
      if (phase === "old") {
        phase = "new";
        await tx.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex'), revision=revision+1 WHERE manifest_key=$2", [full.raw.content_sha256, key]);
      }
      return writeDirectoryEvents(tx, k, input);
    },
  } as SearchIndexDeps;
  const row = async () => (await hoop.pg.query<Record<string, unknown>>(
    "SELECT complete, source_epoch::text, last_complete_epoch::text, last_complete_sources, lag_safe_epoch::text FROM search_index.projection_state")).rows[0];
  const epoch = async () => (await hoop.pg.query<{ e: string }>("SELECT event_projection_epoch::text e FROM sessions.session_directory WHERE org_id=$1", [SCOPE.orgId])).rows[0]!.e;
  const rows = async () => (await composed.index.query({ tenant: { orgId: SCOPE.orgId, workspaceId: SCOPE.workspaceId }, order: "asc", limit: 1000 })).hits.length;
  const close = async () => { await searchDb.close(); await hoop.pg.close(); await x.dispose(); };
  return { deps, row, epoch, rows, old, full, close };
}

const plain = (from: number, to: number): Line[] => Array.from({ length: to - from }, (_, i) => direct("m1", `e-${from + i}`, T0 + (from + i) * 1_000));

describe("D2: a pass the pointers outran by plain appends completes at what it read", () => {
  test("appends only: recorded complete at the read epoch with the read digests, and certified for the current epoch", async () => {
    const r = await rig(plain(0, 30), { lag: true });
    try {
      const before = await r.epoch();
      const out = await indexSearchScope(SCOPE, r.deps);
      expect(out.reasons).toContain(LAG_COMPLETE);
      expect(out.reasons).toContain("directory_event_sources_changed");
      expect(out.complete).toBe(false); // the directory still owes the newer revision a pass
      const now = await r.epoch();
      expect(BigInt(now)).toBeGreaterThan(BigInt(before));
      const st = (await r.row())!;
      expect(st).toMatchObject({ complete: true, source_epoch: before, last_complete_epoch: before, lag_safe_epoch: now });
      // The recorded digests are those the pass READ (the truncated revision), not the current pointer's.
      expect(Object.values((st.last_complete_sources as { sources: Record<string, [string, string]> }).sources)[0]![1]).toBe(r.old.raw.content_sha256);
      expect(await r.rows()).toBeGreaterThan(0);
    } finally { await r.close(); }
  }, 120_000);

  test("a retraction appended meanwhile: refused; the pass is incomplete as before and nothing is certified", async () => {
    const lines = [...plain(0, 12), { machine: "m1", record: { ...direct("m1", "e-1", T0 + 1_000).record, revision: "2" } }, ...plain(12, 30)];
    const r = await rig(lines, { lag: true });
    try {
      const out = await indexSearchScope(SCOPE, r.deps);
      expect(out.reasons).not.toContain(LAG_COMPLETE);
      expect(out.reasons).toContain("directory_event_sources_changed");
      expect(await r.row()).toMatchObject({ complete: false, lag_safe_epoch: null });
    } finally { await r.close(); }
  }, 120_000);

  test("flag off (no lagComplete): unchanged, the pass is incomplete and nothing lag-safe is written", async () => {
    const r = await rig(plain(0, 30), { lag: false });
    try {
      const out = await indexSearchScope(SCOPE, r.deps);
      expect(out.reasons).not.toContain(LAG_COMPLETE);
      expect(await r.row()).toMatchObject({ complete: false, last_complete_epoch: null, lag_safe_epoch: null });
    } finally { await r.close(); }
  }, 120_000);
});

describe("D2 on the in-transaction streamed reconcile (a large session, streaming on, staged off)", () => {
  test("appends only: the streamed pass is recorded complete at what it read and certified for now", async () => {
    const r = await rig(plain(0, 30), { lag: true, stream: true });
    try {
      const before = await r.epoch();
      const out = await indexSearchScope(SCOPE, r.deps);
      expect(out.stream).toBeDefined();
      expect(out.reasons).toContain(LAG_COMPLETE);
      expect(await r.row()).toMatchObject({ complete: true, source_epoch: before, last_complete_epoch: before, lag_safe_epoch: await r.epoch() });
    } finally { await r.close(); }
  }, 120_000);

  test("a retraction appended meanwhile: the streamed pass stays incomplete", async () => {
    const lines = [...plain(0, 12), { machine: "m1", record: { ...direct("m1", "e-1", T0 + 1_000).record, revision: "2" } }, ...plain(12, 30)];
    const r = await rig(lines, { lag: true, stream: true });
    try {
      const out = await indexSearchScope(SCOPE, r.deps);
      expect(out.stream).toBeDefined();
      expect(out.reasons).not.toContain(LAG_COMPLETE);
      expect(await r.row()).toMatchObject({ complete: false, lag_safe_epoch: null });
    } finally { await r.close(); }
  }, 120_000);
});
