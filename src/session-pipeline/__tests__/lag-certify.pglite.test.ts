/**
 * SEARCH_INDEX_LAG_CERTIFY's database half on a migrated HoopDb (PGlite): the owner bootstrap adds the lag-safe
 * columns and their read grant; a complete record keeps the newest complete pass (epoch, time, sources) and an
 * incomplete one does not erase it; lagCertifyIo's snapshot and certifyLagSafe certify a real appended manifest for
 * the current epoch only; any later pointer change outruns the certificate; a complete record clears it; and the
 * consumer refuses to start the flag without the columns. Synthetic data only.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { contentSha256Chain } from "../../../packages/object-store/src/manifest.ts";
import { objectKey } from "../../../packages/object-store/src/index.ts";
import { prefixAllowed, prefixOrgResolver } from "../../shared/vendor.ts";
import { processBatch } from "../consumer.ts";
import { lagCertifyIo } from "../consumer-service.ts";
import { droppedFanout } from "../pointer.ts";
import { certifyLagSafe } from "../lag-certify.ts";
import { assertLagCertifySchema, postgresSearchState } from "../postgres-search-state.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { SCOPE, T0, direct, exportStreamScope, prefixFor, type ExportedScope } from "../../session-read-api/__tests__/stream-fixture.ts";
import { clonedReplayDatabase, closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";

const bindings = { PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true" };
const BACKEND = "lag-pg";

beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

describe("lag certification against HoopDb", () => {
  let x: ExportedScope;
  beforeAll(async () => {
    x = await exportStreamScope(Array.from({ length: 30 }, (_, i) => direct("m1", `e-${i}`, T0 + i * 1_000)), 400);
  }, 120_000);
  afterAll(() => x?.dispose());

  async function rig() {
    const hoop = await clonedReplayDatabase();
    const db = { query: (sql: string, params?: unknown[]) => hoop.pg.query(sql, params) } as unknown as SqlExecutor;
    const tenant = <T,>(orgId: string, workspaceId: string, work: (tx: SqlExecutor) => Promise<T>) =>
      hoop.pg.transaction(async (tx) => {
        await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
        return work(tx as unknown as SqlExecutor);
      }) as Promise<T>;
    // The pointer stage: session_index and the directory row.
    const pointer = {
      db: { ...hoop.db, pool: undefined, end: async () => {} } as never,
      lock: (async (_s: unknown, work: () => Promise<unknown>) => work()) as never,
      reader: x.reader, exists: async (k: string) => (await x.store.head(objectKey(k as never))) !== undefined,
      orgs: prefixOrgResolver, allowPrefix: (p: string, o: string) => prefixAllowed(bindings, p, o), fanout: droppedFanout,
    } as never;
    expect((await processBatch(x.keys.map((key, n) => ({ messageId: `m-${n}`, body: JSON.stringify({ reconcile: { key } }) })), { pointer })).batchItemFailures).toEqual([]);
    const state = postgresSearchState({ backendId: BACKEND, fromMs: 0, lagCertify: true, reader: tenant });
    return { hoop, db, tenant, state };
  }
  const epoch = async (r: Awaited<ReturnType<typeof rig>>) =>
    (await r.hoop.pg.query<{ e: string }>("SELECT event_projection_epoch::text e FROM sessions.session_directory WHERE org_id=$1 AND harness=$2", [SCOPE.orgId, SCOPE.harness])).rows[0]!.e;
  const row = async (r: Awaited<ReturnType<typeof rig>>) =>
    (await r.hoop.pg.query<Record<string, unknown>>("SELECT complete, source_epoch::text, last_complete_epoch::text, last_complete_sources, lag_safe_epoch::text FROM search_index.projection_state")).rows[0]!;
  const record = (r: Awaited<ReturnType<typeof rig>>, complete: boolean) =>
    r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.record(tx, SCOPE, { revision: 1, rows: 3, complete, at: new Date(), canonicalSessionId: x.canonicalId }));
  /** Pretend the complete pass ran when the manifest had only its first `k` chunks: the pointer named that digest. */
  async function completeAtPrefix(r: Awaited<ReturnType<typeof rig>>, k: number) {
    const manifest = (await x.reader.read(x.keys[0]!))!.manifest;
    let i = 0, digest = "";
    for await (const step of contentSha256Chain(manifest.raw.chunks)) if (++i === k) { digest = step; break; }
    await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex') WHERE manifest_key=$2", [digest, x.keys[0]]);
    await record(r, true);
    // The append lands: a new revision naming the real digest (the trigger moves the epoch on the revision).
    await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex'), revision=revision+1 WHERE manifest_key=$2", [manifest.raw.content_sha256, x.keys[0]]);
    return manifest;
  }
  const io = (r: Awaited<ReturnType<typeof rig>>) =>
    lagCertifyIo(r.db, { lastComplete: r.state.lastComplete!.bind(r.state), certify: r.state.certify!.bind(r.state) }, r.tenant as never, { reader: x.reader, store: x.store, prefixFor });

  test("the bootstrap adds the columns and grants the read role the readable ones; the flag refuses without them", async () => {
    const r = await rig();
    await expect(assertLagCertifySchema(r.db)).rejects.toThrow("SEARCH_INDEX_LAG_CERTIFY needs search state column");
    await r.state.ensureSchema(r.db);
    await assertLagCertifySchema(r.db);
    const grants = (await r.hoop.pg.query<{ c: string }>(
      "SELECT column_name c FROM information_schema.column_privileges WHERE table_schema='search_index' AND table_name='projection_state' AND grantee='bulls96_read_api' AND privilege_type='SELECT'")).rows.map((g) => g.c);
    if (grants.length > 0) { // the read role exists in this clone
      for (const c of ["updated_at", "last_complete_epoch", "last_complete_at", "lag_safe_epoch", "lag_safe_at"]) expect(grants).toContain(c);
      expect(grants).not.toContain("last_complete_sources");
    }
    await r.hoop.pg.close();
  }, 120_000);

  test("a complete record keeps its pass; an incomplete one keeps the last complete; an append is certified for the current epoch only", async () => {
    const r = await rig();
    await r.state.ensureSchema(r.db);
    await completeAtPrefix(r, 3);
    const recorded = await row(r);
    expect(recorded.complete).toBe(true);
    expect((recorded.last_complete_sources as { canonical: string }).canonical).toBe(x.canonicalId);
    const lastEpoch = recorded.last_complete_epoch as string;
    // The large lane's claim records the scope owing: the last complete pass survives it.
    await record(r, false);
    expect(await row(r)).toMatchObject({ complete: false, last_complete_epoch: lastEpoch });
    const now = await epoch(r);
    expect(BigInt(now)).toBeGreaterThan(BigInt(lastEpoch));
    const out = await certifyLagSafe(x.keys[0]!, io(r));
    expect(out).toMatchObject({ status: "certified", epoch: now, manifests: 1 });
    expect((await row(r)).lag_safe_epoch).toBe(now);
    // Any later pointer change moves the epoch past the certificate; certifying the old epoch no longer lands.
    const sources = (await (io(r)).snapshot(x.keys[0]!))!.sources;
    await r.hoop.pg.query("UPDATE sessions.session_index SET revision=revision+1 WHERE manifest_key=$1", [x.keys[0]]);
    expect(BigInt(await epoch(r))).toBeGreaterThan(BigInt(now));
    expect(await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.certify!(tx, SCOPE, lastEpoch, now, sources))).toBe(false);
    // A digest that changed without a revision (no epoch move) still refuses at write time.
    const current = await epoch(r);
    const proved = (await io(r).snapshot(x.keys[0]!))!.sources;
    await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex') WHERE manifest_key=$2", ["f".repeat(64), x.keys[0]]);
    expect(await epoch(r)).toBe(current);
    expect(await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.certify!(tx, SCOPE, lastEpoch, current, proved))).toBe(false);
    // A complete record supersedes the certificate.
    await record(r, true);
    expect(await row(r)).toMatchObject({ complete: true, lag_safe_epoch: null });
    await r.hoop.pg.close();
  }, 120_000);

  test("a pointer that names a digest the manifest's chain never passes through is refused (not_append), nothing written", async () => {
    const r = await rig();
    await r.state.ensureSchema(r.db);
    await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex') WHERE manifest_key=$2", ["e".repeat(64), x.keys[0]]);
    await record(r, true);
    const manifest = (await x.reader.read(x.keys[0]!))!.manifest;
    await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex'), revision=revision+1 WHERE manifest_key=$2", [manifest.raw.content_sha256, x.keys[0]]);
    expect(await certifyLagSafe(x.keys[0]!, io(r))).toMatchObject({ status: "refused", reason: "not_append" });
    expect((await row(r)).lag_safe_epoch).toBeNull();
    await r.hoop.pg.close();
  }, 120_000);

  test("without the flag the writer is byte-identical: no lag-safe column is written", async () => {
    const r = await rig();
    const plain = postgresSearchState({ backendId: BACKEND, fromMs: 0, reader: r.tenant });
    await plain.ensureSchema(r.db);
    await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => plain.record(tx, SCOPE, { revision: 1, rows: 3, complete: true, at: new Date(), canonicalSessionId: x.canonicalId }));
    expect(await row(r)).toMatchObject({ complete: true, last_complete_epoch: null, last_complete_sources: null, lag_safe_epoch: null });
    expect(plain.lastComplete).toBeUndefined();
    expect(plain.certify).toBeUndefined();
    await r.hoop.pg.close();
  }, 120_000);
});
