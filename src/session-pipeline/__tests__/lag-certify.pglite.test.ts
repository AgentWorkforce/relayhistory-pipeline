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
    // The same epoch again: already certified, nothing read or written.
    expect(await certifyLagSafe(x.keys[0]!, io(r))).toMatchObject({ status: "already_certified" });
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

  /**
   * Review major 1: one canonical session with two live pointers on ONE machine (two physical session_ids; the
   * session_index key includes session_id). A machine-keyed map kept one of them, so the sibling's rewrite or
   * retraction went unseen and the primary's plain append was certified. Keyed by pointer identity, both refuse.
   */
  test("two physical sessions on one machine under one canonical: a sibling rewritten or retracted is never certified", async () => {
    const sibling = "96bulls/org/v1/sibling-same-machine/manifest.json";
    for (const change of ["rewritten", "retracted"] as const) {
      const r = await rig();
      await r.state.ensureSchema(r.db);
      // The sibling: a second physical session of the same canonical session, on the same machine as the primary.
      await r.hoop.pg.query("CREATE TEMP TABLE sib AS SELECT * FROM sessions.session_index WHERE manifest_key=$1", [x.keys[0]]);
      await r.hoop.pg.query("UPDATE sib SET session_id=session_id || '-sibling', manifest_key=$1, canonical_session_id=$2, content_sha256=decode($3,'hex')",
        [sibling, x.canonicalId, "a".repeat(64)]);
      await r.hoop.pg.query("INSERT INTO sessions.session_index SELECT * FROM sib");
      const machines = (await r.hoop.pg.query<{ n: string; m: string }>(
        "SELECT count(*)::text n, count(DISTINCT machine_id)::text m FROM sessions.session_index WHERE coalesce(canonical_session_id,session_id)=$1 AND deleted_at IS NULL", [x.canonicalId])).rows[0]!;
      expect(machines).toEqual({ n: "2", m: "1" });
      // The complete pass covers both pointers (the primary at its first 3 chunks).
      const manifest = (await x.reader.read(x.keys[0]!))!.manifest;
      let i = 0, digest = "";
      for await (const step of contentSha256Chain(manifest.raw.chunks)) if (++i === 3) { digest = step; break; }
      await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex') WHERE manifest_key=$2", [digest, x.keys[0]]);
      await record(r, true);
      const stored = (await row(r)).last_complete_sources as { sources: Record<string, unknown> };
      // The sibling changes: rewritten at its key (another digest), or retracted (tombstoned).
      if (change === "rewritten")
        await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex'), revision=revision+1 WHERE manifest_key=$2", ["b".repeat(64), sibling]);
      else await r.hoop.pg.query("UPDATE sessions.session_index SET deleted_at=now() WHERE manifest_key=$1", [sibling]);
      // The primary only appends plain inserts.
      await r.hoop.pg.query("UPDATE sessions.session_index SET content_sha256=decode($1,'hex'), revision=revision+1 WHERE manifest_key=$2", [manifest.raw.content_sha256, x.keys[0]]);
      const out = await certifyLagSafe(x.keys[0]!, io(r));
      expect(out.status, change).toBe("refused");
      expect((await row(r)).lag_safe_epoch, change).toBeNull();
      // The complete pass recorded both pointers, by pointer identity.
      expect(Object.keys(stored.sources).sort(), change).toEqual([x.keys[0]!, sibling].sort());
      await r.hoop.pg.close();
    }
  }, 240_000);

  test("a stored complete pass of the machine-keyed format is never proved against: re-certify after a new complete pass", async () => {
    const r = await rig();
    await r.state.ensureSchema(r.db);
    await completeAtPrefix(r, 3);
    // As the first, machine-keyed format stored it (no `v`), with a certificate it carried.
    const v2 = (await row(r)).last_complete_sources as { canonical: string; sources: Record<string, [string, string]> };
    const machine = (await r.hoop.pg.query<{ m: string }>("SELECT machine_id m FROM sessions.session_index WHERE manifest_key=$1", [x.keys[0]])).rows[0]!.m;
    const old = { canonical: v2.canonical, sources: { [machine]: Object.values(v2.sources)[0] } };
    await r.hoop.pg.query("UPDATE search_index.projection_state SET last_complete_sources=$1::jsonb, lag_safe_epoch=last_complete_epoch+1", [JSON.stringify(old)]);
    expect(await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.lastComplete!(tx, SCOPE))).toBeNull();
    expect(await certifyLagSafe(x.keys[0]!, io(r))).toMatchObject({ status: "no_complete_pass" });
    // Even handed the old map, the certificate UPDATE refuses the old format.
    const lastEpoch = (await row(r)).last_complete_epoch as string;
    expect(await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.certify!(tx, SCOPE, lastEpoch, String(BigInt(lastEpoch) + 1n), old.sources as Record<string, [string, string]>))).toBe(false);
    // An incomplete record clears the certificate the old format carried; a complete one writes the new format.
    await record(r, false);
    expect((await row(r)).lag_safe_epoch).toBeNull();
    await record(r, true);
    expect(((await row(r)).last_complete_sources as { v: number }).v).toBe(2);
    await r.hoop.pg.close();
  }, 120_000);

  test("an incomplete record under another canonical id clears the certificate; certify() refuses once the canonical moved (review major 2)", async () => {
    const r = await rig();
    await r.state.ensureSchema(r.db);
    await completeAtPrefix(r, 3);
    const lastEpoch = (await row(r)).last_complete_epoch as string;
    const now = await epoch(r);
    const proved = (await io(r).snapshot(x.keys[0]!))!.sources;
    // An incomplete record under the same canonical keeps the certificate's ground.
    await record(r, false);
    expect(await certifyLagSafe(x.keys[0]!, io(r))).toMatchObject({ status: "certified", epoch: now });
    // An incomplete record under another canonical clears it: it was proved for the old canonical's directory row.
    await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.record(tx, SCOPE, { revision: 1, rows: 3, complete: false, at: new Date(), canonicalSessionId: "other-canonical" }));
    expect((await row(r)).lag_safe_epoch).toBeNull();
    // And no certificate lands on that row while its canonical differs from the complete pass's.
    expect(await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.certify!(tx, SCOPE, lastEpoch, now, proved))).toBe(false);
    expect((await row(r)).lag_safe_epoch).toBeNull();
    await r.hoop.pg.close();
  }, 120_000);

  test("a soft-deleted directory row fails closed: no snapshot sources, no certificate, no lagged record (review m4)", async () => {
    const r = await rig();
    await r.state.ensureSchema(r.db);
    await completeAtPrefix(r, 3);
    const lastEpoch = (await row(r)).last_complete_epoch as string;
    const now = await epoch(r);
    const proved = (await io(r).snapshot(x.keys[0]!))!.sources;
    expect(Object.keys(proved)).toEqual([x.keys[0]!]);
    await r.hoop.pg.query("UPDATE sessions.session_directory SET deleted_at=now() WHERE org_id=$1 AND harness=$2", [SCOPE.orgId, SCOPE.harness]);
    expect(await epoch(r)).toBe(now);
    // The write guards (postgres-search-state.ts certify, recordLagged), handed the sources proved before the delete.
    expect(await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.certify!(tx, SCOPE, lastEpoch, now, proved))).toBe(false);
    expect(await r.tenant(SCOPE.orgId, SCOPE.workspaceId, (tx) => r.state.recordLagged!(tx, SCOPE, { revision: 2, rows: 3, at: new Date(), canonicalSessionId: x.canonicalId },
      { epoch: lastEpoch, sources: proved }, { epoch: now, sources: proved }))).toBe(false);
    // The snapshot (consumer-service.ts lagSides): no sources, so no proof.
    expect((await io(r).snapshot(x.keys[0]!))!.sources).toEqual({});
    expect(await certifyLagSafe(x.keys[0]!, io(r))).toMatchObject({ status: "refused", reason: "siblings_changed" });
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
