/**
 * The self-host tick's search budget (consumer.ts SearchBudget): a long search backlog must not delay the next
 * manifest listing. The real processBatch, runConsumerTick and pending-table SQL (PGlite) on a fake clock; only the
 * pointer and search passes are stand-ins, with a cost in fake time. consumer-service-tick.test.ts has the whole poll.
 * Synthetic keys only.
 */
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";
import { ensureServiceTables } from "../consumer-bootstrap.ts";
import { processBatch, type ConsumerDeps, type SearchBudget } from "../consumer.ts";
import {
  collectFreshnessSend,
  loadPendingDue,
  loadPendingMap,
  loadPendingWaiting,
  reconcileTombstonedScopes,
  runConsumerTick,
  searchDeadline,
  storeDeferred,
  storePending,
  storeTickOutcome,
  writerComposition,
  type ConsumerTickIo,
} from "../consumer-service.ts";
import * as pointerModule from "../pointer.ts";
import * as searchIndexModule from "../search-index.ts";
import { postgresSearchState } from "../postgres-search-state.ts";
import { writerTransactionSql } from "../transaction-sql.ts";
import { composeSearchService } from "../../shared/search-composition.ts";

const MINUTE = 60_000;
const EVERY = 5 * MINUTE;
const B = "test-backend";
const T0 = Date.parse("2026-11-01T12:00:00Z");
const body = (key: string, etag?: string) => JSON.stringify({ reconcile: { key, ...(etag ? { etag } : {}) } });
const scopeOf = (sessionId: string) => ({ orgId: "o", workspaceId: "w", harness: "h", sessionId });
/** `<session>` or `<session>@<machine>`. */
const sessionOf = (key: string) => key.split("@")[0]!;

const spies: { mockRestore(): void }[] = [];
const open: PGlite[] = [];
afterEach(async () => {
  for (const s of spies.splice(0)) s.mockRestore();
  for (const pg of open.splice(0)) await pg.close();
});

const asDb = (pg: PGlite): SqlExecutor => ({
  query: async <R>(text: string, params?: unknown[]) => ({ rows: (await pg.query(text, params as unknown[])).rows as R[] }),
});
async function serviceDb(): Promise<SqlExecutor> {
  const pg = new PGlite();
  open.push(pg);
  await pg.exec("CREATE SCHEMA sessions");
  const db = asDb(pg);
  await ensureServiceTables(db);
  return db;
}
const rowsOf = async (db: SqlExecutor) =>
  (await db.query<{ k: string; e: string | null; a: number; dead: boolean; code: string; at: string }>(
    `SELECT manifest_key k, manifest_etag e, attempts a, dead, last_error_code code, next_at::text at
       FROM sessions.search_consumer_pending ORDER BY next_at, manifest_key`)).rows;

/** Stand-in passes: `pointer(key)` answers the pointer outcome, `search(session)` spends fake time or throws. */
function passes(pointer: (key: string) => string, search: (session: string) => void | "partial") {
  spies.push(
    spyOn(pointerModule, "indexPointer").mockImplementation((async (landed: { key: string }) =>
      ({ status: pointer(landed.key), scope: scopeOf(sessionOf(landed.key)), manifestKey: landed.key })) as never),
    spyOn(searchIndexModule, "indexSearchScope").mockImplementation((async (scope: { sessionId: string }) => {
      const partial = search(scope.sessionId) === "partial";
      return { manifests: 1, rows: 1, inserted: 1, deleted: 0, complete: !partial, reasons: [] };
    }) as never),
  );
}
const deps = (searchBudget?: SearchBudget): ConsumerDeps =>
  ({ pointer: { reader: { provider: "s3" } }, search: {}, ...(searchBudget ? { searchBudget } : {}) }) as unknown as ConsumerDeps;
const records = (...keys: string[]) => keys.map((key) => ({ messageId: key, body: body(key) }));

describe("processBatch search budget", () => {
  /** Runs `keys` with a 10-minute pass each and a deadline `budget` ms after the search stage starts. */
  async function run(keys: string[], opts: { budget?: number; status?: Record<string, string>; tombstones?: Map<string, boolean>; fail?: string } = {}) {
    let clock = T0;
    const order: string[] = [];
    const left: string[][] = [];
    passes((key) => { order.push(`pointer:${key}`); return opts.status?.[key] ?? "indexed"; }, (session) => {
      order.push(`search:${session}`);
      clock += 10 * MINUTE;
      if (session === opts.fail) throw new Error("boom");
    });
    const response = await processBatch(records(...keys), deps(opts.budget === undefined ? undefined : {
      deadline: (at) => at + opts.budget!, tombstones: opts.tombstones ?? new Map(), defer: (ids) => { left.push([...ids]); }, now: () => clock,
    }));
    return { order, left, failed: response.batchItemFailures.map((f) => f.itemIdentifier) };
  }

  test("no budget (the hosted Lambda): every scope runs, in batch order, deletes included", async () => {
    const out = await run(["a", "b", "gone"], { status: { gone: "deleted" } });
    expect(out).toEqual({ order: ["pointer:a", "pointer:b", "pointer:gone", "search:a", "search:b", "search:gone"], left: [], failed: [] });
  });

  test("every pointer is written, then scopes run until the deadline; the rest are deferred whole, not failed", async () => {
    const out = await run(["a", "b", "c@m1", "d", "c@m2"], { budget: 15 * MINUTE });
    expect(out.order).toEqual(["pointer:a", "pointer:b", "pointer:c@m1", "pointer:d", "pointer:c@m2", "search:a", "search:b"]);
    expect(out.left).toEqual([["c@m1", "c@m2"], ["d"]]);
    expect(out.failed).toEqual([]);
  });

  test("a spent budget still runs one scope, and a failing one counts", async () => {
    const out = await run(["a", "b"], { budget: 0, fail: "a" });
    expect(out.order.slice(2)).toEqual(["search:a"]);
    expect(out).toMatchObject({ left: [["b"]], failed: ["a"] });
  });

  test("a removal among a session's manifests makes the whole scope urgent, wherever it comes in the batch", async () => {
    for (const keys of [["a", "s@gone", "s@live"], ["a", "s@live", "s@gone"]])
      expect((await run(keys, { budget: 0, status: { "s@gone": "deleted" } })).order.slice(3)).toEqual(["search:s", "search:a"]);
  });

  test("a complete pass reports its scope and the manifests deleted before it; a failed or a partial one does not", async () => {
    const done: unknown[] = [], live: string[] = [];
    passes((key) => (key.endsWith("gone") ? "deleted" : "indexed"), (session) => { if (session === "bad") throw new Error("boom"); if (session === "part") return "partial"; });
    await processBatch(records("s@live", "s@gone", "part@gone", "bad@gone"), deps({
      deadline: (at) => at + MINUTE, tombstones: new Map(), defer: () => {}, live: (key) => { live.push(key); }, completed: (scope, removed) => { done.push([scope.sessionId, removed]); },
    }));
    expect(done).toEqual([["s", ["s@gone"]]]);
    expect(live).toEqual(["s@live"]);
  });

  test("a session too large to read whole: the short pass at once; the long one last in found work, the least tried first, and in its place in waiting work", async () => {
    let clock = T0;
    const order: string[] = [], left: string[][] = [], ended: unknown[] = [];
    const tries: Record<string, number> = { "x@gone": 1, "y@gone": 0, "spent@gone": Infinity };
    passes((key) => (key.endsWith("gone") ? "deleted" : "indexed"), () => {});
    spies.push(spyOn(searchIndexModule, "indexSearchScope").mockImplementation((async (scope: { sessionId: string }, d: { stopBeforeLongRead?: boolean }) => {
      const big = ["x", "y", "spent"].includes(scope.sessionId);
      order.push(`${d.stopBeforeLongRead ? "short" : "pass"}:${scope.sessionId}`);
      if (big && d.stopBeforeLongRead) return { complete: false, deferred: true, reasons: [] };
      clock += 10 * MINUTE;
      return big ? { complete: false, partial: true, reasons: ["scope_too_large"] } : { complete: true, reasons: [] };
    }) as never));
    const run = (first: boolean, budget: number, keys = ["a", "spent@gone", "x@gone", "y@gone", "small@gone"]) => processBatch(records(...keys), deps({
      deadline: (at) => at + budget, tombstones: new Map(), defer: (ids) => { left.push([...ids]); }, now: () => clock,
      large: { first, tries: (k) => Math.min(...k.map((key) => tries[key] ?? 0)), unfinished: (scope, k, refused) => { ended.push([scope.sessionId, k, refused]); } },
    }));
    expect((await run(true, 0)).batchItemFailures).toEqual([]);
    expect(order).toEqual(["short:spent", "short:x", "short:y", "short:small", "pass:a", "pass:y"]);
    expect(left).toEqual([["x@gone"], ["spent@gone"]]);
    expect(ended).toEqual([["y", ["y@gone"], true]]);
    // Time left: the next one too, but not one whose tries are used up.
    order.length = left.length = 0;
    await run(true, 35 * MINUTE);
    expect(order.slice(4)).toEqual(["pass:a", "pass:y", "pass:x"]);
    expect(left).toEqual([["spent@gone"]]);
    // Their turn in the queue: like any other scope, one at least.
    order.length = left.length = 0;
    await run(false, 0, ["spent@gone", "x@gone"]);
    expect(order).toEqual(["short:spent", "short:x", "pass:spent"]);
    expect(left).toEqual([["x@gone"]]);
    // In the order of the queue among the others, before or after them.
    order.length = left.length = 0;
    await run(false, 0, ["a", "x@gone"]);
    await run(false, 0, ["x@gone", "a"]);
    await run(false, 15 * MINUTE, ["a", "x@gone", "b", "y@gone"]);
    expect(order).toEqual(["short:x", "pass:a", "short:x", "pass:x", "short:x", "short:y", "pass:a", "pass:x"]);
    expect(left).toEqual([["x@gone"], ["a"], ["b"], ["y@gone"]]);
  });

  test("removals run first and never wait; one other scope still runs", async () => {
    const out = await run(["a", "b", "gone", "moved", "erased", "settled"], {
      budget: 0, status: { gone: "deleted", moved: "moved", erased: "unchanged", settled: "deleted" },
      tombstones: new Map([["erased", true], ["settled", false]]),
    });
    expect(out.order.slice(6)).toEqual(["search:gone", "search:moved", "search:erased", "search:a"]);
    expect(out.left).toEqual([["b"], ["settled"]]);
  });
});

describe("deferred rows", () => {
  const at = new Date(T0);

  test("a key given twice is one row: its first place, the last revision carried, whatever the order", async () => {
    const db = await serviceDb();
    await storeDeferred(db, B, [
      [{ key: "a", etag: "a1" }, { key: "a", etag: "a2", version: "v2" }, { key: "a" }],
      [{ key: "b" }, { key: "c", etag: "c1" }],
      [{ key: "b", etag: "b1" }, { key: "a" }, { key: "c" }],
    ], at);
    expect((await rowsOf(db)).map((r) => [r.k, r.e, r.a])).toEqual([["a", "a2", 0], ["b", "b1", 0], ["c", "c1", 0]]);
    expect((await loadPendingMap(db, B, ["a"])).get("a")).toMatchObject({ version: "v2" });
    const places = (await rowsOf(db)).map((r) => r.at);
    expect(places[1]).toBe(places[2]!);
    expect(places[0]! < places[1]!).toBe(true);
    // Again, over the stored rows: a new revision among the duplicates still starts a new cycle, once.
    await storeDeferred(db, B, [[{ key: "a" }, { key: "a", etag: "a3" }, { key: "a" }]], at);
    expect((await rowsOf(db))[0]).toMatchObject({ k: "a", e: "a3", at: places[0]! });
  });

  test("waiting scores nothing: a failing key keeps its count and place, a dead one stays dead, a new revision starts over", async () => {
    const db = await serviceDb();
    const old = new Date(T0 - MINUTE);
    const row = { attempts: 23, nextAt: old, lastErrorCode: "consume_failed", dead: false };
    await storePending(db, B, [
      { ...row, manifestKey: "same", manifestEtag: "e1" }, { ...row, manifestKey: "bare", manifestEtag: "e1" }, { ...row, manifestKey: "revised", manifestEtag: "e1" },
      { ...row, manifestKey: "dead", manifestEtag: "e1", attempts: 25, dead: true }, { ...row, manifestKey: "revived", manifestEtag: "e1", attempts: 25, dead: true },
    ], old);
    const before = new Map((await rowsOf(db)).map((r) => [r.k, r]));
    for (let i = 0; i < 30; i++)
      await storeDeferred(db, B, [[{ key: "same", etag: "e1" }], [{ key: "bare" }], [{ key: "dead", etag: "e1" }], [{ key: "new", etag: "n1", version: "v1" }],
        [{ key: "revised", etag: "e2" }], [{ key: "revived", etag: "e2" }]], new Date(T0 + i * MINUTE));
    const after = new Map((await rowsOf(db)).map((r) => [r.k, r]));
    for (const k of ["same", "bare", "dead"]) expect(after.get(k)).toEqual(before.get(k)!);
    for (const k of ["revised", "revived"]) expect(after.get(k)).toEqual({ ...before.get(k)!, e: "e2", a: 0, dead: false, code: "search_budget" });
    expect(after.get("new")).toMatchObject({ e: "n1", a: 0, dead: false });
    expect((await loadPendingMap(db, B, ["new"])).get("new")).toMatchObject({ version: "v1" });
    // Still its first place in the queue, 29 waits later.
    expect((await loadPendingDue(db, B, 0, new Date(T0 + 1_000), 10)).map((r) => r.manifestKey)).toContain("new");
  }, 30_000);

  test("the tick keeps deferred rows, deletes succeeded ones, and lets a failure or busy requeue win", async () => {
    const db = await serviceDb();
    await storePending(db, B, ["done", "wait", "busy", "bad"].map((manifestKey) => (
      { manifestKey, manifestEtag: "e1", attempts: 3, nextAt: new Date(T0 - MINUTE), lastErrorCode: "x", dead: false })), at);
    const io: ConsumerTickIo = {
      pending: [], requeued: [],
      reconcile: async (send) => { for (const k of ["done", "wait", "busy", "bad"]) await send(body(k, "e1")); return { enqueued: 4, complete: true }; },
      checkFreshness: async () => ({ stale: 0, tombstoned: 0, overflow: false }),
      consume: async (batch) => {
        const id = (k: string) => batch.find((r) => r.body.includes(`"${k}"`))!.messageId;
        io.requeued.push(body("busy"));
        return { batchItemFailures: [{ itemIdentifier: id("bad") }], deferred: [[id("wait")], [id("busy")], [id("bad")]] };
      },
    };
    const summary = await runConsumerTick(io, at);
    expect(summary).toMatchObject({ deferredScopes: [[{ key: "wait", etag: "e1" }]], failedKeys: ["bad"], requeuedKeys: ["busy"], complete: false });
    await storeTickOutcome(db, B, summary, T0);
    expect(Object.fromEntries((await rowsOf(db)).map((r) => [r.k, [r.a, r.e]]))).toEqual({ wait: [3, "e1"], busy: [4, "e1"], bad: [4, "e1"] });
  }, 30_000);

  test("only a deferred scope left: the tick is not complete", async () => {
    const io: ConsumerTickIo = {
      pending: [], requeued: [],
      reconcile: async (send) => { await send(body("a")); return { enqueued: 1, complete: true }; },
      checkFreshness: async () => ({ stale: 0, tombstoned: 0, overflow: false }),
      consume: async (batch) => ({ batchItemFailures: [], deferred: [[batch[0]!.messageId]] }),
    };
    expect(await runConsumerTick(io, at)).toMatchObject({ complete: false, listingComplete: true, failed: 0, requeued: 0 });
  });

  test("a due load: retries are not hidden by a long backlog, and one scope's keys stay together", async () => {
    const db = await serviceDb();
    await storeDeferred(db, B, Array.from({ length: 50 }, (_, i) => [{ key: `k${String(i).padStart(2, "0")}@m1` }, { key: `k${String(i).padStart(2, "0")}@m2` }]), new Date(T0 - 60 * MINUTE));
    await storePending(db, B, [{ manifestKey: "retry", attempts: 2, nextAt: new Date(T0 - 1), lastErrorCode: "x", dead: false }], at);
    expect((await loadPendingDue(db, B, 1, at, 3)).map((r) => r.manifestKey)).toEqual(["k00@m1", "k00@m2", "k01@m1", "k01@m2", "retry"]);
    expect((await loadPendingWaiting(db, B)).size).toBe(100);
  }, 30_000);

  test("the search stage ends when the next poll is due, and gets at least half a cadence", () => {
    expect(searchDeadline(T0, T0 + MINUTE, EVERY)).toBe(T0 + EVERY);
    expect(searchDeadline(T0, T0 + 4 * MINUTE, EVERY)).toBe(T0 + 4 * MINUTE + EVERY / 2);
  });
});

test("freshness on real tables: a waiting session is counted but not re-sent; an erasure ignores the queue; a settled tombstone does not jump it", async () => {
  const repo = join(import.meta.dir, "../../..");
  const read = (p: string) => readFileSync(join(repo, p), "utf8");
  const pg = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(pg);
  await pg.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await pg.exec(read(f));
  for (const dir of ["supabase/migrations", "src/hoopdb/migrations"])
    for (const f of readdirSync(join(repo, dir)).filter((x) => x.endsWith(".sql")).sort()) await pg.exec(read(`${dir}/${f}`));
  const db = asDb(pg);
  await ensureServiceTables(db);
  const runner: TenantRunner = (orgId, workspaceId, work) => pg.transaction(async (tx) => {
    await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
    return work({ query: async (text: string, params?: unknown[]) => ({ rows: (await tx.query(text, params as unknown[])).rows }) } as never);
  });
  const state = postgresSearchState({ backendId: B, fromMs: 0, reader: runner });
  await state.ensureSchema(db);
  await composeSearchService(writerComposition(B, 0), { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: writerTransactionSql(db).sql, secrets: {} }, "writer").index.ensureSchema();
  const pointer = (session: string, machine: string, harness = "h") => pg.query(
    `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
     VALUES('o','w',$4,$1,$2,'u',now(),now(),'s3','b',$3,'00000000-0000-0000-0000-000000000000')`, [session, machine, `96bulls/o/${session}@${machine}`, harness]);
  const tombstone = (key: string) => pg.query("UPDATE sessions.session_index SET deleted_at=now() WHERE manifest_key=$1", [`96bulls/o/${key}`]);
  const searchable = async (session: string) => {
    await pg.query(`UPDATE sessions.session_directory SET event_projection_ready=true,event_projection_version=1,event_projected_at=now(),event_projection_sources='{"m":1}' WHERE session_id=$1`, [session]);
    await runner("o", "w", (tx) => state.record(tx as never, scopeOf(session), { revision: 1, rows: 4, complete: true, at: new Date(), canonicalSessionId: session }));
  };
  for (const s of ["wait", "owed", "erased", "pair"])
    await pg.query(`INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at,event_projection_ready) VALUES('o','w','h',$1,now(),now(),false)`, [s]);
  for (const [s, m] of [["wait", "m1"], ["wait", "m2"], ["owed", "m1"], ["erased", "m1"], ["pair", "m1"], ["pair", "m2"]] as const) await pointer(s, m);
  // Another harness's session under the same id is another scope: the waiting one's pass does not cover it.
  await pointer("wait", "other", "h2");
  await searchable("erased");
  await searchable("pair");
  await tombstone("erased@m1");
  await tombstone("pair@m2");
  // Both have a waiting row from before the erasure.
  await storeDeferred(db, B, [[{ key: "96bulls/o/wait@m1" }], [{ key: "96bulls/o/erased@m1" }]], new Date(T0));

  const collect = async (options: Parameters<typeof collectFreshnessSend>[10] = {}, overflow = false) => {
    const sent: string[] = [];
    const out = await collectFreshnessSend(db, B, "96bulls/o", async (t, after) => {
        const page = await state.partials(t, { limit: 100, ...(after === undefined ? {} : { after }) });
        // A tenant with more stale sessions than one tick reads: the list is cut short.
        return overflow ? { sessions: ["wait"], overflow: true } : page;
      }, runner, 1000,
      new Set(), async (b) => { sent.push((JSON.parse(b) as { reconcile: { key: string } }).reconcile.key.slice("96bulls/o/".length)); }, true, await loadPendingWaiting(db, B), options);
    return { out, sent, owed: Object.fromEntries([...out.tombstones].map(([k, v]) => [k.slice("96bulls/o/".length), v])) };
  };
  const first = await collect();
  // The tombstone of one machine made the shared session stale, so it is owed; the waiting session's two keys are only counted.
  expect(first.sent.sort()).toEqual(["erased@m1", "owed@m1", "pair@m1", "pair@m2", "wait@other"]);
  expect(first.out).toMatchObject({ stale: 5, tombstoned: 2, overflow: false });
  expect(first.owed).toEqual({ "erased@m1": true, "pair@m2": true });
  // With a queue, the stale scopes go there, each with all of its keys; tombstones are still sent.
  const queued: string[][] = [];
  const split = await collect({ queue: async (scopes) => { queued.push(...scopes.map((s) => s.map((k) => k.key))); } });
  expect(split.sent.sort()).toEqual(["erased@m1", "pair@m2"]);
  expect(queued.flat().sort()).toEqual(["96bulls/o/owed@m1", "96bulls/o/pair@m1", "96bulls/o/wait@other"]);
  expect(split.out).toMatchObject({ stale: 5, tombstoned: 2 });
  // A pass of this process already removed the machine's rows: the session is stale for another reason.
  expect((await collect({ removed: new Set(["96bulls/o/pair@m2"]) })).owed).toEqual({ "erased@m1": true, "pair@m2": false });
  // The shared session is indexed without the removed machine: the backstop still lists its tombstone, but it is
  // settled, so it is neither sent nor counted, by a new process either.
  await searchable("pair");
  expect((await reconcileTombstonedScopes(db, runner, B, "96bulls/o", 1000, async () => {})).tombstoned).toBe(2);
  const settled = await collect();
  expect(settled.owed).toEqual({ "erased@m1": true, "pair@m2": false });
  expect(settled.sent.sort()).toEqual(["erased@m1", "owed@m1", "wait@other"]);
  expect(settled.out.tombstoned).toBe(1);
  // A pass that stops half-way, or any change of a pointer, makes it owed again.
  await pg.query("UPDATE sessions.session_index SET revision=revision+1 WHERE manifest_key='96bulls/o/pair@m1'");
  expect((await collect()).sent).toContain("pair@m2");
  await searchable("pair");
  // A live machine under another key prefix only: this service never looks at that tenant's sessions, so nothing is settled.
  await pg.query("UPDATE sessions.session_index SET manifest_key='elsewhere/' || manifest_key WHERE deleted_at IS NULL");
  const other: string[] = [];
  await collectFreshnessSend(db, B, "96bulls/o", (t) => state.partials(t, { limit: 100 }), runner, 1000, new Set(), async (b) => { other.push(b); });
  expect(other.some((b) => b.includes("pair@m2"))).toBe(true);
  await pg.query("UPDATE sessions.session_index SET manifest_key=substr(manifest_key, 11) WHERE deleted_at IS NULL");
  await searchable("pair");
  // When the stale list is cut short, a session missing from it may still be stale: everything counts as owed.
  const cut = await collect({}, true);
  expect(cut.owed).toEqual({ "erased@m1": true, "pair@m2": true });
  expect(cut.sent).toContain("pair@m2");
}, 180_000);
