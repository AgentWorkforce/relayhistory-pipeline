/**
 * The self-host tick's search budget (consumer.ts SearchBudget): a long search backlog must not delay the next
 * manifest listing. The real processBatch, runConsumerTick and pending-table SQL (PGlite) on a fake clock; only the
 * pointer and search passes are stand-ins, with a cost in fake time. Synthetic keys only.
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
  computeSince,
  loadHighWaterMark,
  loadPendingDue,
  loadPendingMap,
  loadPendingWaiting,
  loadReconcileCursor,
  MAX_ATTEMPTS,
  reconcileTombstonedScopes,
  runConsumerTick,
  searchDeadline,
  storeConsumerProgress,
  storeDeferred,
  storeHighWaterMark,
  storePending,
  storeReconcileCursor,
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
function passes(pointer: (key: string) => string, search: (session: string) => void) {
  spies.push(
    spyOn(pointerModule, "indexPointer").mockImplementation((async (landed: { key: string }) =>
      ({ status: pointer(landed.key), scope: scopeOf(sessionOf(landed.key)), manifestKey: landed.key })) as never),
    spyOn(searchIndexModule, "indexSearchScope").mockImplementation((async (scope: { sessionId: string }) => {
      search(scope.sessionId);
      return { manifests: 1, rows: 1, inserted: 1, deleted: 0, complete: true, reasons: [] };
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

  test("removals run first and never wait; one other scope still runs", async () => {
    const out = await run(["a", "b", "gone", "moved", "erased", "settled"], {
      budget: 0, status: { gone: "deleted", moved: "moved", erased: "unchanged", settled: "deleted" },
      tombstones: new Map([["erased", true], ["settled", false]]),
    });
    expect(out.order.slice(6)).toEqual(["search:gone", "search:moved", "search:erased", "search:a"]);
    expect(out.left).toEqual([["b"], ["settled"]]);
  });
});

/**
 * The serve() tick against a fake world: `uploads` appear over time, a pointer makes one readable, a search pass
 * makes it searchable. Listing finds manifests with no pointer; freshness finds pointers with no search pass.
 */
function world(db: SqlExecutor, uploads: { key: string; at: number; cost: number }[], opts: { budget: boolean; waitingLimit?: number }) {
  let clock = T0;
  const readable = new Map<string, number>();
  const searched = new Map<string, number>();
  const searches: string[] = [];
  const byKey = new Map(uploads.map((u) => [u.key, u]));
  const summaries: Awaited<ReturnType<typeof runConsumerTick>>[] = [];
  passes((key) => { clock += 20; if (!readable.has(key)) readable.set(key, clock); return "indexed"; },
    (session) => { clock += byKey.get(session)!.cost; searched.set(session, clock); searches.push(session); });
  const tick = async () => {
    const now = clock;
    const due = await loadPendingDue(db, B, 10_000, new Date(now), opts.waitingLimit);
    const waiting = await loadPendingWaiting(db, B);
    const io: ConsumerTickIo = {
      pending: [], requeued: [], now: () => now,
      reconcile: async (send) => {
        for (const row of due) await send(body(row.manifestKey, row.manifestEtag ?? undefined));
        clock += 30_000;
        for (const u of uploads) if (u.at <= clock && !readable.has(u.key)) await send(body(u.key, `e-${u.key}`));
        return { enqueued: 0, complete: true };
      },
      checkFreshness: async (send) => {
        const stale = [...readable.keys()].filter((k) => !searched.has(k));
        for (const k of stale) if (!waiting.has(k)) await send(body(k));
        return { stale: stale.length, tombstoned: 0, overflow: false };
      },
      consume: async (batch) => {
        const left: (readonly string[])[] = [];
        const response = await processBatch(batch, deps(opts.budget ? {
          deadline: (at) => searchDeadline(now, at, EVERY), tombstones: new Map(), defer: (ids) => { left.push(ids); }, now: () => clock,
        } : undefined));
        return { ...response, deferred: left };
      },
    };
    const since = computeSince(now, 30 * MINUTE, await loadHighWaterMark(db, B));
    const summary = await runConsumerTick(io, since);
    await storeTickOutcome(db, B, summary, now);
    await storeConsumerProgress(db, B, summary, { since, lookbackMinutes: 30, keyPrefix: "96bulls", at: new Date(now), startedAt: new Date(now) });
    summaries.push(summary);
    clock = Math.max(clock, now + EVERY);
  };
  return { tick, readable, searched, searches, summaries, clock: () => clock };
}

describe("a 2,000-session backlog", () => {
  // Most sessions take a few seconds; every hundredth takes seven minutes: over four hours of search work.
  const LONGEST = 7 * MINUTE;
  const backlog = Array.from({ length: 2_000 }, (_, i) => ({ key: `s${String(i).padStart(4, "0")}`, at: T0, cost: i % 100 === 50 ? LONGEST : 4_000 }));
  const late = Array.from({ length: 12 }, (_, i) => ({ key: `late${i}`, at: T0 + (i + 1) * 7 * MINUTE, cost: 1_000 }));
  const uploads = [...backlog, ...late];

  test("without a budget a session uploaded meanwhile stays unreadable for the whole backlog", async () => {
    const w = world(await serviceDb(), uploads, { budget: false });
    await w.tick();
    expect(w.clock() - T0).toBeGreaterThan(4 * 60 * MINUTE);
    expect(w.readable.has("late0")).toBe(false);
  }, 60_000);

  test("with it, each is readable within a poll plus one pass; all text is indexed once, oldest first, with no attempt scored", async () => {
    const db = await serviceDb();
    const w = world(db, uploads, { budget: true });
    let most = 0;
    let ticks = 0;
    let finished = 0;
    while (w.searched.size < uploads.length) {
      if (++ticks > 200) throw new Error("no progress");
      await w.tick();
      expect(w.searches.length).toBeGreaterThan(finished);
      finished = w.searches.length;
      most = Math.max(most, ...(await rowsOf(db)).map((r) => r.a));
    }
    // More polls than MAX_ATTEMPTS: scoring a wait as an attempt would have dead-lettered the tail.
    expect(ticks).toBeGreaterThan(MAX_ATTEMPTS);
    expect(most).toBe(0);
    for (const u of late) expect(w.readable.get(u.key)! - u.at).toBeLessThan(EVERY + LONGEST + 2 * MINUTE);
    expect(w.searches).toEqual(uploads.map((u) => u.key));
    expect(await rowsOf(db)).toEqual([]);
    // The mark holds while anything waits and moves once nothing does.
    expect(w.summaries.slice(0, -1).every((s) => !s.complete)).toBe(true);
    const held = (await loadHighWaterMark(db, B))!;
    await w.tick();
    expect(w.summaries.at(-1)).toMatchObject({ complete: true, deferredScopes: [] });
    expect((await loadHighWaterMark(db, B))!.getTime()).toBeGreaterThan(held.getTime());
  }, 120_000);

  test("a backlog above the per-tick limit drains in order, each session once", async () => {
    const some = uploads.filter((_, i) => i % 10 === 0);
    const w = world(await serviceDb(), some, { budget: true, waitingLimit: 7 });
    for (let i = 0; w.searched.size < some.length && i < 300; i++) await w.tick();
    // With the taken rows done and time left, a session just listed may go first; the backlog itself keeps its order.
    const old = some.filter((u) => u.at === T0).map((u) => u.key);
    expect(w.searches.filter((k) => old.includes(k))).toEqual(old);
    expect([...w.searches].sort()).toEqual(some.map((u) => u.key).sort());
  }, 120_000);
});

describe("deferred rows", () => {
  const at = new Date(T0);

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
    expect((await loadPendingDue(db, B, 10, new Date(T0 + 1_000))).map((r) => r.manifestKey)).toContain("new");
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

  test("a crash while persisting: neither the cursor nor the mark moves", async () => {
    const db = await serviceDb();
    const mark = new Date(T0 - 60 * MINUTE);
    await storeHighWaterMark(db, B, mark);
    await storeReconcileCursor(db, B, { cursor: "here", since: mark, lookbackMinutes: 30, keyPrefix: "96bulls" }, mark);
    const w = world({ query: async (text, params) => {
      if (text.includes("INSERT INTO sessions.search_consumer_pending")) throw new Error("simulated stop");
      return db.query(text, params);
    } }, [{ key: "a", at: T0, cost: 10 * MINUTE }, { key: "b", at: T0, cost: 1 }], { budget: true });
    await expect(w.tick()).rejects.toThrow("simulated stop");
    expect(await loadHighWaterMark(db, B)).toEqual(mark);
    expect((await loadReconcileCursor(db, B))?.cursor).toBe("here");
    // "b" has a pointer and no row: the freshness check alone brings it back.
    expect(await rowsOf(db)).toEqual([]);
    const again = [...w.readable.keys()].filter((k) => !w.searched.has(k));
    expect(again).toEqual(["b"]);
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

  const collect = async () => {
    const sent: string[] = [];
    const out = await collectFreshnessSend(db, B, "96bulls/o", (t, after) => state.partials(t, { limit: 100, ...(after === undefined ? {} : { after }) }), runner, 1000,
      new Set(), async (b) => { sent.push((JSON.parse(b) as { reconcile: { key: string } }).reconcile.key.slice("96bulls/o/".length)); }, true, await loadPendingWaiting(db, B));
    return { out, sent, owed: Object.fromEntries([...out.tombstones].map(([k, v]) => [k.slice("96bulls/o/".length), v])) };
  };
  const first = await collect();
  // The tombstone of one machine made the shared session stale, so it is owed; the waiting session's two keys are only counted.
  expect(first.sent.sort()).toEqual(["erased@m1", "owed@m1", "pair@m1", "pair@m2", "wait@other"]);
  expect(first.out).toMatchObject({ stale: 5, tombstoned: 2, overflow: false });
  expect(first.owed).toEqual({ "erased@m1": true, "pair@m2": true });
  // The shared session is indexed without the removed machine: the backstop still re-sends its tombstone, now settled.
  await searchable("pair");
  expect((await reconcileTombstonedScopes(db, runner, B, "96bulls/o", 1000, async () => {})).tombstoned).toBe(2);
  expect((await collect()).owed).toEqual({ "erased@m1": true, "pair@m2": false });
}, 180_000);
