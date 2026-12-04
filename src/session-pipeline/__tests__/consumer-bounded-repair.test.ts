import { afterAll, beforeAll, beforeEach, expect, test } from "bun:test";
import { createServer } from "node:http";
import { PGlite } from "@electric-sql/pglite";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { HoopDb } from "../../shared/db.ts";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";
import { ensureServiceTables } from "../consumer-bootstrap.ts";
import { acknowledgeRepairCandidate, boundedRepairEnabled, boundedRepairFetch, boundedRepairIds, boundedRepairLease,
  captureRetryFence, persistRepairPage, runBoundedRepair, type BoundedRepairIo } from "../consumer-bounded-repair.ts";
import { persistConsumerOutcomes, runConsumerTick, storePending } from "../consumer-service.ts";

const NOW = Date.parse("2026-11-29T12:00:00Z"), backend = "synthetic", prefix = "96bulls", windowMinutes = 30;
const ids = boundedRepairIds(backend, prefix, windowMinutes);
const key = (sid: string, machine = "srv_a") => `${prefix}/org_a/v1/ws=ws_a/m=${machine}/h=claude/d=2026/11/29/s=${sid}/manifest.json`;
const meta = (k: string, etag = "e1") => ({ key: objectKey(k), version: { eTag: etag }, lastModified: new Date(NOW), size: 100 });
let pg: PGlite, db: SqlExecutor;
const wrap = (source: { query: Function }): SqlExecutor => ({ query: (async (sql: string, args?: unknown[]) =>
  ({ rows: (await source.query(sql, args)).rows })) as SqlExecutor["query"] });
beforeAll(async () => {
  pg = new PGlite(); db = wrap(pg);
  await pg.exec("CREATE SCHEMA sessions; CREATE TABLE sessions.session_index(manifest_key text)");
  await ensureServiceTables(db);
}, 30_000);
beforeEach(async () => { await pg.exec("TRUNCATE sessions.session_index,sessions.search_consumer_pending,sessions.search_consumer_progress"); });
afterAll(async () => { await pg.close(); });

function rig() {
  const pages = new Map<string | undefined, { items: ReturnType<typeof meta>[]; nextCursor?: string }>([[undefined, { items: [] }]]);
  const heads = new Map<string, ReturnType<typeof meta>>(), listed: (string | undefined)[] = [], headed: string[] = [], executions: string[][] = [];
  const io: BoundedRepairIo = { db, backend, prefix, windowMinutes, now: NOW,
    transact: work => pg.transaction(tx => work(wrap(tx))),
    store: { list: async (_prefix, cursor) => { listed.push(cursor); return pages.get(cursor) ?? { items: [] }; },
      head: async k => { headed.push(String(k)); return heads.get(String(k)); } } as Pick<ObjectStore, "list" | "head">,
    execute: async bodies => { executions.push(bodies.map(b => JSON.parse(b).reconcile.key)); },
  };
  return { io, pages, heads, listed, headed, executions };
}
async function pending(k: string, options: { dead?: boolean; next?: number; etag?: string; attempts?: number } = {}) {
  await storePending(db, backend, [{ manifestKey: k, manifestEtag: options.etag ?? "e1", attempts: options.attempts ?? 3,
    nextAt: new Date(options.next ?? NOW), lastErrorCode: "consume_failed", dead: options.dead ?? false }], new Date(NOW));
}
const candidates = () => pg.query("SELECT * FROM sessions.search_consumer_pending WHERE backend_id=$1", [ids.candidates]);

test("opt-in parser and reserved namespaces are bounded; default is off", () => {
  expect(boundedRepairEnabled({})).toBe(false);
  expect(boundedRepairEnabled({ CONSUMER_BOUNDED_REPAIR_ENABLED: "false" })).toBe(false);
  expect(boundedRepairEnabled({ CONSUMER_BOUNDED_REPAIR_ENABLED: "true" })).toBe(true);
  expect(() => boundedRepairEnabled({ CONSUMER_BOUNDED_REPAIR_ENABLED: "TRUE" })).toThrow();
  expect(() => boundedRepairIds("__ar_bounded_caller", prefix, 30)).toThrow();
  expect(() => boundedRepairIds("a".repeat(1025), prefix, 30)).toThrow();
  expect(ids.candidates.length).toBeLessThan(100);
  expect(boundedRepairIds(backend, "another", 30).candidates).not.toBe(ids.candidates);
  expect(boundedRepairIds(backend, prefix, 60).progress).not.toBe(ids.progress);
});

test("one page per turn; a tail key is discovered only when traversal reaches it, never a fake fresh bound", async () => {
  const r = rig(), a = key("history"), z = key("z-new");
  r.pages.set(undefined, { items: [meta(a)], nextCursor: "page2" });
  r.pages.set("page2", { items: [meta(z)] });
  r.heads.set(a, meta(a)); r.heads.set(z, meta(z));
  expect((await runBoundedRepair(r.io)).traversalComplete).toBe(false);
  expect(r.listed).toEqual([undefined]); expect(r.executions).toEqual([[a]]);
  expect((await pg.query("SELECT last_complete_at FROM sessions.search_consumer_progress")).rows[0]?.last_complete_at).toBeNull();
  r.io.now += 5000;
  expect((await runBoundedRepair(r.io)).traversalComplete).toBe(true);
  expect(r.listed).toEqual([undefined, "page2"]); expect(r.executions[1]).toEqual([z]);
  expect((await pg.query("SELECT last_complete_at FROM sessions.search_consumer_progress")).rows[0]?.last_complete_at).not.toBeNull();
});

test("a traversal longer than lookback retains its start watermark for changes behind the cursor", async () => {
  const r = rig(), k = key("changed-behind-cursor");
  r.pages.set(undefined, { items: [], nextCursor: "tail" });
  r.pages.set("tail", { items: [] });
  await runBoundedRepair(r.io);
  r.io.now += 2 * 60 * 60_000;
  await runBoundedRepair(r.io);
  r.pages.set(undefined, { items: [{ ...meta(k), lastModified: new Date(NOW + 5 * 60_000) }] });
  r.heads.set(k, meta(k));
  expect((await runBoundedRepair(r.io)).discovered).toBe(1);
  expect(r.executions.at(-1)).toEqual([k]);
});

test("crash before atomic cursor commit rolls back candidate handoff; replay does not skip page", async () => {
  const r = rig(), k = key("atomic"); r.pages.set(undefined, { items: [meta(k)], nextCursor: "next" });
  const real = r.io.transact;
  r.io.transact = work => real(tx => work({ query: (async (sql, args) => {
    if (sql.includes("INSERT INTO sessions.search_consumer_progress")) throw new Error("simulated crash");
    return tx.query(sql, args);
  }) as SqlExecutor["query"] }));
  await expect(runBoundedRepair(r.io)).rejects.toThrow("simulated crash");
  expect((await candidates()).rows).toHaveLength(0);
  expect((await pg.query("SELECT * FROM sessions.search_consumer_progress")).rows).toHaveLength(0);
  r.io.transact = real; r.heads.set(k, meta(k));
  await runBoundedRepair(r.io); expect(r.listed).toEqual([undefined, undefined]);
});

test("crash after durable page handoff resumes cursor and retains unacknowledged execution", async () => {
  const r = rig(), k = key("after-commit"); r.pages.set(undefined, { items: [meta(k)], nextCursor: "next" }); r.heads.set(k, meta(k));
  const real = r.io.execute; r.io.execute = async () => { throw new Error("simulated executor crash"); };
  await expect(runBoundedRepair(r.io)).rejects.toThrow();
  expect((await candidates()).rows).toHaveLength(1);
  r.io.execute = real; r.io.now += 5000; await runBoundedRepair(r.io);
  expect(r.listed).toEqual([undefined, "next"]); expect(r.executions).toEqual([[k]]);
  expect((await candidates()).rows).toHaveLength(0);
});

test("duplicate/reordered pages use current HEAD before dead-letter revival; unchanged backoff is retained", async () => {
  const r = rig(), k = key("poison"); await pending(k, { dead: true, attempts: 25 });
  r.pages.set(undefined, { items: [meta(k, "older-list"), meta(k, "new-list")] }); r.heads.set(k, meta(k));
  await runBoundedRepair(r.io); expect(r.executions).toHaveLength(0);
  expect((await pg.query<{ dead: boolean }>("SELECT dead FROM sessions.search_consumer_pending WHERE backend_id=$1", [backend])).rows[0]?.dead).toBe(true);
  r.heads.set(k, meta(k, "current-new")); r.io.now += 5000; await runBoundedRepair(r.io);
  expect(r.executions).toEqual([[k]]);
  await pg.exec("TRUNCATE sessions.search_consumer_pending,sessions.search_consumer_progress");
  await pending(k, { attempts: 7, next: NOW + 60_000 });
  r.pages.set(undefined, { items: [meta(k)] }); r.heads.set(k, meta(k)); r.executions.length = 0; r.headed.length = 0; r.io.now = NOW;
  await runBoundedRepair(r.io); r.io.now += 5000; await runBoundedRepair(r.io);
  expect(r.executions).toHaveLength(0); expect(r.headed).toHaveLength(1);
  expect((await pg.query<{ attempts: number }>("SELECT attempts FROM sessions.search_consumer_pending WHERE backend_id=$1", [backend])).rows[0]?.attempts).toBe(7);
});

test("candidate ACK and real retry outcome CAS cannot delete or overwrite concurrent newer work", async () => {
  const k = key("cas"), at = new Date(NOW);
  await persistRepairPage(db, ids.candidates, [{ key: k, etag: "e1", version: null }], at);
  const row = (await pg.query<{ key: string; etag: string; version: null; updated: Date }>(
    "SELECT manifest_key AS key,manifest_etag AS etag,manifest_version AS version,updated_at AS updated FROM sessions.search_consumer_pending")).rows[0]!;
  await persistRepairPage(db, ids.candidates, [{ key: k, etag: "e2", version: null }], at);
  await acknowledgeRepairCandidate(db, ids.candidates, row);
  expect((await candidates()).rows).toHaveLength(1);
  await pending(k);
  const fence = await captureRetryFence(db, backend, [k]);
  await pending(k, { etag: "e2", attempts: 9 }); // Same clock; compare the full snapshot, not only updated_at.
  await fence.remove([k]);
  await fence.store([{ manifestKey: k, manifestEtag: "e1", attempts: 4, nextAt: at, lastErrorCode: "consume_failed", dead: false }], at);
  expect((await pg.query<{ manifest_etag: string; attempts: number }>("SELECT manifest_etag,attempts FROM sessions.search_consumer_pending WHERE backend_id=$1", [backend])).rows[0]).toEqual({ manifest_etag: "e2", attempts: 9 });
  const newer = key("concurrent-insert");
  const missing = await captureRetryFence(db, backend, [newer]);
  await pending(newer, { etag: "new", attempts: 8 });
  await missing.store([{ manifestKey: newer, attempts: 1, nextAt: at, lastErrorCode: "consume_failed", dead: false }], at);
  expect((await pg.query<{ attempts: number }>("SELECT attempts FROM sessions.search_consumer_pending WHERE backend_id=$1 AND manifest_key=$2", [backend, newer])).rows[0]?.attempts).toBe(8);
});

type Outcome = "failed" | "requeued" | "succeeded";
async function consumedOutcome(k: string, outcome: Outcome) {
  const body = JSON.stringify({ reconcile: { key: k, etag: "e1" } });
  const requeued: string[] = [];
  return runConsumerTick({
    pending: [], requeued, now: () => NOW,
    reconcile: async send => { await send(body); return { enqueued: 1, complete: true }; },
    checkFreshness: async () => ({ stale: 0, tombstoned: 0, overflow: false }),
    consume: async records => {
      if (outcome === "requeued") requeued.push(body);
      return { batchItemFailures: outcome === "failed" ? records.map(r => ({ itemIdentifier: r.messageId })) : [] };
    },
  }, new Date(NOW - 60_000));
}
const retryRow = async (k: string) => (await pg.query<{ snapshot: Record<string, unknown> }>(
  "SELECT to_jsonb(p) AS snapshot FROM sessions.search_consumer_pending p WHERE backend_id=$1 AND manifest_key=$2",
  [backend, k])).rows[0]?.snapshot;

for (const outcome of ["failed", "requeued", "succeeded"] as const) {
  test(`persistConsumerOutcomes ${outcome} preserves a concurrently newer same-clock retry`, async () => {
    const k = key(`outcome-cas-${outcome}`);
    await pending(k);
    const writes = await captureRetryFence(db, backend, [k]);
    const summary = await consumedOutcome(k, outcome);
    await pending(k, { etag: "e2", attempts: 9, dead: true, next: NOW + 120_000 });
    const newer = await retryRow(k);
    await persistConsumerOutcomes(db, backend, summary, NOW, writes);
    expect(await retryRow(k)).toEqual(newer);
  });
}

for (const outcome of ["failed", "requeued"] as const) {
  test(`persistConsumerOutcomes ${outcome} cannot overwrite an insert after its absent snapshot`, async () => {
    const k = key(`outcome-insert-${outcome}`);
    const writes = await captureRetryFence(db, backend, [k]);
    const summary = await consumedOutcome(k, outcome);
    await pending(k, { etag: "e2", attempts: 8 });
    const newer = await retryRow(k);
    await persistConsumerOutcomes(db, backend, summary, NOW, writes);
    expect(await retryRow(k)).toEqual(newer);
  });

  test(`persistConsumerOutcomes ${outcome} cannot recreate an observed retry after newer success deletes it`, async () => {
    const k = key(`outcome-deleted-${outcome}`);
    await pending(k);
    const stale = await captureRetryFence(db, backend, [k]);
    const delayed = await consumedOutcome(k, outcome);
    const newer = await captureRetryFence(db, backend, [k]);
    await persistConsumerOutcomes(db, backend, await consumedOutcome(k, "succeeded"), NOW, newer);
    expect(await retryRow(k)).toBeUndefined();
    await persistConsumerOutcomes(db, backend, delayed, NOW, stale);
    expect(await retryRow(k)).toBeUndefined();
  });

  test(`persistConsumerOutcomes ${outcome} records captured and absent retries through the fence`, async () => {
    for (const exists of [true, false]) {
      const k = key(`outcome-positive-${outcome}-${exists}`);
      if (exists) await pending(k);
      const writes = await captureRetryFence(db, backend, [k]);
      await persistConsumerOutcomes(db, backend, await consumedOutcome(k, outcome), NOW, writes);
      expect(await retryRow(k)).toMatchObject({
        manifest_etag: "e1", attempts: exists ? 4 : 1, dead: false,
        last_error_code: outcome === "failed" ? "consume_failed" : "scope_busy",
      });
    }
  });
}

test("persistConsumerOutcomes removes an unchanged success and retains the legacy no-fence path", async () => {
  const succeeded = key("outcome-success");
  await pending(succeeded);
  const writes = await captureRetryFence(db, backend, [succeeded]);
  await persistConsumerOutcomes(db, backend, await consumedOutcome(succeeded, "succeeded"), NOW, writes);
  expect(await retryRow(succeeded)).toBeUndefined();
  const legacy = key("outcome-legacy");
  await pending(legacy);
  await persistConsumerOutcomes(db, backend, await consumedOutcome(legacy, "failed"), NOW);
  expect(await retryRow(legacy)).toMatchObject({ manifest_etag: "e1", attempts: 4, last_error_code: "consume_failed" });
});

test("retries receive independent turns while known/unknown repair remains nonempty; each turn finishes only one scope", async () => {
  const r = rig(), a = key("a"), b = key("b"), z = key("z-retry");
  r.pages.set(undefined, { items: [meta(a), meta(b)] });
  for (const k of [a, b, z]) r.heads.set(k, meta(k));
  await pending(z);
  await runBoundedRepair(r.io); r.io.now += 5000; await runBoundedRepair(r.io);
  expect(r.executions[0]).toEqual([a]); expect(r.executions[1]).toEqual([z]);
  expect((await candidates()).rows.length).toBeGreaterThan(0);
});

test("known-pointer traversal resumes past a full page, including old/tombstoned repair keys", async () => {
  const r = rig();
  for (let i = 0; i < 40; i++) await pg.query("INSERT INTO sessions.session_index VALUES($1)", [key(`known-${String(i).padStart(2, "0")}`)]);
  expect((await runBoundedRepair(r.io)).discovered).toBe(32);
  r.io.now += 5000; expect((await runBoundedRepair(r.io)).discovered).toBe(8);
  expect(r.executions.every(batch => batch.length === 1)).toBe(true);
});

test("known repair keeps cycling while a saturated object traversal has not completed", async () => {
  const r = rig();
  for (let i = 0; i < 40; i++) await pg.query("INSERT INTO sessions.session_index VALUES($1)", [key(`known-${String(i).padStart(2, "0")}`)]);
  r.pages.set(undefined, { items: [], nextCursor: "tail1" });
  r.pages.set("tail1", { items: [], nextCursor: "tail2" });
  r.pages.set("tail2", { items: [], nextCursor: "tail3" });
  expect((await runBoundedRepair(r.io)).discovered).toBe(32);
  r.io.now += 5000; expect((await runBoundedRepair(r.io)).discovered).toBe(8);
  r.io.now += 5000; expect((await runBoundedRepair(r.io)).discovered).toBe(32);
  expect(r.listed).toEqual([undefined, "tail1", "tail2"]);
});

test("unknown object discovery keeps cycling while a large known-pointer traversal is unfinished", async () => {
  const r = rig(), unknown = key("new-unknown");
  for (let i = 0; i < 100; i++) await pg.query("INSERT INTO sessions.session_index VALUES($1)", [key(`known-${String(i).padStart(3, "0")}`)]);
  await runBoundedRepair(r.io);
  r.pages.set(undefined, { items: [meta(unknown)] }); r.heads.set(unknown, meta(unknown));
  r.io.now += 5000; await runBoundedRepair(r.io);
  expect(r.listed).toEqual([undefined, undefined]);
  expect((await pg.query("SELECT 1 FROM sessions.search_consumer_pending WHERE backend_id=$1 AND manifest_key=$2", [ids.candidates, unknown])).rows).toHaveLength(1);
  // Sustained rediscovery of known work must not prevent eventual unknown repair.
  for (let i = 0; i < 130 && !r.executions.some(batch => batch.includes(unknown)); i++) { r.io.now += 5000; await runBoundedRepair(r.io); }
  expect(r.executions.some(batch => batch.includes(unknown))).toBe(true);
});

test("full history repair outlives discovery cancellation without orphaning it or losing later repair work", async () => {
  const r = rig(), old = key("a-long-history"), later = key("z-later-unknown");
  r.pages.set(undefined, { items: [meta(old)] }); r.heads.set(old, meta(old)); r.heads.set(later, meta(later));
  let entered!: () => void, release!: () => void, finished = false;
  const inFullRepair = new Promise<void>(resolve => { entered = resolve; });
  const server = createServer((req, res) => {
    if (req.url === "/full") { release = () => res.end("full guarded repair"); entered(); }
    else res.end("discovery metadata");
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address(); if (!address || typeof address === "string") throw new Error("test server failed");
  const url = `http://127.0.0.1:${address.port}`;
  let discovery = new AbortController();
  const discoveryFetch = boundedRepairFetch(() => discovery.signal);
  const originalStore = r.io.store, originalExecute = r.io.execute;
  r.io.store = {
    list: async (...args) => { await (await discoveryFetch(`${url}/discovery`)).text(); return originalStore.list(...args); },
    head: async (...args) => { await (await discoveryFetch(`${url}/discovery`)).text(); return originalStore.head(...args); },
  };
  r.io.execute = async bodies => { await (await fetch(`${url}/full`)).text(); await originalExecute(bodies); };
  let running: Promise<unknown> | undefined;
  try {
    running = runBoundedRepair(r.io).then(value => { finished = true; return value; });
    await Promise.race([inFullRepair, running.then(() => { throw new Error("full repair did not stay active"); })]);
    discovery.abort();
    r.pages.set(undefined, { items: [meta(old), meta(later)] });
    await Promise.resolve(); expect(finished).toBe(false);
    expect((await candidates()).rows).toHaveLength(1);
    release(); await running;
    expect(r.executions).toEqual([[old]]);
    discovery = new AbortController(); r.io.execute = originalExecute;
    r.io.now += 60_000; await runBoundedRepair(r.io);
    r.io.now += 5000; await runBoundedRepair(r.io);
    expect(r.executions.some(batch => batch.includes(later))).toBe(true);
  } finally {
    release?.(); await running?.catch(() => {});
    server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve()));
  }
});

test("a repeated opaque object cursor never advances the durable watermark", async () => {
  const r = rig(); r.pages.set(undefined, { items: [], nextCursor: "same" }); r.pages.set("same", { items: [], nextCursor: "same" });
  await runBoundedRepair(r.io);
  await expect(runBoundedRepair(r.io)).rejects.toThrow("did not advance");
  expect((await pg.query("SELECT last_complete_at FROM sessions.search_consumer_progress")).rows[0]?.last_complete_at).toBeNull();
});

test("bounded lease releases on errors and never executes a competing owner", async () => {
  const calls: string[] = []; let held = true;
  const db = { pool: { connect: async () => ({ query: async (sql: string) => { calls.push(sql); return { rows: [{ held }] }; }, release: () => calls.push("released") }) } } as unknown as HoopDb;
  await expect(boundedRepairLease(db, ids.lock, async () => { throw new Error("work failed"); })).rejects.toThrow();
  expect(calls.some(c => c.includes("pg_advisory_unlock"))).toBe(true); expect(calls.at(-1)).toBe("released");
  held = false; let ran = false;
  expect(await boundedRepairLease(db, ids.lock, async () => { ran = true; })).toBeNull(); expect(ran).toBe(false);
});

test("turn and caller cancellation reach the actual HTTP request without abandoning work", async () => {
  const turn = new AbortController(), caller = new AbortController();
  let finished = false;
  const transport = ((_input: unknown, init: RequestInit) => new Promise((_resolve, reject) => {
    init.signal!.addEventListener("abort", () => { finished = true; reject(new Error("transport aborted")); }, { once: true });
  })) as typeof fetch;
  const fetcher = boundedRepairFetch(() => turn.signal, transport);
  const request = fetcher("https://synthetic.invalid", { signal: caller.signal });
  caller.abort();
  await expect(request).rejects.toThrow("transport aborted"); expect(finished).toBe(true);
  finished = false;
  const second = fetcher("https://synthetic.invalid");
  turn.abort();
  await expect(second).rejects.toThrow("transport aborted"); expect(finished).toBe(true);
});
