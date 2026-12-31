/**
 * One poll of the self-host consumer (consumer-service.ts createServiceTick) over a listed store and the real tables
 * (PGlite), on a fake clock. The pointer and search passes are stand-ins with a cost in fake time: the pointer one
 * writes the real session_index, the search one the real projection state. Synthetic keys only.
 */
import { afterEach, beforeAll, beforeEach, describe, expect, spyOn, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import type { HoopDb } from "../../shared/db.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import { parseSessionKey, type ObjectMeta } from "../../shared/vendor.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";
import { ensureServiceTables } from "../consumer-bootstrap.ts";
import {
  createServiceTick, loadHighWaterMark, loadReconcileCursor, MAX_ATTEMPTS, storeDeferred, storeHighWaterMark, storePending,
  storeReconcileCursor, writerComposition,
} from "../consumer-service.ts";
import * as discoveryModule from "../discovery.ts";
import { checkPointers, recentDays, recentSessions, sweepNamespace, sweepSessions, type FolderStore } from "../discovery.ts";
import * as pointerModule from "../pointer.ts";
import { postgresSearchState } from "../postgres-search-state.ts";
import * as searchIndexModule from "../search-index.ts";
import { log } from "../../shared/log.ts";
import { writerTransactionSql } from "../transaction-sql.ts";
import { manyDeletions } from "./many-deletions.ts";

const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const EVERY = 5 * MINUTE;
const DAY = 24 * 60 * MINUTE;
const B = "test-backend";
const KP = "root";
const T0 = Date.parse("2026-11-10T12:00:00Z");

let pg: PGlite;
let db: HoopDb;
const runner: TenantRunner = (orgId, workspaceId, work) => pg.transaction(async (tx) => {
  await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
  return work({ query: async (text: string, params?: unknown[]) => ({ rows: (await tx.query(text, params as unknown[])).rows }) } as never);
});
const state = postgresSearchState({ backendId: B, fromMs: 0, reader: runner });

beforeAll(async () => {
  const repo = join(import.meta.dir, "../../..");
  const read = (p: string) => readFileSync(join(repo, p), "utf8");
  pg = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await pg.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await pg.exec(read(f));
  for (const dir of ["supabase/migrations", "src/hoopdb/migrations"])
    for (const f of readdirSync(join(repo, dir)).filter((x) => x.endsWith(".sql")).sort()) await pg.exec(read(`${dir}/${f}`));
  db = { query: async (text: string, params?: unknown[]) => ({ rows: (await pg.query(text, params as unknown[])).rows }) } as unknown as HoopDb;
  await ensureServiceTables(db);
  await state.ensureSchema(db);
  await composeSearchService(writerComposition(B, 0), { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: writerTransactionSql(db).sql, secrets: {} }, "writer").index.ensureSchema();
}, 180_000);

const spies: { mockRestore(): void }[] = [];
beforeEach(async () => {
  await pg.exec(`TRUNCATE sessions.search_consumer_pending, sessions.search_consumer_progress, search_index.projection_state;
    DELETE FROM sessions.session_index; DELETE FROM sessions.session_directory;`);
});
afterEach(() => { for (const s of spies.splice(0)) s.mockRestore(); });

/** A listed store: S3 semantics (key order, at most `pageSize` entries per request), `cost` ms of fake time each. */
class Listed {
  readonly objects = new Map<string, { etag: string; at: number }>();
  readonly calls: { op: string; path: string }[] = [];
  #sorted: string[] | undefined;
  #n = 0;
  fail?: (op: string, path: string) => void;
  constructor(readonly clock: { at: number }, readonly pageSize = 1_000, readonly cost = 100) {}
  put(key: string, at = this.clock.at, etag = `v${++this.#n}`) { this.objects.set(key, { etag, at }); this.#sorted = undefined; }
  remove(key: string) { this.objects.delete(key); this.#sorted = undefined; }
  etag(key: string) { return this.objects.get(key)?.etag; }
  #begin(op: string, path: string) {
    this.calls.push({ op, path });
    this.clock.at += this.cost;
    this.fail?.(op, path);
  }
  #meta(key: string): ObjectMeta {
    const o = this.objects.get(key)!;
    return { key, size: 1, lastModified: new Date(o.at), version: { eTag: `"${o.etag}"` }, metadata: {} } as unknown as ObjectMeta;
  }
  /** The keys under `prefix` after `cursor`. */
  *#under(prefix: string, cursor = ""): Generator<string> {
    this.#sorted ??= [...this.objects.keys()].sort();
    let lo = 0, hi = this.#sorted.length;
    const from = cursor > prefix ? cursor : prefix;
    while (lo < hi) { const mid = (lo + hi) >> 1; if (this.#sorted[mid]! < from) lo = mid + 1; else hi = mid; }
    for (; lo < this.#sorted.length && this.#sorted[lo]!.startsWith(prefix); lo++) if (this.#sorted[lo]! > cursor) yield this.#sorted[lo]!;
  }
  readonly store = {
    head: async (key: string) => { this.#begin("head", key); return this.objects.has(key) ? this.#meta(key) : undefined; },
    list: async (prefix: string, cursor?: string) => {
      this.#begin("list", prefix);
      const items: ObjectMeta[] = [];
      for (const key of this.#under(`${prefix}/`, cursor)) {
        if (items.length === this.pageSize) return { items, nextCursor: String(items.at(-1)!.key) };
        items.push(this.#meta(key));
      }
      return { items };
    },
    listFolder: async (prefix: string, cursor?: string) => {
      this.#begin("folder", prefix);
      const base = `${prefix}/`, items: ObjectMeta[] = [], folders: string[] = [];
      let last = cursor ?? "";
      for (;;) {
        // "/" + 1 skips everything below a folder already named, as the delimiter does.
        const { value: key } = this.#under(base, last.endsWith("/") ? `${last.slice(0, -1)}0` : last).next() as { value?: string };
        if (!key) return { items, folders };
        if (items.length + folders.length === this.pageSize) return { items, folders, nextCursor: last };
        const slash = key.indexOf("/", base.length);
        if (slash < 0) { items.push(this.#meta(key)); last = key; }
        else { folders.push(key.slice(base.length, slash)); last = key.slice(0, slash + 1); }
      }
    },
  } as unknown as FolderStore;
}

const manifest = (session: string, day = "2026/11/10", machine = "m1", org = "o") => `${KP}/${org}/v1/ws=w/m=${machine}/h=h/d=${day}/s=${session}/manifest.json`;

/** `large`: too large to read whole, and how its long pass ends. */
interface Opts { large?: (session: string) => "refused" | "changed" | "complete" | undefined; pageSize?: number; cost?: number; searchCost?: (session: string) => number; pointerCost?: number; complete?: (session: string) => boolean; failSearch?: (session: string) => boolean; ignore?: (session: string) => boolean; lane?: (session: string) => "busy" | "deferred" | undefined; db?: (inner: HoopDb) => HoopDb; partialsFail?: () => boolean }

/** A service over an empty store. `readable` and `searched` hold when each manifest revision was first indexed. */
function world(opts: Opts = {}) {
  const clock = { at: T0 };
  const listed = new Listed(clock, opts.pageSize, opts.cost);
  const readable = new Map<string, number>();
  const searched = new Map<string, number>();
  const stamps = new Map<string, string>();
  const pointers: string[] = [];
  const searches: string[] = [];
  const shorts: string[] = [];
  const live = async () => (await db.query<{ s: string; stamp: string }>(
    `SELECT session_id s, string_agg(machine_id || manifest_etag, ',' ORDER BY machine_id) stamp FROM sessions.session_index WHERE deleted_at IS NULL GROUP BY 1`)).rows;
  spies.push(
    spyOn(pointerModule, "indexPointer").mockImplementation((async ({ key }: { key: string }) => {
      clock.at += opts.pointerCost ?? 80;
      pointers.push(key);
      if (opts.ignore?.(parseSessionKey(key)!.sessionId)) return { status: "ignored", reason: "managed_publication_hint" };
      const loc = parseSessionKey(key)!, etag = listed.etag(key), at = new Date(clock.at).toISOString();
      const scope = { orgId: loc.prefix!.split("/").pop()!, workspaceId: loc.workspaceId, harness: loc.harness, sessionId: loc.sessionId };
      if (etag === undefined) {
        await db.query("UPDATE sessions.session_index SET deleted_at=$2::timestamptz, indexed_at=$2::timestamptz WHERE manifest_key=$1", [key, at]);
        return { status: "deleted", scope, manifestKey: key };
      }
      await db.query(
        `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,manifest_etag,indexed_at)
         VALUES($1,$2,$3,$4,$5,'u',now(),now(),'s3','b',$6,'00000000-0000-0000-0000-000000000000',$7,$8)
         ON CONFLICT(org_id,workspace_id,harness,session_id,machine_id) DO UPDATE SET manifest_key=excluded.manifest_key,manifest_etag=excluded.manifest_etag,indexed_at=excluded.indexed_at,deleted_at=NULL`,
        [scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, loc.machineId, key, etag, at]);
      if (!readable.has(`${key}#${etag}`)) readable.set(`${key}#${etag}`, clock.at);
      return { status: "indexed", scope, manifestKey: key };
    }) as never),
    spyOn(searchIndexModule, "indexSearchScope").mockImplementation((async (scope: { orgId: string; workspaceId: string; harness: string; sessionId: string }, deps: { stopBeforeLongRead?: boolean }) => {
      const large = opts.large?.(scope.sessionId), alive = (await live()).some((r) => r.s === scope.sessionId);
      if (large && alive && deps.stopBeforeLongRead) {
        shorts.push(scope.sessionId);
        clock.at += 100;
        if (opts.failSearch?.(scope.sessionId)) throw new Error("boom");
        await runner(scope.orgId, scope.workspaceId, (tx) => state.record(tx as never, scope as never, { revision: 1, rows: 0, complete: false, at: new Date(clock.at), canonicalSessionId: scope.sessionId }));
        return { manifests: 1, rows: 0, inserted: 0, deleted: 0, complete: false, deferred: true, reasons: ["long_read_deferred"] };
      }
      searches.push(scope.sessionId);
      clock.at += opts.searchCost?.(scope.sessionId) ?? SECOND;
      if (opts.failSearch?.(scope.sessionId)) throw new Error("boom");
      const lane = opts.lane?.(scope.sessionId);
      if (lane) return { manifests: 1, rows: 0, inserted: 0, deleted: 0, complete: false, [lane]: true, reasons: [lane] };
      const complete = (opts.complete?.(scope.sessionId) ?? true) && !(alive && (large === "refused" || large === "changed"));
      const row = (await live()).find((r) => r.s === scope.sessionId);
      if (complete) {
        stamps.set(scope.sessionId, row?.stamp ?? "");
        searched.set(scope.sessionId, clock.at);
      }
      await runner(scope.orgId, scope.workspaceId, (tx) => state.record(tx as never, scope as never, { revision: 1, rows: row ? 4 : 0, complete, at: new Date(clock.at), canonicalSessionId: scope.sessionId }));
      return { manifests: 1, rows: 4, inserted: 0, deleted: 0, complete,
        ...(complete ? { reasons: [] } : large === "refused" ? { partial: true, reasons: ["scope_too_large", "stream_read_bytes_budget"] } : { reasons: ["stream_source_changed"] }) };
    }) as never),
  );
  const large: string[] = [], busy: string[] = [];
  const start = () => createServiceTick({
    ...(opts.lane ? { lanes: { handoff: { largeHandoff: (key: string) => { large.push(key); } }, busy: (key: string) => { busy.push(key); } } } : {}),
    db: opts.db ? opts.db(db) : db,
    config: { backendId: B, keyPrefix: KP, lookbackMinutes: 30, everyMinutes: 5, searchBackend: "postgres" },
    store: listed.store,
    pointer: { reader: { provider: "s3" } } as never,
    search: {} as never,
    tenantRunner: runner,
    partials: async (_tenant, after) => opts.partialsFail?.() ? Promise.reject(new Error("no stale list")) : ({ sessions: (await live()).filter((r) => stamps.get(r.s) !== r.stamp && (after === undefined || r.s > after)).map((r) => r.s).sort(), overflow: false }),
    now: () => clock.at,
  });
  let service = start();
  const tick = async () => {
    const began = clock.at;
    try { return await service(); } finally { clock.at = Math.max(clock.at, began + EVERY); }
  };
  return { clock, listed, readable, searched, pointers, searches, shorts, large, busy, tick, restart: () => { service = start(); }, wasReadable: (key: string) => readable.get(`${key}#${listed.etag(key)}`) };
}
const pending = async () => (await db.query<{ k: string; e: string | null; a: number; dead: boolean }>(
  "SELECT manifest_key k, manifest_etag e, attempts a, dead FROM sessions.search_consumer_pending ORDER BY next_at, manifest_key")).rows;

describe("discovery while one sweep takes many ticks", () => {
  /** Ahead of the sessions: a large dot folder, then an old machine whose raw objects fill the sweep for many ticks. */
  function large(w: ReturnType<typeof world>) {
    for (let i = 0; i < 100_000; i++) w.listed.put(`${KP}/.admission-inbox/o/v1/ws=w/m=srv_1/r=${String(i).padStart(6, "0")}/a.zst`, T0 - DAY);
    for (let i = 0; i < 60_000; i++) w.listed.put(`${KP}/o/v1/ws=w/m=a/h=h/d=2026/01/01/s=big/raw/${String(i).padStart(6, "0")}.zst`, T0 - DAY);
    w.listed.put(`${KP}/.ledger/log-streams/x.json`);
  }

  test("a new session, an update to an old one and a deleted file are each found by the next tick; the sweep skips the dot folders and alone moves the mark", async () => {
    const w = world({ pageSize: 100, cost: 500 });
    large(w);
    const old = manifest("old", "2026/03/01", "z"), doomed = manifest("doomed", "2026/03/01", "z");
    w.listed.put(old);
    w.listed.put(doomed);
    const first = await w.tick();
    expect(first).toMatchObject({ listingComplete: false });
    // Only the sweep reaches a session first seen long after its start, and it is not there yet.
    expect(w.readable.size).toBe(0);
    for (let i = 0; !w.searched.has("old") && i < 20; i++) await w.tick();
    expect(await loadHighWaterMark(db, B)).not.toBeNull();
    const mark = (await loadHighWaterMark(db, B))!.getTime();

    // Start a sweep that is still running when the uploads come.
    await w.tick();
    const added = w.clock.at;
    const fresh = manifest("fresh", "2026/11/10", "z");
    w.listed.put(fresh);
    w.listed.put(old);
    w.listed.remove(doomed);
    const next = await w.tick();
    expect(next.listingComplete).toBe(false);
    expect(next.complete).toBe(false);
    for (const key of [fresh, old]) expect(w.wasReadable(key)! - added).toBeLessThan(EVERY);
    for (const s of ["fresh", "old", "doomed"]) expect(w.searched.get(s)! - added).toBeLessThan(EVERY);
    expect((await db.query("SELECT 1 FROM sessions.session_index WHERE manifest_key=$1 AND deleted_at IS NOT NULL", [doomed])).rows.length).toBe(1);
    // Finding them moved neither the mark nor the sweep's completion.
    expect((await loadHighWaterMark(db, B))!.getTime()).toBe(mark);
    expect(await loadReconcileCursor(db, B)).toMatchObject({ keyPrefix: sweepNamespace(KP) });
    expect(w.listed.calls.filter((c) => c.path.includes("/.")).length).toBe(0);
    expect(w.listed.calls.filter((c) => c.op === "list" && c.path === KP).length).toBe(0);
    for (let i = 0; i < 20 && (await loadHighWaterMark(db, B))!.getTime() === mark; i++) await w.tick();
    expect((await loadHighWaterMark(db, B))!.getTime()).toBeGreaterThan(mark);
  }, 120_000);

  test("a revision the pointer stage ignores is offered once, not on every tick; the same bytes after a delete are a new offer", async () => {
    const w = world({ pageSize: 100, cost: 2 * SECOND, ignore: (s) => s === "managed" });
    large(w);
    const managed = manifest("managed", "2026/11/10", "z"), back = manifest("back", "2026/11/10", "z");
    w.listed.put(managed);
    w.listed.put(back, undefined, "same");
    for (let i = 0; i < 3; i++) await w.tick();
    expect(w.pointers.filter((k) => k === managed).length).toBe(1);
    w.listed.remove(back);
    await w.tick();
    w.listed.put(back, undefined, "same");
    expect((await w.tick()).listingComplete).toBe(false);
    expect(w.pointers.filter((k) => k === back).length).toBe(3);
    expect((await db.query("SELECT 1 FROM sessions.session_index WHERE manifest_key=$1 AND deleted_at IS NULL", [back])).rows.length).toBe(1);
  }, 60_000);

  test("an indexed revision is offered once, and quiet ticks cost no pass", async () => {
    const w = world();
    w.listed.put(manifest("a"));
    await w.tick();
    await w.tick();
    expect(w.pointers).toEqual([manifest("a")]);
    expect(await w.tick()).toMatchObject({ collected: 0, complete: true });
  }, 30_000);

  test("a failing store call in a quick pass is not the tick's failure: the sweep still finds the session", async () => {
    const w = world();
    w.listed.put(manifest("a"));
    w.listed.fail = (op, path) => { if (op === "folder" && path !== KP) throw new Error("listing refused"); };
    await w.tick();
    expect(w.searched.has("a")).toBe(true);
  }, 30_000);
});

describe("the recent-day pass", () => {
  const pass = (w: ReturnType<typeof world>, over: Partial<Parameters<typeof recentSessions>[0]> = {}) =>
    recentSessions({ store: w.listed.store, db, keyPrefix: KP, since: new Date(0), now: () => w.clock.at, deadline: w.clock.at + 60 * MINUTE, ...over });
  const names = (out: { manifests: { loc: { sessionId: string } }[] }) => out.manifests.map((m) => m.loc.sessionId).sort();

  test("the day is the session's UTC start day: midnight, a month's end, a fast clock and a late upload", async () => {
    const w = world();
    for (const [s, day] of [["before", "2026/11/30"], ["after", "2026/12/01"], ["ahead", "2026/12/02"], ["week", "2026/11/24"], ["older", "2026/11/22"]] as const) w.listed.put(manifest(s, day));
    w.clock.at = Date.parse("2026-11-30T23:59:59Z");
    expect(recentDays(w.clock.at).slice(0, 3)).toEqual(["2026/12/01", "2026/11/30", "2026/11/29"]);
    expect(names(await pass(w))).toEqual(["after", "before", "week"]);
    w.clock.at = Date.parse("2026-12-01T00:00:01Z");
    expect(names(await pass(w))).toEqual(["after", "ahead", "before", "week"]);
  }, 30_000);

  test("its cost follows folders and new sessions, not objects; an old erased manifest is not offered", async () => {
    const w = world({ pageSize: 10 });
    for (let i = 0; i < 5_000; i++) w.listed.put(`${KP}/o/v1/ws=w/m=m1/h=h/d=2026/11/10/s=a/raw/${i}.zst`);
    w.listed.put(manifest("a"));
    w.listed.put(manifest("retained", "2026/11/10", "m1", "o").replace("h=h", "h=_babysitter"));
    w.listed.put(manifest("erased"), T0 - DAY);
    const out = await pass(w, { since: new Date(T0 - 30 * MINUTE) });
    expect(names(out)).toEqual(["a"]);
    expect(out.listings).toBeLessThan(12);
  }, 30_000);

  test("at its bound it stops, says so, keeps the newest days, and starts with another machine next time", async () => {
    const w = world();
    for (let m = 0; m < 6; m++) for (const day of ["2026/11/10", "2026/11/05"]) w.listed.put(manifest(`s${m}-${day.slice(-2)}`, day, `m${m}`));
    const full = await pass(w);
    expect(full.bounded).toBe(false);
    expect(full.manifests.length).toBe(12);
    // Two workspace levels, six machines, six months, then the days: the newest six, and their sessions.
    const some = await pass(w, { maxListings: 2 + 6 + 6 + 6 + 2 });
    expect(some).toMatchObject({ bounded: true, listings: 22 });
    expect(some.manifests.length).toBe(0);
    const late = await pass(w, { deadline: w.clock.at });
    expect(late).toMatchObject({ bounded: true, listings: 0 });
    w.listed.calls.length = 0;
    await pass(w, { maxListings: 3, turn: 4 });
    expect(w.listed.calls.at(-1)!.path).toEndWith("/m=m4");
  }, 30_000);

  test("a bounded pass never completes a tick by itself: what it left is found by the sweep", async () => {
    // Every request takes longer than the quick pass has.
    const w = world({ cost: EVERY / 8 });
    w.listed.put(manifest("a"));
    for (let i = 0; !w.searched.has("a") && i < 5; i++) await w.tick();
    expect(w.searched.has("a")).toBe(true);
  }, 30_000);
});

describe("the pointer check", () => {
  test("a round covers every pointer in bounded steps and wraps; the hot ones are checked each time", async () => {
    const w = world();
    const keys = Array.from({ length: 25 }, (_, i) => manifest(`s${String(i).padStart(2, "0")}`, "2026/02/02"));
    for (const k of keys) w.listed.put(k);
    await w.tick();
    for (const k of keys) w.listed.put(k);
    const changed = new Set<string>();
    let after: string | undefined;
    const steps: number[] = [];
    do {
      const out = await checkPointers({ store: w.listed.store, db, keyPrefix: KP, now: () => w.clock.at, deadline: w.clock.at + DAY, hot: 2, round: 10, ...(after ? { after } : {}) });
      for (const m of out.changed) changed.add(m.key);
      steps.push(out.checked);
      after = out.after;
    } while (after);
    expect([...changed].sort()).toEqual(keys);
    expect(steps.length).toBe(3);
    expect(Math.max(...steps)).toBeLessThanOrEqual(12);
    // Out of time: nothing is skipped, the round stays where it was.
    expect(await checkPointers({ store: w.listed.store, db, keyPrefix: KP, now: () => w.clock.at, deadline: w.clock.at, after: keys[3]! })).toEqual({ changed: [], gone: [], checked: 0, errors: 0, after: keys[3]! });
  }, 30_000);

  test("a changed manifest is handed over in the listed form of its revision", async () => {
    const w = world();
    w.listed.put(manifest("a"));
    await w.tick();
    w.listed.put(manifest("a"));
    const head = w.listed.store.head;
    (w.listed.store as { head: unknown }).head = async (key: never) => ({ ...(await head(key))!, version: { eTag: '"other-form"', version: "only-a-head-has-this" } });
    const out = await checkPointers({ store: w.listed.store, db, keyPrefix: KP, now: () => w.clock.at, deadline: w.clock.at + DAY });
    expect(out.changed.map((m) => [m.key, m.etag, m.version])).toEqual([[manifest("a"), w.listed.etag(manifest("a")), undefined]]);
  }, 30_000);
});

describe("a store that fails on some manifests", () => {
  async function indexed(w: ReturnType<typeof world>, n: number) {
    const keys = Array.from({ length: n }, (_, i) => manifest(`p${i}`, "2026/01/01"));
    for (const k of keys) w.listed.put(k);
    await w.tick();
    expect(w.wasReadable(keys[n - 1]!)).toBeDefined();
    return keys;
  }

  test("one that always fails is counted, never taken for deleted, and does not stop the others or the round", async () => {
    const w = world();
    const keys = await indexed(w, 6);
    w.listed.fail = (op, path) => { if (op === "head" && path === keys[1]) throw new Error("denied"); };
    w.listed.remove(keys[4]!);
    const check = (after?: string) => checkPointers({ store: w.listed.store, db, keyPrefix: KP, now: () => w.clock.at, deadline: w.clock.at + DAY, hot: 0, round: 2, ...(after ? { after } : {}) });
    const first = await check();
    expect(first).toEqual({ changed: [], gone: [], checked: 1, errors: 1, after: keys[1]! });
    expect(await check(keys[3]!)).toMatchObject({ gone: [keys[4]!], checked: 2, errors: 0 });
    // In the service: the deleted one is removed on the next tick, the failing one stays readable.
    await w.tick();
    const live = (await db.query<{ k: string }>("SELECT manifest_key k FROM sessions.session_index WHERE deleted_at IS NULL ORDER BY 1")).rows.map((r) => r.k);
    expect(live).toEqual(keys.filter((k) => k !== keys[4]));
  }, 30_000);

  test("a changed manifest whose folder cannot be listed is an error, not a change; when nothing answers the round stays put", async () => {
    const w = world();
    const keys = await indexed(w, 4);
    const check = (after?: string) => checkPointers({ store: w.listed.store, db, keyPrefix: KP, now: () => w.clock.at, deadline: w.clock.at + DAY, hot: 0, round: 2, ...(after ? { after } : {}) });
    w.listed.put(keys[0]!);
    w.listed.fail = (op) => { if (op === "folder") throw new Error("denied"); };
    expect(await check()).toEqual({ changed: [], gone: [], checked: 1, errors: 1, after: keys[1]! });
    w.listed.fail = () => { throw new Error("down"); };
    expect(await check(keys[1]!)).toEqual({ changed: [], gone: [], checked: 0, errors: 2, after: keys[1]! });
    // At the end of the round too: it does not wrap over manifests nobody looked at.
    expect(await check(keys[2]!)).toEqual({ changed: [], gone: [], checked: 0, errors: 1, after: keys[2]! });
  }, 30_000);

  test("a folder that cannot be listed hides only its own sessions", async () => {
    const w = world();
    const bad = manifest("bad", "2026/11/10", "m1"), good = manifest("good", "2026/11/10", "m2"), nested = manifest("nested", "2026/11/09", "m2");
    for (const k of [bad, good, nested]) w.listed.put(k);
    w.listed.fail = (op, path) => { if (op === "folder" && (path.endsWith("/m=m1") || path.endsWith("/s=nested"))) throw new Error("denied"); };
    const out = await recentSessions({ store: w.listed.store, db, keyPrefix: KP, since: new Date(0), now: () => w.clock.at, deadline: w.clock.at + DAY });
    expect(out.manifests.map((m) => m.key)).toEqual([good]);
  }, 30_000);

  test("the pointer check goes on when the recent-day pass fails, and the service keeps its place in the round", async () => {
    const w = world();
    const keys = await indexed(w, 3);
    w.listed.remove(keys[2]!);
    w.listed.fail = (op) => { if (op === "folder") throw new Error("denied"); };
    // The sweep reads the organizations with the same call, so its failure is the tick's; what was found is found again.
    await w.tick().catch(() => undefined);
    w.listed.fail = undefined;
    const afters: (string | undefined)[] = [], answers = ["k1", undefined, "k2", "k2"];
    spies.push(spyOn(discoveryModule, "recentSessions").mockImplementation(async () => { throw new Error("listing refused"); }));
    spies.push(spyOn(discoveryModule, "checkPointers").mockImplementation(async (deps) => {
      const after = answers[afters.length];
      afters.push(deps.after);
      return { changed: [], gone: [keys[2]!], checked: 1, errors: 0, ...(after === undefined ? {} : { after }) };
    }));
    for (let i = 0; i < 4; i++) await w.tick();
    expect(afters).toEqual([undefined, "k1", undefined, "k2"]);
    expect((await db.query("SELECT 1 FROM sessions.session_index WHERE manifest_key=$1 AND deleted_at IS NULL", [keys[2]!])).rows).toEqual([]);
  }, 30_000);
});

describe("the sweep", () => {
  test("every org to its end, in steps, whatever the page boundary; other folders are not listed", async () => {
    const w = world({ pageSize: 2, cost: 100 });
    const keys = ["o1", "o2", "o3"].flatMap((org) => [0, 1, 2, 3, 4].map((i) => manifest(`s${i}`, "2026/01/01", "m1", org)));
    for (const k of keys) w.listed.put(k);
    w.listed.put(`${KP}/o1/buffered-batches/v1/x.json`);
    w.listed.put(`${KP}/.x/v1/ws=w/m=m1/h=h/d=2026/01/01/s=dot/manifest.json`);
    const sent: string[] = [];
    let cursor: string | undefined, steps = 0;
    for (;;) {
      const link = await sweepSessions({ store: w.listed.store, db, keyPrefix: KP, since: new Date(0), now: () => w.clock.at, deadlineMs: 150, send: async (b) => { sent.push(JSON.parse(b).reconcile.key); }, ...(cursor ? { cursor } : {}) });
      steps++;
      if (link.complete) break;
      cursor = link.nextCursor!;
    }
    expect(sent).toEqual(keys);
    expect(steps).toBeGreaterThan(3);
    // An unreadable position starts over instead of failing every tick.
    expect((await sweepSessions({ store: w.listed.store, db, keyPrefix: KP, since: new Date(0), now: () => w.clock.at, deadlineMs: DAY, send: async () => {}, cursor: "opaque-token" })).enqueued).toBe(keys.length);
  }, 30_000);

  test("upgrade in mid-sweep: the old position is dropped, its lower bound kept", async () => {
    const w = world();
    const since = new Date(T0 - 3 * DAY);
    // Written before the present window and before the mark allows, but inside the interrupted sweep's.
    w.listed.put(manifest("between", "2026/01/01"), T0 - 2 * DAY);
    await storeHighWaterMark(db, B, new Date(T0 - 10 * MINUTE));
    await storeReconcileCursor(db, B, { cursor: `${KP}/.admission-inbox/zzz`, since, lookbackMinutes: 30, keyPrefix: KP }, new Date(T0));
    await w.tick();
    expect(w.searched.has("between")).toBe(true);
  }, 30_000);

  test("rollback in mid-sweep: the old version does not see the position, and the mark holds the lower bound", async () => {
    const w = world({ pageSize: 1, cost: 60 * SECOND });
    for (let i = 0; i < 50; i++) w.listed.put(manifest(`s${i}`, "2026/01/01"));
    const out = await w.tick();
    expect(out.listingComplete).toBe(false);
    const stored = (await loadReconcileCursor(db, B))!;
    // The old version uses a stored cursor only when its prefix is the plain one.
    expect(stored.keyPrefix).not.toBe(KP);
    // It then starts over from the mark, less five minutes: at or before this sweep's own bound.
    expect((await loadHighWaterMark(db, B))!.getTime() - 5 * MINUTE).toBeLessThanOrEqual(stored.since.getTime());
  }, 30_000);
});

describe("the search budget in the service tick", () => {
  const backlogOf = (n: number) => Array.from({ length: n }, (_, i) => manifest(`b${String(i).padStart(3, "0")}`, "2026/11/09"));
  const sessionOf = (key: string) => parseSessionKey(key)!.sessionId;
  /** `keys` have pointers but no search pass, as after a full re-index. */
  async function reindexed(w: ReturnType<typeof world>, keys: string[]) {
    for (const key of keys) { w.listed.put(key); await pointerModule.indexPointer({ key } as never, {} as never); }
    w.pointers.length = 0;
    w.readable.clear();
  }

  test("four hours of search work: what is uploaded meanwhile is readable and searchable within a poll and one pass; the backlog runs once each, oldest first, with no attempt scored and one chunk of pointer work wasted per tick", async () => {
    const LONGEST = 7 * MINUTE;
    const w = world({ searchCost: (s) => (s.startsWith("late") ? 2 * SECOND : Number(s.slice(1)) % 20 === 10 ? LONGEST : 20 * SECOND) });
    const backlog = backlogOf(400);
    await reindexed(w, backlog);
    const began = w.clock.at;
    const late = Array.from({ length: 12 }, (_, i) => ({ key: manifest(`late${i}`), at: began + (i + 1) * 11 * MINUTE }));
    let ticks = 0, most = 0, before = 0;
    const waited: number[] = [];
    while (w.searched.size < backlog.length + late.length) {
      if (++ticks > 200) throw new Error("no progress");
      for (const u of late) if (u.at <= w.clock.at && !w.listed.etag(u.key)) { w.listed.put(u.key); u.at = w.clock.at; }
      const polled = w.clock.at;
      const out = await w.tick();
      waited.push(w.clock.at - polled);
      if (w.searched.size < backlog.length) expect(out.complete).toBe(false);
      // Backlog passes happen on every tick, whatever else came in.
      expect(w.searches.filter((s) => s.startsWith("b")).length).toBeGreaterThan(before);
      before = w.searches.filter((s) => s.startsWith("b")).length;
      most = Math.max(most, ...(await pending()).map((r) => r.a));
      if (before === backlog.length) break;
    }
    while (w.searched.size < backlog.length + late.length && ticks++ < 200) await w.tick();
    expect(w.clock.at - began).toBeGreaterThan(4 * 60 * MINUTE);
    expect(ticks).toBeGreaterThan(MAX_ATTEMPTS);
    expect(most).toBe(0);
    // A tick ends with the pass that was running when the next poll came due.
    expect(Math.max(...waited)).toBeLessThan(EVERY + LONGEST + MINUTE);
    for (const u of late) {
      expect(w.wasReadable(u.key)! - u.at).toBeLessThan(EVERY);
      expect(w.searched.get(sessionOf(u.key))! - u.at).toBeLessThan(EVERY);
    }
    expect(w.searches.filter((s) => s.startsWith("b"))).toEqual(backlog.map(sessionOf));
    // The whole backlog went through the pointer stage about once, not once per tick.
    expect(w.pointers.length).toBeLessThanOrEqual(backlog.length + late.length + ticks * 20);
    expect(await pending()).toEqual([]);
    expect(await w.tick()).toMatchObject({ complete: true, waitingRun: 0 });
  }, 300_000);

  test("new work alone cannot hold up the backlog, and what does not fit waits with its revision", async () => {
    const w = world({ searchCost: () => 40 * SECOND });
    await reindexed(w, backlogOf(6));
    const fresh = Array.from({ length: 12 }, (_, i) => manifest(`n${String(i).padStart(2, "0")}`));
    for (const k of fresh) w.listed.put(k);
    const out = await w.tick();
    expect(fresh.every((k) => w.wasReadable(k) !== undefined)).toBe(true);
    const ran = (letter: string) => w.searches.filter((s) => s.startsWith(letter)).length;
    expect(ran("n")).toBeGreaterThan(1);
    expect(ran("b")).toBeGreaterThan(1);
    expect(out.deferredScopes.length).toBe(12 - ran("n"));
    expect(out.waitingRun).toBe(ran("b"));
    const rows = await pending();
    expect(rows.map((r) => sessionOf(r.k))).toEqual([...backlogOf(6).slice(ran("b")).map(sessionOf), ...fresh.slice(ran("n")).map(sessionOf)]);
    expect(rows.filter((r) => fresh.includes(r.k)).every((r) => r.e === w.listed.etag(r.k) && r.a === 0)).toBe(true);
    for (let i = 0; i < 10; i++) await w.tick();
    expect([...w.searches].sort()).toEqual([...backlogOf(6), ...fresh].map(sessionOf).sort());
  }, 60_000);

  test("found work that runs past the deadline on every tick leaves the backlog a fair share of each", async () => {
    const LONG = 8 * MINUTE;
    const w = world({ searchCost: (s) => (s === "active" ? LONG : 10 * SECOND) });
    await reindexed(w, backlogOf(60));
    let ran = 0, ticks = 0;
    while (ran < 60) {
      if (++ticks > 10) throw new Error("the backlog starves");
      w.listed.put(manifest("active"));
      const polled = w.clock.at;
      await w.tick();
      const now = w.searches.filter((s) => s.startsWith("b")).length;
      // Half the cadence is 15 passes, less the pointer stage of each chunk.
      if (now < 60) expect(now - ran).toBeGreaterThanOrEqual(13);
      // And no more than that: the next poll, which finds new sessions, waits for it.
      expect(w.clock.at - polled).toBeLessThan(LONG + EVERY / 2 + MINUTE);
      ran = now;
    }
    expect(w.searches.filter((s) => s === "active").length).toBe(ticks);
  }, 60_000);

  test("a found pass that only just passes the deadline is matched, not doubled: the waiting rows get what it took", async () => {
    const w = world({ searchCost: (s) => (s.startsWith("n") ? 70 * SECOND : 5 * SECOND) });
    await reindexed(w, backlogOf(80));
    const polled = w.clock.at;
    for (const s of ["n0", "n1", "n2", "n3"]) w.listed.put(manifest(s));
    await w.tick();
    expect(w.searches.filter((s) => s.startsWith("n")).length).toBe(3);
    // 210 s of found work, then 150 s at most.
    expect(w.clock.at - polled).toBeLessThan(7 * MINUTE);
  }, 60_000);

  test("a quiet session with a removed machine gets the pass that removes it, then none, after a restart too; an unfinished removal comes back", async () => {
    let complete = false;
    const w = world({ searchCost: (s) => (s === "quiet" ? 140 * SECOND : SECOND), complete: (s) => s !== "quiet" || complete });
    const m1 = manifest("quiet", "2026/11/10", "m1"), m2 = manifest("quiet", "2026/11/10", "m2");
    complete = true;
    w.listed.put(m1);
    w.listed.put(m2);
    await w.tick();
    await runner("o", "w", (tx) => state.record(tx as never, { orgId: "o", workspaceId: "w", harness: "h", sessionId: "quiet" } as never, { revision: 1, rows: 4, complete: true, at: new Date(w.clock.at), canonicalSessionId: "quiet" }));
    const passes = () => w.searches.filter((s) => s === "quiet").length;
    complete = false;
    w.listed.remove(m2);
    const before = passes();
    for (let i = 0; i < 3; i++) {
      if (i === 1) w.restart();
      await w.tick();
      // Not removed yet: a pass on every tick, and the tick is not complete.
      expect(passes()).toBeGreaterThanOrEqual(before + i + 1);
    }
    complete = true;
    await w.tick();
    const done = passes();
    for (let i = 0; i < 4; i++) {
      if (i === 2) w.restart();
      expect(await w.tick()).toMatchObject({ complete: true, tombstoned: 0 });
    }
    expect(passes()).toBe(done);
    // Its other machine changes: one pass, and quiet again.
    w.listed.put(m1);
    for (let i = 0; i < 3; i++) await w.tick();
    expect(passes()).toBe(done + 1);
  }, 60_000);

  test("a session some of whose machines carry its original id and others its stored form, all stale, does not stop the tick", async () => {
    const w = world();
    const both = [manifest("s_x", "2026/11/09", "m1"), manifest("s_x", "2026/11/09", "m2")];
    await reindexed(w, both);
    await db.query("UPDATE sessions.session_index SET canonical_session_id='s/x' WHERE machine_id='m1'");
    // The freshness check of the search state itself: both forms are stale, and the first manifest belongs to both.
    const real = createServiceTick({
      db, config: { backendId: B, keyPrefix: KP, lookbackMinutes: 30, everyMinutes: 5, searchBackend: "postgres" }, store: w.listed.store,
      pointer: { reader: { provider: "s3" } } as never, search: {} as never, tenantRunner: runner, now: () => w.clock.at,
      partials: (tenant, after) => state.partials(tenant, { limit: 1000, ...(after === undefined ? {} : { after }) }),
    });
    expect((await state.partials({ orgId: "o", workspaceId: "w" }, { limit: 10 })).sessions).toEqual(["s/x", "s_x"]);
    const fresh = manifest("fresh");
    w.listed.put(fresh);
    expect(await real()).toMatchObject({ failed: 0 });
    expect(w.wasReadable(fresh)).toBeDefined();
    expect(w.searches.filter((s) => s === "s_x").length).toBe(1);
  }, 60_000);

  test("a session with several machines gets one pass, also when its rows were queued in different ticks", async () => {
    const w = world({ searchCost: (s) => (s === "slow" ? 10 * MINUTE : SECOND) });
    const both = [manifest("pair", "2026/11/09", "m1"), manifest("pair", "2026/11/09", "m2")];
    await reindexed(w, [manifest("slow", "2026/11/09"), ...both]);
    await storeDeferred(db, B, [[{ key: manifest("slow", "2026/11/09") }], [{ key: both[0]! }]], new Date(T0 - MINUTE));
    await w.tick();
    // The freshness check leaves a session that already waits alone, its other machine included.
    expect((await pending()).map((r) => r.k)).toEqual([both[0]!]);
    // Its other machine changes: the pass that brings covers the waiting row too.
    w.listed.put(both[1]!);
    for (let i = 0; i < 3; i++) await w.tick();
    expect(w.searches).toEqual(["slow", "pair"]);
    expect(await pending()).toEqual([]);
  }, 60_000);

  test("an erased manifest is removed at once, ahead of the queue, though its session waits far back in it", async () => {
    const w = world({ searchCost: () => 2 * MINUTE });
    const keys = backlogOf(40);
    await reindexed(w, keys);
    await w.tick();
    w.listed.remove(keys[35]!);
    const at = w.searches.length;
    await w.tick();
    expect(w.searches[at]).toBe("b035");
    // Removed in the database only (the operator's erase): the backstop sends it, and it is as urgent.
    await runner("o", "w", (tx) => state.record(tx as never, { orgId: "o", workspaceId: "w", harness: "h", sessionId: "b030" } as never, { revision: 1, rows: 4, complete: true, at: new Date(T0), canonicalSessionId: "b030" }));
    await db.query("UPDATE sessions.session_index SET deleted_at=now() WHERE manifest_key=$1", [keys[30]!]);
    w.listed.remove(keys[30]!);
    const next = w.searches.length;
    await w.tick();
    expect(w.searches[next]).toBe("b030");
  }, 60_000);

  test("a session with one tombstoned machine and constant uploads is urgent until the removal is done, then takes its turn", async () => {
    const w = world({ searchCost: (s) => (s === "busy" ? SECOND : 3 * MINUTE) });
    const m1 = manifest("busy", "2026/11/10", "m1"), m2 = manifest("busy", "2026/11/10", "m2");
    w.listed.put(m1);
    w.listed.put(m2);
    await w.tick();
    const others = Array.from({ length: 30 }, (_, i) => manifest(`c${String(i).padStart(2, "0")}`));
    for (const k of others) w.listed.put(k);
    w.listed.remove(m2);
    w.listed.put(m1);
    let at = w.searches.length;
    await w.tick();
    expect(w.searches[at]).toBe("busy");
    // New sessions, found first and slow, use up what found work gets, so the session is deferred and stays stale.
    for (let i = 0; i < 5; i++) {
      w.listed.put(m1);
      w.listed.put(manifest(`x${i}`));
      at = w.searches.length;
      await w.tick();
      expect(w.searches[at]).toBe(`x${i}`);
      expect(w.wasReadable(m1)).toBeDefined();
    }
    for (let i = 0; i < 40 && (await pending()).length; i++) await w.tick();
    expect(await pending()).toEqual([]);
    // Uploaded again, and erased in the database before the next poll: a new removal, urgent again.
    w.listed.put(m2);
    await w.tick();
    await db.query("UPDATE sessions.session_index SET deleted_at=now() WHERE manifest_key=$1", [m2]);
    w.listed.remove(m2);
    w.listed.put(manifest("x9"));
    at = w.searches.length;
    await w.tick();
    expect(w.searches[at]).toBe("busy");
  }, 120_000);

  test("with search lanes a large and a busy session go to the large lane, never to a retry, and do not hold the mark", async () => {
    const w = world({ lane: (s) => (s === "large" ? "deferred" : s === "busy" ? "busy" : undefined) });
    const large = manifest("large"), busy = manifest("busy"), small = manifest("small");
    for (const key of [large, busy, small]) w.listed.put(key);
    const summary = await w.tick();
    expect(w.large).toEqual([large]);
    expect(w.busy).toEqual([busy]);
    expect(w.searched.has("small")).toBe(true);
    expect(summary).toMatchObject({ failed: 0, requeued: 0, complete: true });
    // Still owed: both wait, and the next tick hands them over again, from the waiting rows.
    await w.tick();
    expect(w.large).toEqual([large, large]);
    expect(w.busy).toEqual([busy, busy]);
    expect(await pending()).toEqual([]);
    expect(await loadHighWaterMark(db, B)).not.toBeNull();
  });

  describe("removals in sessions too large to read whole", () => {
    const LONG = 6 * MINUTE;
    const pair = (s: string) => [manifest(s, "2026/11/09", "m1"), manifest(s, "2026/11/09", "m2")] as const;
    const runs = (w: ReturnType<typeof world>, letter: string) => w.searches.filter((s) => s.startsWith(letter)).length;

    test("one long pass at once, then turns behind the queue; found again on every tick, never taken for done", async () => {
      const w = world({ searchCost: (s) => (s === "zbig" ? LONG : 20 * SECOND), large: (s) => (s === "zbig" ? "refused" : undefined) });
      const [m1, m2] = pair("zbig");
      await reindexed(w, [...backlogOf(60), m1, m2]);
      const warned: unknown[] = [];
      spies.push(spyOn(log, "warn").mockImplementation(((message: string, fields: unknown) => { if (message.includes("removal unfinished")) warned.push(fields); }) as never));
      w.listed.remove(m2);
      await w.tick();
      expect(runs(w, "z")).toBe(1);
      expect(runs(w, "b")).toBeGreaterThan(0);
      let ticks = 0;
      while (runs(w, "b") < 60) {
        if (++ticks > 30) throw new Error("the backlog starves");
        const before = runs(w, "b"), shorts = w.shorts.length, fresh = manifest(`n${ticks}`);
        w.listed.put(fresh);
        const out = await w.tick();
        expect(w.wasReadable(fresh)).toBeDefined();
        expect(w.searched.get(`n${ticks}`)).toBeDefined();
        expect(runs(w, "b")).toBeGreaterThan(before);
        expect(w.shorts.length).toBeGreaterThan(shorts);
        expect(out.complete).toBe(false);
        expect(out.tombstoned).toBe(1);
        if (runs(w, "b") < 60) expect(runs(w, "z")).toBe(1);
      }
      for (let i = 0; i < 4; i++) await w.tick();
      // The queue came to it, more than once by now, and it is still owed.
      expect(runs(w, "z")).toBeGreaterThan(2);
      expect(await w.tick()).toMatchObject({ complete: false, tombstoned: 1 });
      expect(warned).toEqual([expect.objectContaining({ session_id: "zbig", org_id: "o" })]);
    }, 120_000);

    test("many at once: one long pass per tick beside the found work and the backlog, each once before any again", async () => {
      const w = world({ searchCost: (s) => (s.startsWith("z") ? LONG : 20 * SECOND), large: (s) => (s.startsWith("z") ? "refused" : undefined) });
      const big = Array.from({ length: 8 }, (_, i) => pair(`z${i}`));
      await reindexed(w, [...backlogOf(200), ...big.flat()]);
      for (const [, m2] of big) w.listed.remove(m2);
      for (let i = 1; i <= 8; i++) {
        const before = runs(w, "b"), fresh = manifest(`n${i}`), polled = w.clock.at;
        w.listed.put(fresh);
        await w.tick();
        expect(w.searched.get(`n${i}`)! - polled).toBeLessThan(EVERY);
        expect(runs(w, "z")).toBe(i);
        // As long as the found work took, at most half the cadence.
        expect(runs(w, "b") - before).toBeGreaterThanOrEqual(6);
        expect(w.clock.at - polled).toBeLessThan(LONG + EVERY + MINUTE);
      }
      expect(new Set(w.searches.filter((s) => s.startsWith("z"))).size).toBe(8);
      await w.tick();
      expect(runs(w, "z")).toBe(8);
      // Forgotten with the process: once more each, still one per tick.
      w.restart();
      await w.tick();
      expect(runs(w, "z")).toBe(9);
    }, 120_000);

    test("a removal that waits gets its turn though every tick brings more new sessions than it has time for", async () => {
      const w = world({ searchCost: (s) => (s === "zbig" ? LONG : 20 * SECOND), large: (s) => (s === "zbig" ? "refused" : undefined) });
      const [m1, m2] = pair("zbig");
      await reindexed(w, [m1, m2]);
      w.listed.remove(m2);
      await w.tick();
      const ran: number[] = [];
      for (let i = 1; i <= 45; i++) {
        const z = runs(w, "z"), n = runs(w, "n"), polled = w.clock.at;
        for (let j = 0; j < 16; j++) w.listed.put(manifest(`n${i}_${j}`));
        await w.tick();
        if (runs(w, "z") > z) ran.push(i);
        expect(runs(w, "z") - z).toBeLessThanOrEqual(1);
        expect(runs(w, "n")).toBeGreaterThan(n);
        expect(w.clock.at - polled).toBeLessThan(EVERY + LONG + MINUTE);
      }
      expect(ran[0]).toBe(1);
      // Behind what came before it each time, so its turns get rarer as the queue grows, and never stop.
      expect(ran.length).toBeGreaterThanOrEqual(3);
      expect(ran.at(-1)).toBeGreaterThan(20);
    }, 120_000);

    test("a check of the owed removals that fails costs passes, not the removal or the tick", async () => {
      let broken = false, asked = 0;
      const w = world({ db: (inner) => ({ ...inner, query: (async (text: string, params?: unknown[]) => {
        if (broken && text.includes("deleted_at IS NOT NULL AND (manifest_key IN")) { asked++; throw Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014" }); }
        return inner.query(text, params as never);
      }) as HoopDb["query"] }) });
      const [m1, m2] = pair("zed");
      await reindexed(w, [m1, m2]);
      await w.tick();
      // Erased in the database, so only the tombstone list can find it.
      w.listed.remove(m2);
      await db.query("UPDATE sessions.session_index SET deleted_at=now() WHERE manifest_key=$1", [m2]);
      broken = true;
      const before = runs(w, "z"), fresh = manifest("fresh");
      w.listed.put(fresh);
      expect(await w.tick()).toMatchObject({ failed: 0, tombstoned: 1 });
      expect(asked).toBe(1);
      expect(runs(w, "z")).toBe(before + 1);
      expect(w.searched.get("fresh")).toBeDefined();
    }, 60_000);

    test("a list of stale sessions that fails fails the tick, after the removals and what was found", async () => {
      let broken = false;
      const w = world({ partialsFail: () => broken });
      const [m1, m2] = pair("zed"), mark = new Date(T0 - 60 * MINUTE);
      await reindexed(w, [m1, m2]);
      await w.tick();
      w.listed.remove(m2);
      await db.query("UPDATE sessions.session_index SET deleted_at=now() WHERE manifest_key=$1", [m2]);
      await storeHighWaterMark(db, B, mark);
      broken = true;
      const before = runs(w, "z"), fresh = manifest("fresh");
      w.listed.put(fresh);
      await expect(w.tick()).rejects.toThrow("no stale list");
      expect(runs(w, "z")).toBe(before + 1);
      expect(w.searched.get("fresh")).toBeDefined();
      expect(await loadHighWaterMark(db, B)).toEqual(mark);
      expect((await pending()).filter((r) => r.a > 0)).toEqual([]);
      broken = false;
      await w.tick();
      expect(await w.tick()).toMatchObject({ complete: true });
    }, 60_000);

    test("at once again: after a failed pass, a source that changed, another deletion, and a deletion after an upload", async () => {
      let end: "refused" | "changed" | "complete" = "changed", failing = false;
      const w = world({ searchCost: (s) => (s === "zbig" ? LONG : 2 * MINUTE), large: (s) => (s === "zbig" ? end : undefined), failSearch: (s) => failing && s === "zbig" });
      const [m1, m2] = pair("zbig"), m3 = manifest("zbig", "2026/11/09", "m3");
      await reindexed(w, [...backlogOf(120), m1, m2, m3]);
      w.listed.remove(m2);
      // The source changed under the pass: nothing is known about the removal, so again, but not for ever.
      for (const n of [1, 2, 3, 3, 3]) { await w.tick(); expect(runs(w, "z")).toBe(n); }
      end = "refused";
      w.listed.remove(m3);
      for (const n of [4, 4]) { await w.tick(); expect(runs(w, "z")).toBe(n); }
      w.listed.put(m2);
      await w.tick();
      const uploaded = runs(w, "z");
      // Erased in the database before the next poll sees it live.
      await db.query("UPDATE sessions.session_index SET deleted_at=now() WHERE manifest_key=$1", [m2]);
      w.listed.remove(m2);
      for (const n of [1, 1]) { await w.tick(); expect(runs(w, "z")).toBe(uploaded + n); }
      // A short pass that throws (an erase that failed) has done nothing: a failure with its backoff, then again.
      w.restart();
      failing = true;
      const shorts = w.shorts.length;
      await w.tick();
      expect(w.shorts.length).toBeGreaterThan(shorts);
      expect(runs(w, "z")).toBe(uploaded + 1);
      expect((await pending()).filter((r) => r.a > 0).map((r) => r.k)).toEqual(expect.arrayContaining([m2]));
      failing = false;
      end = "complete";
      for (let i = 0; i < 6 && runs(w, "z") === uploaded + 1; i++) await w.tick();
      expect(runs(w, "z")).toBe(uploaded + 2);
      expect(w.searched.get("zbig")).toBeDefined();
    }, 120_000);
  });

  test("a failure keeps its backoff and count: no quick pass offers its revision early, a new revision starts over", async () => {
    let failing = true;
    const w = world({ failSearch: (s) => failing && s === "bad", pageSize: 100, cost: 2 * SECOND });
    // The sweep never gets as far as the session, so only the quick passes can offer it.
    for (let i = 0; i < 60_000; i++) w.listed.put(`${KP}/o/v1/ws=w/m=a/h=h/d=2026/01/01/s=big/raw/${i}.zst`);
    w.listed.put(manifest("bad"));
    await w.tick();
    expect(await pending()).toMatchObject([{ a: 1, e: w.listed.etag(manifest("bad")) }]);
    // Backoff past the next polls; a restart forgets what was offered, not the row.
    await db.query("UPDATE sessions.search_consumer_pending SET next_at=$1", [new Date(T0 + 60 * MINUTE).toISOString()]);
    w.restart();
    await w.tick();
    await db.query("UPDATE sessions.session_index SET manifest_etag='stale'");
    w.restart();
    await w.tick();
    expect(await pending()).toMatchObject([{ a: 1 }]);
    await storePending(db, B, [{ manifestKey: manifest("bad"), attempts: 25, nextAt: new Date(T0), lastErrorCode: "x", dead: true }], new Date(T0));
    w.restart();
    await w.tick();
    expect(await pending()).toMatchObject([{ a: 25, dead: true }]);
    failing = false;
    w.listed.put(manifest("bad"));
    await w.tick();
    expect(await pending()).toEqual([]);
    expect(w.searched.has("bad")).toBe(true);
  }, 60_000);

  test("a stop while the outcome is written moves neither the sweep nor the mark, and loses no work", async () => {
    let broken = true;
    const w = world({ searchCost: () => 10 * MINUTE, db: (inner) => ({ ...inner, query: (async (text: string, params?: unknown[]) => {
      if (broken && text.includes("DELETE FROM sessions.search_consumer_pending")) throw new Error("simulated stop");
      return inner.query(text, params as never);
    }) as HoopDb["query"] }) });
    const mark = new Date(T0 - 60 * MINUTE);
    await storeHighWaterMark(db, B, mark);
    for (const s of ["a", "b"]) w.listed.put(manifest(s));
    await expect(w.tick()).rejects.toThrow("simulated stop");
    expect(await loadHighWaterMark(db, B)).toEqual(mark);
    broken = false;
    w.restart();
    for (let i = 0; i < 4; i++) await w.tick();
    expect([...w.searched.keys()].sort()).toEqual(["a", "b"]);
  }, 60_000);
});

test("the freshness check stays linear with thousands of deletions beside thousands of live and stale sessions", async () => {
  await manyDeletions({ exec: (sql) => pg.exec(sql) }, db, runner, B, "many", "many");
}, 120_000);
