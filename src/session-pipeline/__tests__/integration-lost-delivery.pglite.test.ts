/**
 * T124 + T126 integration: LOST DELIVERY with NO surviving hold and NO managed wake, recovered only by the scheduled
 * reconcile (lambda.ts reconcileRecent, both legs), through actual pickup on each queue, ending at a PARSED AUTHORIZED READ.
 * (Derived from integration-authorized-read's rig.) Below-threshold scope; deadline isolation off; publication without
 * enqueueSearchWake. Observation window: one reconcile link after the loss (the scheduler cadence itself is not modelled).
 *
 * Original header of the rig this derives from:
 * T124 + T126 integration: PARSED AUTHORIZED READS for a same-key, same-revision replacement WITHOUT a delete (not T139-blocked).
 * A is indexed; B replaces A at the same key and revision; delayed and duplicate A deliveries follow. The marker an
 * AUTHORIZED caller gets back from the real read API (createReadApi, GET /v1/events) must be B's, before and after
 * A's deliveries finish, on the standard queue and on the FIFO path, with SEARCH_INDEX_SKIP_CURRENT_ENABLED on.
 *
 * Real: the consumer (processBatch / dispatchSqsBatch), the pointer stage on PGlite with every migration, the search stage
 * (indexSearchScope) on that database, the registered Postgres search projection, and the read API with pointer liveness
 * from the real session_index. Mocked: S3 is the fs store (its ETag stands in for the versionId); the scope lock is the
 * harness mutex; the projection is its own PGlite; the token verifier is a fixture; SQS records are built as the ESM
 * delivers them. Out of scope (T139, 8aba8f82): a delete then re-create reusing revision numbers. Synthetic data only.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { objectKey } from "../../shared/vendor.ts";
import { readFileSync } from "node:fs";
import { join } from "node:path";
const CURSOR_SQL = readFileSync(join(import.meta.dir, "fixtures/t126-projection-cursor.prototype.sql"), "utf8");
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { createSearchIndexRegistry } from "@rhc/adapters/defaults.ts";
import { TENANT_SETTINGS_SQL, type TenantSqlRunner } from "@rhc/search-index/postgres.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import { createReadApi, AuthError } from "../../session-read-api/app.ts";
import type { SearchProjectionState } from "../search-adapter.ts";
import type { SearchIndexDeps } from "../search-index.ts";
import { processBatch, type ConsumerDeps } from "../consumer.ts";
import { dispatchSqsBatch, type RevisionWiring, type SqsRecord } from "../revision-dispatch.ts";
import { revisionMessage } from "../revision-events.ts";
import { pointerRig, loc } from "./pointer-lock-harness.ts";
import { reconcileRecent } from "../lambda.ts";

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanup.splice(0).reverse()) await c(); });

const NOW = new Date("2026-11-02T00:00:00.000Z");
const scope = { orgId: "org_1", workspaceId: "ws_1", harness: "claude", sessionId: "sess_1" };
const tenant = { orgId: scope.orgId, workspaceId: scope.workspaceId };
const ARN = "arn:aws:sqs:us-east-1:000000000000:synthetic-revisions.fifo";

async function rig() {
  const r = await pointerRig();
  cleanup.push(r.close);
  const proj = new PGlite({ extensions: { pg_trgm } });
  await proj.exec("CREATE EXTENSION pg_trgm");
  cleanup.push(() => proj.close());
  const tenants: TenantSqlRunner = (orgId, workspaceId, work) =>
    proj.transaction(async (tx) => { await tx.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]); return work(tx); });
  let complete = false;
  const state: SearchProjectionState = {
    async fromMs() { return 0; },
    async record(_tx, _scope, value) { complete = value.complete; },
    async partials() { return { sessions: complete ? [] : [scope.sessionId], overflow: false }; },
  };
  const adapter = composeSearchService({ registry: createSearchIndexRegistry(), state: () => state }, { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: proj }, "writer", tenants);
  await adapter.index.ensureSchema();
  const transact: SearchIndexDeps["transact"] = (work) =>
    r.pg.transaction(async (tx) => work({ query: async (t: string, p?: unknown[]) => ({ rows: (await tx.query(t, p as unknown[])).rows }) } as SqlExecutor));
  const reader = r.pointer().reader;
  const search = (skipCurrent: boolean): SearchIndexDeps => ({ transact, reader, store: r.store, adapter, prefixFor: (org) => `96bulls/${org}`, now: () => NOW, ...(skipCurrent ? { skipCurrent: true } : {}) });
  const failSearch = { on: false };
  const deps = (skipCurrent = true): ConsumerDeps => ({ pointer: r.pointer(), search: search(skipCurrent), requeue: async (k) => { r.requeued.push(k); },
    // Test seam: the search pass crashes AFTER the pointer committed (e.g. a Lambda timeout mid-pass).
    ...(failSearch.on ? { searchPass: (async () => { throw Object.assign(new Error("synthetic search crash"), { code: "synthetic_crash" }); }) as never } : {}) });
  let n = 0;
  const etag = async (key: string) => (await r.store.head(objectKey(key)))!.version.eTag!.replace(/^"|"$/g, "");
  /** Standard queue: an S3 ObjectCreated notification for `eTag`. */
  const standard = async (key: string, eTag: string, skipCurrent = true) =>
    (await processBatch([{ messageId: `m${++n}`, body: r.body(key, "ObjectCreated:Put", String(n).padStart(4, "0"), eTag) }], deps(skipCurrent))).batchItemFailures;
  const wiring: RevisionWiring = {
    config: { queueUrl: "https://sqs.us-east-1.amazonaws.com/000000000000/synthetic-revisions.fifo", mode: "direct", busyRetrySeconds: 5 },
    sender: async () => ({ failed: [] }), changeVisibility: async () => {},
  };
  /** FIFO: a writer revision event for `eTag` at `revision`. */
  const fifo = async (key: string, eTag: string, revision: number, skipCurrent = true) => {
    const m = revisionMessage({ key, etag: eTag, revision, committedAt: NOW.toISOString(), source: "writer" })!;
    const id = `f${++n}`;
    const rec: SqsRecord = { messageId: id, receiptHandle: `rh-${id}`, body: m.MessageBody, eventSourceARN: ARN,
      attributes: { MessageGroupId: m.MessageGroupId, MessageDeduplicationId: m.MessageDeduplicationId, SentTimestamp: String(NOW.getTime()), ApproximateReceiveCount: "1" } };
    return (await dispatchSqsBatch([rec], deps(skipCurrent), wiring)).batchItemFailures;
  };
  // The AUTHORIZED read: the real read API, a fixture token, pointer liveness from the real session_index.
  const app = createReadApi({ adapter, completeSinceMs: 0,
    verify: async (token) => { if (token !== "fixture") throw new AuthError(401, "invalid_token", "invalid token"); return { ...tenant, userId: "user_1", scopes: ["rth:read"] }; },
    liveness: {
      async erased() { return new Set(); },
      async sessionStart() { return { pointers: 1, live: 1, createdAtMs: Date.parse("2026-11-01T10:00:00.000Z") }; },
      async livePointerSessions(org, ws, ids) {
        const live = (await r.pg.query<{ session_id: string }>(
          "SELECT DISTINCT session_id FROM sessions.session_index WHERE org_id=$1 AND workspace_id=$2 AND session_id=ANY($3) AND deleted_at IS NULL", [org, ws, [...ids]])).rows;
        return new Set(live.map((x) => x.session_id));
      },
    },
  });
  /** Parsed authorized response: the marker texts an authorized caller gets back for a text search. */
  const hits = async (q: string) => {
    const res = await app.request(`/v1/events?workspace=${scope.workspaceId}&q=${encodeURIComponent(q)}&limit=50`, { headers: { authorization: "Bearer fixture" } });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { events: { text?: string; content?: string }[] };
    return body.events.map((e) => String(e.text ?? e.content ?? ""));
  };
  /** An unauthorized caller is refused (the read is really authorized, not open). */
  const unauthorized = async () => (await app.request(`/v1/events?workspace=${scope.workspaceId}&q=markerb&limit=50`, { headers: { authorization: "Bearer wrong" } })).status;
  /** One reconcile link over the real store and pointer rows; its hints picked up on `path` (FIFO: reconcile revision hints). */
  let link = 0;
  let lastSummary: Awaited<ReturnType<typeof reconcileRecent>> | undefined;
  let lastCrashed = false;
  /**
   * `legacy`: the two pre-fix legs only (the red baseline). Default: search enabled, so leg 3 (projection recovery) runs,
   * as runReconcile does when rt.deps.search is set.
   */
  const reconcile = async (path: "standard" | "fifo", skipCurrent = false, opts: { legacy?: boolean; projection?: { cursor?: string; pageSize?: number; seed?: string; durable?: { namespace: string; attempt: string; checkpointEvery?: number; skipAfter?: number } }; projectionOnly?: boolean; now?: () => number; deadlineMs?: number; onSend?: (body: string) => void | Promise<void>; failSend?: (body: string) => boolean; crashAdvance?: () => boolean } = {}) => {
    const bodies: string[] = [];
    let crashed = false;
    const summary = await reconcileRecent({ store: r.store, db: { query: (t: string, p?: unknown[]) => {
        // Crash injection: the process dies when it reaches this checkpoint (after its sends, before the CAS commits).
        if (opts.crashAdvance && t.includes("t126_projection_cursor_advance") && opts.crashAdvance()) throw Object.assign(new Error("synthetic crash before CAS"), { code: "synthetic_crash" });
        return r.pg.query(t, p as unknown[]);
      } } as never,
      keyPrefix: "96bulls", since: new Date("2026-01-01T00:00:00.000Z"), send: async (b) => { if (opts.failSend?.(b)) throw Object.assign(new Error("synthetic send failure"), { code: "synthetic_send" }); bodies.push(b); await opts.onSend?.(b); },
      ...(opts.legacy ? {} : { projection: opts.projection ?? {} }), ...(opts.projectionOnly ? { projectionOnly: true } : {}),
      ...(opts.now ? { now: opts.now } : {}), ...(opts.deadlineMs !== undefined ? { deadlineMs: opts.deadlineMs } : {}) })
      .catch((e: { code?: string }) => { if (e?.code !== "synthetic_crash") throw e; crashed = true; return undefined; });
    lastSummary = summary as never;
    lastCrashed = crashed;
    link += 1;
    const failures: unknown[] = [];
    for (const body of bodies) {
      const hint = (JSON.parse(body) as { reconcile: { key: string; etag?: string } }).reconcile;
      if (path === "standard") failures.push(...(await processBatch([{ messageId: `rec${link}-${hint.key}`, body }], deps(skipCurrent))).batchItemFailures);
      else {
        const m = revisionMessage({ key: hint.key, ...(hint.etag ? { etag: hint.etag } : {}), nonce: `since#${link}`, source: "reconcile" })!;
        const rec: SqsRecord = { messageId: `recf${link}`, receiptHandle: `rh-rec${link}`, body: m.MessageBody, eventSourceARN: ARN,
          attributes: { MessageGroupId: m.MessageGroupId, MessageDeduplicationId: m.MessageDeduplicationId, SentTimestamp: String(NOW.getTime()), ApproximateReceiveCount: "1" } };
        failures.push(...(await dispatchSqsBatch([rec], deps(skipCurrent), wiring)).batchItemFailures);
      }
    }
    return { hints: bodies.length, failures };
  };
  const status = async (q: string) => (await app.request(`/v1/events?workspace=${scope.workspaceId}&q=${encodeURIComponent(q)}&limit=50`, { headers: { authorization: "Bearer fixture" } })).status;
  return { r, standard, fifo, hits, etag, unauthorized, reconcile, status, failSearch, summary: () => lastSummary!, crashed: () => lastCrashed,
    /** Load the offline durable-cursor prototype and grant namespace `ns` to this connection's login. */
    enableDurable: async (ns = "96bulls") => { await r.pg.exec(CURSOR_SQL); await r.pg.query("INSERT INTO sessions.t126_projection_cursor_namespaces VALUES ($1, session_user)", [ns]); },
    cursorRow: async () => (await r.pg.query<{ tuple: string; lap: string; generation: string; stuck_count: number; lap_skipped: string }>(
      "SELECT session_id tuple, lap::text, generation::text, stuck_count, lap_skipped::text FROM sessions.t126_projection_cursor WHERE namespace='96bulls'")).rows[0] };
}


for (const path of ["standard", "fifo"] as const) {
  describe(`${path} path: lost delivery, no surviving hold, no managed wake`, () => {
    test("B's own delivery is LOST and nothing else arrives: not visible until the reconcile link; its hint is picked up on this path; then B is authorized-visible; the next link is quiet", async () => {
      const t = await rig();
      const key = await t.r.writeManifest(1, loc, "markerb", "markerb");
      // B's delivery is lost: no processBatch/dispatch for it, no hold, no wake. Before recovery: no pointer, nothing visible.
      expect((await t.r.pg.query("SELECT 1 FROM sessions.session_index")).rows).toHaveLength(0);
      // Never indexed: the read API does not serve the session at all (501 session_partial), not an empty 200.
      expect((await t.status("markerb"))).toBe(501);
      const rec = await t.reconcile(path);
      expect(rec).toEqual({ hints: 1, failures: [] });
      expect(await t.hits("markerb")).toEqual(["markerb"]);
      expect(await t.unauthorized()).toBe(401);
      expect((await t.reconcile(path)).hints).toBe(0);
    }, 60_000);

    test("an APPEND's delivery is lost (A visible, B the next revision): the read keeps serving A until the reconcile link, then serves B", async () => {
      const t = await rig();
      const key = await t.r.writeManifest(1, loc, "markera", "markera");
      expect(path === "standard" ? await t.standard(key, await t.etag(key), false) : await t.fifo(key, await t.etag(key), 1, false)).toEqual([]);
      expect(await t.hits("markera")).toEqual(["markera"]);
      await t.r.writeManifest(2, loc, "markerb", "markerb");
      // B's delivery lost.
      expect(await t.hits("markerb")).toEqual([]);
      expect(await t.reconcile(path)).toEqual({ hints: 1, failures: [] });
      expect(await t.hits("markerb")).toEqual(["markerb"]);
      expect(await t.hits("markera")).toEqual([]);
    }, 60_000);

    test("post-pointer FIRST-INDEX loss (pointer current, projection missing, message lost): RED with the two legacy legs (stranded, 501); GREEN with leg 3 (1 hint, B served); then QUIET", async () => {
      const t = await rig();
      const key = await t.r.writeManifest(1, loc, "markerb", "markerb");
      t.failSearch.on = true;
      const failed = path === "standard" ? await t.standard(key, await t.etag(key), false) : await t.fifo(key, await t.etag(key), 1, false);
      expect(failed).toHaveLength(1);
      t.failSearch.on = false;
      // The message is never redelivered (DLQ after retries, or lost). The pointer row exists and matches the manifest.
      expect((await t.r.pg.query<{ etag: string }>("SELECT manifest_etag etag FROM sessions.session_index WHERE deleted_at IS NULL")).rows.map((r) => r.etag?.replace(/^"|"$/g, ""))).toEqual([await t.etag(key)]);
      expect(await t.status("markerb")).toBe(501);
      // RED (the pre-fix two legs): neither finds anything to send; B stays stranded; nothing pending.
      expect(await t.reconcile(path, false, { legacy: true })).toEqual({ hints: 0, failures: [] });
      expect(await t.status("markerb")).toBe(501);
      expect(t.r.requeued).toEqual([]);
      // GREEN (leg 3, search enabled): the scope's projection is missing, so one hint; picked up on this path.
      expect(await t.reconcile(path)).toEqual({ hints: 1, failures: [] });
      expect(t.summary()).toMatchObject({ projectionScanned: 1, projectionStale: 1, projectionComplete: true });
      expect(await t.hits("markerb")).toEqual(["markerb"]);
      expect(await t.unauthorized()).toBe(401);
      // QUIET completed control: the next link finds the scope current and sends nothing.
      expect(await t.reconcile(path)).toEqual({ hints: 0, failures: [] });
      expect(t.summary()).toMatchObject({ projectionScanned: 1, projectionStale: 0 });
    }, 60_000);

    test("post-pointer STALE-A loss (B pointer current, projection still A, message lost): RED with the legacy legs (stale A served); GREEN with leg 3 (B served, A absent); then QUIET", async () => {
      const t = await rig();
      const key = await t.r.writeManifest(1, loc, "markera", "markera");
      expect(path === "standard" ? await t.standard(key, await t.etag(key), false) : await t.fifo(key, await t.etag(key), 1, false)).toEqual([]);
      expect(await t.hits("markera")).toEqual(["markera"]);
      await t.r.writeManifest(2, loc, "markerb", "markerb");
      t.failSearch.on = true;
      expect(path === "standard" ? await t.standard(key, await t.etag(key), false) : await t.fifo(key, await t.etag(key), 2, false)).toHaveLength(1);
      t.failSearch.on = false;
      const row = (await t.r.pg.query<{ revision: string; etag: string }>("SELECT revision::text, manifest_etag etag FROM sessions.session_index WHERE deleted_at IS NULL")).rows;
      expect(row.map((r) => [r.revision, r.etag?.replace(/^"|"$/g, "")])).toEqual([["2", await t.etag(key)]]);
      const before = { a: await t.status("markera"), b: await t.status("markerb") };
      // RED (the pre-fix two legs): nothing sent; the stale A is still served.
      expect(await t.reconcile(path, false, { legacy: true })).toEqual({ hints: 0, failures: [] });
      expect(await t.hits("markera")).toEqual(["markera"]);
      expect(await t.hits("markerb")).toEqual([]);
      const links = [await t.reconcile(path), await t.reconcile(path)];
      expect(before).toEqual({ a: 200, b: 200 });
      // `links` ran with leg 3 (default): the stale projection (sources name revision 1, pointer is at 2) is found.
      expect(links[0]).toEqual({ hints: 1, failures: [] });
      expect(links[1]).toEqual({ hints: 0, failures: [] });
      // GREEN: B served, A absent; quiet after.
      expect(await t.hits("markerb")).toEqual(["markerb"]);
      expect(await t.hits("markera")).toEqual([]);
      expect(t.r.requeued).toEqual([]);
    }, 60_000);

    test("skip-current ON for the reconcile pickup (not the deployed default): the whole-delivery-loss recovery is unchanged", async () => {
      const t = await rig();
      await t.r.writeManifest(1, loc, "markerb", "markerb");
      expect(await t.reconcile(path, true)).toEqual({ hints: 1, failures: [] });
      expect(await t.hits("markerb")).toEqual(["markerb"]);
    }, 60_000);

    test("leg 3 deadline is checked PER HINT: 3 stale scopes in ONE page, each send costs 6 ms against a 5 ms deadline; the link stops mid-page after its first hint and the next link sends EXACTLY the remaining two (no duplicate, no gap); all recovered; quiet", async () => {
      const t = await rig();
      const keys: string[] = [];
      for (const sess of ["sess_1", "sess_2", "sess_3"]) keys.push(await t.r.writeManifest(1, { ...loc, sessionId: sess }, `marker${sess.slice(-1)}`, `marker${sess.slice(-1)}x`));
      t.failSearch.on = true;
      for (const k of keys) await (path === "standard" ? t.standard(k, await t.etag(k), false) : t.fifo(k, await t.etag(k), 1, false));
      t.failSearch.on = false;
      let clock = 0;
      const sent: string[] = [];
      const onSend = (b: string) => { clock += 6; sent.push((JSON.parse(b) as { reconcile: { key: string } }).reconcile.key); };
      const first = await t.reconcile(path, false, { projection: { pageSize: 500 }, projectionOnly: true, deadlineMs: 5, now: () => clock, onSend });
      const s1 = t.summary();
      expect(first.hints).toBe(1);
      expect(s1).toMatchObject({ projectionComplete: false });
      expect(s1.nextProjectionCursor).toBeDefined();
      const second = await t.reconcile(path, false, { projection: { pageSize: 500, cursor: s1.nextProjectionCursor! }, projectionOnly: true, deadlineMs: 1_000, now: () => clock, onSend });
      expect(second.hints).toBe(2);
      expect(t.summary()).toMatchObject({ projectionComplete: true, pages: 0, listed: 0, pointersChecked: 0 });
      expect(new Set(sent).size).toBe(3);
      expect(sent.length).toBe(3);
      for (const n of ["1", "2", "3"]) expect(await t.hits(`marker${n}x`)).toEqual([`marker${n}x`]);
      expect((await t.reconcile(path)).hints).toBe(0);
    }, 60_000);

    test("leg 3 ROTATES its start with the seed (no fixed tail): for each scope, a seed just below its key hash makes it the FIRST scope a fresh chain visits; the wrap phase still covers the rest", async () => {
      const t = await rig();
      const sessions = ["sess_1", "sess_2", "sess_3"];
      const keys: string[] = [];
      for (const sess of sessions) keys.push(await t.r.writeManifest(1, { ...loc, sessionId: sess }, `marker${sess.slice(-1)}`, `marker${sess.slice(-1)}x`));
      t.failSearch.on = true;
      for (const k of keys) await (path === "standard" ? t.standard(k, await t.etag(k), false) : t.fifo(k, await t.etag(k), 1, false));
      t.failSearch.on = false;
      const { createHash } = await import("node:crypto");
      const h = (sid: string) => createHash("md5").update(["org_1", "ws_1", "claude", sid].join(String.fromCharCode(31))).digest("hex");
      const below = (hex: string) => (BigInt(`0x${hex}`) - 1n).toString(16).padStart(32, "0");
      for (const sid of sessions) {
        const order: string[] = [];
        await reconcileRecent({ store: t.r.store, db: { query: (q: string, p?: unknown[]) => t.r.pg.query(q, p as unknown[]) } as never, keyPrefix: "96bulls",
          since: new Date("2026-01-01T00:00:00.000Z"), projectionOnly: true, projection: { seed: below(h(sid)) },
          send: async (b) => { order.push((JSON.parse(b) as { reconcile: { key: string } }).reconcile.key); } });
        expect(order.length).toBe(3);
        expect(order[0]).toContain(`s=${sid}`);
      }
    }, 60_000);

    test("FENCES at pickup: a scope hinted as stale is DELETED before pickup (erase path, nothing revived), and another is REPLACED before pickup (the pickup indexes the current source)", async () => {
      const t = await rig();
      const keyD = await t.r.writeManifest(1, { ...loc, sessionId: "sess_d" }, "markerd", "markerd");
      const keyR = await t.r.writeManifest(1, { ...loc, sessionId: "sess_r" }, "markerr1", "markerr1");
      t.failSearch.on = true;
      for (const k of [keyD, keyR]) await (path === "standard" ? t.standard(k, await t.etag(k), false) : t.fifo(k, await t.etag(k), 1, false));
      t.failSearch.on = false;
      // Between the selector and the pickup: D's object is deleted; R is replaced by revision 2.
      const realReconcile = t.reconcile;
      await t.r.store.delete(objectKey(keyD));
      await t.r.writeManifest(2, { ...loc, sessionId: "sess_r" }, "markerr2", "markerr2");
      const rec = await realReconcile(path);
      expect(rec.failures).toEqual([]);
      // D: the pickup re-read found the object gone and tombstoned it; nothing served, never revived.
      expect((await t.r.pg.query<{ deleted: boolean }>("SELECT deleted_at IS NOT NULL deleted FROM sessions.session_index WHERE session_id='sess_d'")).rows).toEqual([{ deleted: true }]);
      expect(await t.hits("markerd")).toEqual([]);
      // R: the current source (revision 2) is what got indexed.
      expect(await t.hits("markerr2")).toEqual(["markerr2"]);
      expect(await t.hits("markerr1")).toEqual([]);
      expect((await t.reconcile(path)).hints).toBe(0);
    }, 60_000);

    test("absent directory/completion evidence: a live scope with NO directory row at all is selected as stale and recovered", async () => {
      const t = await rig();
      const key = await t.r.writeManifest(1, loc, "markerb", "markerb");
      t.failSearch.on = true;
      await (path === "standard" ? t.standard(key, await t.etag(key), false) : t.fifo(key, await t.etag(key), 1, false));
      t.failSearch.on = false;
      await t.r.pg.query("DELETE FROM sessions.session_directory WHERE session_id='sess_1'").catch(() => {});
      const rec = await t.reconcile(path);
      expect(rec).toEqual({ hints: 1, failures: [] });
      expect(await t.hits("markerb")).toEqual(["markerb"]);
      expect((await t.reconcile(path)).hints).toBe(0);
    }, 60_000);

    // ---- DURABLE leg-3 cursor (offline prototype SQL; Skip GO d56a36e5daa3) ----
    const strand = async (t: Awaited<ReturnType<typeof rig>>, sessions: string[]) => {
      const keys: string[] = [];
      for (const sess of sessions) keys.push(await t.r.writeManifest(1, { ...loc, sessionId: sess }, `m${sess}`, `m${sess}`));
      t.failSearch.on = true;
      for (const k of keys) await (path === "standard" ? t.standard(k, await t.etag(k), false) : t.fifo(k, await t.etag(k), 1, false));
      t.failSearch.on = false;
      return keys;
    };
    const durable = (attempt: string, extra: Record<string, unknown> = {}) => ({ projectionOnly: true, projection: { pageSize: 500, durable: { namespace: "96bulls", attempt, ...extra } } });

    test("DURABLE post-wrap failing tuple: sess_b fails on 3 DISTINCT attempts (prefix + failing tuple persisted each time), link 4 DEFERS it (not recovered) and finishes the lap INCOMPLETE; the next lap retries it and it is RECOVERED", async () => {
      const t = await rig();
      await t.enableDurable();
      await strand(t, ["sess_a", "sess_b", "sess_c"]);
      const failB = (b: string) => b.includes("s=sess_b");
      // Links 1-2: each sends nothing for sess_b (send throws); the prefix is committed with sess_b as the failing tuple.
      for (const [i, attempt] of ["s#1", "s#2"].entries()) {
        const rec = await t.reconcile(path, false, { ...durable(attempt), failSend: failB });
        expect(rec.hints).toBe(i === 0 ? 1 : 0); // sess_a only on the first link
        expect(t.summary()).toMatchObject({ projectionComplete: false });
        expect(await t.cursorRow()).toMatchObject({ tuple: "sess_a", stuck_count: i + 1 });
      }
      // A REPEAT of attempt s#2 (a redelivered link) does not count again: distinct attempts only.
      await t.reconcile(path, false, { ...durable("s#2"), failSend: failB });
      expect((await t.cursorRow())!.stuck_count).toBe(2);
      // Pipeline review of 5ddf6b9a: A/B/A, i.e. s#1 AGAIN after s#2, must stay at 2 (a set, not "differs from the last").
      await t.reconcile(path, false, { ...durable("s#1"), failSend: failB });
      expect((await t.cursorRow())!.stuck_count).toBe(2);
      expect(t.summary()).toMatchObject({ projectionDeferred: 0 });
      // Attempt s#3: the third distinct failure.
      await t.reconcile(path, false, { ...durable("s#3"), failSend: failB });
      expect(await t.cursorRow()).toMatchObject({ tuple: "sess_a", stuck_count: 3 });
      // Link 4: sess_b is DEFERRED (skipped), the tail (sess_c) progresses, the lap wraps INCOMPLETE.
      const l4 = await t.reconcile(path, false, durable("s#4"));
      expect(t.summary()).toMatchObject({ projectionDeferred: 1, projectionLapWrapped: true, projectionLapComplete: false, projectionComplete: false });
      expect(l4.hints).toBe(1);
      expect(await t.hits("msess_c")).toEqual(["msess_c"]);
      expect(await t.hits("msess_b")).toEqual([]); // deferred, NOT recovered
      expect(await t.cursorRow()).toMatchObject({ tuple: "", lap: "1", stuck_count: 0, lap_skipped: "0" });
      // Next lap: sess_b is retried and RECOVERED; the lap wraps COMPLETE.
      const l5 = await t.reconcile(path, false, durable("s#5"));
      expect(l5.hints).toBe(1);
      expect(t.summary()).toMatchObject({ projectionLapWrapped: true, projectionLapComplete: true, projectionDeferred: 0 });
      expect(await t.hits("msess_b")).toEqual(["msess_b"]);
      expect((await t.reconcile(path, false, durable("s#6"))).hints).toBe(0);
    }, 60_000);

    test("DURABLE crash after send, before CAS: the link dies at its checkpoint; the next link replays from the LAST COMMITTED tuple (duplicate hints <= K, harmless); nothing lost", async () => {
      const t = await rig();
      await t.enableDurable();
      await strand(t, ["sess_a", "sess_b", "sess_c"]);
      // K = 2: the first checkpoint (after sess_a, sess_b were sent) crashes; nothing durable yet.
      const sent: string[] = [];
      let crashes = 1;
      const r1 = await t.reconcile(path, false, { ...durable("c#1", { checkpointEvery: 2 }), onSend: (b) => { sent.push(b); }, crashAdvance: () => crashes-- > 0 });
      expect(t.crashed()).toBe(true);
      expect(r1.hints).toBe(2);
      expect(await t.cursorRow()).toMatchObject({ tuple: "", generation: "0" });
      // The next link replays from the committed (empty) tuple: sess_a and sess_b again (now current: no hint), then sess_c.
      const r2 = await t.reconcile(path, false, durable("c#2", { checkpointEvery: 2 }));
      expect(t.crashed()).toBe(false);
      expect(r2.hints).toBe(1);
      for (const n of ["a", "b", "c"]) expect(await t.hits(`msess_${n}`)).toEqual([`msess_${n}`]);
      expect((await t.reconcile(path, false, durable("c#3"))).hints).toBe(0);
    }, 60_000);

    test("DURABLE two capped schedules, repeated crashes at the same boundary: each link commits its prefix then dies; progress is MONOTONIC from committed checkpoints; the tail is reached in schedule 2", async () => {
      const t = await rig();
      await t.enableDurable();
      await strand(t, ["sess_a", "sess_b", "sess_c", "sess_d", "sess_e"]);
      // Every link: K = 1, the SECOND checkpoint of the link crashes (the same boundary within each link). Cap: 2 links per schedule.
      const tuples: string[] = [];
      for (const schedule of [1, 2]) {
        for (const link of [1, 2]) {
          let n = 0;
          await t.reconcile(path, false, { ...durable(`sched${schedule}#${link}`, { checkpointEvery: 1 }), crashAdvance: () => ++n === 2 });
          tuples.push((await t.cursorRow())!.tuple);
        }
      }
      // Each crashed link durably advanced exactly one scope: a, b, c, d (strictly increasing; never reset by a new schedule).
      expect(tuples).toEqual(["sess_a", "sess_b", "sess_c", "sess_d"]);
      // Schedule 3 (uncrashed) reaches the tail and wraps.
      await t.reconcile(path, false, durable("sched3#1"));
      expect(t.summary()).toMatchObject({ projectionLapWrapped: true });
      for (const n of ["a", "b", "c", "d", "e"]) expect(await t.hits(`msess_${n}`)).toEqual([`msess_${n}`]);
    }, 60_000);

    test("DURABLE duplicate/concurrent links from one generation: B runs to completion while A is mid-link; A's next CAS loses and A STOPS (no further sends); a restart continues from B's committed state", async () => {
      const t = await rig();
      await t.enableDurable();
      await strand(t, ["sess_a", "sess_b", "sess_c"]);
      let ranB = false;
      let aSends = 0;
      // A: K = 1; on its first send, link B (a duplicate invoke) runs fully from the same generation.
      await t.reconcile(path, false, { ...durable("dupA", { checkpointEvery: 1 }), onSend: async () => {
        aSends += 1;
        if (!ranB) { ranB = true; await t.reconcile(path, false, durable("dupB")); }
      } });
      // (the nested call overwrote lastSummary; re-run checks below on state instead)
      expect(ranB).toBe(true);
      expect(aSends).toBe(1); // A stopped after its first send: its CAS lost to B
      expect(await t.cursorRow()).toMatchObject({ tuple: "", lap: "1" }); // B wrapped the lap
      for (const n of ["a", "b", "c"]) expect(await t.hits(`msess_${n}`)).toEqual([`msess_${n}`]);
      expect((await t.reconcile(path, false, durable("restart"))).hints).toBe(0);
    }, 60_000);
  });
}
