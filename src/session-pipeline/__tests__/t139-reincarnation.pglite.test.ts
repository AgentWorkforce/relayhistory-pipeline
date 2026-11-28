/**
 * T139 OFFLINE FIXTURE, checkpoint 2 (design f959bd92 / rev 3 fb6c7fd4, Pipeline acceptance d1cea47d043d): PARSED
 * AUTHORIZED reads end to end. PGlite with every migration, plus the two prototype SQL files applied inline (NOT
 * migrations): fixtures/t139-incarnation.prototype.sql (authority: k, per-owner incarnations, single-use receipts) and
 * fixtures/t139-pointer-upsert.prototype.sql (upsert_session_index with the incarnation-verified branch).
 *
 * Real: the consumer, the pointer stage and hoopdb upsert (IndexDeps.reincarnation: the authority check under k SHARED
 * in the publication transaction, then the current-key HEAD), indexSearchScope on the same database, the registered
 * Postgres search projection, and the read API (createReadApi GET /v1/events, fixture token; pointer liveness from the
 * real session_index). Mocked: S3 is the fs store; the scope lock is the harness mutex; PGlite is ONE connection, so
 * concurrency is modelled by pausing a pass at a hook (afterRead: after its manifest read and before its transaction,
 * i.e. before the shared k). Real two-backend lock evidence is t139-incarnation.postgres.test.ts.
 * Owner = (user_1, machine srv_bb): the production owner mapping is open (design rev 3 Q4).
 *
 * Both delivery paths run: the STANDARD queue (processBatch, S3 notification bodies) and the FIFO queue (dispatchSqsBatch,
 * writer revision events and forwarded deletes; T126 composition branch).
 */
import { afterEach, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { objectKey } from "../../shared/vendor.ts";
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
import { reconcileRecent } from "../lambda.ts";
import type { PointerDeps } from "../pointer.ts";
import { pointerRig, loc } from "./pointer-lock-harness.ts";

const AUTHORITY = readFileSync(join(import.meta.dir, "fixtures/t139-incarnation.prototype.sql"), "utf8");
const UPSERT = readFileSync(join(import.meta.dir, "fixtures/t139-pointer-upsert.prototype.sql"), "utf8");
const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanup.splice(0).reverse()) await c(); });

const NOW = new Date("2026-11-02T00:00:00.000Z");
const scope = { orgId: "org_1", workspaceId: "ws_1", harness: "claude", sessionId: "sess_1" };
const tenant = { orgId: scope.orgId, workspaceId: scope.workspaceId };
const OWNER = { user: "user_1", origin: "srv_bb" };

async function logged<T>(act: () => Promise<T>): Promise<{ result: T; lines: Record<string, unknown>[] }> {
  const lines: Record<string, unknown>[] = [];
  const out = process.stdout.write, err = process.stderr.write;
  const tap = (w: typeof process.stdout.write, s: NodeJS.WriteStream) => ((chunk: unknown, ...rest: unknown[]) => {
    for (const l of String(chunk).split("\n")) if (l.startsWith("{")) try { lines.push(JSON.parse(l)); } catch {}
    return (w as (...a: unknown[]) => boolean).call(s, chunk, ...rest);
  }) as typeof process.stdout.write;
  process.stdout.write = tap(out, process.stdout);
  process.stderr.write = tap(err, process.stderr);
  try { return { result: await act(), lines }; } finally { process.stdout.write = out; process.stderr.write = err; }
}
const named = (lines: Record<string, unknown>[], msg: string) => lines.filter((l) => l.message === msg);

type Path = "standard" | "fifo";
const ARN = "arn:aws:sqs:us-east-1:000000000000:synthetic-revisions.fifo";

async function rig(path: Path = "standard") {
  const r = await pointerRig();
  cleanup.push(r.close);
  await r.pg.exec(AUTHORITY);
  await r.pg.exec(UPSERT);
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
  const search: SearchIndexDeps = { transact, reader: r.reader, store: r.store, adapter, prefixFor: (org) => `96bulls/${org}`, now: () => NOW };
  /** The CURRENT-key HEAD (not version-specific); `afterHead` runs once right after it, before COMMIT. */
  const head: { afterHead?: () => Promise<void>; calls: number; atPostCommit?: () => Promise<void>; everyHead?: () => Promise<void> } = { calls: 0 };
  const stamp = async (key: string) => {
    head.calls += 1;
    // The 2nd HEAD of a delivery is the POST-COMMIT check: the publication transaction has committed, the repair has not
    // run. A hook here observes committed state (no transaction is open on the connection).
    if (head.calls === 2 && head.atPostCommit) { const h = head.atPostCommit; head.atPostCommit = undefined; await h(); }
    const meta = await r.store.head(objectKey(key));
    if (head.afterHead) { const h = head.afterHead; head.afterHead = undefined; await h(); }
    if (head.everyHead) await head.everyHead();
    return meta ? { ...(meta.version.eTag ? { etag: meta.version.eTag } : {}), ...(meta.version.version ? { version: meta.version.version } : {}) } : null;
  };
  const pointerDeps = (reader?: PointerDeps["reader"]): PointerDeps => {
    const base = r.pointer();
    return { ...base, ...(reader ? { reader } : {}), db: { ...base.db, pool: r.pool } as PointerDeps["db"], reincarnation: { stamp } };
  };
  const deps = (reader?: PointerDeps["reader"]): ConsumerDeps => ({ pointer: pointerDeps(reader), search, requeue: async (k) => { r.requeued.push(k); } });
  let n = 0;
  const wiring: RevisionWiring = {
    config: { queueUrl: "https://sqs.us-east-1.amazonaws.com/000000000000/synthetic-revisions.fifo", mode: "direct", busyRetrySeconds: 5 },
    sender: async () => ({ failed: [] }), changeVisibility: async () => {},
  };
  /** One FIFO record as the ESM delivers it: a writer revision event (PUT) or a forwarded delete. */
  const fifoRecord = (event: Parameters<typeof revisionMessage>[0]): SqsRecord => {
    const m = revisionMessage(event)!;
    const id = `f${++n}`;
    return { messageId: id, receiptHandle: `rh-${id}`, body: m.MessageBody, eventSourceARN: ARN,
      attributes: { MessageGroupId: m.MessageGroupId, MessageDeduplicationId: m.MessageDeduplicationId, SentTimestamp: String(NOW.getTime()), ApproximateReceiveCount: "1" } };
  };
  const put = (key: string, eTag: string) => path === "fifo"
    ? fifoRecord({ key, etag: eTag, committedAt: NOW.toISOString(), source: "writer" })
    : { messageId: `m${++n}`, body: r.body(key, "ObjectCreated:Put", String(n).padStart(4, "0"), eTag) };
  const del = (key: string) => path === "fifo"
    ? fifoRecord({ key, deleted: true, sequencer: String(++n).padStart(4, "0"), committedAt: NOW.toISOString(), source: "forward" })
    : { messageId: `m${++n}`, body: r.body(key, "ObjectRemoved:Delete", String(n).padStart(4, "0")) };
  const run = (records: { messageId: string; body: string }[], reader?: PointerDeps["reader"]) => logged(() =>
    path === "fifo" ? dispatchSqsBatch(records as SqsRecord[], deps(reader), wiring) : processBatch(records, deps(reader)));
  /**
   * A pointer-stage reader that serves the object as it was when the pass read it: every read of `key` by this pass
   * returns that snapshot (the publication path's cached read). Models a pass that read A and then paused.
   */
  const snapshotReader = async (key: string): Promise<PointerDeps["reader"]> => {
    const base = r.pointer().reader;
    const held = await base.read(key);
    return { ...base, read: async (k: string) => (k === key ? held : base.read(k)) } as PointerDeps["reader"];
  };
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
  /** The PARSED authorized response: the marker texts an authorized caller gets back. */
  /** The full authorized response: status and, on 200, the marker texts. */
  const read = async (q: string) => {
    const res = await app.request(`/v1/events?workspace=${scope.workspaceId}&q=${encodeURIComponent(q)}&limit=50`, { headers: { authorization: "Bearer fixture" } });
    if (res.status !== 200) return { status: res.status, ids: [] as string[] };
    const body = (await res.json()) as { events: { text?: string; content?: string }[] };
    return { status: 200, ids: body.events.map((e) => String(e.text ?? e.content ?? "")) };
  };
  const hits = async (q: string) => {
    const res = await app.request(`/v1/events?workspace=${scope.workspaceId}&q=${encodeURIComponent(q)}&limit=50`, { headers: { authorization: "Bearer fixture" } });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { events: { text?: string; content?: string }[] };
    return body.events.map((e) => String(e.text ?? e.content ?? ""));
  };
  const etag = async (key: string) => (await r.store.head(objectKey(key)))!.version.eTag!.replace(/^"|"$/g, "");
  // The authority writers (prototype SQL): ordinary deletion, reissue, operator erase.
  const authorityDelete = () => r.pg.query("SELECT sessions.t139_delete($1,$2,$3,$4,$5,$6)", [scope.orgId, scope.workspaceId, OWNER.user, OWNER.origin, scope.harness, scope.sessionId]);
  const reissue = async () => (await r.pg.query<{ n: string | null }>("SELECT sessions.t139_reissue($1,$2,$3,$4,$5,$6)::text n", [scope.orgId, scope.workspaceId, OWNER.user, OWNER.origin, scope.harness, scope.sessionId])).rows[0]!.n;
  const erase = () => r.pg.query("SELECT sessions.t139_erase($1,$2,$3,$4)", [scope.orgId, scope.workspaceId, scope.harness, scope.sessionId]);
  /**
   * The ACTUAL recovery path: one link of the scheduled reconcile (lambda.ts reconcileRecent, both legs) over the real
   * store and pointer rows, its hints delivered on this path (standard: the reconcile body; FIFO: a reconcile revision
   * hint in its own dedup namespace, as forward mode sends it).
   */
  let link = 0;
  const reconcile = async () => {
    const bodies: string[] = [];
    const summary = await reconcileRecent({ store: r.store, db: { query: (t: string, p?: unknown[]) => r.pg.query(t, p as unknown[]) } as never,
      keyPrefix: "96bulls", since: new Date("2026-01-01T00:00:00.000Z"), send: async (body) => { bodies.push(body); } });
    link += 1;
    const records = bodies.map((body) => {
      const hint = (JSON.parse(body) as { reconcile: { key: string; etag?: string; version?: string } }).reconcile;
      return path === "fifo"
        ? fifoRecord({ key: hint.key, ...(hint.etag ? { etag: hint.etag } : {}), ...(hint.version ? { version: hint.version } : {}), nonce: `since#${link}`, source: "reconcile" })
        : { messageId: `m${++n}`, body };
    });
    return { summary, hints: bodies.length, delivered: records.length ? await run(records) : undefined };
  };
  const pointerRow = async () => (await r.pg.query<{ revision: string; manifest_etag: string | null; deleted: boolean }>(
    "SELECT revision::text, manifest_etag, deleted_at IS NOT NULL AS deleted FROM sessions.session_index ORDER BY machine_id")).rows;
  return { r, run, put, del, hits, read, etag, head, authorityDelete, reissue, erase, snapshotReader, reconcile, pointerRow };
}
type Rig = Awaited<ReturnType<typeof rig>>;

/** A indexed at incarnation 0, then an ordinary delete (S3 object gone, its event, and the authority's receipt). */
async function aThenDelete(t: Rig) {
  const key = await t.r.writeManifest(1, loc, "markerold");
  const aTag = await t.etag(key);
  await t.run([t.put(key, aTag)]);
  expect(await t.hits("markerold")).toEqual(["markerold"]);
  return { key, aTag };
}

for (const path of ["standard", "fifo"] as const) {
describe(`T139 ${path} path: parsed authorized reads`, () => {
  test("ordinary re-create: delete, reissue, B at revision 1 (incarnation 1): B's own event makes B visible to an authorized caller; A never returns", async () => {
    const t = await rig(path);
    const { key } = await aThenDelete(t);
    await t.r.store.delete(objectKey(key));
    await t.authorityDelete();
    await t.run([t.del(key)]);
    expect(await t.hits("markerold")).toEqual([]);
    expect(await t.reissue()).toBe("1");
    await t.r.writeManifest(1, loc, "markernew", 1);
    const { result } = await t.run([t.put(key, await t.etag(key))]);
    expect(result).toEqual({ batchItemFailures: [] });
    expect(await t.hits("markernew")).toEqual(["markernew"]);
    expect(await t.hits("markerold")).toEqual([]);
  }, 60_000);

  test("paused predecessor, B's event WITHHELD: A's pass paused after its read and before the shared k, across delete + reissue + B's PUT; resumed, it is refused; then B's event makes B visible; a late A after that changes nothing", async () => {
    const t = await rig(path);
    const { key, aTag } = await aThenDelete(t);
    // A's pass reads A, then pauses BEFORE its publication transaction (before the shared k). PGlite is one
    // connection, so the pause is modelled by the pass's held read: it publishes from the A object it read.
    // The predecessor holds a LATER revision of the old incarnation (A's append, revision 2, written just before the
    // delete). The revision fence alone would admit it over a revision-1 tombstone: only the incarnation check refuses it.
    await t.r.writeManifest(2, loc, "markerold");
    const heldA = await t.snapshotReader(key);
    const aTwoTag = await t.etag(key);
    // While A's pass is paused: the ordinary delete (S3, its own event, the authority's receipt), the reissue, and B's
    // PUT. B's event is WITHHELD. (Processed after B's PUT, the delete event would itself re-read and publish live B.)
    await t.r.store.delete(objectKey(key));
    await t.run([t.del(key)]);
    await t.authorityDelete();
    expect(await t.reissue()).toBe("1");
    await t.r.writeManifest(1, loc, "markernew", 1);
    // Resumed: its check runs under the shared k after the reissue committed: refused.
    const resumed = await t.run([t.put(key, aTwoTag)], heldA);
    expect(resumed.result).toEqual({ batchItemFailures: [] });
    expect(named(resumed.lines, "pointer write refused by incarnation authority")).toEqual([expect.objectContaining({ reason: "incarnation_moved" })]);
    // The authorized read with B still withheld: neither marker.
    expect(await t.hits("markerold")).toEqual([]);
    expect(await t.hits("markernew")).toEqual([]);
    // B's event released: B at revision 1 is visible to an authorized caller.
    expect((await t.run([t.put(key, await t.etag(key))])).result).toEqual({ batchItemFailures: [] });
    expect(await t.hits("markernew")).toEqual(["markernew"]);
    // After predecessor completion, once more a late A (revision 2, the held read): B stays, A never returns.
    await t.run([t.put(key, aTwoTag)], await (async () => heldA)());
    await t.run([t.put(key, aTag)]);
    expect(await t.hits("markernew")).toEqual(["markernew"]);
    expect(await t.hits("markerold")).toEqual([]);
  }, 60_000);

  test("complementary ordering: A paused (holding its revision 2), B published and read, THEN A resumes for the first time: refused (incarnation_moved); B read again unchanged, no second append", async () => {
    const t = await rig(path);
    const { key } = await aThenDelete(t);
    await t.r.writeManifest(2, loc, "markerold");
    const heldA = await t.snapshotReader(key);
    const aTwoTag = await t.etag(key);
    await t.r.store.delete(objectKey(key));
    await t.run([t.del(key)]);
    await t.authorityDelete();
    expect(await t.reissue()).toBe("1");
    await t.r.writeManifest(1, loc, "markernew", 1);
    // B published by its own event while A is still paused.
    expect((await t.run([t.put(key, await t.etag(key))])).result).toEqual({ batchItemFailures: [] });
    const beforeResume = await t.read("markernew");
    expect(beforeResume).toEqual({ status: 200, ids: ["markernew"] });
    // A resumes for the FIRST time.
    const resumed = await t.run([t.put(key, aTwoTag)], heldA);
    expect(resumed.result).toEqual({ batchItemFailures: [] });
    expect(named(resumed.lines, "pointer write refused by incarnation authority")).toEqual([expect.objectContaining({ reason: "incarnation_moved" })]);
    // B read again, with no second append in between.
    expect(await t.read("markernew")).toEqual({ status: 200, ids: ["markernew"] });
    expect(await t.read("markerold")).toEqual({ status: 200, ids: [] });
  }, 60_000);

  test("two owners (machines srv_bb and srv_cc of one session): deleting X hides only X; Y stays authorized-visible; X's reissue is refused as ambiguous", async () => {
    const t = await rig(path);
    const locY = { ...loc, machineId: "srv_cc" };
    const keyX = await t.r.writeManifest(1, loc, "markerx");
    const keyY = await t.r.writeManifest(1, locY, "markery");
    await t.run([t.put(keyX, await t.etag(keyX)), t.put(keyY, await t.etag(keyY))]);
    expect([await t.hits("markerx"), await t.hits("markery")]).toEqual([["markerx"], ["markery"]]);
    await t.r.store.delete(objectKey(keyX));
    await t.run([t.del(keyX)]);
    await t.authorityDelete();
    expect([await t.hits("markerx"), await t.hits("markery")]).toEqual([[], ["markery"]]);
    expect(await t.reissue()).toBeNull();
    // Y keeps appending and stays visible.
    await t.r.writeManifest(2, locY, "markery2");
    await t.run([t.put(keyY, await t.etag(keyY))]);
    expect(await t.hits("markery2")).toEqual(["markery2"]);
  }, 60_000);

  test("RECOVERY PATH, higher revision (same incarnation): revision 3 PUT after the HEAD, its notification withheld: repaired in the delivery, so the reconcile is quiet", async () => {
    const t = await rig(path);
    const key = await t.r.writeManifest(1, loc, "markerone");
    await t.run([t.put(key, await t.etag(key))]);
    await t.r.writeManifest(2, loc, "markertwo");
    t.head.afterHead = async () => { await t.r.writeManifest(3, loc, "markerthree"); };
    await t.run([t.put(key, await t.etag(key))]);
    const before = { row: await t.pointerRow(), read: await t.read("markerthree") };
    const rec = await t.reconcile();
    const after = { row: await t.pointerRow(), read: await t.read("markerthree"), stale: await t.read("markertwo") };
    const again = await t.reconcile();
    // Post-commit verification (7648e33f): the same delivery saw revision 3 displace its commit and re-ran: revision 3 is
    // persisted and served at once; the reconcile has nothing to repair.
    expect(before.row.map((r) => r.revision)).toEqual(["3"]);
    expect(before.read).toEqual({ status: 200, ids: ["markerthree"] });
    expect(rec.hints).toBe(0);
    expect(after.row.map((r) => r.revision)).toEqual(["3"]);
    expect(after.read).toEqual({ status: 200, ids: ["markerthree"] });
    expect(after.stale).toEqual({ status: 200, ids: [] });
    expect(again.hints).toBe(0);
  }, 60_000);

  test("RECOVERY PATH, SAME revision (same incarnation): replacement with its notification withheld: stale A served until reconcile; then the pointer row CONVERGES to B exact object, search serves B, next link quiet", async () => {
    const t = await rig(path);
    const key = await t.r.writeManifest(1, loc, "markera");
    await t.run([t.put(key, await t.etag(key))]);
    await t.r.writeManifest(1, loc, "markerb");
    const before = { row: await t.pointerRow(), a: await t.read("markera"), b: await t.read("markerb") };
    const rec = await t.reconcile();
    const after = { row: await t.pointerRow(), a: await t.read("markera"), b: await t.read("markerb") };
    const again = await t.reconcile();
    // CONVERGES (T139 prototype refresh_verified): before recovery the authorized read serves the displaced A; one
    // reconcile link finds the replacement (stored ETag differs from the listing); its pickup refreshes the pointer row to
    // B's EXACT object (same incarnation, equal revision, verified live at commit); search serves B; the next link is quiet.
    const etagA = before.row[0]!.manifest_etag;
    expect(before).toEqual({ row: [{ revision: "1", manifest_etag: etagA, deleted: false }], a: { status: 200, ids: ["markera"] }, b: { status: 200, ids: [] } });
    expect(rec.hints).toBe(1);
    const etagB = await t.etag(key);
    expect(after.row).toEqual([{ revision: "1", manifest_etag: etagB, deleted: false }]);
    expect(after.row[0]!.manifest_etag).not.toBe(etagA);
    expect({ a: after.a, b: after.b }).toEqual({ a: { status: 200, ids: [] }, b: { status: 200, ids: ["markerb"] } });
    expect(again.hints).toBe(0);
  }, 60_000);

  test("STALE-A RESUME over an equal-revision replacement: A's pass read A, B replaces A at the same revision AFTER that read (B's event withheld), A resumes: nothing stale commits; the intervening read serves B; one reconcile link converges the pointer row to B's exact object; next link quiet", async () => {
    const t = await rig(path);
    const key = await t.r.writeManifest(1, loc, "markera");
    await t.run([t.put(key, await t.etag(key))]);
    expect(await t.hits("markera")).toEqual(["markera"]);
    const aTag = await t.etag(key);
    // A's pass reads A and is paused; meanwhile B replaces A at revision 1 (same incarnation); B's event withheld.
    const heldA = await t.snapshotReader(key);
    await t.r.writeManifest(1, loc, "markerb");
    const etagB = await t.etag(key);
    const resumed = await t.run([t.put(key, aTag)], heldA);
    const between = { failures: resumed.result.batchItemFailures.length, pointer: named(resumed.lines, "pointer indexed").map((l) => l.outcome),
      rolledBack: named(resumed.lines, "pointer write not current, rolled back").length, row: (await t.pointerRow()).map((r) => r.manifest_etag === aTag ? "A" : r.manifest_etag === etagB ? "B" : "?"),
      a: await t.read("markera"), b: await t.read("markerb") };
    // The resumed stale pass re-runs from its HELD snapshot of A, so its post-commit check can never converge: after the
    // bounded repairs it FAILS as retryable (pointer_not_current) and is never acknowledged with a displaced pointer
    // (Pipeline HOLD at 02dc4e40). Its search pass did not run, so callers still see the previously indexed A; B is not
    // served yet.
    expect(between).toMatchObject({ failures: 1, row: ["A"], a: { status: 200, ids: ["markera"] }, b: { status: 200, ids: [] } });
    expect(named(resumed.lines, "pointer displaced after repairs, retrying delivery")).toHaveLength(1);
    // SQS redelivers the failed message: a FRESH read of the live object B; the row converges to B exactly; B only.
    expect((await t.run([t.put(key, aTag)])).result).toEqual({ batchItemFailures: [] });
    expect((await t.pointerRow()).map((r) => [r.revision, r.manifest_etag])).toEqual([["1", etagB]]);
    expect(await t.hits("markerb")).toEqual(["markerb"]);
    expect(await t.hits("markera")).toEqual([]);
    expect((await t.reconcile()).hints).toBe(0);
  }, 60_000);

  test("independent equal revision final HEAD gap (Pipeline HOLD at 35e75976): A at revision 2 commits, B replaces it at revision 2 between the final HEAD and COMMIT; the displaced A is NOT left persisted, B only is served, and both reconciles are quiet", async () => {
    const t = await rig(path);
    const key = await t.r.writeManifest(1, loc, "markerbase");
    await t.run([t.put(key, await t.etag(key))]);
    await t.r.writeManifest(2, loc, "markera");
    const a = await t.etag(key);
    let fired = false;
    t.head.afterHead = async () => { fired = true; await t.r.store.delete(objectKey(key)); await t.r.writeManifest(2, loc, "markerb"); };
    const delivery = await t.run([t.put(key, a)]);
    const b = await t.etag(key);
    const observe = async () => ({ row: (await t.pointerRow()).map((r) => (r.manifest_etag === a ? "A" : r.manifest_etag === b ? "B" : "other")), a: await t.read("markera"), b: await t.read("markerb") });
    const before = await observe();
    const recovery = await t.reconcile();
    const after = await observe();
    const quiet = await t.reconcile();
    expect(fired).toBe(true);
    expect(a).not.toBe(b);
    expect(delivery.result.batchItemFailures).toEqual([]);
    expect(named(delivery.lines, "pointer displaced after commit, repairing")).toHaveLength(1);
    expect(before.row).not.toContain("A");
    expect(before).toEqual({ row: ["B"], a: { status: 200, ids: [] }, b: { status: 200, ids: ["markerb"] } });
    expect(after).toEqual(before);
    expect([recovery.hints, quiet.hints]).toEqual([0, 0]);
  }, 60_000);

  test("TRANSACTION VISIBILITY vs FINAL STATE (Pipeline b052925d7a08): post-commit repair does NOT refuse A's stale commit. Between COMMIT and repair the committed row names the displaced A; the final delivery state is B", async () => {
    const t = await rig(path);
    const key = await t.r.writeManifest(1, loc, "qqzbase");
    await t.run([t.put(key, await t.etag(key))]);
    await t.r.writeManifest(2, loc, "qqzalpha");
    const a = await t.etag(key);
    t.head.afterHead = async () => { await t.r.store.delete(objectKey(key)); await t.r.writeManifest(2, loc, "qqzbravo"); };
    let window: { row: string[]; a: unknown; b: unknown; base: unknown } | undefined;
    t.head.calls = 0;
    t.head.atPostCommit = async () => {
      const b = await t.etag(key);
      window = { row: (await t.pointerRow()).map((r) => (r.manifest_etag === a ? "A" : r.manifest_etag === b ? "B" : "other")),
        a: await t.read("qqzalpha"), b: await t.read("qqzbravo"), base: await t.read("qqzbase") };
    };
    await t.run([t.put(key, a)]);
    const b = await t.etag(key);
    const final = { row: (await t.pointerRow()).map((r) => (r.manifest_etag === a ? "A" : r.manifest_etag === b ? "B" : "other")), a: await t.read("qqzalpha"), b: await t.read("qqzbravo") };
    // (1) TRANSACTION VISIBILITY: A's commit is NOT refused. The committed pointer row names the displaced A until the repair
    //     runs. The search projection still holds the earlier pass (markerbase): the search pass runs only after the pointer
    //     stage, so in this window no caller is served A's or B's marker. The read is on the same PGlite connection after
    //     COMMIT (committed state; PGlite has a single connection, so it is not an independent backend).
    expect(window).toEqual({ row: ["A"], a: { status: 200, ids: [] }, b: { status: 200, ids: [] }, base: { status: 200, ids: ["qqzbase"] } });
    // (2) FINAL DELIVERY STATE: B persisted and served; A never served.
    expect(final).toEqual({ row: ["B"], a: { status: 200, ids: [] }, b: { status: 200, ids: ["qqzbravo"] } });
  }, 60_000);

  test("REPAIR EXHAUSTION (Pipeline HOLD at 02dc4e40): equal-revision replacements keep landing after every HEAD; the delivery is NOT acknowledged with a displaced pointer, it FAILS (retryable); once replacements stop, the redelivery converges to the live object; reconcile quiet", async () => {
    const t = await rig(path);
    const key = await t.r.writeManifest(1, loc, "qqbase");
    await t.run([t.put(key, await t.etag(key))]);
    await t.r.writeManifest(2, loc, "qqv0");
    const first = await t.etag(key);
    let n = 0;
    t.head.everyHead = async () => { n += 1; await t.r.store.delete(objectKey(key)); await t.r.writeManifest(2, loc, `qqv${n}`); };
    const delivery = await t.run([t.put(key, first)]);
    t.head.everyHead = undefined;
    expect(delivery.result.batchItemFailures).toHaveLength(1);
    expect(named(delivery.lines, "pointer displaced after repairs, retrying delivery")).toHaveLength(1);
    // SQS redelivers (replacements have stopped): converges to the LIVE object, acknowledged.
    const live = await t.etag(key);
    const redelivery = await t.run([t.put(key, first)]);
    expect(redelivery.result.batchItemFailures).toEqual([]);
    expect((await t.pointerRow()).map((r) => r.manifest_etag)).toEqual([live]);
    expect(await t.hits(`qqv${n}`)).toEqual([`qqv${n}`]);
    expect((await t.reconcile()).hints).toBe(0);
  }, 60_000);

  test("permanent erase: reissue is refused; a re-created B (incarnation 0 or 1) is refused (erased); the marker stays absent", async () => {
    const t = await rig(path);
    const { key } = await aThenDelete(t);
    await t.erase();
    await t.r.store.delete(objectKey(key));
    await t.authorityDelete();
    await t.run([t.del(key)]);
    expect(await t.reissue()).toBeNull();
    for (const inc of [0, 1]) {
      await t.r.writeManifest(1, loc, "markernew", inc);
      const { lines } = await t.run([t.put(key, await t.etag(key))]);
      expect(named(lines, "pointer write refused by incarnation authority")).toEqual([expect.objectContaining({ reason: "erased" })]);
      expect(await t.hits("markernew")).toEqual([]);
      expect(await t.hits("markerold")).toEqual([]);
    }
  }, 60_000);

  test("FINAL-HEAD GAP, higher revision: a PUT after the current-key HEAD and before COMMIT, its event withheld: the post-commit check repairs it in the same delivery (revision 3 persisted and served at once)", async () => {
    const t = await rig(path);
    const key = await t.r.writeManifest(1, loc, "markerone");
    await t.run([t.put(key, await t.etag(key))]);
    await t.r.writeManifest(2, loc, "markertwo");
    const twoTag = await t.etag(key);
    // Right after the HEAD (which still sees revision 2) and before COMMIT, revision 3 is PUT; its event is withheld.
    t.head.afterHead = async () => { await t.r.writeManifest(3, loc, "markerthree"); };
    const { result, lines } = await t.run([t.put(key, twoTag)]);
    expect(result).toEqual({ batchItemFailures: [] });
    const committed = (await t.r.pg.query<{ revision: string }>("SELECT revision::text FROM sessions.session_index")).rows;
    const beforeRepair = { two: await t.read("markertwo"), three: await t.read("markerthree") };
    // CLOSED by post-commit verification (Pipeline HOLD at 35e75976): the delivery committed revision 2, re-HEADed, saw
    // revision 3, and re-ran the pointer step: revision 3 is what stays persisted after the delivery, and it is served.
    expect(named(lines, "pointer displaced after commit, repairing")).toHaveLength(1);
    expect(committed).toEqual([{ revision: "3" }]);
    expect(beforeRepair).toEqual({ two: { status: 200, ids: [] }, three: { status: 200, ids: ["markerthree"] } });
    // Revision 3's own (late) event changes nothing.
    await t.run([t.put(key, await t.etag(key))]);
    expect((await t.r.pg.query<{ revision: string }>("SELECT revision::text FROM sessions.session_index")).rows).toEqual([{ revision: "3" }]);
    expect(await t.hits("markerthree")).toEqual(["markerthree"]);
    expect(await t.hits("markertwo")).toEqual([]);
  }, 60_000);
});
}

// Pipeline's independent six-probe matrix for 02dc4e40 (235baa6ac0c0), appended verbatim; outcomes converted to assertions below.
const MATRIX: Record<string, unknown> = {};
for (const path of ["standard", "fifo"] as const) for (const mode of ["repair", "interrupt", "limit"] as const) test("independent " + path + " " + mode, async () => {
  const t = await rig(path);
  const key = await t.r.writeManifest(1, loc, "markerbase");
  await t.run([t.put(key, await t.etag(key))]);
  const tags = new Map<string, string>();
  const names = ["markera", "markerb", "markerc", "markerd", "markere"];
  async function put(i: number) { await t.r.writeManifest(2, loc, names[i]!); tags.set(await t.etag(key), names[i]!); }
  await put(0); const a = await t.etag(key);
  const observe = async () => ({ ptr: (await t.pointerRow()).map((r) => tags.get(r.manifest_etag!) ?? "base"), live: tags.get(await t.etag(key)), search: (await Promise.all(["markerbase", ...names].map((q) => t.read(q)))).map((r) => [r.status, r.ids]) });
  let n = 0, i = 0; let mid: unknown;
  const hook = async () => {
    n++;
    if (n % 2 === 1 && (i === 0 || mode === "limit") && i < 4) { if (i === 0) await t.r.store.delete(objectKey(key)); await put(++i); }
    if (n === 2) { mid = await observe(); if (mode === "interrupt") throw Error("injected postcommit interruption"); }
    t.head.afterHead = hook;
  };
  t.head.afterHead = hook;
  const msg = t.put(key, a);
  const d = await t.run([msg]);
  t.head.afterHead = undefined;
  const end = await observe();
  const retry = mode === "interrupt" ? await t.run([msg]) : undefined;
  const afterRetry = retry ? await observe() : undefined;
  const rec = await t.reconcile(); const quiet = await t.reconcile();
  const obs = { path, mode, n, mid, end, fail: d.result.batchItemFailures.length, repairs: named(d.lines, "pointer displaced after commit, repairing").length, retryFail: retry?.result.batchItemFailures.length, afterRetry, hints: [rec.hints, quiet.hints] };
  MATRIX[`${path}/${mode}`] = obs;
  expect(mid).toBeDefined();
  // Assertions from the recorded outcomes (identical on both queues).
  const base = [[200, ["markerbase"]], [200, []], [200, ["markerbase"]], [200, []], [200, []], [200, []]];
  const servedB = [[200, []], [200, []], [200, ["markerb"]], [200, []], [200, []], [200, []]];
  // (1) TRANSACTION VISIBILITY, every mode: between COMMIT and repair the committed pointer names the displaced A while the
  //     live object is B; the search projection still serves only the earlier baseline. A's stale commit is NOT refused.
  expect(mid).toEqual({ ptr: ["markera"], live: "markerb", search: base });
  if (mode === "repair") {
    // Stable control: one repair in the delivery; acknowledged with pointer and search B; reconcile quiet.
    expect(obs).toMatchObject({ fail: 0, repairs: 1, end: { ptr: ["markerb"], live: "markerb", search: servedB }, hints: [0, 0] });
  } else if (mode === "interrupt") {
    // Interrupted at the post-commit boundary: NOT acknowledged (1 failed item), the stale A remains until redelivery;
    // the redelivery repairs to B; reconcile quiet.
    expect(obs).toMatchObject({ fail: 1, repairs: 0, end: { ptr: ["markera"], live: "markerb", search: base }, retryFail: 0, afterRetry: { ptr: ["markerb"], live: "markerb", search: servedB }, hints: [0, 0] });
  } else {
    // (2) The exact D/E case: replacements keep landing, 3 repairs, then pointer D while the live object is E. The delivery
    //     is NOT acknowledged any more (1 failed item, retryable). The reconcile hints once and the next link is quiet.
    expect(obs).toMatchObject({ fail: 1, repairs: 3, end: { ptr: ["markerd"], live: "markere" }, hints: [1, 0] });
  }
}, 60000);
