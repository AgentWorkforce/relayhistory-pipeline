/**
 * T139 TWO-PHASE OFFLINE PROTOTYPE, checkpoint 2: one RECREATION revision through the real consumer and publisher, on the
 * STANDARD and FIFO queues separately, followed by delayed stale work. Sinks are inspected and search is queried before
 * and after. Design: docs/handoffs/t139-incarnation-binding.md revision 5. Authority: fixtures/t139-twophase.prototype.sql
 * (NOT a migration).
 *
 * Entry points: processBatch (standard: S3 notification bodies) and dispatchSqsBatch (FIFO: writer revision events and
 * forwarded deletes, T126 composition).
 * Real code: the consumer, the pointer stage, hoopdb upsertRawPointer with the opt-in IndexDeps.twoPhase gate (in the
 * upsert transaction: k SHARED then kk, then t139tp_activate; delete events are gated too), indexSearchScope with the
 * registered Postgres search projection, and the read API (createReadApi GET /v1/events).
 * Sinks: sessions.session_index, and search_index.transcript_events (the projection). The authority is t139tp_intents and
 * t139tp_pointer.
 *
 * STAND-INS (declared):
 *   (1) The manifest stays at its MUTABLE live key. The intent identity (intent_id, key_seq) is carried in
 *       extensions["96bulls"].t139. The pinned digest is sha256 of the CANONICAL parsed manifest (parseManifest, then JSON),
 *       not of the stored bytes: the real reader re-normalises the JSON, so a raw-byte digest cannot be recomputed from
 *       what the pass read. The writer's GET-verify and the gate both use that canonical form. The real reader and key parsing are unchanged. NOT exercised:
 *       an immutable-key reader, or a late compatibility COPY overwriting the live key (the stale writer below never PUTs to
 *       the live key).
 *   (2) The writer is this test, not session-ingest: allocate, then pin and issue_op committed in one transaction BEFORE
 *       the PUT; then the receipt, a GET-verify and the completion CAS.
 *   (3) S3 is the fs store, and PGlite is ONE connection: interleavings are sequenced (a paused pass is a held read). The
 *       two-backend lock evidence is t139-twophase.postgres.test.ts.
 *   (4) The prototype upsert (fixtures/t139-pointer-upsert.prototype.sql) supplies the opt-in replacement predicate that an
 *       activated write sets (reincarnation_verified).
 */
import { afterEach, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { manifestKey, objectKey, parseManifest } from "../../shared/vendor.ts";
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
import type { PointerDeps } from "../pointer.ts";
import type { TwoPhaseGate } from "../../hoopdb/index.ts";
import { pointerRig, loc } from "./pointer-lock-harness.ts";

const AUTHORITY = readFileSync(join(import.meta.dir, "fixtures/t139-twophase.prototype.sql"), "utf8");
const INCARNATION = readFileSync(join(import.meta.dir, "fixtures/t139-incarnation.prototype.sql"), "utf8");
const UPSERT = readFileSync(join(import.meta.dir, "fixtures/t139-pointer-upsert.prototype.sql"), "utf8");
const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanup.splice(0).reverse()) await c(); });

const NOW = new Date("2026-11-02T00:00:00.000Z");
const scope = { orgId: "org_1", workspaceId: "ws_1", harness: "claude", sessionId: "sess_1" };
const tenant = { orgId: scope.orgId, workspaceId: scope.workspaceId };
const SESSION = `${scope.orgId}/${scope.workspaceId}/${scope.harness}/${scope.sessionId}`;
const ARN = "arn:aws:sqs:us-east-1:000000000000:synthetic-revisions.fifo";
const sha = (b: Uint8Array) => createHash("sha256").update(b).digest("hex");
/** Stand-in (1): the pinned frame is the CANONICAL parsed manifest (parseManifest, then JSON), which is what the real reader hands the pass. */
const canonical = async (m: unknown) => new TextEncoder().encode(JSON.stringify(await parseManifest(typeof m === "string" ? m : JSON.stringify(m))));
type Path = "standard" | "fifo";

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
const reasons = (lines: Record<string, unknown>[]) => lines.filter((l) => String(l.message ?? "").includes("two-phase authority")).map((l) => `${l.message}: ${l.reason}`);

async function rig(path: Path) {
  const r = await pointerRig();
  cleanup.push(r.close);
  await r.pg.exec(INCARNATION);
  await r.pg.exec(UPSERT);
  await r.pg.exec(AUTHORITY);
  const proj = new PGlite({ extensions: { pg_trgm } });
  await proj.exec("CREATE EXTENSION pg_trgm");
  cleanup.push(() => proj.close());
  const tenants: TenantSqlRunner = (orgId, workspaceId, work) =>
    proj.transaction(async (tx) => { await tx.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]); return work(tx); });
  let projComplete = false;
  const state: SearchProjectionState = {
    async fromMs() { return 0; },
    async record(_tx, _scope, value) { projComplete = value.complete; },
    async partials() { return { sessions: projComplete ? [] : [scope.sessionId], overflow: false }; },
  };
  const adapter = composeSearchService({ registry: createSearchIndexRegistry(), state: () => state }, { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: proj }, "writer", tenants);
  await adapter.index.ensureSchema();
  const transact: SearchIndexDeps["transact"] = (work) =>
    r.pg.transaction(async (tx) => work({ query: async (t: string, p?: unknown[]) => ({ rows: (await tx.query(t, p as unknown[])).rows }) } as SqlExecutor));
  const search: SearchIndexDeps = { transact, reader: r.reader, store: r.store, adapter, prefixFor: (org) => `96bulls/${org}`, now: () => NOW };

  // The two-phase gate (the code under review calls it in the upsert transaction; this is the prototype authority's side).
  const gateLog: string[] = [];
  const twoPhase: TwoPhaseGate = {
    async gate(db, input) {
      const q = async (s: string, p: unknown[]) => (await db.query<any>(s, p)).rows;
      if (input.deleted) {
        const [{ fenced }] = await q("SELECT sessions.t139tp_lock_key($1,$2) fenced", [SESSION, input.manifestKey]);
        if (fenced) { gateLog.push("delete:fenced"); return { publish: true, verdict: "fenced" }; }
        const [top] = await q("SELECT kind, key_seq::int seq FROM sessions.t139tp_intents WHERE logical_key=$1 AND state='done' ORDER BY key_seq DESC LIMIT 1", [input.manifestKey]);
        const [{ newer }] = await q("SELECT count(*)::int newer FROM sessions.t139tp_intents WHERE logical_key=$1 AND state IN ('in_flight','unresolved') AND key_seq > $2", [input.manifestKey, top?.seq ?? 0]);
        const v = newer > 0 ? "retry_newer_pending" : !top ? "no_authority" : top.kind === "delete" ? "tombstoned" : "pointer_live";
        gateLog.push(`delete:${v}`);
        return { publish: v === "tombstoned", verdict: v, retry: v === "retry_newer_pending" };
      }
      const t = (input.manifest?.extensions?.["96bulls"] as { t139?: { intent_id?: string; key_seq?: number } } | undefined)?.t139;
      if (!t?.intent_id) { gateLog.push("put:no_intent"); return { publish: false, verdict: "no_intent" }; }
      const [i] = await q("SELECT logical_key, key_seq::int seq, expected_sha256, expected_length::int len FROM sessions.t139tp_intents WHERE intent_id=$1", [t.intent_id]);
      const bytes = await canonical(input.manifest);
      if (!i || i.logical_key !== input.manifestKey || i.seq !== t.key_seq) { gateLog.push("put:identity"); return { publish: false, verdict: "identity" }; }
      if (i.expected_sha256 === null || i.expected_sha256 !== sha(bytes) || i.len !== bytes.length) { gateLog.push("put:frame_mismatch"); return { publish: false, verdict: "frame_mismatch" }; }
      const [{ v }] = await q("SELECT sessions.t139tp_activate($1) v", [t.intent_id]);
      gateLog.push(`put:${v}`);
      return { publish: v === "activated" || v === "current", verdict: v, retry: String(v).startsWith("retry_") };
    },
  };
  const pointerDeps = (reader?: PointerDeps["reader"]): PointerDeps => {
    const base = r.pointer();
    return { ...base, ...(reader ? { reader } : {}), db: { ...base.db, pool: r.pool } as PointerDeps["db"], twoPhase };
  };
  const deps = (reader?: PointerDeps["reader"]): ConsumerDeps => ({ pointer: pointerDeps(reader), search, requeue: async (k) => { r.requeued.push(k); } });
  let n = 0;
  const wiring: RevisionWiring = {
    config: { queueUrl: "https://sqs.us-east-1.amazonaws.com/000000000000/synthetic-revisions.fifo", mode: "direct", busyRetrySeconds: 5 },
    sender: async () => ({ failed: [] }), changeVisibility: async () => {},
  };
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
  /** The parsed authorized read path: status and the marker texts returned. */
  const read = async (q: string) => {
    const res = await app.request(`/v1/events?workspace=${scope.workspaceId}&q=${encodeURIComponent(q)}&limit=50`, { headers: { authorization: "Bearer fixture" } });
    if (res.status !== 200) return { status: res.status, ids: [] as string[] };
    const body = (await res.json()) as { events: { text?: string; content?: string }[] };
    return { status: 200, ids: body.events.map((e) => String(e.text ?? e.content ?? "")) };
  };
  const etag = async (key: string) => (await r.store.head(objectKey(key)))!.version.eTag!.replace(/^"|"$/g, "");
  const snapshotReader = async (key: string, swap?: (held: any) => any): Promise<PointerDeps["reader"]> => {
    const base = r.pointer().reader;
    const held0 = await base.read(key);
    const held = swap ? swap(held0) : held0;
    return { ...base, read: async (k: string) => (k === key ? held : base.read(k)) } as PointerDeps["reader"];
  };

  // ---- the writer (stand-in 2) ----
  let manifestPuts = 0;
  const STOP = Symbol("stop");
  const q = async (s: string, p: unknown[] = []) => (await r.pg.query<any>(s, p)).rows;
  /** Allocate, then build the manifest bytes carrying (intent_id, key_seq), then pin + issue_op in one transaction. No PUT yet. */
  async function prepare(revision: number, marker: string) {
    const intentId = randomUUID(), opId = randomUUID();
    const [{ a }] = await q("SELECT sessions.t139tp_allocate($1,$2,$3,'write',1,'60 seconds'::interval) a", [intentId, SESSION, KEY]);
    const keySeq = Number(a.key_seq);
    let bytes!: Uint8Array;
    await r.writeManifest(revision, loc, marker, undefined, { t139: { intent_id: intentId, key_seq: keySeq }, beforePut: async (b) => { bytes = b; throw STOP; } })
      .catch((e) => { if (e !== STOP) throw e; });
    await r.pg.transaction(async (tx) => {
      const c = await canonical(new TextDecoder().decode(bytes));
      await tx.query("SELECT sessions.t139tp_pin($1,$2,$3)", [intentId, c.length, sha(c)]);
      await tx.query("SELECT sessions.t139tp_issue_op($1,$2,'put','30 seconds'::interval)", [opId, intentId]);
    });
    return { intentId, opId, keySeq, bytes, marker };
  }
  type Prepared = Awaited<ReturnType<typeof prepare>>;
  /** PUT to the LIVE manifest key, record the receipt, GET-verify, and run the completion CAS. */
  async function putLive(p: Prepared) {
    await r.store.put(objectKey(KEY), p.bytes, { contentType: "application/json" });
    manifestPuts += 1;
    await q("SELECT sessions.t139tp_record_receipt($1,'committed','{}'::jsonb)", [p.opId]);
  }
  async function complete(p: Prepared, got?: Uint8Array) {
    const body = got ?? new Uint8Array(await new Response(await r.store.get(objectKey(KEY))).arrayBuffer());
    const t = (JSON.parse(new TextDecoder().decode(body)) as { extensions: { "96bulls": { t139: { intent_id: string; key_seq: number } } } }).extensions["96bulls"].t139;
    const cb = await canonical(new TextDecoder().decode(body));
    const [{ c }] = await q("SELECT sessions.t139tp_complete($1,$2,1,$3,$4::jsonb) c", [p.intentId, p.keySeq, KEY,
      JSON.stringify({ length: cb.length, sha256: sha(cb), intent_id: t.intent_id, key_seq: t.key_seq })]);
    return c as string;
  }
  async function tombstoneIntent() {
    const id = randomUUID();
    const [{ a }] = await q("SELECT sessions.t139tp_allocate($1,$2,$3,'delete',1,'60 seconds'::interval) a", [id, SESSION, KEY]);
    const [{ c }] = await q("SELECT sessions.t139tp_complete($1,$2,1,$3,NULL) c", [id, Number(a.key_seq), KEY]);
    return { id, keySeq: Number(a.key_seq), result: c as string };
  }
  // ---- sinks ----
  const sinkPointer = async () => (await r.pg.query<{ revision: string; manifest_etag: string | null; deleted: boolean }>(
    "SELECT revision::text, manifest_etag, deleted_at IS NOT NULL AS deleted FROM sessions.session_index ORDER BY machine_id")).rows;
  const sinkProjection = async () => tenants(tenant.orgId, tenant.workspaceId, async (tx) =>
    (await tx.query<{ session_id: string; content: string }>("SELECT session_id, content FROM search_index.transcript_events ORDER BY content")).rows);
  const authority = async () => ({
    intents: await q("SELECT key_seq::int seq, kind, state FROM sessions.t139tp_intents WHERE logical_key=$1 ORDER BY key_seq", [KEY]),
    pointer: (await q("SELECT key_seq::int seq, deleted FROM sessions.t139tp_pointer WHERE logical_key=$1", [KEY]))[0] ?? null,
  });
  return { r, run, put, del, read, etag, snapshotReader, prepare, putLive, complete, tombstoneIntent, sinkPointer, sinkProjection, authority, gateLog,
    puts: () => manifestPuts };
}
// The logical key is the manifest key of the default location.
const KEY = manifestKey(loc);

for (const path of ["standard", "fifo"] as const) {
  describe(`T139 two-phase ${path} path: one recreation revision through the consumer and publisher, then delayed stale work`, () => {
    test("A published; A deleted; exactly ONE recreation revision B (revision 1 again) published and searchable; then a paused A pass, a late old-incarnation completion, a paused delete pass, a redelivered old delete and a redelivered PUT: none changes the sinks; B stays visible and the stale output stays absent", async () => {
      const t = await rig(path);
      // ---- A: the first incarnation, revision 1 ----
      const a = await t.prepare(1, "markerold");
      await t.putLive(a);
      expect(await t.complete(a)).toBe("done");
      const aTag = await t.etag(KEY);
      const heldA = await t.snapshotReader(KEY);   // a pass that read A, then paused (delayed stale work 1)
      const first = await t.run([t.put(KEY, aTag)]);
      expect(first.result).toEqual({ batchItemFailures: [] });
      expect(await t.read("markerold")).toEqual({ status: 200, ids: ["markerold"] });
      // An old-incarnation write is in flight when the delete happens (delayed stale work 2): prepared, never PUT live.
      const stale = await t.prepare(2, "markerstale");
      // ---- ordinary delete: tombstone intent, the S3 delete, and its event ----
      const tomb = await t.tombstoneIntent();
      expect(tomb.result).toBe("done");
      await t.r.store.delete(objectKey(KEY));
      const delA = t.del(KEY);
      expect((await t.run([delA])).result).toEqual({ batchItemFailures: [] });
      expect(await t.sinkPointer()).toEqual([{ revision: "1", manifest_etag: aTag, deleted: true }]);
      expect(await t.read("markerold")).toEqual({ status: 200, ids: [] });
      // ---- exactly ONE recreation revision: B at revision 1 ----
      const putsBefore = t.puts();
      const b = await t.prepare(1, "markernew");
      await t.putLive(b);
      const bTag = await t.etag(KEY);
      const bEvent = t.put(KEY, bTag);
      // Its event arrives BEFORE the writer's completion CAS: retryable, nothing written.
      const early = await t.run([bEvent]);
      expect(early.result.batchItemFailures).toHaveLength(1);
      expect(await t.sinkPointer()).toEqual([{ revision: "1", manifest_etag: aTag, deleted: true }]);
      expect(await t.complete(b)).toBe("done");
      // The redelivery publishes B.
      expect((await t.run([bEvent])).result).toEqual({ batchItemFailures: [] });
      expect(t.puts() - putsBefore).toBe(1);
      const published = { pointer: await t.sinkPointer(), search: await t.read("markernew"), old: await t.read("markerold") };
      expect(published).toEqual({ pointer: [{ revision: "1", manifest_etag: bTag, deleted: false }], search: { status: 200, ids: ["markernew"] }, old: { status: 200, ids: [] } });
      // ---- delayed stale work ----
      // (1) the paused pass that read A resumes with A's event: displaced, acknowledged, nothing written.
      const s1 = await t.run([t.put(KEY, aTag)], heldA);
      // (2) the old-incarnation write completes late: its CAS is refused (superseded); a pass holding its bytes is dropped.
      expect(await t.complete(stale, stale.bytes)).toBe("superseded");
      const staleReader = await t.snapshotReader(KEY, (h) => ({ ...h, manifest: JSON.parse(new TextDecoder().decode(stale.bytes)), etag: "stale-etag" }));
      const s2 = await t.run([t.put(KEY, "stale-etag")], staleReader);
      // (3) a delete pass that observed the object ABSENT (between A's delete and B's PUT) and then paused, resumed now: the
      //     authority's pointer is live (B), so it does not tombstone the recreated row.
      const absent = { ...t.r.pointer().reader, read: async (k: string) => (k === KEY ? null : t.r.pointer().reader.read(k)) } as PointerDeps["reader"];
      const s3 = await t.run([delA], absent);
      // (4) the old delete event redelivered NOW: the pointer stage re-reads the key, finds B live, and B is current.
      const s4 = await t.run([delA]);
      // (5) B's own event is redelivered: current, an idempotent write of B.
      const s5 = await t.run([bEvent]);
      for (const s of [s1, s2, s3, s4, s5]) expect(s.result).toEqual({ batchItemFailures: [] });
      expect([s1, s2, s3, s4, s5].flatMap((s) => reasons(s.lines))).toEqual([
        "pointer write refused by two-phase authority: displaced",
        "pointer write refused by two-phase authority: dropped:superseded",
        "pointer tombstone refused by two-phase authority: pointer_live",
      ]);
      // ---- persisted sink identities and search, after the stale work ----
      const projection = await t.sinkProjection();
      const after = {
        pointer: await t.sinkPointer(),
        projection: projection.map((x) => x.content).filter((c) => /marker/.test(c)),
        authority: await t.authority(),
        newSearch: await t.read("markernew"), oldSearch: await t.read("markerold"), staleSearch: await t.read("markerstale"),
      };
      expect(after).toEqual({
        pointer: [{ revision: "1", manifest_etag: bTag, deleted: false }],
        projection: [expect.stringContaining("markernew")],
        authority: {
          intents: [{ seq: 1, kind: "write", state: "done" }, { seq: 2, kind: "write", state: "superseded" }, { seq: 3, kind: "delete", state: "done" }, { seq: 4, kind: "write", state: "done" }],
          pointer: { seq: 4, deleted: false },
        },
        newSearch: { status: 200, ids: ["markernew"] }, oldSearch: { status: 200, ids: [] }, staleSearch: { status: 200, ids: [] },
      });
      expect(projection.every((x) => !/markerold|markerstale/.test(x.content))).toBe(true);
      // The gate's verdicts, in delivery order.
      expect(t.gateLog).toEqual(["put:activated", "delete:tombstoned", "put:retry_not_done", "put:activated",
        "put:displaced", "put:dropped:superseded", "delete:pointer_live", "put:current", "put:current"]);
      // Revision count: 2 manifest PUTs to the live key (A, then the ONE recreation revision B); the stale write never PUT live.
      expect(t.puts()).toBe(2);
    }, 60_000);
  });
}
