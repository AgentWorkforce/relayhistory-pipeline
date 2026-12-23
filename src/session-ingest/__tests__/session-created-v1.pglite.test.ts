/**
 * session.created.v1 producer (migration 20261223120000, ledger-sql.ts `sessionCreated`, session-created-v1.ts),
 * end to end through the self-host ingest runtime on BOTH admission paths:
 *   direct  SELFHOST_INGEST_ADMISSION=sync: POST /v1/delivery/batches commits on the request path;
 *   async   SELFHOST_INGEST_ADMISSION=async: the request writes the inbox (a staged ACK) and the consumer commits.
 * PGlite with every migration and the ingest role, a scratch fs store, an in-process fake Control (no network).
 * It runs the RFC's synthetic acceptance matrix (docs/design/session-created-v1.md) and asserts persisted rows,
 * wire bodies and the effective audience (whether an event ever reaches Control).
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";
import { SYNC_SCOPE, type IngestIdentity } from "../app.ts";
import { fenceAuthorityKey } from "../ledger-s3.ts";
import { sqlLedger, type SqlRun } from "../ledger-sql.ts";
import { LedgerUnavailableError } from "../ledger.ts";
import { selfhostAdmissionSettings } from "../selfhost-config.ts";
import type { SelfhostAdmissionConsumer } from "../selfhost-admission.ts";
import { selfhostIngestHttpServer, selfhostIngestRuntime } from "../selfhost-server.ts";
import type { AddressInfo } from "node:net";
import { AuthError } from "../../session-read-api/app.ts";
import { LIVE_START_MAX_BYTES, MAX_ATTEMPTS, SESSION_CREATED_LIVE_START_PATH, SESSION_CREATED_V1_PATH, type SessionCreatedV1Sender } from "../session-created-v1.ts";
import { deliveryAccount } from "../vendor/delivery/prepare.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";
import { migrationFiles } from "./pglite-schema.ts";

setDefaultTimeout(180_000);

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
function sql(path: string): string {
  return read(path).split("\n").map((line) => (line.startsWith("\\ir ") ? sql(join(dirname(path), line.slice(4).trim())) : line.startsWith("\\") ? "" : line)).join("\n");
}
const ORIGIN = "https://history.selfhost.test";
const CONTROL = "https://control.staging.test";
const SECRET = "staging-session-created-secret-0001";
const ENABLED = { SESSION_CREATED_V1_ENABLED: "true", SESSION_CREATED_V1_CONTROL_URL: CONTROL, SESSION_CREATED_V1_CONTROL_SECRET: SECRET };
const MIGRATION = "20261223120000_session_created_v1.sql";
/** PGlite's default single-user parameters, plus the commit witness. */
const PGLITE_PARAMS = ["--single", "-F", "-O", "-j", "-c", "search_path=public", "-c", "exit_on_error=false", "-c", "log_checkpoints=false",
  "-c", "max_worker_processes=0", "-c", "max_parallel_workers=0", "-c", "max_parallel_workers_per_gather=0", "-c", "io_method=sync",
  "-c", "max_parallel_maintenance_workers=0"];

const cleanups: (() => unknown)[] = [];
afterEach(async () => { for (const f of cleanups.splice(0).reverse()) await f(); });

/**
 * `async-serialized` adds SELFHOST_ADMISSION_SERIALIZE_SESSIONS=on (the opt-in same-session ordering of the unlanded
 * review/admission-session-serialize branch). It runs only where the option exists, detected from the settings
 * the variable produces: where it does not (this base), the variable is ignored, the path would be the async path
 * again under another name, and counting it would claim coverage nothing provides, so it is left out (pinned
 * below). Ordering is never the commit witness either way.
 */
type Path = "direct" | "async" | "async-serialized";
const SERIALIZE_SESSIONS_EXISTS = (selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "async", SELFHOST_ADMISSION_SERIALIZE_SESSIONS: "on" }) as
  Record<string, unknown> | undefined)?.serializeSessions === true;
const PATHS: readonly Path[] = SERIALIZE_SESSIONS_EXISTS ? ["direct", "async", "async-serialized"] : ["direct", "async"];

test("the matrix counts async-serialized only where SELFHOST_ADMISSION_SERIALIZE_SESSIONS exists", () => {
  const settings = selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "async", SELFHOST_ADMISSION_SERIALIZE_SESSIONS: "on" }) as Record<string, unknown> | undefined;
  expect(PATHS.includes("async-serialized")).toBe(settings?.serializeSessions === true);
  // On this base the option does not exist: the variable changes nothing, so the serialized path is not run.
  if (!SERIALIZE_SESSIONS_EXISTS) expect(settings).toEqual(selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "async" }));
});

/** What one minting call answered: how many intents it minted and, when none, why. */
interface Mint { minted: number; reason: string | null }
interface Db { db: PGlite; run: SqlRun; texts: string[]; /** Every minting call's answer, in order. */ mints: Mint[]; failNext: (match: string) => void }

/** Runs the paged cutover to completion (owner), `limit` keys per page. Answers the last page's result. */
async function cutover(db: PGlite, limit = 1000): Promise<Record<string, unknown>> {
  for (let i = 0; i < 100; i++) {
    const r = (await db.query<{ r: Record<string, unknown> }>("SELECT sessions.session_created_v1_cutover($1) AS r", [limit])).rows[0]!.r;
    if (r.complete === true) return r;
  }
  throw new Error("cutover did not complete");
}

/** Every migration (or up to and excluding ours with `beforeOurs`) and the ingest role; `run` is SET ROLE, serialized. */
async function database(opts: { witness?: boolean; cutover?: boolean; beforeOurs?: (db: PGlite) => Promise<void> } = {}): Promise<Db> {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm }, ...(opts.witness !== false ? { startParams: [...PGLITE_PARAMS, "-c", "track_commit_timestamp=on"] } : {}) } as never);
  cleanups.push(() => db.close());
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  const files = migrationFiles(root, null);
  const at = files.indexOf(MIGRATION);
  expect(at).toBeGreaterThan(0);
  for (const f of files.slice(0, at)) await db.exec(read(`supabase/migrations/${f}`));
  await db.exec(sql("supabase/bootstrap/session_ingest_role.sql"));
  if (opts.beforeOurs) await opts.beforeOurs(db);
  for (const f of files.slice(at)) await db.exec(read(`supabase/migrations/${f}`));
  if (opts.cutover !== false) await cutover(db);
  let chain: Promise<unknown> = Promise.resolve();
  const texts: string[] = [];
  const mints: Mint[] = [];
  let fail: string | undefined;
  const run: SqlRun = (text, given) => {
    texts.push(text);
    const params = given;
    const next = chain.then(async () => {
      // A crash before commit: the statement runs, then its transaction rolls back and the caller sees an error.
      if (fail && text.includes(fail)) {
        fail = undefined;
        await db.exec("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
        try { await db.query(text, params as never); } finally { await db.exec("ROLLBACK"); }
        throw Object.assign(new Error("connection lost"), { code: "08006" });
      }
      await db.exec("SET ROLE bulls96_session_ingest");
      try {
        const out = (await db.query(text, params as never)) as { rows: Record<string, unknown>[] };
        if (text.includes("ingest_commit_batch_session_created_v1")) {
          let r = out.rows[0]?.result;
          if (typeof r === "string") r = JSON.parse(r);
          const q = (r as { sessionCreated?: { minted?: number; reason?: string | null } } | undefined)?.sessionCreated;
          mints.push({ minted: q?.minted ?? -1, reason: q?.reason ?? null });
        }
        return out;
      } finally { await db.exec("RESET ROLE"); }
    });
    chain = next.catch(() => {});
    return next;
  };
  return { db, run, texts, mints, failNext: (m) => { fail = m; } };
}

interface Sent { url: string; headers: Record<string, string>; body: string; redirect: RequestRedirect | undefined }
/** A fake Control: records every request; `answer` decides each response (default 200). */
function control() {
  const sent: Sent[] = [];
  let answer: (n: number) => Response | Promise<Response> = () => new Response("{}", { status: 200 });
  const fetch = async (url: string, init: RequestInit) => {
    const headers: Record<string, string> = {};
    new Headers(init.headers).forEach((v, k) => { headers[k] = v; });
    sent.push({ url, headers, body: String(init.body), redirect: init.redirect });
    return answer(sent.length);
  };
  return { sent, fetch, answer: (f: typeof answer) => { answer = f; } };
}

interface Edge {
  path: Path;
  post: (b: unknown, who?: Partial<typeof TENANT>) => Promise<number>;
  /** Run the async consumer to completion (no-op on the direct path). */
  drain: () => Promise<void>;
  sender: () => SessionCreatedV1Sender | undefined;
  close: () => Promise<void>;
}

/**
 * `live`: before each upload the edge announces the batch's sessions through the real live start (the runtime's
 * POST /v1/delivery/live-start handler), as Desktop's live watcher does. `unannounced`: no live start, as for a
 * backlog, a re-export, a recovery or a replay; nothing it uploads can mint.
 */
type Provenance = "live" | "unannounced";

/** The self-host runtime over `d` and `store`, on `path`, with the producer configured by `env` (undefined: off). */
function edge(d: Db, store: ObjectStore, path: Path, env: NodeJS.ProcessEnv | undefined, ctl: ReturnType<typeof control>, provenance: Provenance = "unannounced"): Edge {
  let consumer: SelfhostAdmissionConsumer | undefined;
  let sender: SessionCreatedV1Sender | undefined;
  const quiet = { info: () => {}, warn: () => {}, error: () => {} };
  const admission = path === "direct" ? undefined : selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "async", SELFHOST_ADMISSION_MAX_ATTEMPTS: "5",
    ...(path === "async-serialized" ? { SELFHOST_ADMISSION_SERIALIZE_SESSIONS: "on" } : {}) })!;
  const runtime = selfhostIngestRuntime(
    { keyRoot: "96bulls", maxPerUser: 8, maxPerOrg: 32, ...(admission ? { admission } : {}) },
    { run: d.run, store, verify: async () => { throw new Error("unused"); }, ready: async () => true, close: async () => {} },
    { startConsumer: false, onConsumer: (c) => { consumer = c; }, log: quiet,
      sessionCreatedV1: { env: env ?? {}, fetch: ctl.fetch, start: false, onSender: (s) => { sender = s; }, random: () => 0.5 } },
  );
  let closed = false;
  const close = async () => { if (!closed) { closed = true; await runtime.close(); } };
  cleanups.push(close);
  const post = async (b: unknown, who: Partial<typeof TENANT> = {}) => {
    const identity: IngestIdentity = { ...TENANT, ...who, scopes: [SYNC_SCOPE] };
    const bb = b as { origin_id: string; records: { source: string; session_id: string | null }[] };
    if (provenance === "live" && runtime.liveStart) {
      const pairs = [...new Map(bb.records.filter((r) => r.session_id).map((r) => [`${r.source}\n${r.session_id}`, { source: r.source, sessionId: r.session_id! }])).values()];
      if (pairs.length) await runtime.liveStart({ orgId: identity.orgId, workspaceId: identity.workspaceId, userId: identity.userId }, { originId: bb.origin_id, sessions: pairs.map((p) => [p.source, p.sessionId] as [string, string]) });
    }
    const request = new Request(`${ORIGIN}/v1/delivery/batches`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ protocolVersion: 1, batch: b }) });
    runtime.bind(request, identity);
    const res = await runtime.app.fetch(request);
    await res.arrayBuffer();
    return res.status;
  };
  const drain = async () => { if (consumer) { await consumer.scan(); await consumer.settle(); } };
  return { path, post, drain, sender: () => sender, close };
}

async function fixture(path: Path, opts: Parameters<typeof database>[0] & { env?: NodeJS.ProcessEnv | null; provenance?: Provenance } = {}) {
  const d = await database(opts);
  const fs = scratchStore();
  cleanups.push(fs.done);
  const ctl = control();
  const e = edge(d, fs.store, path, opts.env === null ? undefined : opts.env ?? ENABLED, ctl, opts.provenance);
  const rows = async () => (await d.db.query<Record<string, unknown>>("SELECT * FROM sessions.session_created_v1_intents ORDER BY created_at, event_id")).rows;
  const seen = async () => (await d.db.query<{ id_digest: string; key_digest: string; ambiguous: boolean; provenance: string }>("SELECT * FROM sessions.session_created_v1_seen ORDER BY id_digest")).rows;
  const idDigest = async (session: string) => ((await d.db.query<{ d: string }>("SELECT sessions.session_created_v1_id_digest($1) AS d", [session])).rows[0]!.d);
  /** Upload one batch and admit it (on the async path, through the consumer). */
  const upload = async (records: Parameters<typeof record>[0][], over: Parameters<typeof batch>[1] = {}, who: Partial<typeof TENANT> = {}, via: Edge = e) => {
    const b = await batch(records.map((r) => record({ ...r, origin_id: over.origin_id ?? "origin-1" })), { ...over, account_id: await deliveryAccount({ ...TENANT, ...who }) });
    const status = await via.post(b, who);
    expect(status).toBe(200);
    await via.drain();
  };
  const pass = async (via: Edge = e) => via.sender()!.pass();
  return { ...d, store: fs.store, ctl, e, rows, seen, idDigest, upload, pass, edgeOn: (p: Path, env: NodeJS.ProcessEnv | undefined, prov?: Provenance) => edge(d, fs.store, p, env, ctl, prov ?? opts.provenance) };
}

/** The minting and outbox machinery, driven through real live starts: a test opts in to live, never by default. */
const liveFixture = (path: Path, opts: Parameters<typeof fixture>[1] = {}) => fixture(path, { provenance: "live", ...opts });

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

describe.each(PATHS)("%s admission path", (path) => {
  test("a live first upload mints one intent in the commit's transaction; the sender POSTs exactly the persisted envelope", async () => {
    const f = await liveFixture(path);
    await f.upload([{ record_id: "r1", session_id: "sess-live" }]);
    const minted = await f.rows();
    expect(minted).toHaveLength(1);
    expect(minted[0]).toMatchObject({ state: "pending", org_id: TENANT.orgId, workspace_id: TENANT.workspaceId, harness: "claude",
      canonical_session_id: "sess-live", creator_user_id: TENANT.userId, attribution: "verified", source: "live", body: null, accepted_at: null, attempts: 0 });
    // The minting transaction is the commit's: the intent and the stored revision share one xid.
    const same = await f.db.query<{ same: boolean }>(`SELECT (SELECT commit_xid FROM sessions.session_created_v1_intents)::text
      = (SELECT xmin::text FROM sessions.ingest_record_revisions WHERE session_id='sess-live')::text::numeric::text AS same`);
    expect(same.rows[0]!.same).toBe(true);
    // Nothing is sent before the sender runs.
    expect(f.ctl.sent).toHaveLength(0);
    // What the database holds while the POST is in flight: the envelope is persisted (and committed) before the send.
    let during: Record<string, unknown> | undefined;
    f.ctl.answer(async () => { [during] = await f.rows(); return new Response("{}", { status: 200 }); });
    expect(await f.pass()).toMatchObject({ claimed: 1, delivered: 1, refused: 0, witness: "on" });
    expect(f.ctl.sent).toHaveLength(1);
    const sent = f.ctl.sent[0]!;
    const row = during!;
    expect(row).toMatchObject({ state: "pending", attempts: 1 });
    expect(sent.url).toBe(CONTROL + SESSION_CREATED_V1_PATH);
    expect(sent.redirect).toBe("error");
    expect(sent.headers.authorization).toBe(`Bearer ${SECRET}`);
    expect(sent.headers["idempotency-key"]).toBe(String(row.event_id));
    expect(sent.headers["content-type"]).toBe("application/json");
    expect(sent.body).toBe(String(row.body));
    const body = JSON.parse(sent.body) as Record<string, unknown>;
    expect(Object.keys(body).sort()).toEqual(["accepted_at", "attribution", "canonical_session_id", "creator_user_id", "event_id", "harness", "org_id", "source", "type", "workspace_id"]);
    expect(body).toMatchObject({ type: "session.created.v1", org_id: TENANT.orgId, workspace_id: TENANT.workspaceId, harness: "claude",
      canonical_session_id: "sess-live", creator_user_id: TENANT.userId, attribution: "verified", source: "live" });
    expect(body.event_id).toMatch(UUID);
    expect(body.event_id).toBe(row.event_id);
    // accepted_at is the commit witness: the minting transaction's commit timestamp, RFC 3339 UTC.
    expect(body.accepted_at).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/);
    const witness = await f.db.query<{ t: string }>(`SELECT to_char(pg_xact_commit_timestamp((commit_xid::text::numeric % 4294967296)::text::xid) AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS t FROM sessions.session_created_v1_intents`);
    expect(body.accepted_at).toBe(witness.rows[0]!.t);
    // Delivered: only the digests and the settle remain; the raw ids and the envelope are cleared.
    expect((await f.rows())[0]).toMatchObject({ state: "delivered", attempts: 1, last_status: 200, body: null, org_id: null, workspace_id: null,
      harness: null, canonical_session_id: null, creator_user_id: null, event_id: row.event_id });
    // More of the same session, and a replay of the first batch: no second event.
    await f.upload([{ record_id: "r2", session_id: "sess-live" }], { batch_id: "batch-2" });
    await f.upload([{ record_id: "r1", session_id: "sess-live" }]);
    expect(await f.rows()).toHaveLength(1);
    expect(await f.pass()).toMatchObject({ claimed: 0 });
    expect(f.ctl.sent).toHaveLength(1);
  });

  test("matrix 1: concurrent origins converge on one key and one event; two harnesses for one id stay private", async () => {
    const f = await liveFixture(path);
    // Two origins of the same person upload the same session; on the async path both are queued before either commits.
    const b1 = await batch([record({ record_id: "o1", session_id: "sess-shared", origin_id: "origin-1" })], { batch_id: "b-o1", origin_id: "origin-1" });
    const b2 = await batch([record({ record_id: "o2", session_id: "sess-shared", origin_id: "origin-2" })], { batch_id: "b-o2", origin_id: "origin-2" });
    expect(await f.e.post(b1)).toBe(200);
    expect(await f.e.post(b2)).toBe(200);
    await f.e.drain();
    expect((await f.rows()).map((r) => r.canonical_session_id)).toEqual(["sess-shared"]);
    // One batch carrying one id under two harnesses: a conflicting binding, so neither key mints.
    await f.upload([{ record_id: "h1", session_id: "sess-two", source: "claude" }, { record_id: "h2", session_id: "sess-two", source: "codex" }], { batch_id: "b-h" });
    expect((await f.rows()).map((r) => r.canonical_session_id)).toEqual(["sess-shared"]);
    const two = (await f.seen()).filter((s) => s.ambiguous);
    expect(two).toHaveLength(1);
    expect(two[0]!.id_digest).toBe(await f.idDigest("sess-two"));
    await f.pass();
    expect(f.ctl.sent.map((s) => JSON.parse(s.body).canonical_session_id)).toEqual(["sess-shared"]);
  });

  test("matrix 2 and 3: a staged ACK alone, or a commit that rolls back, leaves no intent; the retry mints exactly one", async () => {
    const f = await liveFixture(path);
    const b = await batch([record({ record_id: "c1", session_id: "sess-crash" })], { batch_id: "b-crash" });
    f.failNext("ingest_commit_batch_session_created_v1");
    const status = await f.e.post(b);
    if (path !== "direct") {
      // The queued receipt is a staged ACK: nothing is minted for it, and nothing is sent.
      expect(status).toBe(200);
      expect(await f.rows()).toHaveLength(0);
      expect(await f.pass()).toMatchObject({ claimed: 0 });
      await f.e.drain();
    } else {
      expect(status).toBe(503);
    }
    // The crash rolled the commit back whole: no intent, no prior-seen fence, no stored revision.
    expect(await f.rows()).toHaveLength(0);
    expect(await f.seen()).toHaveLength(0);
    expect(f.ctl.sent).toHaveLength(0);
    // The desktop's retry of the same batch resumes the pending claim, commits once and mints once.
    expect(await f.e.post(b)).toBe(200);
    await f.e.drain();
    expect((await f.rows()).map((r) => r.canonical_session_id)).toEqual(["sess-crash"]);
    await f.pass();
    expect(f.ctl.sent).toHaveLength(1);
  });

  test("matrix 3: a lost HTTP ACK, and a crash after commit, redeliver the identical bytes under one event id", async () => {
    const f = await liveFixture(path);
    await f.upload([{ record_id: "l1", session_id: "sess-lost" }]);
    // The first POST reached Control but its answer was lost (a timeout); the second is answered.
    f.ctl.answer((n) => { if (n === 1) throw Object.assign(new Error("timed out"), { name: "TimeoutError" }); return new Response("{}", { status: 200 }); });
    expect(await f.pass()).toMatchObject({ claimed: 1, retried: 1 });
    // Due again only after the backoff: make it due now.
    await f.db.query("UPDATE sessions.session_created_v1_intents SET next_attempt_at = clock_timestamp()");
    // A restart (a new process over the same database) picks the intent up; the first process's sender is gone.
    await f.e.close();
    const again = f.edgeOn(path, ENABLED);
    expect(await again.sender()!.pass()).toMatchObject({ claimed: 1, delivered: 1 });
    expect(f.ctl.sent).toHaveLength(2);
    expect(f.ctl.sent[1]!.body).toBe(f.ctl.sent[0]!.body);
    expect(f.ctl.sent[1]!.headers["idempotency-key"]).toBe(f.ctl.sent[0]!.headers["idempotency-key"]);
    expect(await f.rows()).toHaveLength(1);
    expect((await f.rows())[0]).toMatchObject({ state: "delivered", attempts: 2 });
  });

  test("matrix 4: replay, reconstruction, legacy replay and pre-cutover history never mint a live event", async () => {
    const f = await liveFixture(path, {
      // Pre-cutover history: a session stored before this migration (its seen trigger did not exist yet).
      beforeOurs: async (db) => {
        await db.query(`INSERT INTO sessions.ingest_record_revisions (org_id, workspace_id, origin_id, record_id, revision, revision_id, digest, user_id, source, session_id)
          VALUES ($1, $2, 'origin-old', 'old-1', 1, 'old-1:r1', repeat('a', 64), $3, 'claude', 'sess-pre-cutover')`, [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
      },
    });
    // A reconstruction / legacy import writes revisions through some other writer: the seen trigger records it.
    await f.db.query(`INSERT INTO sessions.ingest_record_revisions (org_id, workspace_id, origin_id, record_id, revision, revision_id, digest, user_id, source, session_id)
      VALUES ($1, $2, 'origin-legacy', 'leg-1', 1, 'leg-1:r1', repeat('b', 64), $3, 'claude', 'sess-reconstructed')`, [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
    expect((await f.seen()).map((s) => s.provenance).sort()).toEqual(["backfill", "recorded"]);
    // The live uploads of those sessions are not new: no event.
    await f.upload([{ record_id: "p1", session_id: "sess-pre-cutover" }], { batch_id: "b-pre" });
    await f.upload([{ record_id: "q1", session_id: "sess-reconstructed" }], { batch_id: "b-rec" });
    expect(await f.rows()).toHaveLength(0);
    // No live start (a replay, a reconstruction, a legacy import, a re-export): never mints, even for a fresh
    // session; its fence (labelled unknown) is still kept, so the same session's later announced upload is not new.
    const unannounced = f.edgeOn(path, ENABLED, "unannounced");
    for (const name of ["replay", "reconstruction", "legacy_replay", "unknown"]) {
      await f.upload([{ record_id: `${name}-1`, session_id: `sess-${name}` }], { batch_id: `b-${name}` }, {}, unannounced);
      expect(f.mints.at(-1)).toEqual({ minted: 0, reason: "ineligible" });
      expect(await f.rows()).toHaveLength(0);
      await f.upload([{ record_id: `${name}-2`, session_id: `sess-${name}` }], { batch_id: `b-${name}-live` });
      expect(f.mints.at(-1)).toEqual({ minted: 0, reason: "ineligible" });
    }
    expect(await f.rows()).toHaveLength(0);
    // A caller cannot hand the minting entry a source: an extra key is refused, and the refusal rolls back everything.
    await expect(f.run("SELECT sessions.ingest_commit_batch_session_created_v1($1::jsonb)", [JSON.stringify({ tenant: TENANT, sessionCreated: { source: "live" } })])).rejects.toMatchObject({ code: "22023" });
    await f.pass();
    expect(f.ctl.sent).toHaveLength(0);
    await unannounced.close();
  });

  test("matrix 4: only a fresh live start by the same user makes a commit live", async () => {
    const f = await fixture(path, { provenance: "unannounced" });
    const start = (session: string, originId: string, who: Partial<typeof TENANT> = {}) =>
      f.run("SELECT sessions.session_created_v1_live_start($1::jsonb) AS r", [JSON.stringify({ tenant: { ...TENANT, ...who }, originId, sessions: [["claude", session]] })]);
    // A start in another workspace, another user's start, and a start older than 15 minutes: none counts.
    await start("sess-other-origin", "origin-1", { workspaceId: "ws-other" });
    await f.upload([{ record_id: "o1", session_id: "sess-other-origin" }], { batch_id: "b-oo" });
    await start("sess-other-user", "origin-1", { userId: "user-9" });
    await f.upload([{ record_id: "u1", session_id: "sess-other-user" }], { batch_id: "b-ou" });
    await start("sess-stale", "origin-1");
    await f.db.query("UPDATE sessions.session_created_v1_live_starts SET started_at = clock_timestamp() - interval '16 minutes'");
    await f.upload([{ record_id: "s1", session_id: "sess-stale" }], { batch_id: "b-st" });
    expect(f.mints.slice(-3)).toEqual([{ minted: 0, reason: "ineligible" }, { minted: 0, reason: "ineligible" }, { minted: 0, reason: "ineligible" }]);
    expect(await f.rows()).toHaveLength(0);
    // The answer never says what was recorded (the runtime role must not learn whether an id was seen).
    const starts = async () => (await f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.session_created_v1_live_starts")).rows[0]!.n;
    const before = await starts();
    expect((await start("sess-stale", "origin-1")).rows[0]!.r).toEqual({});
    // A start for a session already seen records nothing (the first start wins, and only for a never-seen key).
    expect(await starts()).toBe(before);
    // The real thing: the same user, fresh (from any of the user's origins: here another one announced it).
    expect((await start("sess-fresh", "origin-2")).rows[0]!.r).toEqual({});
    expect(await starts()).toBe(before + 1);
    expect((await start("sess-fresh", "origin-2")).rows[0]!.r).toEqual({});
    expect(await starts()).toBe(before + 1);
    await f.upload([{ record_id: "f1", session_id: "sess-fresh" }], { batch_id: "b-fresh" });
    expect(f.mints.at(-1)).toEqual({ minted: 1, reason: null });
    expect((await f.rows()).map((r) => r.canonical_session_id)).toEqual(["sess-fresh"]);
    // Its fence is labelled live; every other fence the commits claimed stays unknown.
    expect((await f.seen()).map((s) => s.provenance).sort()).toEqual(["live", "unknown", "unknown", "unknown"]);
    // The route's body never carries a tenant, and a malformed start is refused.
    await expect(f.run("SELECT sessions.session_created_v1_live_start($1::jsonb)", [JSON.stringify({ tenant: TENANT, originId: "origin-1", sessions: [] })])).rejects.toMatchObject({ code: "22023" });
    await expect(f.run("SELECT sessions.session_created_v1_live_start($1::jsonb)", [JSON.stringify({ tenant: TENANT, originId: "origin-1", sessions: [["Claude!", "x"]] })])).rejects.toMatchObject({ code: "22023" });
  });

  test("matrix 5: disable, cutover and re-enable keep prior-seen suppression; incomplete history keeps sessions private", async () => {
    // No cutover yet: history is incomplete, so nothing is minted, but every session is still fenced.
    const f = await liveFixture(path, { cutover: false, env: null });
    // Disabled: the producer is not constructed and the plain commit runs.
    await f.upload([{ record_id: "d1", session_id: "sess-disabled" }]);
    expect(f.texts.some((t) => t.includes("ingest_commit_batch_session_created_v1"))).toBe(false);
    expect(f.e.sender()).toBeUndefined();
    expect((await f.seen()).map((s) => s.provenance)).toEqual(["recorded"]);
    await f.e.close();
    // Enabled before the cutover: the minting entry runs but refuses (history incomplete); the fence is kept.
    const early = f.edgeOn(path, ENABLED);
    await f.upload([{ record_id: "e1", session_id: "sess-early" }], { batch_id: "b-early" }, {}, early);
    expect(await f.rows()).toHaveLength(0);
    expect(await f.seen()).toHaveLength(2);
    // The cutover completes history; the sessions seen while disabled or before it never mint, a new one does.
    expect(await cutover(f.db, 1)).toMatchObject({ complete: true, backfilled: 0, alreadyComplete: false });
    expect((await f.db.query<{ r: { alreadyComplete: boolean } }>("SELECT sessions.session_created_v1_cutover(1) AS r")).rows[0]!.r.alreadyComplete).toBe(true);
    await f.upload([{ record_id: "d2", session_id: "sess-disabled" }], { batch_id: "b-d2" }, {}, early);
    await f.upload([{ record_id: "e2", session_id: "sess-early" }], { batch_id: "b-e2" }, {}, early);
    expect(await f.rows()).toHaveLength(0);
    // origin-1 uploaded before the cutover: a never-seen session from it mints only with a live start recorded after
    // the cutover (the live start supersedes the old pre-cutover-origin rule); unannounced, nothing.
    const unannouncedEarly = f.edgeOn(path, ENABLED, "unannounced");
    await f.upload([{ record_id: "p1", session_id: "sess-pre-origin" }], { batch_id: "b-pre-origin" }, {}, unannouncedEarly);
    expect(await f.rows()).toHaveLength(0);
    await unannouncedEarly.close();
    // A new origin after the cutover: a new session mints.
    await f.upload([{ record_id: "n1", session_id: "sess-new" }], { batch_id: "b-new", origin_id: "origin-2" }, {}, early);
    expect((await f.rows()).map((r) => r.canonical_session_id)).toEqual(["sess-new"]);
    // Control is down for the first send: the intent stays pending (and the sender's heartbeat is recorded).
    f.ctl.answer(() => new Response("", { status: 503 }));
    expect(await early.sender()!.pass()).toMatchObject({ claimed: 1, retried: 1 });
    await f.db.query("UPDATE sessions.session_created_v1_intents SET next_attempt_at = clock_timestamp()");
    // Disabled with that intent outstanding: nothing sends it, and a disabled-era session never mints later.
    await early.close();
    const off = f.edgeOn(path, undefined);
    expect(off.sender()).toBeUndefined();
    await f.upload([{ record_id: "o1", session_id: "sess-off-era" }], { batch_id: "b-off", origin_id: "origin-2" }, {}, off);
    await off.close();
    // Re-enabled after a gap longer than the reconcile window: the outstanding intent is retired, not published.
    // The last claim an hour ago, and the outstanding intent minted before it (the guard keeps created_at fixed, so
    // the fixture steps around it to age the row).
    await f.db.exec(`ALTER TABLE sessions.session_created_v1_intents DISABLE TRIGGER session_created_v1_intent_guard;
      UPDATE sessions.session_created_v1_intents SET created_at = clock_timestamp() - interval '2 hours';
      ALTER TABLE sessions.session_created_v1_intents ENABLE TRIGGER session_created_v1_intent_guard;
      UPDATE sessions.session_created_v1_state SET sender_heartbeat_at = clock_timestamp() - interval '1 hour';`);
    f.ctl.answer(() => new Response("{}", { status: 200 }));
    const back = f.edgeOn(path, ENABLED);
    await f.upload([{ record_id: "o2", session_id: "sess-off-era" }], { batch_id: "b-off-2", origin_id: "origin-2" }, {}, back);
    expect((await f.rows()).map((r) => r.canonical_session_id)).toEqual(["sess-new"]);
    expect(await back.sender()!.pass()).toMatchObject({ claimed: 0 });
    expect(f.ctl.sent).toHaveLength(1);
    expect((await f.rows())[0]).toMatchObject({ state: "exhausted", reason: "reconcile", canonical_session_id: "sess-new" });
    // The suppression survives the re-enable: nothing of the disabled era, or before it, mints now.
    await f.upload([{ record_id: "o3", session_id: "sess-off-era" }], { batch_id: "b-off-3", origin_id: "origin-3" }, {}, back);
    await f.upload([{ record_id: "d3", session_id: "sess-disabled" }], { batch_id: "b-d3", origin_id: "origin-3" }, {}, back);
    expect(await f.rows()).toHaveLength(1);
  });

  test("matrix 5: a reset before the cutover keeps its user private; a restart within the window still sends", async () => {
    const f = await liveFixture(path, { cutover: false });
    await f.db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id, reset_at, deleted) VALUES ($1, $2, $3, 'reset-1', clock_timestamp(), 0)", [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
    await cutover(f.db);
    await f.upload([{ record_id: "z1", session_id: "sess-after-reset" }], { batch_id: "b-z1", origin_id: "origin-7" });
    expect(await f.rows()).toHaveLength(0);
    // Another user, no reset: mints; a restart within the reconcile window still sends it.
    await f.upload([{ record_id: "z2", session_id: "sess-other" }], { batch_id: "b-z2", origin_id: "origin-8" }, { userId: "user-3" });
    expect(await f.rows()).toHaveLength(1);
    f.ctl.answer(() => new Response("", { status: 503 }));
    await f.pass();
    await f.db.query("UPDATE sessions.session_created_v1_intents SET next_attempt_at = clock_timestamp()");
    await f.e.close();
    f.ctl.answer(() => new Response("{}", { status: 200 }));
    const again = f.edgeOn(path, ENABLED);
    expect(await again.sender()!.pass()).toMatchObject({ claimed: 1, delivered: 1 });
  });

  test("matrix 5: missing commit evidence (no witness) keeps the intent unsent and its envelope unwritten", async () => {
    const f = await liveFixture(path, { witness: false });
    await f.upload([{ record_id: "w1", session_id: "sess-no-witness" }]);
    expect(await f.rows()).toHaveLength(1);
    expect(await f.pass()).toMatchObject({ witness: "unavailable", claimed: 0 });
    expect(f.ctl.sent).toHaveLength(0);
    expect((await f.rows())[0]).toMatchObject({ state: "pending", body: null, accepted_at: null, attempts: 0 });
  });

  test("erasure wins without a witness: a pending intent's ids, prior envelope and stale lease are cleared, nothing is sent", async () => {
    const f = await liveFixture(path, { witness: false });
    await f.upload([{ record_id: "nw1", session_id: "sess-erased-no-witness" }]);
    // As if a sender had leased and built it while the witness was on: a persisted envelope and a lease still held.
    const stale = crypto.randomUUID();
    await f.db.query(`UPDATE sessions.session_created_v1_intents SET accepted_at = clock_timestamp(), body = '{"prior":"envelope"}',
      lease_token = $1, lease_until = clock_timestamp() + interval '10 minutes', attempts = 1`, [stale]);
    const [{ event_id }] = await f.rows() as [{ event_id: string }];
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-erased-no-witness')", [TENANT.orgId, TENANT.workspaceId]);
    // A continuous heartbeat: claim after claim, the witness never returns, and the erasure still wins.
    expect(await f.pass()).toMatchObject({ witness: "unavailable", claimed: 0 });
    expect(await f.pass()).toMatchObject({ witness: "unavailable", claimed: 0 });
    expect((await f.rows())[0]).toMatchObject({ state: "suppressed", reason: "erased", body: null, accepted_at: null, org_id: null, workspace_id: null,
      harness: null, canonical_session_id: null, creator_user_id: null, origin_id: null, lease_token: null, lease_until: null });
    // The sender still holding the old lease settles nothing, whatever it reports.
    for (const outcome of ["delivered", "quarantined", "exhausted"]) {
      const settled = await f.run("SELECT sessions.session_created_v1_settle($1::jsonb) AS r", [JSON.stringify({ eventId: event_id, leaseToken: stale, outcome, status: 200, code: null, retryAfterSeconds: null, refund: false })]);
      expect(settled.rows[0]!.r).toEqual({ settled: false, reason: "suppressed" });
    }
    expect((await f.rows())[0]).toMatchObject({ state: "suppressed", reason: "erased", body: null, org_id: null });
    expect(f.ctl.sent).toHaveLength(0);
  });

  test("a stale settle is not a delivery: erased mid-send, Control answers 2xx, the settle is refused and nothing counts", async () => {
    const f = await liveFixture(path);
    await f.upload([{ record_id: "ss1", session_id: "sess-stale-settle" }]);
    // While the POST is in flight the session is erased and another claim sweeps it: the sender's lease is gone.
    f.ctl.answer(async () => {
      await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-stale-settle')", [TENANT.orgId, TENANT.workspaceId]);
      await f.run("SELECT sessions.session_created_v1_claim($1::jsonb)", [JSON.stringify({ limit: 10, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 })]);
      return new Response("{}", { status: 200 });
    });
    expect(await f.pass()).toEqual({ claimed: 1, delivered: 0, retried: 0, quarantined: 0, tombstoned: 0, exhausted: 0, refused: 1, witness: "on" });
    expect(f.ctl.sent).toHaveLength(1);
    // As SQL left it: suppressed by the sweep, not delivered; nothing to send again.
    expect((await f.rows())[0]).toMatchObject({ state: "suppressed", reason: "erased", body: null, org_id: null, canonical_session_id: null, last_status: null });
    expect(await f.pass()).toMatchObject({ claimed: 0, delivered: 0, refused: 0 });
    expect(f.ctl.sent).toHaveLength(1);
  });

  test("erasure wins before the intent is due again: a retried envelope and a stale lease are cleared at the next claim", async () => {
    const f = await liveFixture(path);
    await f.upload([{ record_id: "nd1", session_id: "sess-erased-backoff" }]);
    f.ctl.answer(() => new Response("{}", { status: 503 }));
    expect(await f.pass()).toMatchObject({ claimed: 1, retried: 1 });
    const [retried] = await f.rows() as [Record<string, unknown>];
    expect(retried).toMatchObject({ state: "pending", attempts: 1 });
    expect(retried.body).toBeTruthy();
    expect(new Date(String(retried.next_attempt_at)).getTime()).toBeGreaterThan(Date.now());
    const stale = crypto.randomUUID();
    await f.db.query("UPDATE sessions.session_created_v1_intents SET lease_token = $1, lease_until = clock_timestamp() + interval '10 minutes'", [stale]);
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-erased-backoff')", [TENANT.orgId, TENANT.workspaceId]);
    // Not due and leased, so the send loop would not look at it yet: the sweep suppresses it anyway.
    expect(await f.pass()).toMatchObject({ witness: "on", claimed: 0 });
    expect((await f.rows())[0]).toMatchObject({ state: "suppressed", reason: "erased", body: null, accepted_at: null, org_id: null,
      canonical_session_id: null, creator_user_id: null, origin_id: null, lease_token: null });
    const settled = await f.run("SELECT sessions.session_created_v1_settle($1::jsonb) AS r", [JSON.stringify({ eventId: retried.event_id, leaseToken: stale, outcome: "delivered", status: 200, code: null, retryAfterSeconds: null, refund: false })]);
    expect(settled.rows[0]!.r).toEqual({ settled: false, reason: "suppressed" });
    expect(f.ctl.sent).toHaveLength(1); // only the first, refused, attempt
  });

  test("matrix 6: erasure racing delivery wins; reuse never shares; an ambiguous creator or a conflicting tenant stays private", async () => {
    const f = await liveFixture(path);
    // Erased after minting, before the send: suppressed, every raw id cleared, nothing sent.
    await f.upload([{ record_id: "x1", session_id: "sess-erased" }]);
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-erased')", [TENANT.orgId, TENANT.workspaceId]);
    // Deselected by its creator after minting.
    await f.upload([{ record_id: "y1", session_id: "sess-deselected" }], { batch_id: "b-y" });
    await f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, 'origin-9', 'claude', 'sess-deselected')", [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
    expect(await f.rows()).toHaveLength(2);
    await f.pass();
    expect(f.ctl.sent).toHaveLength(0);
    for (const row of await f.rows()) {
      expect(row).toMatchObject({ state: "suppressed", body: null, org_id: null, workspace_id: null, harness: null, canonical_session_id: null, creator_user_id: null });
      expect(row.reason).toBe("erased");
    }
    // Reuse of a deselected id once it is re-enabled: its fence outlives the deselection, so it never mints again.
    await f.db.query("DELETE FROM sessions.upload_deletions");
    await f.upload([{ record_id: "y2", session_id: "sess-deselected" }], { batch_id: "b-y2", origin_id: "origin-3" });
    expect((await f.rows()).filter((r) => r.state === "pending")).toHaveLength(0);
    // A reset of the creator's uploads after minting: the reset deleted the revisions, so the intent never goes out.
    await f.upload([{ record_id: "r1", session_id: "sess-reset" }], { batch_id: "b-r1", origin_id: "origin-6" });
    expect((await f.rows()).filter((r) => r.state === "pending")).toHaveLength(1);
    await f.db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id, reset_at, deleted) VALUES ($1, $2, $3, 'reset-after', clock_timestamp(), 1)", [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
    await f.pass();
    expect(f.ctl.sent).toHaveLength(0);
    expect((await f.rows()).find((r) => r.reason === "erased" && r.state === "suppressed" && r.attempts === 0)).toBeDefined();
    expect((await f.rows()).filter((r) => r.state === "pending")).toHaveLength(0);
    await f.db.query("DELETE FROM sessions.upload_resets");
    const settled = (await f.rows()).length;
    // A shared origin: another person's pending intent from it is suppressed, and this person's new session there never mints.
    await f.upload([{ record_id: "u2", session_id: "sess-other-user" }], { batch_id: "b-u2", origin_id: "origin-shared" }, { userId: "user-2" });
    expect((await f.rows()).filter((r) => r.state === "pending").map((r) => r.creator_user_id)).toEqual(["user-2"]);
    await f.upload([{ record_id: "u1", session_id: "sess-sole" }], { batch_id: "b-u1", origin_id: "origin-shared" });
    expect(await f.rows()).toHaveLength(settled + 1);
    expect((await f.rows()).find((r) => r.reason === "shared_origin")).toMatchObject({ state: "suppressed", creator_user_id: null });
    // Contested after minting, before the first send: another person's claim of the session (their commit still in
    // flight when this one minted) keeps it private, and so does a new alias binding.
    await f.upload([{ record_id: "k1", session_id: "sess-contested" }], { batch_id: "b-k1", origin_id: "origin-13" });
    // The race: that claim's own trigger ran while this commit's seen row was still invisible to it, so it marked
    // nothing (modelled by inserting with the trigger off). Only the claim's recheck before the first send sees it.
    await f.db.exec("ALTER TABLE sessions.ingest_session_ownership DISABLE TRIGGER session_created_v1_claim_insert");
    await f.db.query("INSERT INTO sessions.ingest_session_ownership (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, 'user-5', 'origin-14', 'claude', 'sess-contested')", [TENANT.orgId, TENANT.workspaceId]);
    await f.db.exec("ALTER TABLE sessions.ingest_session_ownership ENABLE TRIGGER session_created_v1_claim_insert");
    await f.pass();
    expect(f.ctl.sent).toHaveLength(0);
    expect((await f.rows()).find((r) => r.reason === "contested")).toMatchObject({ state: "suppressed", origin_id: null });
    // An ambiguous creator: a second person uploads an id another person's pending intent names. Both stay private.
    await f.upload([{ record_id: "c1", session_id: "sess-two-creators" }], { batch_id: "b-c1", origin_id: "origin-10" });
    const first = (await f.rows()).find((r) => r.canonical_session_id === "sess-two-creators");
    expect(first?.state).toBe("pending");
    await f.upload([{ record_id: "c2", session_id: "sess-two-creators" }], { batch_id: "b-c2", origin_id: "origin-11" }, { userId: "user-4" });
    expect((await f.rows()).find((r) => r.event_id === first!.event_id)).toMatchObject({ state: "suppressed", reason: "ambiguous" });
    // A conflicting tenant: another workspace uploads an id already minted here (and not yet sent). Both stay private.
    await f.upload([{ record_id: "t1", session_id: "sess-tenant" }], { batch_id: "b-t1", origin_id: "origin-4" });
    const tenantRow = (await f.rows()).find((r) => r.canonical_session_id === "sess-tenant");
    expect(tenantRow?.state).toBe("pending");
    await f.upload([{ record_id: "t2", session_id: "sess-tenant" }], { batch_id: "b-t2", origin_id: "origin-5" }, { workspaceId: "ws-b" });
    const after = await f.rows();
    expect(after.find((r) => r.event_id === tenantRow!.event_id)).toMatchObject({ state: "suppressed", reason: "ambiguous", canonical_session_id: null });
    expect(after.filter((r) => r.state === "pending")).toHaveLength(0);
    await f.pass();
    expect(f.ctl.sent).toHaveLength(0);
    // An erase after Control quarantined the event: the retained intent keeps only its digests.
    await f.upload([{ record_id: "q1", session_id: "sess-quarantined" }], { batch_id: "b-q1", origin_id: "origin-12" });
    f.ctl.answer(() => new Response("{}", { status: 422 }));
    await f.pass();
    const q = (await f.rows()).find((r) => r.canonical_session_id === "sess-quarantined");
    expect(q).toMatchObject({ state: "quarantined", reason: "malformed" });
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-quarantined')", [TENANT.orgId, TENANT.workspaceId]);
    await f.pass();
    expect((await f.rows()).find((r) => r.event_id === q!.event_id)).toMatchObject({ state: "quarantined", body: null, org_id: null,
      canonical_session_id: null, creator_user_id: null, last_code: "erased" });
  });
});

describe("Control's answers", () => {
  const cases: [string, () => Response, Record<string, unknown>][] = [
    ["409 key_claimed", () => Response.json({ error: "key_claimed" }, { status: 409 }), { state: "quarantined", reason: "key_claimed", last_status: 409 }],
    ["409 event_mismatch", () => Response.json({ error: { code: "event_mismatch" } }, { status: 409 }), { state: "quarantined", reason: "event_mismatch" }],
    ["409 tombstoned", () => Response.json({ code: "tombstoned" }, { status: 409 }), { state: "tombstoned", reason: "tombstoned" }],
    ["409 other", () => new Response("nope", { status: 409 }), { state: "quarantined", reason: "conflict" }],
    ["422 malformed", () => new Response("{}", { status: 422 }), { state: "quarantined", reason: "malformed", last_status: 422 }],
    ["202 duplicate", () => new Response(null, { status: 202 }), { state: "delivered", last_status: 202 }],
    ["503", () => new Response("", { status: 503 }), { state: "pending", last_code: "unavailable", last_status: 503 }],
    ["429 Retry-After", () => new Response("", { status: 429, headers: { "retry-after": "120" } }), { state: "pending", last_code: "throttled" }],
    ["401", () => new Response("", { status: 401 }), { state: "pending", last_code: "http_401", attempts: 0 }],
    ["404", () => new Response("", { status: 404 }), { state: "pending", last_code: "http_404", attempts: 0 }],
  ];
  for (const [name, answer, expected] of cases)
    test(`${name}`, async () => {
      const f = await liveFixture("direct");
      await f.upload([{ record_id: "a1", session_id: "sess-answer" }]);
      f.ctl.answer(answer);
      await f.pass();
      const [row] = await f.rows();
      expect(row).toMatchObject(expected);
      if (row!.state === "quarantined" || row!.state === "tombstoned") {
        // Never retried: nothing is due again.
        expect(await f.pass()).toMatchObject({ claimed: 0 });
        // A quarantined intent keeps its exact bytes for reconciliation; a tombstoned one keeps only its digests.
        if (row!.state === "quarantined") expect(String(row!.body)).toBe(f.ctl.sent[0]!.body);
        else expect(row).toMatchObject({ body: null, canonical_session_id: null, creator_user_id: null });
      }
      if (name === "429 Retry-After") {
        const due = await f.db.query<{ s: number }>("SELECT extract(epoch FROM next_attempt_at - updated_at)::int AS s FROM sessions.session_created_v1_intents");
        expect(due.rows[0]!.s).toBeGreaterThanOrEqual(119);
      }
      expect(f.ctl.sent).toHaveLength(1);
    });

  test(`retries are bounded: after ${MAX_ATTEMPTS} attempts the intent is exhausted and retained`, async () => {
    const f = await liveFixture("direct");
    await f.upload([{ record_id: "b1", session_id: "sess-bounded" }]);
    f.ctl.answer(() => new Response("", { status: 500 }));
    await f.pass();
    // The attempts in between, as if they had all failed.
    await f.db.query("UPDATE sessions.session_created_v1_intents SET attempts = $1, next_attempt_at = clock_timestamp()", [MAX_ATTEMPTS - 1]);
    await f.pass();
    expect(f.ctl.sent).toHaveLength(2);
    expect(new Set(f.ctl.sent.map((s) => s.body)).size).toBe(1);
    const [row] = await f.rows();
    expect(row).toMatchObject({ state: "exhausted", attempts: MAX_ATTEMPTS, reason: "unavailable" });
    expect(row!.body).toBe(f.ctl.sent[0]!.body);
    expect(await f.pass()).toMatchObject({ claimed: 0 });
  });

  test("a refused credential pauses the pass: the rest are put back unsent, every attempt refunded", async () => {
    const f = await liveFixture("direct");
    for (const n of [1, 2, 3]) await f.upload([{ record_id: `p${n}`, session_id: `sess-paused-${n}` }], { batch_id: `b-p${n}`, origin_id: `origin-p${n}` });
    f.ctl.answer(() => new Response("", { status: 403 }));
    expect(await f.pass()).toMatchObject({ claimed: 3, retried: 3 });
    expect(f.ctl.sent).toHaveLength(1);
    for (const row of await f.rows()) expect(row).toMatchObject({ state: "pending", attempts: 0, last_code: "http_403", lease_token: null });
    // The pause is sender-wide: even an intent due right now is not sent with the refused credential.
    await f.db.query("UPDATE sessions.session_created_v1_intents SET next_attempt_at = clock_timestamp()");
    expect(await f.pass()).toMatchObject({ claimed: 0 });
    expect(f.ctl.sent).toHaveLength(1);
  });

  test("the envelope and identity are immutable once written; a settled intent stays settled", async () => {
    const f = await liveFixture("direct");
    await f.upload([{ record_id: "i1", session_id: "sess-immutable" }]);
    f.ctl.answer(() => new Response("{}", { status: 422 }));
    await f.pass();
    for (const set of ["body = body || ' '", "event_id = gen_random_uuid()", "accepted_at = accepted_at + interval '1 second'", "canonical_session_id = 'other'",
      "state = 'pending'", "state = 'suppressed'", "origin_digest = repeat('0', 64)"])
      await expect(f.db.query(`UPDATE sessions.session_created_v1_intents SET ${set}`)).rejects.toMatchObject({ code: "55000" });
  });
});

/**
 * Without a live start (a backlog, a re-export, a recovery, a replay, or a client that never calls the route) nothing
 * mints, on every path, whatever the client's batch claims: the source is derived in SQL from the server-recorded live
 * start alone. Each case proves it reached the minting entry and what it answered, so an empty intents table means
 * "not live" (or "prior seen"), not "never committed". The fences those commits claim are labelled unknown and keep
 * the sessions private when the same sessions are announced later.
 */
describe.each(PATHS)("%s admission path, no live start: no live intent", (path) => {
  type F = Awaited<ReturnType<typeof fixture>>;
  /** Runs `step`, asserting it reached the minting entry at least once, minted nothing, and answered only `reasons`. */
  async function commits(f: F, reasons: string[], step: () => Promise<unknown>) {
    const before = f.mints.length;
    await step();
    const got = f.mints.slice(before);
    expect(got.length).toBeGreaterThan(0);
    expect(got.every((m) => m.minted === 0)).toBe(true);
    expect([...new Set(got.map((m) => m.reason))].sort()).toEqual([...reasons].sort());
  }
  /** Nothing minted, nothing sent, and no fence labelled live. */
  async function noLive(f: F) {
    expect(await f.rows()).toHaveLength(0);
    expect(f.mints.every((m) => m.minted === 0)).toBe(true);
    expect((await f.seen()).filter((s) => s.provenance === "live")).toHaveLength(0);
    expect(await f.pass()).toMatchObject({ claimed: 0, delivered: 0 });
    expect(f.ctl.sent).toHaveLength(0);
  }

  test("a fresh first upload, even one whose client-controlled fields say live, is source unknown: fenced, never minted", async () => {
    const f = await fixture(path, { provenance: "unannounced" });
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "f1", session_id: "sess-fresh" }]));
    // Nothing the client sends is provenance: job, instance, destination and payload all claiming live change nothing.
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "f2", session_id: "sess-claims-live", payload: { text: "hi", ts_ms: Date.now(), source: "live", live: true } }],
      { batch_id: "b-claims", job_id: "live-sync", instance_id: "live", destination_id: "live" }));
    await noLive(f);
    expect((await f.seen()).map((s) => s.provenance)).toEqual(["unknown", "unknown"]);
  });

  test("replay: the same batch again, a re-sent history at old revisions and a later revision never mint", async () => {
    const f = await fixture(path, { provenance: "unannounced" });
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "r1", session_id: "sess-replay" }, { record_id: "r2", session_id: "sess-replay" }]));
    // The identical batch, and an old Desktop re-sending history: answered from the ledger (replay), never committed again.
    const before = f.mints.length;
    await f.upload([{ record_id: "r1", session_id: "sess-replay" }, { record_id: "r2", session_id: "sess-replay" }]);
    await f.upload([{ record_id: "r1", session_id: "sess-replay" }], { batch_id: "b-resend" });
    expect(f.mints.slice(before).every((m) => m.minted === 0)).toBe(true);
    // A later revision of the same session is committed, and is prior seen.
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "r1", session_id: "sess-replay", revision: 2 }], { batch_id: "b-rev2" }));
    await noLive(f);
  });

  test("backfill, reconstruction and legacy replay never mint, whatever writer or source they come through", async () => {
    const f = await fixture(path, { provenance: "unannounced" });
    // A bulk backfill of never-seen sessions with old timestamps, as one history export.
    await commits(f, ["ineligible"], () => f.upload(Array.from({ length: 5 }, (_, i) => ({ record_id: `bf-${i}`, session_id: `sess-backfill-${i}`, payload: { text: "old", ts_ms: 1_600_000_000_000 + i } })),
      { batch_id: "b-backfill", job_id: "backfill" }));
    // Reconstruction / legacy writers outside the request path: the seen trigger fences them (recorded).
    await f.db.query(`INSERT INTO sessions.ingest_record_revisions (org_id, workspace_id, origin_id, record_id, revision, revision_id, digest, user_id, source, session_id)
      VALUES ($1, $2, 'origin-legacy', 'leg-1', 1, 'leg-1:r1', repeat('b', 64), $3, 'claude', 'sess-legacy')`, [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "leg-2", session_id: "sess-legacy" }], { batch_id: "b-legacy" }));
    await noLive(f);
    expect((await f.seen()).map((s) => s.provenance).sort()).toEqual(["recorded", "unknown", "unknown", "unknown", "unknown", "unknown"]);
  });

  test("a new origin's backlog: a second machine's never-seen history mints nothing, and stays private once a live route exists", async () => {
    const f = await fixture(path, { provenance: "unannounced" });
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "a1", session_id: "sess-machine-a" }]));
    // A new machine joins and exports its whole history: sessions the server has never seen, all at once.
    await commits(f, ["ineligible"], () => f.upload(Array.from({ length: 4 }, (_, i) => ({ record_id: `nb-${i}`, session_id: `sess-new-origin-${i}`, payload: { text: "backlog", ts_ms: 1_700_000_000_000 + i } })),
      { batch_id: "b-new-origin", origin_id: "origin-new" }));
    await noLive(f);
    // Their fences hold: the same sessions later announced are prior-seen (the live start records nothing), so they
    // still never mint.
    const live = f.edgeOn(path, ENABLED, "live");
    for (let i = 0; i < 4; i++)
      await commits(f, ["ineligible"], () => f.upload([{ record_id: `nb-${i}-live`, session_id: `sess-new-origin-${i}` }], { batch_id: `b-nb-live-${i}`, origin_id: "origin-new" }, {}, live));
    expect(await f.rows()).toHaveLength(0);
    await live.close();
  });

  test("re-upload after erase: a deselected-then-re-enabled session is prior seen; an erased one never reaches the commit", async () => {
    const f = await fixture(path, { provenance: "unannounced" });
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "d1", session_id: "sess-deselected" }]));
    await f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, 'origin-1', 'claude', 'sess-deselected')", [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
    await f.db.query("DELETE FROM sessions.upload_deletions");
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "d2", session_id: "sess-deselected" }], { batch_id: "b-d2", origin_id: "origin-2" }));
    // Erased: the first upload committed and claimed the fence; the re-upload is dropped before the commit (the
    // erasure fence filters it), so it never reaches the minting entry at all.
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "e1", session_id: "sess-erased" }], { batch_id: "b-e1" }));
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-erased')", [TENANT.orgId, TENANT.workspaceId]);
    const erasedId = await f.idDigest("sess-erased");
    expect((await f.seen()).filter((s) => s.id_digest === erasedId)).toHaveLength(1);
    const before = f.mints.length;
    await f.e.post(await batch([record({ record_id: "e2", session_id: "sess-erased", origin_id: "origin-3" })], { batch_id: "b-e2", origin_id: "origin-3", account_id: await deliveryAccount(TENANT) }));
    await f.e.drain();
    expect(f.mints.length).toBe(before);
    await noLive(f);
    // Announced later: the re-enabled id reaches the commit and is stopped by its prior-seen fence; the erased one
    // is still dropped before the commit.
    const live = f.edgeOn(path, ENABLED, "live");
    await commits(f, ["ineligible"], () => f.upload([{ record_id: "d3", session_id: "sess-deselected" }], { batch_id: "b-d3", origin_id: "origin-4" }, {}, live));
    const mid = f.mints.length;
    await live.post(await batch([record({ record_id: "e3", session_id: "sess-erased", origin_id: "origin-4" })], { batch_id: "b-e3", origin_id: "origin-4", account_id: await deliveryAccount(TENANT) }));
    await live.drain();
    expect(f.mints.length).toBe(mid);
    expect(await f.rows()).toHaveLength(0);
    await live.close();
  });
});

describe("settle's answer", () => {
  test("accepted only under the held lease; otherwise refused with its reason: lease_lost, settled, suppressed, missing", async () => {
    const f = await liveFixture("direct");
    await f.upload([{ record_id: "sa1", session_id: "sess-settle-answer" }]);
    const claim = async () => ((await f.run("SELECT sessions.session_created_v1_claim($1::jsonb) AS r",
      [JSON.stringify({ limit: 10, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 })])).rows[0]!.r as { intents: { eventId: string; leaseToken: string }[] }).intents;
    const settle = async (eventId: string, leaseToken: string, outcome: string) => (await f.run("SELECT sessions.session_created_v1_settle($1::jsonb) AS r",
      [JSON.stringify({ eventId, leaseToken, outcome, status: outcome === "retry" ? 503 : 200, code: null, retryAfterSeconds: outcome === "retry" ? 30 : null, refund: false })])).rows[0]!.r;
    const due = () => f.db.query("UPDATE sessions.session_created_v1_intents SET next_attempt_at = clock_timestamp()");
    const [first] = await claim();
    const id = first!.eventId;
    expect(await settle(id, crypto.randomUUID(), "delivered")).toEqual({ settled: false, reason: "lease_lost" }); // another lease
    expect(await settle(id, first!.leaseToken, "retry")).toEqual({ settled: true });
    expect(await settle(id, first!.leaseToken, "delivered")).toEqual({ settled: false, reason: "lease_lost" }); // released by the retry
    expect((await f.rows())[0]).toMatchObject({ state: "pending", lease_token: null });
    await due();
    const [second] = await claim();
    expect(second!.eventId).toBe(id);
    expect(await settle(id, second!.leaseToken, "delivered")).toEqual({ settled: true });
    expect(await settle(id, second!.leaseToken, "delivered")).toEqual({ settled: false, reason: "settled" });
    expect(await settle(id, second!.leaseToken, "quarantined")).toEqual({ settled: false, reason: "settled" });
    expect((await f.rows())[0]).toMatchObject({ state: "delivered", body: null, org_id: null });
    // A suppressed one (erased while leased), and an id that never existed.
    await f.upload([{ record_id: "sa2", session_id: "sess-settle-answer-2" }], { batch_id: "b-sa2" });
    const [third] = await claim();
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-settle-answer-2')", [TENANT.orgId, TENANT.workspaceId]);
    await claim();
    expect(await settle(third!.eventId, third!.leaseToken, "delivered")).toEqual({ settled: false, reason: "suppressed" });
    expect(await settle(crypto.randomUUID(), crypto.randomUUID(), "delivered")).toEqual({ settled: false, reason: "missing" });
  });
});

describe("the claim's erase sweep", () => {
  test("is bounded per claim and round robin: exactly 4 x limit intents per claim, every one within a round, witness or not", async () => {
    const f = await liveFixture("direct", { witness: false });
    const N = 30;
    await f.upload(Array.from({ length: N }, (_, i) => ({ record_id: `sw-${i}`, session_id: `sess-sweep-${i}` })), { batch_id: "b-sweep" });
    expect(await f.rows()).toHaveLength(N);
    const fence = (session: string) => f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', $3)", [TENANT.orgId, TENANT.workspaceId, session]);
    // The erase triggers clear an intent in the eraser's own transaction; this test exercises the sweep, the second line
    // of defence (an erase row written while the triggers were off), so the fences land with the trigger disabled.
    await f.db.exec("ALTER TABLE sessions.session_erasure_fences DISABLE TRIGGER session_created_v1_erase_fence_insert");
    for (let i = 0; i < N; i++) await fence(`sess-sweep-${i}`);
    await f.db.exec("ALTER TABLE sessions.session_erasure_fences ENABLE TRIGGER session_created_v1_erase_fence_insert");
    const claim = async () => (await f.run("SELECT sessions.session_created_v1_claim($1::jsonb) AS r",
      [JSON.stringify({ limit: 1, leaseSeconds: 600, maxAgeSeconds: 604800, reconcileGapSeconds: 900 })])).rows[0]!.r;
    const suppressed = async () => (await f.rows()).filter((r) => r.state === "suppressed").length;
    const cursor = async () => (await f.db.query<{ c: string | null }>("SELECT erase_cursor::text AS c FROM sessions.session_created_v1_state")).rows[0]!.c;
    // Every intent erased, limit 1: exactly 4 examined (and cleared) per claim, until the short last page.
    for (let k = 1; k <= Math.ceil(N / 4); k++) {
      expect(await claim()).toMatchObject({ witness: "unavailable", intents: [] });
      expect(await suppressed()).toBe(Math.min(4 * k, N));
      expect(await cursor()).toBe(4 * k < N ? (await f.db.query<{ c: string }>(
        "SELECT event_id::text AS c FROM sessions.session_created_v1_intents ORDER BY event_id OFFSET $1 LIMIT 1", [4 * k - 1])).rows[0]!.c : null);
    }
    for (const r of await f.rows()) expect(r).toMatchObject({ state: "suppressed", reason: "erased", org_id: null, canonical_session_id: null, body: null });
    // The cursor wrapped: intents minted and erased after the sweep passed start over from the beginning.
    await f.upload(Array.from({ length: 5 }, (_, i) => ({ record_id: `sw2-${i}`, session_id: `sess-sweep2-${i}` })), { batch_id: "b-sweep2" });
    await f.db.exec("ALTER TABLE sessions.session_erasure_fences DISABLE TRIGGER session_created_v1_erase_fence_insert");
    for (let i = 0; i < 5; i++) await fence(`sess-sweep2-${i}`);
    await f.db.exec("ALTER TABLE sessions.session_erasure_fences ENABLE TRIGGER session_created_v1_erase_fence_insert");
    await claim();
    expect(await suppressed()).toBe(N + 4);
    await claim();
    expect(await suppressed()).toBe(N + 5);
    expect(await cursor()).toBe(null);
    expect(f.ctl.sent).toHaveLength(0);
  });
});

describe("fenced off", () => {
  test("off by default: the plain commit runs, no producer is built, and nothing is minted", async () => {
    const f = await fixture("direct", { env: null });
    await f.upload([{ record_id: "f1", session_id: "sess-default-off" }]);
    expect(f.texts.some((t) => t.includes("ingest_commit_batch_session_created_v1") || t.includes("session_created_v1_claim"))).toBe(false);
    expect(f.texts.some((t) => t.includes("sessions.ingest_commit_batch($1"))).toBe(true);
    expect(f.e.sender()).toBeUndefined();
    expect(await f.rows()).toHaveLength(0);
  });

  test("only canonical acceptance mints: a buffered (staged ACK) ledger refuses the option", () => {
    expect(() => sqlLedger(async () => ({ rows: [] }), { acceptanceMode: "buffered", expectedGeneration: "a".repeat(64), sessionCreated: {} }))
      .toThrow(LedgerUnavailableError);
  });

});

/** INGEST_LEDGER=s3 over the same database (for the outbox) and a scratch store holding the ledger. */
async function s3Fixture(opts: { witness?: boolean; prepareFails?: boolean; prepareFaultOnce?: "before" | "after" } = {}) {
  const d = await database({ ...(opts.witness === false ? { witness: false } : {}) });
  const fs = scratchStore();
  cleanups.push(fs.done);
  await fs.store.put(objectKey(fenceAuthorityKey("96bulls")), new TextEncoder().encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: Date.now() })), { contentType: "application/json" });
  const ctl = control();
  let sender: SessionCreatedV1Sender | undefined;
  let fault = opts.prepareFaultOnce;
  const lost = () => Object.assign(new Error("connection lost"), { code: "08006" });
  const run: SqlRun = (text, params) => {
    if (!text.includes("session_created_v1_prepare")) return d.run(text, params);
    if (opts.prepareFails) return Promise.reject(lost());
    // Once: the prepare fails before it runs (rolled back), or it commits and its answer is lost.
    if (fault === "before") { fault = undefined; return Promise.reject(lost()); }
    if (fault === "after") { fault = undefined; return d.run(text, params).then(() => { throw lost(); }); }
    return d.run(text, params);
  };
  const runtime = selfhostIngestRuntime({ keyRoot: "96bulls", maxPerUser: 8, maxPerOrg: 32, ledger: "s3" },
    { run, store: fs.store, verify: async () => { throw new Error("unused"); }, ready: async () => true, close: async () => {} },
    { log: { info: () => {}, warn: () => {}, error: () => {} } as never,
      sessionCreatedV1: { env: ENABLED, fetch: ctl.fetch, start: false, onSender: (s) => { sender = s; }, random: () => 0.5 } });
  cleanups.push(() => runtime.close());
  const post = async (records: Parameters<typeof record>[0][], over: Parameters<typeof batch>[1] = {}, announce = true, who: Partial<typeof TENANT> = {}) => {
    const tenant = { ...TENANT, ...who };
    const b = await batch(records.map((r) => record({ ...r, origin_id: over.origin_id ?? "origin-1" })), { account_id: await deliveryAccount(tenant), ...over });
    if (announce) await runtime.liveStart!(tenant, { originId: b.origin_id, sessions: [...new Set(b.records.map((r) => r.session_id!))].map((id) => ["claude", id] as [string, string]) });
    const request = new Request(`${ORIGIN}/v1/delivery/batches`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ protocolVersion: 1, batch: b }) });
    runtime.bind(request, { ...tenant, scopes: [SYNC_SCOPE] });
    const res = await runtime.app.fetch(request);
    await res.arrayBuffer();
    return res.status;
  };
  const rows = async () => (await d.db.query<Record<string, unknown>>("SELECT * FROM sessions.session_created_v1_intents ORDER BY created_at, event_id")).rows;
  return { ...d, store: fs.store, ctl, post, rows, sender: () => sender!, runtime };
}

describe("the S3 ledger: the batch record's CAS is the transaction boundary", () => {
  test("a live first upload prepares one intent before the CAS; the sender witnesses the committed record's LastModified and sends it once", async () => {
    const f = await s3Fixture();
    expect(await f.post([{ record_id: "s1", session_id: "sess-s3" }])).toBe(200);
    const [prepared] = await f.rows();
    expect(prepared).toMatchObject({ state: "prepared", witness_kind: "s3", commit_xid: null, accepted_at: null, body: null, canonical_session_id: "sess-s3", creator_user_id: TENANT.userId, source: "live", attribution: "verified" });
    expect(prepared!.s3_tokens).toHaveLength(1);
    // The batch record it names is committed, under that very attempt's token.
    const got = await f.store.getObject(objectKey(String(prepared!.s3_batch_ref)));
    const doc = JSON.parse(new TextDecoder().decode(new Uint8Array(await new Response(got.body as never).arrayBuffer()))) as { state: string; claimToken: string };
    expect(doc).toMatchObject({ state: "committed", claimToken: (prepared!.s3_tokens as string[])[0] });
    expect(await f.sender().pass()).toMatchObject({ claimed: 1, delivered: 1 });
    expect(f.ctl.sent).toHaveLength(1);
    const body = JSON.parse(f.ctl.sent[0]!.body) as Record<string, unknown>;
    expect(body).toMatchObject({ type: "session.created.v1", canonical_session_id: "sess-s3", creator_user_id: TENANT.userId, source: "live", attribution: "verified" });
    // accepted_at is the store's own time for the committed version (to the microsecond format), never the app clock.
    const lm = got.meta.lastModified.toISOString().replace(/Z$/, "000Z");
    expect(body.accepted_at).toBe(lm);
    expect((await f.rows())[0]).toMatchObject({ state: "delivered", s3_batch_ref: null, s3_tokens: null, org_id: null });
    // The same session again, and an unannounced new one: nothing more is prepared.
    expect(await f.post([{ record_id: "s2", session_id: "sess-s3" }], { batch_id: "b-2" })).toBe(200);
    expect(await f.post([{ record_id: "u1", session_id: "sess-s3-unannounced" }], { batch_id: "b-3" }, false)).toBe(200);
    expect(await f.rows()).toHaveLength(1);
    expect(await f.sender().pass()).toMatchObject({ claimed: 0 });
  });

  test("an intent whose batch never committed under its tokens is voided, never sent: superseded, missing; a pending record waits", async () => {
    const f = await s3Fixture();
    expect(await f.post([{ record_id: "s1", session_id: "sess-real" }])).toBe(200);
    const real = String((await f.rows())[0]!.s3_batch_ref);
    const prepare = async (session: string, batchRef: string, claimToken: string) => {
      await f.runtime.liveStart!(TENANT, { originId: "origin-5", sessions: [["claude", session]] });
      return (await f.run("SELECT sessions.session_created_v1_prepare($1::jsonb) AS r", [JSON.stringify({ tenant: TENANT, originId: "origin-5", batchRef, claimToken, sessions: [["claude", session]], stored: [["claude", session]] })])).rows[0]!.r;
    };
    expect(await prepare("sess-superseded", real, crypto.randomUUID())).toEqual({ prepared: 1, reason: null });
    expect(await prepare("sess-missing", "96bulls/nowhere/b.json", crypto.randomUUID())).toEqual({ prepared: 1, reason: null });
    // A record still pending under the intent's token: its CAS may yet land, so it waits.
    const pendingKey = real.replace(/\.json$/, "-pending.json");
    const got = await f.store.getObject(objectKey(real));
    const doc = JSON.parse(new TextDecoder().decode(new Uint8Array(await new Response(got.body as never).arrayBuffer()))) as Record<string, unknown>;
    const waitToken = crypto.randomUUID();
    await f.store.put(objectKey(pendingKey), new TextEncoder().encode(JSON.stringify({ ...doc, state: "pending", claimToken: waitToken })), { contentType: "application/json" });
    expect(await prepare("sess-waiting", pendingKey, waitToken)).toEqual({ prepared: 1, reason: null });
    expect(await f.sender().pass()).toMatchObject({ claimed: 1, delivered: 1 });
    const by = async (session: string) => (await f.db.query<Record<string, unknown>>("SELECT state, reason, org_id FROM sessions.session_created_v1_intents WHERE id_digest = sessions.session_created_v1_id_digest($1)", [session])).rows[0];
    expect(await by("sess-superseded")).toEqual({ state: "suppressed", reason: "superseded", org_id: null });
    expect(await by("sess-missing")).toEqual({ state: "suppressed", reason: "missing", org_id: null });
    expect(await by("sess-waiting")).toMatchObject({ state: "prepared" });
    expect(f.ctl.sent).toHaveLength(1);
    // A resumed attempt of the same batch adds its token to the intent it prepared before.
    const again = (await f.run("SELECT sessions.session_created_v1_prepare($1::jsonb) AS r", [JSON.stringify({ tenant: TENANT, originId: "origin-5", batchRef: pendingKey, claimToken: "resumed-token", sessions: [["claude", "sess-waiting"]], stored: [["claude", "sess-waiting"]] })])).rows[0]!.r;
    expect(again).toEqual({ prepared: 0, reason: "ineligible" });
    expect((await f.db.query<{ t: string[] }>("SELECT s3_tokens AS t FROM sessions.session_created_v1_intents WHERE state = 'prepared'")).rows[0]!.t).toEqual([waitToken, "resumed-token"]);
    // The witness cannot be rewritten by a caller: an accepted_at far outside the prepare time is refused (suppressed).
    const [w] = (await f.db.query<{ e: string }>("SELECT event_id::text AS e FROM sessions.session_created_v1_intents WHERE state = 'prepared'")).rows;
    expect((await f.run("SELECT sessions.session_created_v1_s3_resolve($1::jsonb) AS r", [JSON.stringify({ eventId: w!.e, outcome: "committed", claimToken: waitToken, acceptedAt: "2001-01-01T00:00:00Z", reason: null })])).rows[0]!.r)
      .toEqual({ resolved: true, state: "suppressed" });
  });

  test("no batch commits without its prepare: a failed prepare fails the commit (a retry) and leaves the record pending", async () => {
    const f = await s3Fixture({ prepareFails: true });
    expect(await f.post([{ record_id: "s1", session_id: "sess-unprepared" }])).toBe(503);
    expect(await f.rows()).toHaveLength(0);
  });

  test("without track_commit_timestamp an S3 intent is still sent: its witness is the batch record, not the transaction", async () => {
    const f = await s3Fixture({ witness: false });
    expect(await f.post([{ record_id: "s1", session_id: "sess-s3-nowitness" }])).toBe(200);
    expect(await f.sender().pass()).toMatchObject({ claimed: 1, delivered: 1, witness: "unavailable" });
  });

  test("a retry after a failed or lost prepare still prepares (the fast replay path too) and is witnessed and sent once", async () => {
    for (const fault of ["before", "after"] as const) {
      const f = await s3Fixture({ prepareFaultOnce: fault });
      expect(await f.post([{ record_id: "s1", session_id: `sess-retry-${fault}` }])).toBe(503);
      // The retry: the records are already merged, so the claim takes the fast path, which must prepare too.
      expect(await f.post([{ record_id: "s1", session_id: `sess-retry-${fault}` }])).toBe(200);
      const [r] = await f.rows();
      expect(r).toMatchObject({ state: "prepared", canonical_session_id: `sess-retry-${fault}` });
      expect(await f.sender().pass()).toMatchObject({ claimed: 1, delivered: 1 });
      expect(f.ctl.sent).toHaveLength(1);
      // Every batch now committed carries a real token, never a tokenless fast commit.
      const got = await f.store.getObject(objectKey(String(r!.s3_batch_ref ?? "")));
      const doc = JSON.parse(new TextDecoder().decode(new Uint8Array(await new Response(got.body as never).arrayBuffer()))) as { state: string; claimToken: string | null };
      expect(doc.state).toBe("committed");
      expect(doc.claimToken).not.toBeNull();
    }
  });

  test("a session id already indexed in ANOTHER tenant never mints on the S3 ledger (Relaygate keys access by the id alone)", async () => {
    const f = await s3Fixture();
    // org-z committed this id while the producer was off: no seen fence, only its read-side index row.
    await f.db.query(`INSERT INTO sessions.session_index (org_id, workspace_id, harness, session_id, machine_id, user_id, created_at, last_activity_at,
      storage_provider, bucket, manifest_key, trace_id) VALUES ('org-z', 'ws-z', 'claude', 'sess-cross', 'm', 'u', now(), now(), 's3', 'b', 'k', gen_random_uuid())`);
    expect(await f.post([{ record_id: "x1", session_id: "sess-cross" }])).toBe(200);
    expect(await f.rows()).toHaveLength(0);
    expect((await f.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.session_created_v1_live_starts")).rows[0]!.n).toBe(0);
    expect(await f.sender().pass()).toMatchObject({ claimed: 0 });
  });

  test("another user on the minting origin: neither creator is proven on the S3 ledger", async () => {
    const f = await s3Fixture();
    expect(await f.post([{ record_id: "o1", session_id: "sess-origin-a" }])).toBe(200);
    expect((await f.rows())[0]).toMatchObject({ state: "prepared" });
    // A second person uploads from the same machine: the first person's intent is suppressed, and nothing mints.
    expect(await f.post([{ record_id: "o2", session_id: "sess-origin-b" }], { batch_id: "b-other" }, true, { userId: "user-2" })).toBe(200);
    expect((await f.rows()).map((r) => [r.state, r.reason])).toEqual([["suppressed", "shared_origin"]]);
    expect(await f.sender().pass()).toMatchObject({ claimed: 0 });
    expect(f.ctl.sent).toHaveLength(0);
  });

  test("no refusal tells the runtime role a seen id from an unseen one: every refused answer it can provoke is the same", async () => {
    const f = await s3Fixture();
    // A seen id: another user uploaded it (unannounced) from another machine.
    expect(await f.post([{ record_id: "s1", session_id: "sess-probe-seen" }], { origin_id: "origin-other" }, false, { userId: "user-c" })).toBe(200);
    const tenant = (userId: string) => ({ ...TENANT, userId });
    const prepare = async (userId: string, session: string) => (await f.run("SELECT sessions.session_created_v1_prepare($1::jsonb) AS r", [JSON.stringify({ tenant: tenant(userId),
      originId: "origin-probe", batchRef: `probe/${userId}/${session}`, claimToken: crypto.randomUUID(), sessions: [["claude", session]], stored: [["claude", session]] })])).rows[0]!.r;
    const start = async (userId: string, session: string) => (await f.run("SELECT sessions.session_created_v1_live_start($1::jsonb) AS r", [JSON.stringify({ tenant: tenant(userId),
      originId: "origin-probe", sessions: [["claude", session]] })])).rows[0]!.r;
    // The reviewer's probe: a second user on the probe origin, then a live start and a prepare for each id.
    await prepare("user-b", "sess-probe-filler");
    const answers: unknown[] = [];
    for (const session of ["sess-probe-seen", "sess-probe-unseen"]) {
      answers.push(await start("user-a", session));
      answers.push(await prepare("user-a", session));
    }
    expect(answers).toEqual([{}, { prepared: 0, reason: "ineligible" }, {}, { prepared: 0, reason: "ineligible" }]);
  });

  test("an erasure clears the prepared intent in the eraser's own transaction, before any witness", async () => {
    const f = await s3Fixture();
    expect(await f.post([{ record_id: "s1", session_id: "sess-s3-erased" }])).toBe(200);
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-s3-erased')", [TENANT.orgId, TENANT.workspaceId]);
    expect((await f.rows())[0]).toMatchObject({ state: "suppressed", reason: "erased", s3_batch_ref: null, s3_tokens: null, org_id: null });
    expect(await f.sender().pass()).toMatchObject({ claimed: 0 });
    expect(f.ctl.sent).toHaveLength(0);
  });
});

describe("erase flows touch the intents", () => {
  test("each erasure clears matching intents in its own transaction, with no sender running", async () => {
    const f = await liveFixture("direct");
    const sessions = ["sess-fence", "sess-deselect", "sess-user", "sess-reset", "sess-other-user"];
    for (const [i, s] of sessions.entries())
      await f.upload([{ record_id: `x${i}`, session_id: s }], { batch_id: `b-${s}`, origin_id: `origin-${i}` }, s === "sess-user" || s === "sess-reset" ? { userId: s === "sess-user" ? "user-erased" : "user-reset" } : {});
    expect(await f.rows()).toHaveLength(5);
    const state = async (s: string) => (await f.db.query<{ state: string; org_id: string | null }>("SELECT state, org_id FROM sessions.session_created_v1_intents WHERE id_digest = sessions.session_created_v1_id_digest($1)", [s])).rows[0];
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-fence')", [TENANT.orgId, TENANT.workspaceId]);
    expect(await state("sess-fence")).toEqual({ state: "suppressed", org_id: null });
    await f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, 'origin-1', 'claude', 'sess-deselect')", [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
    expect(await state("sess-deselect")).toEqual({ state: "suppressed", org_id: null });
    await f.db.query("INSERT INTO sessions.operator_user_erasures (request_id, org_id, workspace_id, user_id, state, origins) VALUES ('ue-1', $1, $2, 'user-erased', 'purging', '{}')", [TENANT.orgId, TENANT.workspaceId]);
    expect(await state("sess-user")).toEqual({ state: "suppressed", org_id: null });
    await f.db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id, reset_at, deleted) VALUES ($1, $2, 'user-reset', 'rs-1', clock_timestamp(), 0)", [TENANT.orgId, TENANT.workspaceId]);
    expect(await state("sess-reset")).toEqual({ state: "suppressed", org_id: null });
    // Nobody else's intent moved.
    expect(await state("sess-other-user")).toMatchObject({ state: "pending" });
    // A retained (quarantined) intent keeps its state and loses its ids.
    f.ctl.answer(() => new Response(JSON.stringify({ error: "key_claimed" }), { status: 409 }));
    expect(await f.pass()).toMatchObject({ quarantined: 1 });
    await f.db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-other-user')", [TENANT.orgId, TENANT.workspaceId]);
    expect(await state("sess-other-user")).toEqual({ state: "quarantined", org_id: null });
  });
});

describe("the keyed tombstone", () => {
  test("digests are HMAC under an owner-only key: no runtime role can read the key or digest a guessed id", async () => {
    const d = await database();
    const plain = (await d.db.query<{ h: string }>("SELECT encode(sha256(convert_to('session.created.v1:id' || chr(10) || 'guess', 'UTF8')), 'hex') AS h")).rows[0]!.h;
    const keyed = (await d.db.query<{ h: string }>("SELECT sessions.session_created_v1_id_digest('guess') AS h")).rows[0]!.h;
    expect(keyed).toMatch(/^[0-9a-f]{64}$/);
    expect(keyed).not.toBe(plain);
    await expect(d.run("SELECT sessions.session_created_v1_id_digest('guess')", [])).rejects.toMatchObject({ code: "42501" });
    await expect(d.run("SELECT * FROM sessions.session_created_v1_key", [])).rejects.toMatchObject({ code: "42501" });
    await expect(d.run("SELECT * FROM sessions.session_created_v1_seen", [])).rejects.toMatchObject({ code: "42501" });
    // A second database draws its own key.
    const other = await database();
    expect((await other.db.query<{ h: string }>("SELECT sessions.session_created_v1_id_digest('guess') AS h")).rows[0]!.h).not.toBe(keyed);
  });
});

describe("the paged cutover", () => {
  test("pages through every source in key order; history completes only after the last page, and never again", async () => {
    const d = await database({ cutover: false, beforeOurs: async (db) => {
      for (let i = 0; i < 3; i++)
        await db.query(`INSERT INTO sessions.ingest_record_revisions (org_id, workspace_id, origin_id, record_id, revision, revision_id, digest, user_id, source, session_id)
          VALUES ($1, $2, 'origin-old', $3, 1, $3 || ':r1', repeat('a', 64), $4, 'claude', $5)`, [TENANT.orgId, TENANT.workspaceId, `old-${i}`, TENANT.userId, `sess-old-${i}`]);
      await db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1, $2, $3, 'origin-old', 'claude', 'sess-deselected-old')", [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
      await db.query("INSERT INTO sessions.session_erasure_fences (org_id, workspace_id, source, session_id) VALUES ($1, $2, 'claude', 'sess-erased-old')", [TENANT.orgId, TENANT.workspaceId]);
    } });
    const page = async () => (await d.db.query<{ r: Record<string, unknown> }>("SELECT sessions.session_created_v1_cutover(2) AS r")).rows[0]!.r;
    const first = await page();
    expect(first).toMatchObject({ complete: false, phase: 1, page: 2, backfilled: 2 });
    const pages: Record<string, unknown>[] = [first];
    while (pages.at(-1)!.complete !== true) pages.push(await page());
    expect(pages.at(-1)).toMatchObject({ complete: true, phase: 7, backfilled: 5 });
    expect((await d.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.session_created_v1_seen WHERE provenance = 'backfill'")).rows[0]!.n).toBe(5);
    expect((await page())).toMatchObject({ complete: true, alreadyComplete: true });
    await expect(d.db.query("SELECT sessions.session_created_v1_cutover(0)")).rejects.toMatchObject({ code: "22023" });
    // Owner only: the runtime role cannot run it.
    await expect(d.run("SELECT sessions.session_created_v1_cutover(10)", [])).rejects.toMatchObject({ code: "42501" });
  });
});

describe("POST /v1/delivery/live-start over HTTP", () => {
  async function serve(env: NodeJS.ProcessEnv | undefined, d?: Db) {
    const db = d ?? await database();
    const fs = scratchStore();
    cleanups.push(fs.done);
    const runtime = selfhostIngestRuntime({ keyRoot: "96bulls", maxPerUser: 8, maxPerOrg: 32 },
      { run: db.run, store: fs.store, ready: async () => true, close: async () => {},
        verify: async (authorization) => {
          if (authorization === "Bearer sync-token") return { ...TENANT, scopes: [SYNC_SCOPE] };
          if (authorization === "Bearer read-token") return { ...TENANT, scopes: ["rth:read"] };
          throw new AuthError(401, "invalid_token", "invalid or expired token");
        } },
      { log: { info: () => {}, warn: () => {}, error: () => {} } as never, sessionCreatedV1: { env: env ?? {}, start: false, fetch: control().fetch } });
    cleanups.push(() => runtime.close());
    const server = selfhostIngestHttpServer(runtime);
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    cleanups.push(() => new Promise<void>((r) => { server.closeAllConnections?.(); server.close(() => r()); }));
    const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}${SESSION_CREATED_LIVE_START_PATH}`;
    const post = (body: string, token = "sync-token") => fetch(url, { method: "POST", headers: { "content-type": "application/json", authorization: `Bearer ${token}` }, body });
    return { db, url, post };
  }
  const BODY = JSON.stringify({ originId: "origin-1", sessions: [{ source: "claude", sessionId: "sess-http" }] });

  test("202 with no body whatever it recorded; the tenant is the verified identity's; malformed, oversized or unauthorized is refused", async () => {
    const h = await serve(ENABLED);
    const first = await h.post(BODY);
    expect([first.status, await first.text()]).toEqual([202, ""]);
    // Recorded under the verified identity (the body names no tenant).
    expect((await h.db.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.session_created_v1_live_starts WHERE creator_digest = sessions.session_created_v1_user_digest($1, $2, $3)", [TENANT.orgId, TENANT.workspaceId, TENANT.userId])).rows[0]!.n).toBe(1);
    // The same answer for an id already announced: nothing tells a caller what was recorded.
    const again = await h.post(BODY);
    expect([again.status, await again.text()]).toEqual([202, ""]);
    for (const bad of ["{", "{}", JSON.stringify({ originId: "origin-1", sessions: [] }), JSON.stringify({ originId: "o", sessions: [{ source: "claude", sessionId: "s" }], tenant: { orgId: "other" } })])
      expect((await h.post(bad)).status).toBe(400);
    expect((await h.post(JSON.stringify({ originId: "o", sessions: [{ source: "claude", sessionId: "x".repeat(LIVE_START_MAX_BYTES) }] }))).status).toBe(400);
    expect((await h.post(BODY, "read-token")).status).toBe(403);
    expect((await fetch(h.url, { method: "POST", body: BODY })).status).toBe(401);
    expect((await fetch(h.url)).status).toBe(405);
  });

  test("off: the route is not served (501) and records nothing", async () => {
    const h = await serve(undefined);
    expect((await h.post(BODY)).status).toBe(501);
    expect((await h.db.db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.session_created_v1_live_starts")).rows[0]!.n).toBe(0);
  });
});
