/**
 * The share routes on actual PostgreSQL: the share function's answers, the real erase functions, and deletions that
 * commit on another connection while a share read is open (PGlite has one connection).
 * Opt-in: runs only when SESSION_INGEST_TEST_PG_URL names a local disposable server whose role can create a database.
 * It creates and drops its own database; no deployed database is involved. Synthetic ids only.
 *
 * What is shown about order. A page is refused when the deletion COMMITTED before the read's last check, however early
 * it began. A deletion still open at that check is not recorded yet: the page is served, the read never waits for it,
 * and the next request is refused once it commits. That is the promise in docs/session-read-api-design.md.
 * The S3 ledger's fence keeps the same order: what counts is whether its first write was finished.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pg from "pg";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { sessionEraseWorker, sqlEraseLedger, sqlSessionWriteGuard } from "../../session-erase/runtime.ts";
import { batch, record } from "../../session-ingest/__tests__/support.ts";
import { s3Ledger, s3LedgerKeys } from "../../session-ingest/ledger-s3.ts";
import type { SqlRun } from "../../session-ingest/ledger-sql.ts";
import { deliveryAccount, prepareDelivery } from "../../session-ingest/vendor/delivery/prepare.ts";
import { writeBatchObjects } from "../../session-ingest/writer.ts";
import { buildLockerStore } from "../../shared/locker.ts";
import { canonicalManifestIdentity } from "../../shared/manifest-identity.ts";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";
import { poolTenantRunner, type TenantRunner } from "../liveness.ts";
import { serviceCanonicalDeps } from "../service-canonical.ts";
import { sqlSessionShareCheck, type ShareCheckBasis } from "../session-share-check.ts";
import { parseVerifiedWorkspaces, sessionShareTranscript } from "../session-share-transcript.ts";

const url = process.env.SESSION_INGEST_TEST_PG_URL;
const root = join(import.meta.dir, "../../..");
const sql = (path: string) => readFileSync(join(root, path), "utf8").split("\n").filter((l) => !l.startsWith("\\")).join("\n");
const ORG = "org-a", WS = "ws-a", SOURCE = "claude", OWNER = "user-owner", OTHER = "user-other";
const T = { orgId: ORG, workspaceId: WS, userId: OWNER };
const STORE = { bucket: "bucket", keyRoot: "96bulls", storeRef: "a".repeat(64) };
const GATE = "locktype='advisory' AND classid=961996 AND objid=50000";
const BASES = ["ledger", "objects"] as const;
const gone = { eligible: false, reason: "not_found" };

describe.skipIf(!url)("share routes on actual PostgreSQL", () => {
  let admin: pg.Client, db: pg.Pool, readers: pg.Pool, name = "";
  const cleanups: Array<() => void> = [];

  beforeAll(async () => {
    const configured = new URL(url!);
    if (!new Set(["127.0.0.1", "localhost", "::1", "[::1]"]).has(configured.hostname)) throw new Error("the share proof refuses a non-local database host");
    admin = new pg.Client({ connectionString: url });
    await admin.connect();
    name = `share_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!);
    target.pathname = `/${name}`;
    // No statement may run longer than 20 s: a hang fails, never stalls.
    db = new pg.Pool({ connectionString: target.href, max: 8, options: "-c statement_timeout=20000" });
    // As the service: the read role, 2 s a statement. A read that waited for a deletion would fail here.
    readers = new pg.Pool({ connectionString: target.href, max: 4, options: "-c statement_timeout=2000" });
    const setup = new pg.Client({ connectionString: target.href });
    await setup.connect();
    try {
      await setup.query(sql("supabase/tests/supabase_shim.sql"));
      await setup.query("CREATE EXTENSION IF NOT EXISTS pg_trgm; CREATE EXTENSION IF NOT EXISTS btree_gin");
      for (const f of SESSION_BOOTSTRAP_FILES) await setup.query(sql(f));
      for (const f of readdirSync(join(root, "supabase/migrations")).filter((x) => x.endsWith(".sql")).sort()) await setup.query(sql(`supabase/migrations/${f}`));
      await setup.query(sql("supabase/bootstrap/session_read_api_role.sql"));
    } finally { await setup.end(); }
  }, 600_000);

  afterAll(async () => {
    cleanups.forEach((f) => f());
    await Promise.all([db?.end(), readers?.end()]);
    if (admin && name) await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
    await admin?.end();
  }, 60_000);

  /** Every read runs as the read role on its own connection. */
  const run: TenantRunner = (o, w, work) => poolTenantRunner({
    async connect() {
      const c = await readers.connect();
      await c.query("SET ROLE bulls96_read_api");
      return { query: (t: string, p?: unknown[]) => c.query(t, p) as Promise<{ rows: unknown[] }>, release: () => { void c.query("RESET ROLE").then(() => c.release(), () => c.release(true)); } };
    },
  })(o, w, work);
  const verdict = (basis: ShareCheckBasis, sessionId: string, over: Partial<typeof T & { source: string }> = {}) => sqlSessionShareCheck(run, basis)({ ...T, source: SOURCE, sessionId, ...over });
  const both = async (sessionId: string, over: Partial<typeof T & { source: string }> = {}) => [await verdict("ledger", sessionId, over), await verdict("objects", sessionId, over)];

  /** A transaction left open until the test ends it. */
  async function open(role?: "bulls96_session_ingest") {
    const c = await db.connect();
    await c.query(`BEGIN${role ? `; SET LOCAL ROLE ${role}` : ""}`);
    let ended = false;
    const end = async (how: "COMMIT" | "ROLLBACK") => { if (ended) return; ended = true; try { await c.query(how); } finally { c.release(); } };
    return { query: c.query.bind(c) as pg.PoolClient["query"], commit: () => end("COMMIT"), rollback: () => end("ROLLBACK") };
  }
  /** Seeds past foreign keys and guards, on one connection. */
  async function raw(text: string, params: unknown[] = []) {
    const c = await open();
    try { await c.query("SET LOCAL session_replication_role = replica"); await c.query(text, params); await c.commit(); } finally { await c.rollback(); }
  }
  const pointer = (session: string, o: { user?: string; ws?: string; org?: string; source?: string; machine?: string; canonical?: string; deleted?: boolean } = {}) => db.query(
    `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id,canonical_session_id,deleted_at)
     VALUES($1,$2,$3,$4,$5,$6,now(),now(),'s3','bucket',$7,decode(repeat('ab',32),'hex'),'jsonl','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',$8,CASE WHEN $9 THEN now() END)`,
    [o.org ?? ORG, o.ws ?? WS, o.source ?? SOURCE, session, o.machine ?? "m-1", o.user ?? OWNER,
      `96bulls/${o.org ?? ORG}/v1/ws=${o.ws ?? WS}/m=${o.machine ?? "m-1"}/h=${o.source ?? SOURCE}/d=2026/11/11/s=${session}/manifest.json`, o.canonical ?? null, o.deleted ?? false]);
  const ownership = (session: string, user = OWNER) => raw("INSERT INTO sessions.ingest_session_ownership(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,$3,'origin-1',$4,$5)", [ORG, WS, user, SOURCE, session]);

  type Query = pg.PoolClient["query"];
  /** The real functions, each on the connection it is given. Both session erases run as the ingest role, as their routes do. */
  const deletions: Record<string, { role?: "bulls96_session_ingest"; run: (q: Query, session: string, user: string) => Promise<void> }> = {
    "owner erase": { role: "bulls96_session_ingest", async run(q, session, user) {
      const { rows } = await q("SELECT sessions.ingest_owner_erase_begin($1,$2,$3,$4,$5,$6,$7,$8,$9) r", [ORG, WS, SOURCE, session, user, `req-${session}`, STORE.bucket, STORE.keyRoot, STORE.storeRef]);
      expect(rows[0].r).toMatchObject({ authorized: true, receipt: { uploadsFenced: true } });
    } },
    "operator erase": { role: "bulls96_session_ingest", async run(q, session) {
      const { rows } = await q("SELECT sessions.ingest_operator_runtime_begin($1,$2,$3,$4,$5,'user','operator',$6,$7,$8) r", [ORG, WS, SOURCE, session, `req-${session}`, STORE.bucket, STORE.keyRoot, STORE.storeRef]);
      expect(rows[0].r).toMatchObject({ uploadsFenced: true });
    } },
    deselection: { async run(q, session, user) {
      await q("SELECT sessions.ingest_apply_selection($1,$2,$3,'origin-1',jsonb_build_array(jsonb_build_array($4::text,$5::text)),false)", [ORG, WS, user, SOURCE, session]);
    } },
    reset: { async run(q, session, user) { await q("SELECT sessions.ingest_apply_reset($1,$2,$3,$4)", [ORG, WS, user, `reset-${session}`]); } },
  };
  const ingest: SqlRun = async (text, params) => {
    const c = await open("bulls96_session_ingest");
    try { const r = await c.query(text, params as unknown[]); await c.commit(); return { rows: r.rows } as never; } finally { await c.rollback(); }
  };
  const ledger = () => sqlEraseLedger(ingest, STORE);
  const target = (sessionId: string) => ({ orgId: ORG, workspaceId: WS, source: SOURCE, sessionId });
  /** The worker's own passes, until this session's erase is complete. The stored bytes are left in place on purpose: the refusal must not need them gone. */
  async function finishErase(sessionId: string) {
    const worker = sessionEraseWorker({ ledger: ledger(), identity: STORE, searchLock: (_w, work) => work(), search: { erase: async () => {} } as never,
      bytes: { stagesAbsent: async () => true, erase: async () => ({ transcriptObjects: 0, pointerObjects: 0, verified: true }) } as never });
    const status = async () => (await ledger().receipt(target(sessionId)))?.status;
    // Another test's erase may be waiting in the same queue.
    for (let i = 0; i < 50 && await status() !== "completed"; i++) expect(await worker.scan()).toBe(true);
    expect(await status()).toBe("completed");
  }

  /** One session of `user`, stored by the real writer and indexed, with the transcript read over it. `hold` pauses the next read between its first check and its last. */
  async function shared(sessionId: string, basis: ShareCheckBasis, user = OWNER) {
    const tenant = { ...T, userId: user };
    const dir = mkdtempSync(join(tmpdir(), "share-pg-"));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const env = { RELAYHISTORY_SELFHOST_READ_API: "true", LOCKER_PROVIDER: "fs", LOCKER_BUCKET: STORE.bucket, LOCKER_FS_ROOT: dir, PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: STORE.keyRoot };
    const { store, provider, bucket } = buildLockerStore(env);
    const delivery = async (n: number) => prepareDelivery(tenant, await batch([record({ record_id: `r${n}`, session_id: sessionId, source: SOURCE, payload: { text: `line ${n}`, role: "user", ts_ms: 1_761_955_200_000 + n } })], { batch_id: `b${n}`, account_id: await deliveryAccount(tenant) }));
    const upload = async (n: number) => {
      const p = await delivery(n);
      const { manifests: [m] } = await writeBatchObjects({ store, keyRoot: STORE.keyRoot, sleep: async () => {} }, { ...tenant, originId: "origin-1", batchDigest: p.batchDigest, records: p.records });
      const { session, raw: body } = m!.manifest, id = canonicalManifestIdentity(m!.manifest);
      // Past the triggers: after an erase they would refuse this row, and the share must refuse it without their help.
      await raw("DELETE FROM sessions.session_index WHERE manifest_key=$1", [m!.key]);
      await raw(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,
          raw_format,trace_id,canonical_session_id,canonical_machine_id,revision,scrubbed,chunk_count)
        VALUES($1,$2,$3,$4,$5,$6,now(),now(),'s3',$7,$8,decode($9,'hex'),'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',$10,$11,$12,true,$13)`,
        [ORG, WS, SOURCE, session.session_id, session.machine_id, user, bucket, m!.key, body.content_sha256, id.sessionId, id.machineId, m!.manifest.revision, body.chunk_count]);
    };
    await upload(1);
    await ownership(sessionId, user);
    let pause: { lookup: number; reached: () => void; go: Promise<void> } | undefined;
    /** What the read asked for, in order. */
    const steps: string[] = [];
    const reading: TenantRunner = async (o, w, work) => {
      steps.push("pointers");
      const r = await run(o, w, work);
      // The erase accepts s3 pointers only and this store is a directory, so the rows say s3 and the read is told what it is.
      for (const row of (r as { rows: Array<Record<string, unknown>> }).rows) if (row.storage_provider === "s3") row.storage_provider = provider;
      const p = pause;
      if (p && --p.lookup === 0) { pause = undefined; p.reached(); await p.go; }
      return r;
    };
    const canonical = (await serviceCanonicalDeps(env, reading))!;
    const check = sqlSessionShareCheck(run, basis);
    const transcript = sessionShareTranscript({ check: (...a) => { steps.push("check"); return check(...a); }, fenced: canonical.shareFenced!, verifiedWorkspaces: parseVerifiedWorkspaces(`${ORG}/${WS}`), ...canonical.share });
    const ask = async (userId = user) => {
      const r = await transcript({ ...T, userId, source: SOURCE, sessionId, limit: 10 });
      return r.eligible ? r.events.map((e) => e.content) : r;
    };
    /** Starts a read and waits until it stands after its first check and its first pointer lookup, or its second: the lines are read and only the last check is left. */
    const held = async (lookup: 1 | 2 = 1) => {
      let reached!: () => void, go!: () => void;
      const at = new Promise<void>((r) => { reached = r; });
      pause = { lookup, reached, go: new Promise<void>((r) => { go = r; }) };
      steps.length = 0;
      const page = ask();
      await Promise.race([at, page.then(() => { throw new Error("the read ended before it was held"); })]);
      return { page, go };
    };
    /** Claims the stored batch in the S3 ledger, as its upload would have: a reset finds only claimed sessions. */
    const claim = async () => {
      const p = await delivery(1);
      const r = await s3Ledger(store, STORE.keyRoot).claim({ tenant, originId: "origin-1", batchId: "b1", batchDigest: p.batchDigest, receiptId: `rhr_${"1".repeat(64)}`, sessions: [[SOURCE, sessionId]],
        records: p.records.map((x) => ({ recordId: x.record_id, revision: Number(x.revision), revisionId: x.revision_id, digest: "d".repeat(64), source: SOURCE, sessionId })) as never });
      expect(r.kind).toBe("claimed");
    };
    return { ask, held, upload, claim, steps, store, tenant };
  }

  describe("the share function's answers", () => {
    test("owner, stranger, several owners; another workspace, organization or source; unknown", async () => {
      await pointer("own");
      expect(await both("own")).toEqual(["eligible", "eligible"]);
      expect(await both("own", { userId: OTHER })).toEqual(["not_owner", "not_owner"]);
      await pointer("several"); await pointer("several", { machine: "m-2", user: OTHER });
      for (const userId of [OWNER, OTHER]) expect(await both("several", { userId })).toEqual(["multiple_owners", "multiple_owners"]);
      await pointer("elsewhere", { ws: "ws-b" }); await pointer("abroad", { org: "org-b" }); await pointer("codex-only", { source: "codex" });
      for (const id of ["elsewhere", "abroad", "codex-only", "unknown"]) expect([id, await both(id)]).toEqual([id, ["not_found", "not_found"]]);
      expect(await both("elsewhere", { workspaceId: "ws-b" })).toEqual(["eligible", "eligible"]);
      // Another user's ownership row: only the SQL ledger's basis can see it.
      await pointer("claimed"); await ownership("claimed", OTHER);
      expect(await both("claimed")).toEqual(["multiple_owners", "eligible"]);
    });

    test("deselected and reset by the real functions, also after uploads are turned on again", async () => {
      for (const kind of ["deselection", "reset"]) {
        // A reset takes every session of its user, so each kind has its own.
        const id = `fn-${kind}`, userId = `user-${kind}`;
        await pointer(id, { user: userId }); await ownership(id, userId);
        expect([kind, await both(id, { userId })]).toEqual([kind, ["eligible", "eligible"]]);
        await deletions[kind]!.run(db.query.bind(db) as Query, id, userId);
        expect([kind, await both(id, { userId })]).toEqual([kind, ["not_found", "not_found"]]);
        await db.query("SELECT sessions.ingest_apply_selection($1,$2,$3,'origin-1',jsonb_build_array(jsonb_build_array($4::text,$5::text)),true)", [ORG, WS, userId, SOURCE, id]);
        expect([kind, await both(id, { userId })]).toEqual([kind, ["not_found", "not_found"]]);
      }
    });

    test("each erase record alone, under either id form, refuses owner and stranger", async () => {
      const records: Record<string, (id: string) => Promise<unknown>> = {
        fence: (id) => raw("INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES($1,$2,$3,$4)", [ORG, WS, SOURCE, id]),
        scope: (id) => raw("INSERT INTO sessions.session_erasure_scopes(org_id,workspace_id,source,session_id,target_session_id) VALUES($1,$2,$3,'elsewhere-'||$4,$4)", [ORG, WS, SOURCE, id]),
        binding: (id) => raw("INSERT INTO sessions.session_erasure_owner_bindings(org_id,workspace_id,source,session_id,owner_user_id,request_id) VALUES($1,$2,$3,$4,$5,'r')", [ORG, WS, SOURCE, id, OWNER]),
        receipt: (id) => raw(`INSERT INTO sessions.session_erasure_receipts(org_id,workspace_id,source,session_id,request_id,artifacts,actor_kind,actor_id)
          VALUES($1,$2,$3,$4,'r-'||$4,(SELECT jsonb_object_agg(k,'{"count":0,"state":"pending"}'::jsonb) FROM unnest(sessions.ingest_operator_erase_artifact_keys()) k),'user','op')`, [ORG, WS, SOURCE, id]),
        "tombstoned pointer": (id) => pointer(id, { machine: "m-9", deleted: true, ...(id.startsWith("p") ? { canonical: `c${id.slice(1)}` } : {}) }),
        "tombstoned directory row": (id) => raw("INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at,deleted_at) VALUES($1,$2,$3,$4,now(),now(),now())", [ORG, WS, SOURCE, id]),
      };
      let n = 0;
      for (const [kind, write] of Object.entries(records)) for (const form of ["p", "c"]) {
        const k = ++n, p = `p-${k}`, c = `c-${k}`;
        await pointer(p, { canonical: c });
        expect([kind, form, await both(c)]).toEqual([kind, form, ["eligible", "eligible"]]);
        await write(form === "p" ? p : c);
        for (const id of [p, c]) for (const userId of [OWNER, OTHER]) expect([kind, form, id, userId, await both(id, { userId })]).toEqual([kind, form, id, userId, ["not_found", "not_found"]]);
      }
    });
  });

  describe("the real erases, then both routes", () => {
    test("owner erase and operator erase: refused when they begin and when they are finished, for owner and stranger", async () => {
      for (const basis of BASES) for (const who of ["owner", "operator"]) {
        const id = `erased-${who}-${basis}`, s = await shared(id, basis);
        expect([id, await s.ask(), await both(id)]).toEqual([id, ["line 1"], ["eligible", "eligible"]]);
        if (who === "owner") expect(await ledger().eraseOwn(target(id), OWNER, { requestId: `req-${id}`, actor: { kind: "user", id: OWNER } } as never)).toMatchObject({ authorized: true });
        else expect(await ledger().erase(target(id), { requestId: `req-${id}`, actor: { kind: "user", id: "operator" } } as never)).toMatchObject({ uploadsFenced: true });
        const refused = async (when: string) => {
          for (const userId of [OWNER, OTHER]) expect([id, when, userId, await both(id, { userId }), await s.ask(userId)]).toEqual([id, when, userId, ["not_found", "not_found"], gone]);
        };
        await refused("begun");
        await finishErase(id);
        await refused("finished");
      }
    }, 120_000);

    test("re-upload after an owner erase: the write guard refuses it, and bytes and pointer put there anyway are still not shared", async () => {
      for (const basis of BASES) {
        const id = `again-${basis}`, s = await shared(id, basis);
        expect(await ledger().eraseOwn(target(id), OWNER, { requestId: `req-${id}`, actor: { kind: "user", id: OWNER } } as never)).toMatchObject({ authorized: true });
        let wrote = false;
        await expect(sqlSessionWriteGuard(ingest)(T, [[SOURCE, id]], async () => { wrote = true; })).rejects.toMatchObject({ code: "operator_session_erased" });
        expect(wrote).toBe(false);
        await s.upload(2);
        expect((await db.query("SELECT 1 FROM sessions.session_index WHERE session_id=$1 AND deleted_at IS NULL", [id])).rows).toHaveLength(1);
        expect([id, await both(id), await s.ask()]).toEqual([id, ["not_found", "not_found"], gone]);
      }
    });

    test("user erase, both routes: it refuses a user with an indexed session; while it runs nothing of that user is shared; afterwards an erased session stays refused and a new one is shared", async () => {
      for (const basis of BASES) {
        const user = `user-leaving-${basis}`, old = `leaving-old-${basis}`, late = `leaving-late-${basis}`, fresh = `leaving-new-${basis}`;
        const begin = (n: number) => db.query("SELECT sessions.operator_user_erase_begin($1,$2,$3,$4) r", [`ue-${basis}-${n}`, ORG, WS, user]);
        const answers = async (id: string, s: Awaited<ReturnType<typeof shared>>) => [await both(id, { userId: user }), await s.ask()];
        const served = (line: string) => [["eligible", "eligible"], [line]], refused = [["not_found", "not_found"], gone];
        const unindex = (id: string) => raw("DELETE FROM sessions.session_index WHERE canonical_session_id=$1 OR session_id=$1", [id]);

        const s = await shared(old, basis, user);
        await expect(begin(1)).rejects.toMatchObject({ code: "RH040" });
        expect([basis, await answers(old, s)]).toEqual([basis, served("line 1")]);
        // So each session is erased first, as that refusal asks for.
        expect(await ledger().eraseOwn(target(old), user, { requestId: `req-${old}`, actor: { kind: "user", id: user } } as never)).toMatchObject({ authorized: true });
        await finishErase(old);
        expect((await begin(2)).rows[0].r).toMatchObject({ state: "purging" });

        // A session that appears meanwhile, as a late index of an old upload would: nothing but the running user erase refuses it.
        const l = await shared(late, basis, user);
        expect([basis, "purging", await answers(late, l)]).toEqual([basis, "purging", refused]);
        await unindex(late);
        expect((await db.query("SELECT sessions.operator_user_erase_step($1,100) r", [`ue-${basis}-2`])).rows[0].r).toMatchObject({ state: "metadata_purged" });
        await l.upload(1);
        expect([basis, "metadata purged", await answers(late, l)]).toEqual([basis, "metadata purged", refused]);
        await unindex(late);
        expect((await db.query("SELECT sessions.operator_user_erase_complete($1) r", [`ue-${basis}-2`])).rows[0].r).toMatchObject({ state: "bytes_verified" });

        // The erased session's bytes and pointer, put back.
        await s.upload(2);
        expect([basis, "erased", await answers(old, s)]).toEqual([basis, "erased", refused]);
        expect([basis, "new", await answers(fresh, await shared(fresh, basis, user))]).toEqual([basis, "new", served("line 1")]);
      }
    }, 120_000);
  });

  describe("two connections", () => {
    /** What a read held at its second lookup asks for when the last check itself refuses. Without that check an erase is still refused, but one lookup later: the pointer is gone, and the failed read asks again why. */
    const DECIDED = ["check", "pointers", "pointers", "check"];
    const cases = BASES.flatMap((basis) => Object.keys(deletions).map((kind) => [kind, basis] as const));
    const scene = async (order: string, kind: string, basis: ShareCheckBasis) => {
      const id = `${order}-${kind.replace(" ", "-")}-${basis}`, user = `user-${id}`;
      return { id, user, s: await shared(id, basis, user), d: deletions[kind]! };
    };

    for (const [kind, basis] of cases) {
      for (const lookup of [1, 2] as const) test(`${kind} (${basis}) commits while the read is held ${lookup === 1 ? "before its lines are read" : "with only its last check left"}: no page`, async () => {
        const { id, user, s, d } = await scene(`during${lookup}`, kind, basis);
        expect(await s.ask()).toEqual(["line 1"]);
        const read = await s.held(lookup), other = await open(d.role);
        try { await d.run(other.query, id, user); await other.commit(); } finally { await other.rollback(); read.go(); }
        expect(await read.page).toEqual(gone);
        if (lookup === 2) expect(s.steps).toEqual(DECIDED);
        expect(await s.ask()).toEqual(gone);
      });

      test(`${kind} (${basis}) is open before the read and commits while it is held: no page`, async () => {
        const { id, user, s, d } = await scene("early", kind, basis);
        const other = await open(d.role);
        try {
          await d.run(other.query, id, user);
          const read = await s.held(2); // The first check passed: nothing is committed yet.
          try { await other.commit(); } finally { read.go(); }
          expect(await read.page).toEqual(gone);
          expect(s.steps).toEqual(DECIDED);
        } finally { await other.rollback(); }
      });

      test(`${kind} (${basis}) is still open at the last check: the page is served without waiting, and the next one is refused after the commit`, async () => {
        const { id, user, s, d } = await scene("open", kind, basis);
        const other = await open(d.role);
        try {
          await d.run(other.query, id, user);
          if (d.role) expect((await db.query(`SELECT 1 FROM pg_locks WHERE ${GATE} AND mode='ExclusiveLock' AND granted`)).rows).toHaveLength(1);
          expect([await s.ask(), await both(id, { userId: user })]).toEqual([["line 1"], ["eligible", "eligible"]]);
          await other.commit();
        } finally { await other.rollback(); }
        expect([await s.ask(), await both(id, { userId: user })]).toEqual([gone, ["not_found", "not_found"]]);
      });

      test(`${kind} (${basis}) that rolls back while the read is held deletes nothing: the page is served`, async () => {
        const { id, user, s, d } = await scene("undone", kind, basis);
        const read = await s.held(), other = await open(d.role);
        try { await d.run(other.query, id, user); } finally { await other.rollback(); read.go(); }
        expect(await read.page).toEqual(["line 1"]);
      });
    }
  });

  /** The real S3 ledger on the directory store. SQL is never told, as when the mirror's SQL step has not run or failed. */
  describe("the S3 ledger's fence", () => {
    type Tenant = typeof T;
    const controls: Record<string, (store: ObjectStore, tenant: Tenant, session: string) => Promise<unknown>> = {
      deselection: (store, tenant, session) => s3Ledger(store, STORE.keyRoot).setSessionUploads({ tenant, originId: "origin-1", sessions: [[SOURCE, session]], enabled: false }),
      reset: async (store, tenant, session) => expect(await s3Ledger(store, STORE.keyRoot).resetUploadedSessions(tenant, `reset-${session}`)).toBe(1),
    };
    /** `store`, with its first write of the fence held before it reaches the store. */
    const holding = (store: ObjectStore, tenant: Tenant) => {
      let reached!: () => void, go!: () => void, first = true;
      const at = new Promise<void>((r) => { reached = r; }), released = new Promise<void>((r) => { go = r; });
      const fence = objectKey(s3LedgerKeys(STORE.keyRoot, tenant).fence);
      return { at, go, store: new Proxy(store, { get(t, k) {
        const v = Reflect.get(t, k, t);
        if (typeof v !== "function") return v;
        return async (...a: unknown[]) => {
          if (k === "put" && a[0] === fence && first) { first = false; reached(); await released; }
          return v.apply(t, a);
        };
      } }) };
    };

    for (const basis of BASES) for (const [kind, control] of Object.entries(controls)) {
      const scene = async (order: string) => {
        const id = `s3-${order}-${kind}-${basis}`, user = `user-${id}`, s = await shared(id, basis, user);
        await s.claim();
        expect(await s.ask()).toEqual(["line 1"]);
        return { id, s, sql: () => both(id, { userId: user }) };
      };

      test(`${kind} (${basis}) completes while the read is held with only its last check left: no page, though SQL says eligible`, async () => {
        const { id, s, sql } = await scene("during"), read = await s.held(2);
        try { await control(s.store, s.tenant, id); } finally { read.go(); }
        expect(await read.page).toEqual(gone);
        expect([await s.ask(), await sql()]).toEqual([gone, ["eligible", "eligible"]]);
      });

      test(`${kind} (${basis}) has not finished its first fence write at the last check: the page is served, and the next one is refused`, async () => {
        const { id, s, sql } = await scene("unfinished"), read = await s.held(2), h = holding(s.store, s.tenant);
        const writing = control(h.store, s.tenant, id);
        try {
          await Promise.race([h.at, writing.then(() => { throw new Error("the control ended without writing the fence"); })]);
          read.go();
          expect(await read.page).toEqual(["line 1"]);
        } finally { read.go(); h.go(); await writing; }
        expect([await s.ask(), await sql()]).toEqual([gone, ["eligible", "eligible"]]);
      });
    }
  });
});
