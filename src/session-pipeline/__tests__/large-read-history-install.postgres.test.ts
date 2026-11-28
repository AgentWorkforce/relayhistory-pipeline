/**
 * T124 (Pipeline d06ab784c494): the ordinary large-read enqueue paused after its capture of A0, the REAL
 * sessions.ingest_history_scope_install (20261105026000) committing in that window, then the enqueue resuming.
 * Real PostgreSQL (SESSION_INGEST_TEST_PG_URL; hold-harness run.ts gives a disposable 15/16/17), two independent
 * backends plus an observer, the block proven from pg_locks. The scope set-up is history-scope-creator.postgres.test.ts's
 * (a pointer row, its directory row, a history mask; history live by default).
 *
 * Recorded separately: the install's COMMIT, the history version (ready, authority, fingerprint), the capture before
 * and after, the job row and lease before/after the resumed upsert, then claim and re-route.
 * The test-only gated copy of the ordinary enqueue is derived from migration 20261105062410's text (as in
 * large-read-expected-enqueue.postgres.test.ts). Synthetic data only; no trigger change.
 */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { createHash } from "node:crypto";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { expectBlocks, openPair } from "../../session-ingest/__tests__/hold-harness/two-conn.ts";

setDefaultTimeout(240_000);
const url = process.env.SESSION_INGEST_TEST_PG_URL;
const root = join(import.meta.dir, "../../..");
const gen = "a".repeat(64);
const read = (p: string) => readFileSync(join(root, p), "utf8").split("\n").filter((l) => !l.startsWith("\\")).join("\n");
const shaHex = (s: string) => createHash("sha256").update(s).digest("hex");
const GATE = 525252;
const MIGRATION = read("supabase/migrations/20261105062410_session_large_read_expected_enqueue.sql");
function gatedOrdinary(): string {
  const start = MIGRATION.indexOf("FUNCTION sessions.enqueue_session_large_read(");
  const create = MIGRATION.lastIndexOf("CREATE", start);
  const end = MIGRATION.indexOf("END $enqueue$;", start) + "END $enqueue$;".length;
  const anchor = "RETURN jsonb_build_object('enqueued',false,'reason','source_unavailable'); END IF;";
  const body = MIGRATION.slice(create, end);
  if (!body.includes(anchor)) throw Error("gate anchor missing");
  return body.replace(/^CREATE OR REPLACE FUNCTION sessions\.enqueue_session_large_read\(/, "CREATE FUNCTION sessions.enqueue_session_large_read_gated(")
    .replace(anchor, anchor + `\n IF coalesce(current_setting('rh.large_read_test_gate',true),'')<>'' THEN PERFORM pg_advisory_xact_lock_shared(current_setting('rh.large_read_test_gate')::bigint); END IF;`);
}

let admin: pg.Client, pool: pg.Pool, dbUrl = "", name = "";
beforeAll(async () => {
  if (!url) return;
  admin = new pg.Client({ connectionString: url }); await admin.connect();
  name = "lr_hist_" + crypto.randomUUID().replaceAll("-", "").slice(0, 20);
  await admin.query("CREATE DATABASE " + name);
  const u = new URL(url); u.pathname = "/" + name; dbUrl = u.href;
  pool = new pg.Pool({ connectionString: dbUrl, max: 8 });
  await pool.query(read("supabase/tests/supabase_shim.sql")); await pool.query("CREATE EXTENSION pg_trgm;CREATE EXTENSION btree_gin");
  for (const f of SESSION_BOOTSTRAP_FILES) await pool.query(read(f));
  for (const f of readdirSync(join(root, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort()) await pool.query(read("supabase/migrations/" + f));
  await pool.query("CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation(name text PRIMARY KEY,generation text,status text,updated_at timestamptz DEFAULT now())");
  await pool.query("INSERT INTO sessions.__96bulls_role_validation(name,generation,status)VALUES('session_directory_search_worker',$1,'pass') ON CONFLICT DO NOTHING", [gen]);
  await pool.query("SELECT sessions.canonical_feature_journal_seed(1000,$1)", [gen]);
  await pool.query(gatedOrdinary());
});
afterAll(async () => { if (!url) return; await pool?.end(); await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`); await admin.end(); });

async function asIngest<T>(c: pg.PoolClient, work: () => Promise<T>): Promise<T> {
  await c.query("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
  try { const r = await work(); await c.query("COMMIT"); return r; } catch (e) { await c.query("ROLLBACK"); throw e; }
}
const call = async (c: pg.PoolClient, fn: string, p: unknown) => (await c.query("SELECT sessions." + fn + "($1::jsonb) r", [JSON.stringify(p)])).rows[0].r;
let n = 0;
async function scope() {
  const i = ++n, org = "lrh-org-" + i, ws = "lrh-ws", identity = { orgId: org, workspaceId: ws, source: "claude", sessionId: "lrh-session-" + i };
  const row = { org_id: org, workspace_id: ws, user_id: "lrh-user", harness: "claude", session_id: identity.sessionId, machine_id: "srv_origin", created_at: "2026-11-01T00:00:00Z", last_activity_at: "2026-11-01T00:00:00Z", storage_provider: "s3", bucket: "lrh-fixture", manifest_key: "96bulls/" + org + "/v1/ws=" + ws + "/m=srv_origin/h=claude/d=2026/11/01/s=" + identity.sessionId + "/manifest.json", content_sha256: "\\x" + "a".repeat(64), raw_format: "ndjson", revision: 1, trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18" };
  await pool.query("SELECT sessions.upsert_session_index($1::jsonb)", [JSON.stringify([row])]);
  await pool.query("INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES($1,$2,$3,$4,now(),now())", [org, ws, "claude", identity.sessionId]);
  const c = await pool.connect();
  let mask: { sha256: string; count: string };
  try {
    const r = await asIngest(c, () => call(c, "ingest_history_mask_register", { generation: gen, document: { protocol: "history-mask-v1", orgId: org, workspaceId: ws, prefix: "", kind: "leaf", count: "1", items: [{ recordId: "k1", winner: null }] } }));
    mask = { sha256: r.sha256, count: "1" };
  } finally { c.release(); }
  void shaHex;
  const args = [org, ws, "claude", identity.sessionId];
  currentOrg = org;
  return { identity, mask, args, anchor: "96bulls/" + org + "/upload-generations/g=12345678-1234-1234-1234-123456789abc/v1/ws=" + ws + "/m=history_scope/h=claude/d=2026/11/01/s=" + identity.sessionId + "/publications/12345678-1234-1234-1234-123456789abc/manifest.json" };
}
async function captureBuild(s: Awaited<ReturnType<typeof scope>>) {
  const c = await pool.connect();
  try {
    const b = await asIngest(c, () => call(c, "ingest_history_scope_begin", { generation: gen, identity: s.identity }));
    await asIngest(c, () => call(c, "ingest_history_scope_build_keys", { generation: gen, buildId: b.buildId, leaseToken: b.leaseToken, recordIds: ["k1"], owners: [] }));
    await asIngest(c, () => call(c, "ingest_history_scope_capture", { generation: gen, buildId: b.buildId, leaseToken: b.leaseToken }));
    return b;
  } finally { c.release(); }
}
const installArgs = (b: any, s: Awaited<ReturnType<typeof scope>>) => ({ generation: gen, buildId: b.buildId, leaseToken: b.leaseToken, maskSha256: s.mask.sha256, recordCount: s.mask.count, derivedAnchorKey: s.anchor, bucket: "lrh-fixture", region: "us-east-1", keyRoot: "96bulls" });
const capture = async (s: Awaited<ReturnType<typeof scope>>) =>
  (await pool.query("SELECT c->'source' s, (c->>'exists')::boolean ex, (c->>'blocked')::boolean bl, c#>'{snapshot,history}' h FROM sessions.capture_session_replay_pages($1,$2,$3,$4) c", s.args)).rows[0];
// Scoped to the current test's org: earlier tests leave other ready history scopes that the history lane also enqueues.
let currentOrg = "";
const jobs = async () => (await pool.query("SELECT row_to_json(j)::text r FROM sessions.session_large_read_jobs j WHERE org_id=$1", [currentOrg])).rows.map((r) => r.r as string);
const jobRow = async () => {
  const rows = (await pool.query("SELECT state, source_epoch::text epoch, source_fingerprint fp, lease_nonce IS NOT NULL leased FROM sessions.session_large_read_jobs WHERE org_id=$1", [currentOrg])).rows;
  if (rows.length > 1) throw Error("more than one job row for the scope");
  return rows[0];
};
const ordinary = async (c: pg.PoolClient | pg.Pool, s: Awaited<ReturnType<typeof scope>>) => (await c.query("SELECT sessions.enqueue_session_large_read($1,$2,$3,$4) r", s.args)).rows[0].r;

describe.skipIf(!url)("ordinary enqueue across a real ingest_history_scope_install (two backends)", () => {
  for (const leased of [false, true]) {
    test(`A0 captured, history install commits, ${leased ? "after a LEASED" : "after a QUEUED"} A0 job: outcomes recorded`, async () => {
      await pool.query("DELETE FROM sessions.session_large_read_jobs");
      const s = await scope();
      const before = await capture(s);
      expect(before).toMatchObject({ ex: true, bl: false, h: null }); // no history object yet
      const A0 = before.s;
      // The originating route creates A0's job first (queued, or claimed and leased).
      expect(await ordinary(pool, s)).toMatchObject({ enqueued: true, changed: true });
      if (leased) expect((await pool.query("SELECT sessions.claim_session_large_read(gen_random_uuid(),120) j")).rows[0].j).not.toBeNull();
      const b = await captureBuild(s);
      const pair = await openPair({ url: dbUrl, observerUrl: dbUrl });
      try {
        expect(pair.a.pid).not.toBe(pair.b.pid);
        await pair.b.query("SELECT set_config('rh.large_read_test_gate',$1,false)", [String(GATE)]);
        let installed: any, hist: any, after: any, jobsBefore: string[] = [];
        const r = await expectBlocks(pair, {
          holder: pair.a, waiter: pair.b, hold: (c) => c.query("SELECT pg_advisory_xact_lock($1)", [GATE]),
          wait: async (c) => (await c.query("SELECT sessions.enqueue_session_large_read_gated($1,$2,$3,$4) r", s.args)).rows[0].r,
          whileBlocked: async () => {
            const c = await pool.connect();
            try { installed = await asIngest(c, () => call(c, "ingest_history_scope_install", installArgs(b, s))); } finally { c.release(); }
            hist = (await pool.query("SELECT c.ready, c.authority_id::text, v.source_epoch::text, v.source_fingerprint FROM sessions.ingest_history_scope_current c JOIN sessions.ingest_history_scope_versions v USING(authority_id) WHERE c.org_id=$1", [s.identity.orgId])).rows[0];
            after = await capture(s);
            jobsBefore = await jobs();
          },
        });
        expect(r.receipt.waiting.some((l) => l.locktype === "advisory" && !l.granted) && r.receipt.holderPid === pair.a.pid).toBe(true);
        // The install committed: one ready authority, its version at the UNCHANGED publication epoch.
        expect(installed).toBeTruthy();
        expect(hist).toMatchObject({ ready: true, source_epoch: A0.epoch });
        expect(hist.source_fingerprint).toMatch(/^[0-9a-f]{64}$/);
        // Same epoch, new fingerprint, and the source is now BLOCKED for large reads (history.required).
        expect(after.s.epoch).toBe(A0.epoch);
        expect(after.s.fingerprint).not.toBe(A0.fingerprint);
        expect(after).toMatchObject({ ex: true, bl: true });
        expect(after.h).toMatchObject({ required: true, ready: true });
        // The paused upsert resumes on its A0 capture: the stored A0 row is the same incarnation, so nothing changes.
        expect(r.waited).toMatchObject({ ok: true, value: { enqueued: true, changed: false } });
        expect(await jobs()).toEqual(jobsBefore);
        expect(await jobRow()).toMatchObject({ epoch: A0.epoch, fp: A0.fingerprint, leased, state: leased ? "running" : "queued" });
        // Re-route: A1 cannot be enqueued (blocked), so no A1 job ever exists to be overwritten.
        expect(await ordinary(pool, s)).toMatchObject({ enqueued: false, reason: "source_unavailable" });
        // Claim: claim_session_large_read skips scopes whose history is live and installed (its NOT(ingest_history_live()
        // AND EXISTS scope_current) filter), so the stale A0 job is never taken: it stays queued, inert, and nothing runs it.
        if (!leased) {
          expect((await pool.query("SELECT sessions.claim_session_large_read(gen_random_uuid(),120) j")).rows[0].j).toBeNull();
          expect(await jobRow()).toMatchObject({ state: "queued", epoch: A0.epoch, fp: A0.fingerprint });
        } else {
          const beat = (await pool.query("SELECT sessions.heartbeat_session_large_read($1,$2,$3,$4,(SELECT lease_nonce FROM sessions.session_large_read_jobs)) ok", s.args)).rows[0].ok;
          expect(beat).toBe(false); // the running worker's heartbeat refuses: lease lost, no publication
        }
      } finally {
        await pair.close();
      }
    });
  }

  // The supported history recovery entry point for large reads: sessions.session_history_large_job (026000), actions
  // 'discover' (scan ready history scopes -> ingest_history_enqueue_graph) and 'claim' (jobs of ready history scopes,
  // re-validated by session_history_capture). Granted to bulls96_session_ingest; no runtime caller in this repository.
  const historyJob = async (action: "discover" | "claim") => {
    const c = await pool.connect();
    try {
      const out = await asIngest(c, () => call(c, "session_history_large_job", action === "claim"
        ? { generation: gen, action, leaseNonce: crypto.randomUUID() } : { generation: gen, action }));
      // Fixture isolation: discover also enqueues earlier tests' ready history scopes; claim takes one job at a time,
      // oldest first. Only this test's scope is kept, so each claim is about it.
      if (action === "discover") await pool.query("DELETE FROM sessions.session_large_read_jobs WHERE org_id<>$1", [currentOrg]);
      return out;
    } finally { c.release(); }
  };

  test("after the install: the history lane reclaims the inert A0 (claim supersedes it; discover re-enqueues the history incarnation; claim runs it)", async () => {
    await pool.query("DELETE FROM sessions.session_large_read_jobs");
    const s = await scope();
    const A0 = (await capture(s)).s;
    expect(await ordinary(pool, s)).toMatchObject({ enqueued: true, changed: true });
    const built = await captureBuild(s);
    const c = await pool.connect();
    try { await asIngest(c, () => call(c, "ingest_history_scope_install", installArgs(built, s))); } finally { c.release(); }
    expect(await jobRow()).toMatchObject({ state: "queued", epoch: A0.epoch, fp: A0.fingerprint });
    // The ordinary lane never takes it (history-live installed scope).
    expect((await pool.query("SELECT sessions.claim_session_large_read(gen_random_uuid(),120) j")).rows[0].j).toBeNull();
    expect(await jobRow()).toMatchObject({ state: "queued", epoch: A0.epoch, fp: A0.fingerprint });
    // History lane claim: the A0 row is re-validated against the history capture and superseded.
    const firstClaim = await historyJob("claim");
    expect(await jobRow()).toMatchObject({ state: "superseded", epoch: A0.epoch, fp: A0.fingerprint });
    // History lane discover: the history incarnation is enqueued over the superseded row.
    const found = await historyJob("discover");
    expect(found).toMatchObject({ busy: false });
    const queued = await jobRow();
    expect(queued).toMatchObject({ state: "queued", leased: false });
    expect(queued.fp).not.toBe(A0.fingerprint);
    // History lane claim now runs it.
    const second = await historyJob("claim");
    expect(await jobRow()).toMatchObject({ state: "running", leased: true, fp: queued.fp });
    expect(second).toBeTruthy();
    void firstClaim;
  });

  test("after an invalidation: nothing reclaims A0 until a new install; then the history lane does", async () => {
    await pool.query("DELETE FROM sessions.session_large_read_jobs");
    const s = await scope();
    const A0 = (await capture(s)).s;
    expect(await ordinary(pool, s)).toMatchObject({ enqueued: true, changed: true });
    const built1 = await captureBuild(s);
    let c = await pool.connect();
    try { await asIngest(c, () => call(c, "ingest_history_scope_install", installArgs(built1, s))); } finally { c.release(); }
    await pool.query("SELECT sessions.ingest_history_invalidate_scope($1,$2,$3,$4)", s.args);
    expect((await pool.query("SELECT ready FROM sessions.ingest_history_scope_current WHERE org_id=$1", [s.identity.orgId])).rows[0].ready).toBe(false);
    // Neither lane takes the A0 row, and history discover enqueues nothing (scope not ready).
    expect((await pool.query("SELECT sessions.claim_session_large_read(gen_random_uuid(),120) j")).rows[0].j).toBeNull();
    await historyJob("claim");
    await historyJob("discover");
    expect(await jobRow()).toMatchObject({ state: "queued", epoch: A0.epoch, fp: A0.fingerprint }); // still inert
    expect(await ordinary(pool, s)).toMatchObject({ enqueued: false, reason: "source_unavailable" });
    // A new install makes the scope ready again; the history lane then supersedes A0 and runs the new incarnation.
    await pool.query("SELECT pg_sleep(0.01)");
    const built2 = await captureBuild(s);
    c = await pool.connect();
    try { await asIngest(c, () => call(c, "ingest_history_scope_install", installArgs(built2, s))); } finally { c.release(); }
    await historyJob("claim");
    expect(await jobRow()).toMatchObject({ state: "superseded", epoch: A0.epoch });
    await historyJob("discover");
    await historyJob("claim");
    expect(await jobRow()).toMatchObject({ state: "running", leased: true });
  });

  test("two organizations: one history discover pass enqueues both and wraps the cursor; successive history claims lease each org once (distinct leases); evidence stops at the lease", async () => {
    await pool.query("DELETE FROM sessions.session_large_read_jobs");
    await pool.query("UPDATE sessions.ingest_history_graph_scan SET after_identity=NULL");
    const install = async (s: Awaited<ReturnType<typeof scope>>) => {
      const built = await captureBuild(s);
      const c = await pool.connect();
      try { await asIngest(c, () => call(c, "ingest_history_scope_install", installArgs(built, s))); } finally { c.release(); }
    };
    const a = await scope(); await install(a);
    const b = await scope(); await install(b);
    const orgs = [a.identity.orgId, b.identity.orgId];
    const ours = async () => (await pool.query(
      "SELECT org_id, state, lease_nonce::text nonce, history_generation FROM sessions.session_large_read_jobs WHERE org_id=ANY($1) ORDER BY org_id", [orgs])).rows;
    // One discover pass: this database holds fewer than 128 ready history scopes, so the scan completes its cycle
    // and the cursor wraps (after_identity back to NULL).
    const c = await pool.connect();
    let found: any;
    try { found = await asIngest(c, () => call(c, "session_history_large_job", { generation: gen, action: "discover" })); } finally { c.release(); }
    expect(found).toMatchObject({ busy: false, cycleComplete: true });
    expect((await pool.query("SELECT after_identity FROM sessions.ingest_history_graph_scan WHERE singleton")).rows[0].after_identity).toBeNull();
    // Earlier tests' ready scopes were enqueued too; only the two organizations of this test are kept.
    await pool.query("DELETE FROM sessions.session_large_read_jobs WHERE NOT (org_id=ANY($1))", [orgs]);
    expect((await ours()).map((r) => [r.org_id, r.state])).toEqual(orgs.map((o) => [o, "queued"]));
    // Successive history claims: each organization is leased once, with its own lease; a third claim finds nothing.
    const claim = async () => {
      const k = await pool.connect();
      try { return await asIngest(k, () => call(k, "session_history_large_job", { generation: gen, action: "claim", leaseNonce: crypto.randomUUID() })); } finally { k.release(); }
    };
    const first = await claim();
    const second = await claim();
    expect(first).toBeTruthy(); expect(second).toBeTruthy();
    expect(new Set([first.identity.orgId, second.identity.orgId])).toEqual(new Set(orgs));
    expect(first.leaseNonce).not.toBe(second.leaseNonce);
    const leased = await ours();
    expect(leased.map((r) => r.state)).toEqual(["running", "running"]);
    expect(new Set(leased.map((r) => r.nonce)).size).toBe(2);
    expect(leased.every((r) => r.history_generation === gen)).toBe(true);
    expect(await claim()).toBeNull();
  });
});
