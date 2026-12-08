/**
 * Opt-in, owned PostgreSQL latency proof for 20261105044040 (session-first buffered stages).
 * It never connects unless SESSION_INGEST_TEST_PG_URL names a local disposable server whose role can
 * create a database (and set session_replication_role: the bulk clone bypasses the ingest triggers).
 * It creates and drops its own database; no deployed database or migration apply is involved.
 *
 * Shape (the production backlog that timed out): ONE user with up to 167,000 buffered batches over 1,000
 * sessions, one claim per batch, five records each. One batch is delivered through the real ingest app;
 * the rest are generate_series clones of its rows (batch, claim, stage, outbox, native slots, ACK
 * decisions with the recomputed candidate key), so every clone is visible to the readers. The clone runs
 * in chunks and stops early once ~60 s are spent; the N actually reached is logged.
 *
 * What is asserted is work, not wall-clock time: each detail call's rows read and sequential scans, counted
 * by PostgreSQL around the call, must scale with the session, not the backlog. Timings are logged only; an
 * absolute millisecond bound failed on a busy CI runner (p95 1,519 ms) with no regression present.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import pg from "pg";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { sqlLedger } from "../../session-ingest/ledger-sql.ts";
import { deliveryAccount } from "../../session-ingest/vendor/delivery/prepare.ts";
import { TENANT, scratchStore, record, batch } from "../../session-ingest/__tests__/support.ts";
import { createIngestApp } from "../../session-ingest/app.ts";

const url = process.env.SESSION_INGEST_TEST_PG_URL;
const root = join(import.meta.dir, "../../..");
const sql = (path: string) => readFileSync(join(root, path), "utf8");
const TARGET_N = 167_000;
const SESSIONS = 1_000;
const CHUNK = 16_700;
const CLONE_BUDGET_MS = 60_000;
const GIN = "ingest_claim_attempts_records_gin_idx";
const generation = "4".repeat(64), epoch = "1".repeat(64), identity = "c".repeat(64), baseline = "a".repeat(64);

/** Clones the template batch 'tpl' as batches lo..hi (session 'sess-' || i % SESSIONS). */
const cloneSql = (lo: number, hi: number) => `
CREATE TEMP TABLE g AS
SELECT i, 'sess-' || (i % ${SESSIONS}) AS sid, 'lat-' || i AS bid,
       md5('claim-' || i)::uuid AS claim, md5('stage-' || i)::uuid AS stage
  FROM generate_series(${lo}, ${hi}) AS i;
INSERT INTO sessions.ingest_batches
SELECT (jsonb_populate_record(b, to_jsonb(b) || jsonb_build_object('batch_id', g.bid,
         'receipt_id', 'rhr_' || encode(sha256(convert_to(g.bid, 'UTF8')), 'hex')))).*
  FROM sessions.ingest_batches AS b CROSS JOIN g WHERE b.batch_id = 'tpl';
INSERT INTO sessions.ingest_claim_attempts
SELECT (jsonb_populate_record(a, to_jsonb(a) || jsonb_build_object('batch_id', g.bid, 'claim_token', g.claim,
         'epochs', (SELECT jsonb_agg(e || jsonb_build_object('session_id', g.sid)) FROM jsonb_array_elements(a.epochs) AS e),
         'records', (SELECT jsonb_agg(r || jsonb_build_object('session_id', g.sid,
                        'record_id', g.bid || '-' || (r->>'ord'), 'revision_id', g.bid || '-' || (r->>'ord') || ':r7'))
                       FROM jsonb_array_elements(a.records) AS r)))).*
  FROM sessions.ingest_claim_attempts AS a CROSS JOIN g WHERE a.batch_id = 'tpl';
INSERT INTO sessions.ingest_stage_intents
SELECT (jsonb_populate_record(s, to_jsonb(s) || jsonb_build_object('batch_id', g.bid, 'claim_token', g.claim,
         'stage_token', g.stage, 'stage_key', s.stage_key || '/' || g.bid))).*
  FROM sessions.ingest_stage_intents AS s CROSS JOIN g WHERE s.batch_id = 'tpl';
INSERT INTO sessions.ingest_buffer_outbox
SELECT (jsonb_populate_record(o, to_jsonb(o) || jsonb_build_object('batch_id', g.bid, 'active_stage_token', g.stage))).*
  FROM sessions.ingest_buffer_outbox AS o CROSS JOIN g WHERE o.batch_id = 'tpl';
INSERT INTO sessions.ingest_lazy_native_slots
SELECT (jsonb_populate_record(ns, to_jsonb(ns) || jsonb_build_object(
         'key_sha256', encode(sha256(convert_to(g.bid || '-' || ad.ord, 'UTF8')), 'hex'),
         'key_material', jsonb_build_array('global-native-custody-v1', ns.org_id, ns.workspace_id, ns.origin_id, g.bid || '-' || ad.ord),
         'record_id', g.bid || '-' || ad.ord, 'current_session', g.sid))).*
  FROM sessions.ingest_lazy_ack_decisions AS ad
  JOIN sessions.ingest_lazy_native_slots AS ns ON ns.key_sha256 = ad.native_key_sha256
  JOIN sessions.ingest_claim_attempts AS a ON a.claim_token = ad.claim_token AND a.batch_id = 'tpl'
 CROSS JOIN g;
INSERT INTO sessions.ingest_lazy_ack_decisions
SELECT (jsonb_populate_record(ad, to_jsonb(ad) || jsonb_build_object('claim_token', g.claim,
         'native_key_sha256', encode(sha256(convert_to(g.bid || '-' || ad.ord, 'UTF8')), 'hex'),
         'candidate_key_sha256', encode(sha256(convert_to(jsonb_build_array('buffer-first-ack-seat-v1',
            ck.control_epoch, ck.source_identity_sha256, a.org_id, a.workspace_id, a.user_id, a.origin_id,
            g.bid || '-' || ad.ord, (r->>'revision'), a.reset_epoch::text, r->>'source', g.sid,
            (a.epochs->0->>'epoch'))::text, 'UTF8')), 'hex')))).*
  FROM sessions.ingest_lazy_ack_decisions AS ad
  JOIN sessions.ingest_claim_attempts AS a ON a.claim_token = ad.claim_token AND a.batch_id = 'tpl'
 CROSS JOIN LATERAL (SELECT x FROM jsonb_array_elements(a.records) AS x WHERE (x->>'ord')::int = ad.ord) AS rr(r)
 CROSS JOIN sessions.ingest_receipt_seat_clock AS ck
 CROSS JOIN g
 WHERE ck.singleton;
DROP TABLE g;`;

describe.skipIf(!url)("044040 buffered stages latency on actual PostgreSQL", () => {
  let admin: pg.Client;
  let db: pg.Client;
  let name = "";
  let n = 0;

  const owner = async (fn: string, p: unknown) =>
    (await db.query(`SELECT sessions.${fn}($1::jsonb) AS r`, [JSON.stringify(p)])).rows[0];

  let targetUrl = "";

  /**
   * The work one call does, read from PostgreSQL's per-transaction statistics counters on both sides of it in
   * the same transaction (pg_stat_get_xact_*). The counters are backend-local and count only what this backend
   * did, so the delta is exact and the same on an idle laptop and on a saturated runner: load changes how long
   * a row read takes, never how many rows the plan reads. The relations are every table and index of the
   * sessions schema and their TOAST.
   *  - rows[table]: heap rows the call read from the table: rows read by sequential scans, plus rows fetched
   *    by bitmap heap scans (counted on the table) and by index scans (counted on the index, attributed here
   *    to its table). An index's own returned-entry count is left out: it repeats those fetches.
   *  - seqScans[table]: sequential scans started on the table (a table's numscans counts only those).
   *  - blocks: buffer accesses (hits + reads) over every relation, logged for context.
   */
  type Work = { blocks: number; rows: Record<string, number>; seqScans: Record<string, number>; top: string };
  type Counter = { relname: string; heap: string; relkind: string; blocks: string; scans: string; returned: string; fetched: string };
  let workRels: string[] = [];
  const counters = async (conn: pg.Client) => new Map((await conn.query<Counter>(`
      SELECT c.relname, coalesce(t.relname, c.relname) AS heap, c.relkind::text AS relkind,
             pg_stat_get_xact_blocks_fetched(c.oid)::bigint AS blocks,
             pg_stat_get_xact_numscans(c.oid)::bigint AS scans,
             pg_stat_get_xact_tuples_returned(c.oid)::bigint AS returned,
             pg_stat_get_xact_tuples_fetched(c.oid)::bigint AS fetched
        FROM pg_class AS c
        LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
        LEFT JOIN pg_class AS t ON t.oid = i.indrelid
       WHERE c.oid = ANY($1::oid[])`, [workRels])).rows.map((r) => [r.relname, r]));
  const workBetween = (before: Map<string, Counter>, after: Map<string, Counter>): Work => {
    let blocks = 0;
    const rows: Record<string, number> = {};
    const seqScans: Record<string, number> = {};
    const perRel: [string, number][] = [];
    const delta = (a: Counter, b: Counter, k: "blocks" | "scans" | "returned" | "fetched") => Number(a[k]) - Number(b[k]);
    for (const [rel, a] of after) {
      const b = before.get(rel)!;
      const d = delta(a, b, "blocks");
      blocks += d;
      if (d > 0) perRel.push([rel, d]);
      const read = a.relkind === "i" ? delta(a, b, "fetched") : delta(a, b, "returned") + delta(a, b, "fetched");
      if (read > 0) rows[a.heap] = (rows[a.heap] ?? 0) + read;
      if (a.relkind !== "i" && delta(a, b, "scans") > 0) seqScans[rel] = delta(a, b, "scans");
    }
    const top = perRel.sort((x, y) => y[1] - x[1]).slice(0, 4).map(([r, k]) => `${r} ${k}`).join(", ");
    return { blocks, rows, seqScans, top };
  };

  /** One reader call as bulls96_read_api, with its work counted around it (the counters read as the session user). */
  async function asReader<R extends pg.QueryResultRow>(q: string, params: unknown[], conn: pg.Client): Promise<{ rows: R[]; work: Work; ms: number }> {
    await conn.query("BEGIN READ ONLY");
    try {
      const before = await counters(conn);
      await conn.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true),set_config('bulls96_read.user_id',$3,true)",
        [TENANT.orgId, TENANT.workspaceId, TENANT.userId]);
      await conn.query("SET LOCAL ROLE bulls96_read_api");
      const t = performance.now();
      const r = await conn.query<R>(q, params);
      const ms = performance.now() - t;
      await conn.query("RESET ROLE");
      const work = workBetween(before, await counters(conn));
      await conn.query("COMMIT");
      return { rows: r.rows, work, ms };
    } catch (error) {
      await conn.query("ROLLBACK").catch(() => undefined);
      throw error;
    }
  }
  // No head: the G2 proof below is written with no_head.
  const head = [epoch, null, null, null, null, false, baseline];
  const pct = (xs: number[], p: number) => {
    const a = [...xs].sort((x, y) => x - y);
    return a[Math.min(a.length - 1, Math.ceil((p / 100) * a.length) - 1)]!;
  };
  /**
   * The full function call, run in ONE fresh session (empty PL/pgSQL plan cache): call 1 is cold; the rest
   * are warm, and past the fifth execution PL/pgSQL's saved plans may switch to the generic plan (the cached
   * plan a long-lived production connection keeps). `generic` forces the generic plan for the whole series.
   * Every call's work is recorded, so a plan that switches mid-series is caught on the call that switches.
   * Wall-clock times are logged, never asserted. Stops early once budgetMs is spent.
   */
  async function series<R extends pg.QueryResultRow>(q: string, params: unknown[], calls: number, generic: boolean, budgetMs: number) {
    const conn = new pg.Client({ connectionString: targetUrl });
    await conn.connect();
    try {
      await conn.query("SET TIME ZONE 'UTC'");
      if (generic) await conn.query("SET plan_cache_mode = force_generic_plan");
      const t0 = performance.now();
      const warm: number[] = [];
      const work: Work[] = [];
      let cold = 0;
      let rows: R[] = [];
      for (let i = 0; i < calls && (i === 0 || performance.now() - t0 < budgetMs); i++) {
        const r = await asReader<R>(q, params, conn);
        rows = r.rows;
        work.push(r.work);
        if (i === 0) cold = r.ms; else warm.push(r.ms);
      }
      return { cold: Math.round(cold), warm, p50: warm.length ? Math.round(pct(warm, 50)) : NaN,
        p95: warm.length ? Math.round(pct(warm, 95)) : NaN, rows, work };
    } finally {
      await conn.end();
    }
  }

  beforeAll(async () => {
    const configured = new URL(url!);
    if (!new Set(["127.0.0.1", "localhost", "::1", "postgres"]).has(configured.hostname))
      throw new Error("044040 latency proof refuses a non-local database host");
    admin = new pg.Client({ connectionString: url });
    await admin.connect();
    name = `stg_latency_${crypto.randomUUID().replaceAll("-", "")}`;
    await admin.query(`CREATE DATABASE ${name}`);
    const target = new URL(url!);
    target.pathname = `/${name}`;
    targetUrl = target.toString();
    db = new pg.Client({ connectionString: target.toString() });
    await db.connect();
    await db.query("SET TIME ZONE 'UTC'; CREATE SCHEMA sessions; CREATE EXTENSION IF NOT EXISTS pg_trgm; CREATE EXTENSION IF NOT EXISTS btree_gin");
    await db.query(sql("supabase/tests/supabase_shim.sql"));
    for (const file of SESSION_BOOTSTRAP_FILES) await db.query(sql(file));
    for (const file of readdirSync(join(root, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort())
      await db.query(sql(`supabase/migrations/${file}`));
    await db.query(sql("supabase/bootstrap/session_read_api_role.sql").split("\n")
      .filter((line) => !line.startsWith("\\")).join("\n"));
    // The migrator's readiness marker (created outside the migration set), PASS at the test generation.
    await db.query(`CREATE TABLE sessions.__96bulls_role_validation(name text PRIMARY KEY, generation text, status text);
      INSERT INTO sessions.__96bulls_role_validation VALUES('session_directory_search_worker','${generation}','pass')`);
    await owner("ingest_lazy_policy_set", { baselineMode: "lazy-current", generation, sourceIdentitySha256: identity,
      controlEpoch: epoch, privacyBaselineSha256: baseline, retentionContractSha256: "b".repeat(64),
      sourceProofSha256: "d".repeat(64), validUntil: new Date(Date.now() + 3_600_000).toISOString(), issuer: "relayhistory-cloud" });
    await owner("ingest_receipt_seat_initialize", { protocol: "delivery-acceptance-floor-v1", controlEpoch: epoch,
      capturedAt: "2026-11-04T00:00:00.000000Z",
      sourceSequences: ["sessions.delivery_catalog_acceptance_seq", "sessions.delivery_projection_acceptance_seq"]
        .map((sequenceRegclass, i) => ({ sequenceRegclass, sequenceOid: String(i + 1), allocatedHighWater: "9007199254740993",
          isCalled: true, incrementBy: "1", cycle: false })),
      allocatedHighWater: "9007199254740993", generation, sourceIdentitySha256: identity, sourceProofSha256: "d".repeat(64) });
    await db.query("INSERT INTO sessions.ingest_frozen_source_completeness(source_identity_sha256,control_epoch,privacy_baseline_sha256,org_count,record_rows,manifest_sha256,neon_snapshot) VALUES($1,$2,$3,0,0,$4,'{}')",
      [identity, epoch, baseline, "e".repeat(64)]);
    const run = async (statement: string, params: unknown[] = []) => {
      await db.query("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
      try {
        const r = await db.query(statement, params);
        await db.query("COMMIT");
        return r as never;
      } catch (error) {
        await db.query("ROLLBACK").catch(() => undefined);
        throw error;
      }
    };
    const fs = scratchStore();
    const app = createIngestApp({
      identify: () => ({ ...TENANT, scopes: ["rth:sync"] }),
      deliver: { ledger: sqlLedger(run, { acceptanceMode: "buffered", expectedGeneration: generation }),
        acceptanceMode: "buffered", target: { store: fs.store, keyRoot: "96bulls" } },
      log: () => {}, custodySource: "frozen-supabase",
    });
    const records = ["t-0", "t-1", "t-2", "t-3", "t-4"].map((id) =>
      record({ record_id: id, revision: 7, revision_id: `${id}:r7`, source: "claude", session_id: "sess-template" }));
    const b = await batch(records, { batch_id: "tpl", account_id: await deliveryAccount(TENANT) });
    const res = await app.request("/v1/delivery/batches", { method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ protocolVersion: 1, batch: b }) });
    expect(res.status).toBe(200);
    // The G2 proof at the current generation (no head).
    await db.query(`INSERT INTO sessions.owner_buffered_parity(org_id,workspace_id,user_id,cutover_epoch,head_epoch,head_version,head_digest,head_kind,no_head,privacy_baseline_sha256,deletion_set_digest,reset_set_digest,target_lineage_digest,target_generation)
      SELECT $1,$2,$3,$4,NULL,NULL,NULL,NULL,true,$5,e.deletion_set_digest,e.reset_set_digest,e.target_lineage_digest,e.target_generation
        FROM sessions.owner_buffered_parity_expected($1,$2,$3,$4,NULL::bigint,NULL,NULL::text) AS e`,
      [TENANT.orgId, TENANT.workspaceId, TENANT.userId, epoch, baseline]);
    // Clone in chunks; stop at the target or once the budget is spent.
    const t0 = performance.now();
    while (n < TARGET_N && performance.now() - t0 < CLONE_BUDGET_MS) {
      const hi = Math.min(TARGET_N, n + CHUNK);
      await db.query(`BEGIN; SET LOCAL session_replication_role = replica; ${cloneSql(n + 1, hi)} COMMIT;`);
      n = hi;
    }
    const cloneMs = Math.round(performance.now() - t0);
    await db.query("ANALYZE");
    workRels = (await db.query<{ oid: string }>(`
      WITH t AS (SELECT c.oid, c.reltoastrelid FROM pg_class AS c JOIN pg_namespace AS ns ON ns.oid = c.relnamespace
                  WHERE ns.nspname = 'sessions' AND c.relkind IN ('r', 'm'))
      SELECT c.oid::text AS oid FROM pg_class AS c JOIN pg_namespace AS ns ON ns.oid = c.relnamespace
       WHERE ns.nspname = 'sessions' AND c.relkind IN ('r', 'm', 'i')
      UNION SELECT reltoastrelid::text FROM t WHERE reltoastrelid <> 0
      UNION SELECT i.indexrelid::text FROM pg_index AS i JOIN t ON i.indrelid = t.reltoastrelid`)).rows.map((r) => r.oid);
    console.log(`[044040 latency] cloned ${n} batches (target ${TARGET_N}) over ${SESSIONS} sessions in ${cloneMs} ms` +
      (n < TARGET_N ? `; stopped at the ${CLONE_BUDGET_MS} ms clone budget` : ""));
  }, 900_000);

  afterAll(async () => {
    if (db) await db.end();
    if (admin && name) await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
    if (admin) await admin.end();
  }, 60_000);

  test("the backlog is one user's outbox with five records per claim", async () => {
    const { rows } = await db.query<{ outbox: number; claims: number }>(`
      SELECT (SELECT count(*)::int FROM sessions.ingest_buffer_outbox WHERE user_id = $1 AND state = 'buffered') AS outbox,
             (SELECT count(*)::int FROM sessions.ingest_claim_attempts WHERE jsonb_array_length(records) = 5) AS claims`,
      [TENANT.userId]);
    expect(rows[0]).toEqual({ outbox: n + 1, claims: n + 1 });
  });

  test("the session-first stg drives from the records GIN", async () => {
    const { rows } = await db.query<{ "QUERY PLAN": unknown }>(`EXPLAIN (FORMAT JSON)
      SELECT s.stage_token
        FROM sessions.ingest_claim_attempts AS a
        JOIN sessions.ingest_stage_intents AS s ON a.claim_token = s.claim_token
        JOIN sessions.ingest_buffer_outbox AS o ON s.stage_token = o.active_stage_token
        JOIN sessions.ingest_batches AS b
          ON b.org_id = o.org_id AND b.workspace_id = o.workspace_id AND b.origin_id = o.origin_id AND b.batch_id = o.batch_id
       WHERE jsonb_typeof(a.records) = 'array'
         AND a.records @> jsonb_build_array(jsonb_build_object('source', 'claude', 'session_id', 'sess-7'))
         AND o.org_id = '${TENANT.orgId}' AND o.workspace_id = '${TENANT.workspaceId}'
         AND o.user_id = '${TENANT.userId}' AND o.state = 'buffered'`);
    const plan = JSON.stringify(rows[0]!["QUERY PLAN"]);
    console.log(`[044040 latency] stg plan uses ${GIN}: ${plan.includes(GIN)}`);
    expect(plan).toContain(GIN);
  });

  // The full call (not an EXPLAIN of a reduced query): the function's own cached plan is what is timed.
  const STAGES_SQL = "SELECT batch_id, kept_ordinals FROM sessions.buffered_session_stages_for($1,'claude',$2,$3,$4,$5,$6,$7,$8,$9)";
  const LIST_SQL = "SELECT session_id FROM sessions.buffered_sessions_for($1,NULL,NULL,NULL,NULL,$2,$3,$4,$5,$6,$7,$8)";
  const CALLS = 12; // 1 cold + 11 warm: more than 5 executions, so PL/pgSQL's plan cache considers the generic plan

  /** The tables the clone fills once per batch: each grows with the backlog. */
  const BACKLOG = ["ingest_batches", "ingest_claim_attempts", "ingest_stage_intents", "ingest_buffer_outbox",
    "ingest_lazy_ack_decisions", "ingest_lazy_native_slots"];
  /**
   * The work bound, in rows read (load-proof: a row count does not depend on how busy the machine is). A
   * session-first call reads a fixed number of rows per stage it returns: its claim, stage, outbox row and
   * batch, and the ACK decision and native slot of each of its five records (measured on PostgreSQL 16: ~35
   * per stage, 593 for 17 stages). The regression this guards (stg driven from the user's whole outbox, or
   * the claims scanned instead of probed through the records GIN) reads at least one row per buffered batch
   * of the backlog, about SESSIONS = 1,000 times as many per stage (with the GIN dropped: 17,271 rows for the
   * same 17 stages, a sequential scan of ingest_claim_attempts; with enable_seqscan off as well, the same rows
   * through a full index scan). The bound sits well above the first and far below the second at any backlog
   * the clone reaches, down to one chunk.
   */
  const ROWS_PER_STAGE = 100, ROWS_FIXED = 1_000;

  for (const generic of [false, true])
    test(`one session's stages: full call, cold + ${CALLS - 1} warm (${generic ? "plan_cache_mode = force_generic_plan" : "default plan cache"}); every call's rows read bounded by the session, not the backlog`, async () => {
      for (const session of ["sess-7", "sess-0"]) {
        const want = Array.from({ length: n }, (_, i) => i + 1).filter((i) => i % SESSIONS === Number(session.slice(5))).length;
        // No time budget: every call runs, the work bound is the assertion, and the test timeout caps the run.
        const r = await series<{ batch_id: string; kept_ordinals: number[] }>(STAGES_SQL, [TENANT.workspaceId, session, ...head], CALLS, generic, Infinity);
        const bound = ROWS_PER_STAGE * want + ROWS_FIXED;
        const read = r.work.map((w) => Object.values(w.rows).reduce((a, b) => a + b, 0));
        console.log(`[044040 latency] buffered_session_stages_for ${session} ${generic ? "generic" : "default"}: ${r.rows.length} stages; ` +
          `rows read per call ${Math.min(...read)}..${Math.max(...read)} (bound ${bound}); buffers ${r.work[0]!.blocks} cold, ` +
          `${Math.max(...r.work.slice(1).map((w) => w.blocks))} max warm; cold ${r.cold} ms; warm n=${r.warm.length} p50 ${r.p50} ms ` +
          `p95 ${r.p95} ms (timings logged, not asserted; backlog ${n + 1})`);
        expect(want).toBeGreaterThan(0);
        expect(r.rows.length).toBe(want);
        expect(r.rows.every((x) => x.kept_ordinals.length === 5)).toBe(true);
        expect(r.work.length).toBe(CALLS);
        r.work.forEach((w, i) => {
          const call = `${session} ${generic ? "generic" : "default"} call ${i + 1}`;
          const scanned = Object.fromEntries(BACKLOG.filter((t) => w.seqScans[t]).map((t) => [t, w.seqScans[t]]));
          if (Object.keys(scanned).length || read[i]! > bound)
            console.log(`[044040 latency] ${call}: rows read ${JSON.stringify(w.rows)}; seq scans ${JSON.stringify(w.seqScans)}; top buffers ${w.top}`);
          expect({ call, seqScannedBacklogTables: scanned }).toEqual({ call, seqScannedBacklogTables: {} });
          expect({ call, rowsRead: read[i]! <= bound ? "within bound" : read[i] }).toEqual({ call, rowsRead: "within bound" });
        });
      }
    }, 600_000);

  for (const generic of [false, true])
    test(`the list: full call, cold + warm (${generic ? "force_generic_plan" : "default plan cache"}); linear in the backlog, logged, not asserted`, async () => {
      // Every list call scans the whole backlog; the series stops once ~150 s are spent (after the call in flight).
      const r = await series<{ session_id: string }>(LIST_SQL, [TENANT.workspaceId, ...head], CALLS, generic, 150_000);
      console.log(`[044040 latency] buffered_sessions_for ${generic ? "generic" : "default"}: ${r.rows.length} sessions; ` +
        `cold ${r.cold} ms; warm n=${r.warm.length} p50 ${r.p50} ms p95 ${r.p95} ms (backlog ${n + 1})`);
      expect(r.rows.length).toBeGreaterThan(0);
    }, 900_000);
});
