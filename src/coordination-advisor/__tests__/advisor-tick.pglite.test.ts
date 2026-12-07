/**
 * The advisor tick against migrated Postgres (pglite), as service_role: candidates from the session
 * directory, rows written only through 062000's functions, no downgrade, acked never resent.
 * Facts come from a fake CoordinationBackend: the facts read is the backend's own tested concern.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import type { LaneFacts } from "../../../packages/coordination-detect/src/index.ts";
import { runMigrations, type MigrationClient, type MigrationProfile } from "../../hoopdb/migrate.ts";
import type { CoordinationBackend, CoordinationFacts } from "../../session-read-api/coordination-backend.ts";
import type { SqlQuery } from "../../session-read-api/liveness.ts";
import { InMemoryRelaySender } from "../relay-sender.ts";
import { AdvisorLimits } from "../rubric.ts";
import { advisorTick, CANDIDATES_PER_WORKSPACE, CANDIDATES_SQL, DIRECTORY_KEYS_SQL, scanOnce, sqlAdvisorStore, WORKSPACE_CANDIDATES_SQL } from "../scan.ts";
import { postgresAdvisorBackend, productionIo } from "../main.ts";
import { advisorConfig } from "../config.ts";
import { COORDINATION_ADVISOR_TRIGGERS_ENABLED, MARK_ADVISOR_DIRTY_SQL } from "../../shared/advisor-dirty-marker.ts";

setDefaultTimeout(300_000);
const LOCAL: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
/**
 * The scan clock, re-pinned before each test a few minutes ahead of the real clock. Advisory rows get their
 * created_at from the database's now() and recent_v1 seeds the limits from it, so a fixed calendar NOW would
 * see those rows written "after" the scan once the real clock passes it (CI run 44079273862, 2026-11-17 12:00Z):
 * with pairCooldownMs 0 a future latestAt reads as in cooldown. NOW must stay at or after every row a test writes.
 */
const CLOCK_MARGIN_MS = 10 * 60_000;
let NOW = new Date(Date.now() + CLOCK_MARGIN_MS);
const at = (min: number) => new Date(NOW.getTime() + min * 60_000).toISOString();

function client(db: PGlite): MigrationClient {
  return { async query<R>(text: string, params?: unknown[]) {
    if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
    const results = await db.exec(text);
    return { rows: (results.at(-1)?.rows ?? []) as R[] };
  } };
}
/** Every worker statement runs as service_role, like the deployed worker. */
const asService = (db: PGlite): SqlQuery => ({
  query: async <R,>(text: string, params?: unknown[]) => db.transaction(async (tx) => {
    await tx.exec("SET LOCAL ROLE service_role");
    return { rows: (await tx.query<R>(text, params ?? [])).rows };
  }),
}) as SqlQuery;

const lane = (sessionId: string, writes: Array<[string, number]>): LaneFacts => ({
  sessionId, source: "claude", userId: null, projectId: "proj", repo: "o/r", branch: `b/${sessionId}`, taskRef: null, title: null,
  parentSessionId: null, startedAt: at(-90), lastActionAt: at(-5), commits: [], outcomes: [], usage: [],
  writes: writes.map(([path, min]) => ({ path, ts: at(min), eventId: `${sessionId}-${min}`, kind: "tool", branch: `b/${sessionId}` })),
});
const backend = (byWs: Record<string, LaneFacts[]>): CoordinationBackend & { reads: string[] } => {
  const reads: string[] = [];
  return {
    reads, kind: "clickhouse",
    windowReadiness: async () => { throw new Error("unused"); },
    readFacts: async (_d, p) => { reads.push(`${p.orgId}/${p.workspaceId}`); return { lanes: byWs[p.workspaceId] ?? [], sessionsTruncated: false, notes: [] } as unknown as CoordinationFacts; },
    isSchemaMissing: () => false,
  };
};

describe("coordination advisor tick (pglite)", () => {
  let db: PGlite;
  const dir = (org: string, ws: string, session: string, project: string | null, lastMin: number) => db.query(
    `INSERT INTO sessions.session_directory (org_id, workspace_id, harness, session_id, created_at, last_activity_at, project_id)
     VALUES ($1,$2,'claude',$3,$4,$5,$6)`, [org, ws, session, at(-120), at(lastMin), project]);
  const rows = async () => (await db.query<{ workspace_id: string; session_id: string; urgency: string; status: string; kind: string }>(
    "SELECT workspace_id, session_id, urgency, status, kind FROM sessions.coordination_advisories ORDER BY workspace_id, session_id, kind")).rows;
  const shared = () => [lane("a", [["src/x/shared.ts", -40]]), lane("b", [["src/x/shared.ts", -20]])];

  beforeAll(async () => {
    db = new PGlite({ extensions: { btree_gin, pg_trgm } });
    await runMigrations(client(db), { profile: LOCAL });
    await db.exec(`INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by)
      SELECT 'global', f, true, 'fixture' FROM unnest(ARRAY['advisor','dm']) AS f;
      INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by)
      SELECT 'workspace','org',w,f,true,'fixture' FROM unnest(ARRAY['ws1','ws2','ws3']) AS w
      CROSS JOIN unnest(ARRAY['advisor','dm']) AS f;`);
  });
  afterAll(async () => { await db?.close(); });
  beforeEach(async () => {
    NOW = new Date(Date.now() + CLOCK_MARGIN_MS);
    await db.exec("DELETE FROM sessions.coordination_advisor_dirty_workspaces; DELETE FROM sessions.coordination_advisories; DELETE FROM sessions.session_directory_relationships; DELETE FROM sessions.session_directory");
  });

  test("a tick reads candidates as service_role, writes HIGH rows through upsert_v1, DMs and marks them delivered", async () => {
    await dir("org", "ws1", "a", "proj", -10);
    await dir("org", "ws1", "b", "proj", -10);
    await dir("org", "ws2", "a", "proj", -10);           // alone in its workspace: no read at all
    await dir("org", "ws1", "old", "proj", -180);         // outside the 2h window
    const be = backend({ ws1: shared() });
    const sender = new InMemoryRelaySender();
    const limits = new AdvisorLimits({ pairCooldownMs: 0, sessionHourlyCap: 3 });
    const sql: string[] = [];
    const service = asService(db);
    const q: SqlQuery = { query: (text, params) => { sql.push(text); return service.query(text, params); } };
    const cfg = advisorConfig({ [COORDINATION_ADVISOR_TRIGGERS_ENABLED]: "TRUE", COORDINATION_ADVISOR_BACKSTOP_SECONDS: "disabled" });
    expect(cfg).toMatchObject({ intervalMs: 120_000 });
    const tick = advisorTick((q) => ({ workspaces: "*", store: sqlAdvisorStore(q), backend: be, limits, sender }), { ...cfg, intervalMs: 1 });
    await tick(q, NOW);
    expect(sql).toContain(CANDIDATES_SQL);
    expect(sql.some((s) => s.includes("coordination_advisor_dirty_") || s === WORKSPACE_CANDIDATES_SQL)).toBe(false);
    expect(be.reads).toEqual(["org/ws1"]);
    expect(await rows()).toEqual([
      { workspace_id: "ws1", session_id: "a", urgency: "high", status: "delivered", kind: "concurrent_edit" },
      { workspace_id: "ws1", session_id: "b", urgency: "high", status: "delivered", kind: "concurrent_edit" },
    ]);
    expect(sender.sent).toHaveLength(2);
    // Next tick: the rows exist, nothing is resent.
    await tick(asService(db), new Date(NOW.getTime() + 1_000));
    expect(sender.sent).toHaveLength(2);
  });

  test("triggered scans use only leased org/workspace keys and recover a lost mark on the next backstop", async () => {
    for (const ws of ["ws1", "ws2", "ws-off"]) {
      for (const id of ["a", "b"]) await dir("org", ws, id, "proj", -10);
    }
    for (const id of ["a", "b"]) await dir("other-org", "ws1", id, "proj", -10);
    const service = asService(db);
    const sql: string[] = [];
    const q: SqlQuery = { query: (text, params) => { sql.push(text); return service.query(text, params); } };
    const mark = (org: string, ws: string) => service.query(MARK_ADVISOR_DIRTY_SQL, [org, ws]);
    const be = backend({});
    let markDuringScan = false;
    const originalRead = be.readFacts;
    be.readFacts = async (directory, tenant, opts) => {
      if (markDuringScan && tenant.workspaceId === "ws1") {
        markDuringScan = false;
        await mark(tenant.orgId, tenant.workspaceId);
      }
      return originalRead(directory, tenant, opts);
    };
    const cfg = advisorConfig({ [COORDINATION_ADVISOR_TRIGGERS_ENABLED]: "true", COORDINATION_ADVISOR_BACKSTOP_SECONDS: "60" });
    expect(cfg).toMatchObject({ intervalMs: 10_000, backstopEveryMs: 60_000 });
    const tick = advisorTick((q) => ({ workspaces: "*", store: sqlAdvisorStore(q), backend: be,
      limits: new AdvisorLimits({ pairCooldownMs: 0, sessionHourlyCap: 3 }) }), cfg);
    const queued = async () => (await db.query<{ org_id: string; workspace_id: string }>(
      "SELECT org_id,workspace_id FROM sessions.coordination_advisor_dirty_workspaces ORDER BY org_id,workspace_id")).rows;
    const run = (ms: number) => tick(q, new Date(NOW.getTime() + ms));

    await run(0); // Initial backstop.
    expect(be.reads).toEqual(["org/ws1", "org/ws2"]);
    expect(await queued()).toEqual([]);
    be.reads.length = 0;
    sql.length = 0;
    await run(10_000);
    expect(be.reads).toEqual([]);
    expect(sql).toHaveLength(1); // Empty queue. No directory query.

    await mark("org", "ws1");
    await mark("org", "ws1");
    await mark("other-org", "ws1");
    await mark("org", "ws-off");
    expect(await queued()).toEqual([{ org_id: "org", workspace_id: "ws1" }]);
    markDuringScan = true;
    await run(20_000);
    expect(be.reads).toEqual(["org/ws1"]);
    expect(await queued()).toEqual([{ org_id: "org", workspace_id: "ws1" }]);
    await run(30_000);
    expect(be.reads).toEqual(["org/ws1", "org/ws1"]);
    expect(await queued()).toEqual([]);
    await run(60_000);
    expect(be.reads).toEqual(["org/ws1", "org/ws1", "org/ws1", "org/ws2"]);
    expect(sql).toContain(WORKSPACE_CANDIDATES_SQL);
    expect(sql).not.toContain(CANDIDATES_SQL);
  });

  test("an expired lease can be reclaimed, and neither its old token nor a failed scan can clear it", async () => {
    const service = asService(db);
    const claim = async () => (await service.query<{ version: string; lease_id: string }>(
      "SELECT * FROM sessions.coordination_advisor_dirty_claim_v1($1, $2)", [["ws1"], 1])).rows;
    const finish = (lease: { version: string; lease_id: string }, succeeded: boolean) => service.query(
      "SELECT sessions.coordination_advisor_dirty_finish_v1($1,$2,$3,$4,$5)", ["org", "ws1", lease.version, lease.lease_id, succeeded]);
    await service.query(MARK_ADVISOR_DIRTY_SQL, ["org", "ws1"]);
    const [first] = await claim();
    expect(first).toBeDefined();
    expect(await claim()).toEqual([]);
    await db.exec("UPDATE sessions.coordination_advisor_dirty_workspaces SET available_at = '-infinity'");
    const [takeover] = await claim();
    expect(takeover).toBeDefined();
    expect(takeover!.lease_id).not.toBe(first!.lease_id);
    await finish(first!, true);
    await finish(takeover!, false);
    expect(await claim()).toEqual([]);
    await db.exec("UPDATE sessions.coordination_advisor_dirty_workspaces SET available_at = '-infinity'");
    const [retry] = await claim();
    expect(retry?.version).toBe(first!.version);
    await finish(retry!, true);
    expect((await db.query("SELECT 1 FROM sessions.coordination_advisor_dirty_workspaces")).rows).toEqual([]);
  });

  test("a different allowlist cannot expire a freshly renewed wake with an old queue position", async () => {
    const service = asService(db);
    const mark = () => service.query(MARK_ADVISOR_DIRTY_SQL, ["org", "ws2"]);
    const claim = async (workspace: string) => (await service.query<{ workspace_id: string }>(
      "SELECT workspace_id FROM sessions.coordination_advisor_dirty_claim_v1($1,$2)", [[workspace], 10])).rows;
    await mark();
    await db.exec(`UPDATE sessions.coordination_advisor_dirty_workspaces
      SET queued_at=now()-interval '2 days', dirtied_at=now()-interval '2 days'
      WHERE org_id='org' AND workspace_id='ws2'`);
    await mark();
    expect(await claim("ws1")).toEqual([]);
    expect(await claim("ws2")).toEqual([{ workspace_id: "ws2" }]);
  });

  test("wake expiry is bounded and protects fresh marks and live leases", async () => {
    const service = asService(db);
    const mark = (workspace: string) => service.query(MARK_ADVISOR_DIRTY_SQL, ["org", workspace]);
    const claim = async (allowed: string[]) => (await service.query<{ workspace_id: string }>(
      "SELECT workspace_id FROM sessions.coordination_advisor_dirty_claim_v1($1,$2)", [allowed, 20])).rows.map((r) => r.workspace_id);
    const queued = async () => (await db.query<{ workspace_id: string }>(
      "SELECT workspace_id FROM sessions.coordination_advisor_dirty_workspaces ORDER BY workspace_id")).rows.map((r) => r.workspace_id);
    await mark("outside-00");
    expect(await claim(["ws1"])).toEqual([]);
    expect(await queued()).toEqual([]); // The excluded workspace has no advisor control.

    const old = Array.from({ length: 11 }, (_, i) => `outside-${String(i).padStart(2, "0")}`);
    const excluded = [...old, "outside-fresh", "outside-lease"];
    await db.query(`INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by)
      SELECT 'workspace','org',w,'advisor',true,'fixture' FROM unnest($1::text[]) AS w`, [excluded]);
    try {
      for (const ws of [...excluded, "ws1"]) await mark(ws);
      expect(await claim(["outside-lease"])).toEqual(["outside-lease"]);
      await db.query(`UPDATE sessions.coordination_advisor_dirty_workspaces SET dirtied_at=now()-interval '2 days'
        WHERE workspace_id = ANY ($1::text[])`, [[...old, "outside-lease"]]);
      expect(await claim(["ws1"])).toEqual(["ws1"]);
      expect(await queued()).toEqual(["outside-10", "outside-fresh", "outside-lease", "ws1"]);

      const sql: string[] = [];
      const q: SqlQuery = { query: (text, params) => { sql.push(text); return service.query(text, params); } };
      const tick = advisorTick((q) => ({ workspaces: new Set<string>(), store: sqlAdvisorStore(q), backend: backend({}),
        limits: new AdvisorLimits({ pairCooldownMs: 0, sessionHourlyCap: 3 }) }), { intervalMs: 1, backstopEveryMs: 60_000 });
      await tick(q, NOW);
      expect(await queued()).toEqual(["outside-fresh", "outside-lease", "ws1"]);
      expect(sql.some((text) => text.includes("sessions.session_directory"))).toBe(false);
    } finally {
      await db.query("DELETE FROM sessions.session_intel_controls WHERE org_id='org' AND workspace_id = ANY ($1::text[])", [excluded]);
    }
  });

  test("the backstop advances past already queued tenants and caps each claim at ten workspaces", async () => {
    const workspaces = Array.from({ length: 11 }, (_, i) => `sweep-${String(i).padStart(2, "0")}`);
    const q = asService(db);
    const backstop = async (after: string | null) => (await q.query<{ workspace_id: string }>(
      "SELECT * FROM sessions.coordination_advisor_dirty_backstop_v1($1,$2,$3,$4)",
      [workspaces, after === null ? null : "org", after, 20])).rows.map((r) => r.workspace_id);
    await db.query(`INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by)
      SELECT 'workspace','org',w,'advisor',true,'fixture' FROM unnest($1::text[]) AS w`, [workspaces]);
    try {
      // The oldest mark stays first even though the sweep also visits the same tenant.
      await q.query(MARK_ADVISOR_DIRTY_SQL, ["org", workspaces[9]]);
      await db.query("UPDATE sessions.coordination_advisor_dirty_workspaces SET queued_at=now()-interval '1 minute' WHERE org_id=$1 AND workspace_id=$2",
        ["org", workspaces[9]]);
      expect(await backstop(null)).toEqual(workspaces.slice(0, 10));
      expect(await backstop(workspaces[9]!)).toEqual(workspaces.slice(10));
      const claim = async () => (await q.query<{ workspace_id: string }>(
        "SELECT * FROM sessions.coordination_advisor_dirty_claim_v1($1,$2)", [workspaces, 20])).rows.map((r) => r.workspace_id);
      expect(await claim()).toEqual([workspaces[9]!, ...workspaces.slice(0, 9)]);
      expect(await claim()).toEqual(workspaces.slice(10));
    } finally {
      await db.query("DELETE FROM sessions.session_intel_controls WHERE org_id='org' AND workspace_id = ANY ($1::text[])", [workspaces]);
    }
  });

  test("EXPLAIN ANALYZE seeks into a scoped queue and its expiry range among 20,000 excluded wakes", async () => {
    await db.exec(`INSERT INTO sessions.coordination_advisor_dirty_workspaces (org_id,workspace_id,queued_at,dirtied_at)
      SELECT 'fixture-' || i, 'outside-' || (i % 100), now()-interval '3 hours', now() FROM generate_series(1,20000) AS i;
      INSERT INTO sessions.coordination_advisor_dirty_workspaces (org_id,workspace_id)
      SELECT 'fixture-' || i, 'pilot' FROM generate_series(1,20) AS i;
      INSERT INTO sessions.coordination_advisor_dirty_workspaces (org_id,workspace_id,queued_at,dirtied_at)
      SELECT 'fixture-' || i, 'stale', now()-interval '2 days', now()-interval '2 days' FROM generate_series(1,20) AS i;
      ANALYZE sessions.coordination_advisor_dirty_workspaces;`);
    // EXPLAIN the migrated function's actual statement because an RPC call only shows a Function Scan.
    const { rows: source } = await db.query<{ prosrc: string }>(
      "SELECT prosrc FROM pg_proc WHERE oid='sessions.coordination_advisor_dirty_claim_v1(text[],integer)'::regprocedure");
    const sql = source[0]!.prosrc.replace(/\bp_workspaces\b/g, "$1").replace(/\bp_limit\b/g, "$2");
    interface Plan {
      "Node Type": string;
      "Index Name"?: string;
      "Relation Name"?: string;
      "Actual Rows": number;
      "Actual Loops": number;
      "Rows Removed by Filter"?: number;
      "Rows Removed by Index Recheck"?: number;
      Plans?: Plan[];
    }
    await db.exec("SET plan_cache_mode = force_generic_plan; PREPARE advisor_queue_plan (text[],integer) AS " + sql);
    const { rows } = await db.query<{ "QUERY PLAN": Array<{ Plan: Plan }> }>(
      "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE advisor_queue_plan(ARRAY['pilot'], 10)")
      .finally(() => db.exec("DEALLOCATE advisor_queue_plan; RESET plan_cache_mode"));
    const nodes = (p: Plan): Plan[] => [p, ...(p.Plans ?? []).flatMap(nodes)];
    const plans = nodes(rows[0]!["QUERY PLAN"][0]!.Plan);
    const indexes = plans.map((p) => p["Index Name"]);
    expect(indexes).toContain("coordination_advisor_dirty_workspace_order_idx");
    expect(indexes).toContain("coordination_advisor_dirty_expiry_idx");
    const queueScans = plans.filter((p) => p["Relation Name"] === "coordination_advisor_dirty_workspaces" && p["Node Type"].endsWith("Scan"));
    const inspected = queueScans.reduce((n, p) =>
      n + p["Actual Loops"] * (p["Actual Rows"] + (p["Rows Removed by Filter"] ?? 0) + (p["Rows Removed by Index Recheck"] ?? 0)), 0);
    expect(inspected).toBeGreaterThanOrEqual(20);
    expect(inspected).toBeLessThan(100);
  });

  test("EXPLAIN uses tenant indexes for both triggered directory reads", async () => {
    await db.query(`INSERT INTO sessions.session_directory
      (org_id, workspace_id, harness, session_id, created_at, last_activity_at, project_id)
      SELECT 'fixture-' || o, 'ws-' || w, 'claude', 'session-' || s, $1, $2, 'project'
      FROM generate_series(1, 30) o CROSS JOIN generate_series(1, 20) w CROSS JOIN generate_series(1, 30) s`,
      [at(-120), at(-10)]);
    await db.exec("ANALYZE sessions.session_directory");
    const q = asService(db);
    for (const [sql, params] of [
      [WORKSPACE_CANDIDATES_SQL, ["fixture-1", "ws-2", at(-60), CANDIDATES_PER_WORKSPACE]],
      [DIRECTORY_KEYS_SQL, ["fixture-1", "ws-2", ["claude", "claude"], ["session-1", "session-2"]]],
    ] as const) {
      const { rows } = await q.query<{ "QUERY PLAN": string }>("EXPLAIN " + sql, [...params]);
      const plan = rows.map((r) => r["QUERY PLAN"]).join("\n");
      expect(plan).not.toMatch(/Seq Scan on session_directory\b/);
      expect(plan).toMatch(/Index Cond: .*org_id.*workspace_id/);
    }
  });

  test("acked rows are never resent; a planned fleet gets no row", async () => {
    await dir("org", "ws1", "a", "proj", -10);
    await dir("org", "ws1", "b", "proj", -10);
    const store = sqlAdvisorStore(asService(db));
    const sender = new InMemoryRelaySender();
    const limits = () => new AdvisorLimits({ pairCooldownMs: 0, sessionHourlyCap: 3 });
    await scanOnce({ workspaces: "*", store, backend: backend({ ws1: shared() }), limits: limits(), sender }, NOW);
    await db.exec("UPDATE sessions.coordination_advisories SET status='acked', acked_at=now()");
    sender.sent.length = 0;
    const again = await scanOnce({ workspaces: "*", store, backend: backend({ ws1: shared() }), limits: limits(), sender }, NOW);
    // Through the upsert's existing path, not the pair cooldown (pairCooldownMs is 0).
    expect(again).toMatchObject({ written: 0, existing: 2, cooldown: 0, dmSent: 0 });
    expect((await rows()).every((r) => r.status === "acked")).toBe(true);

    await db.exec("DELETE FROM sessions.coordination_advisories");
    await dir("org", "ws1", "p", "proj", -200);
    for (const child of ["a", "b"]) await db.query(
      "INSERT INTO sessions.session_directory_relationships (org_id, workspace_id, harness, parent_session_id, relationship_uid, child_session_id) VALUES ('org','ws1','claude','p',$1,$1)", [child]);
    expect(await scanOnce({ workspaces: "*", store, backend: backend({ ws1: shared() }), limits: limits(), sender }, NOW)).toMatchObject({ written: 0 });
    expect(await rows()).toEqual([]);
  });

  test("a restart keeps the cooldown and the cap: fresh limits are seeded from recent_v1 (062070)", async () => {
    // recent_v1 counts against the database clock, so this test runs on the real clock.
    const now = new Date();
    const rel = (min: number) => new Date(now.getTime() + min * 60_000).toISOString();
    for (const s of ["a", "b"]) await db.query(
      `INSERT INTO sessions.session_directory (org_id, workspace_id, harness, session_id, created_at, last_activity_at, project_id)
       VALUES ('org','ws1','claude',$1,$2,$3,'proj')`, [s, rel(-120), rel(-10)]);
    const live = ["a", "b"].map((id, i) => ({ ...lane(id, []), startedAt: rel(-90), lastActionAt: rel(-5),
      writes: [{ path: "src/x/shared.ts", ts: rel(-40 + i * 20), eventId: `${id}-w`, kind: "tool", branch: `b/${id}` }] }));
    const store = sqlAdvisorStore(asService(db));
    const first = await scanOnce({ workspaces: "*", store, backend: backend({ ws1: live }), limits: new AdvisorLimits({ pairCooldownMs: 6 * 3_600_000, sessionHourlyCap: 3 }) }, now);
    expect(first).toMatchObject({ written: 2 });
    // "Restart": new in-memory limits, same database.
    const later = new Date(now.getTime() + 1_000);
    expect(await scanOnce({ workspaces: "*", store, backend: backend({ ws1: live }), limits: new AdvisorLimits({ pairCooldownMs: 6 * 3_600_000, sessionHourlyCap: 3 }) }, later))
      .toMatchObject({ cooldown: 1, written: 0, existing: 0 });
    expect(await scanOnce({ workspaces: "*", store, backend: backend({ ws1: live }), limits: new AdvisorLimits({ pairCooldownMs: 0, sessionHourlyCap: 1 }) }, later))
      .toMatchObject({ capped: 2, written: 0, existing: 0 });
    // Another tenant's rows never seed this one.
    expect(await store.recent("org", "ws2", new Date(now.getTime() - 86_400_000))).toEqual([]);
  });

  test("postgres facts backend: a tick reads facts through the 062070 readers as service_role, tenant-scoped", async () => {
    const now = new Date();
    const rel = (min: number) => new Date(now.getTime() + min * 60_000).toISOString();
    await db.exec("DELETE FROM sessions.session_event_facts");
    for (const s of ["a", "b"]) await db.query(
      `INSERT INTO sessions.session_directory (org_id, workspace_id, harness, session_id, created_at, last_activity_at, project_id)
       VALUES ('org','ws1','claude',$1,$2,$3,'proj')`, [s, rel(-120), rel(-10)]);
    const fact = (org: string, session: string, min: number, row: string) => db.query(
      `INSERT INTO sessions.session_event_facts (org_id,workspace_id,ts,session_id,source,machine_id,kind,event_id,project_id,branch,
         input_tokens,output_tokens,reasoning_tokens,cache_read_tokens,cache_create_tokens,files_touched,row_id,fingerprint,source_version)
       VALUES ($1,'ws1',$2,$3,'claude','m','tool',$4,'proj','b/' || $3,0,0,0,0,0,ARRAY['src/x/shared.ts'],$5,'f',1)`,
      [org, rel(min), session, `${session}-${min}`, row.repeat(64)]);
    await fact("org", "a", -40, "1");
    await fact("org", "b", -20, "2");
    await fact("other-org", "a", -30, "3");
    const be = postgresAdvisorBackend(asService(db));
    expect(be.kind).toBe("postgres");
    const facts = await be.readFacts(sqlAdvisorStore(asService(db)).directory(),
      { orgId: "org", workspaceId: "ws1", since: new Date(now.getTime() - 2 * 3_600_000), until: now });
    expect(facts.lanes.map((l) => [l.sessionId, l.writes.map((w) => w.eventId)]).sort()).toEqual([["a", ["a--40"]], ["b", ["b--20"]]]);
    const sender = new InMemoryRelaySender();
    const stats = await scanOnce({ workspaces: "*", store: sqlAdvisorStore(asService(db)), backend: be, limits: new AdvisorLimits({ pairCooldownMs: 0, sessionHourlyCap: 3 }), sender }, now);
    expect(stats).toMatchObject({ written: 2, failed: 0 });
    expect((await rows()).map((r) => [r.session_id, r.urgency, r.status])).toEqual([["a", "high", "delivered"], ["b", "high", "delivered"]]);
    await expect(be.windowReadiness("org", "ws1", now, now)).rejects.toThrow(/not used by the worker/);
    // productionIo selects it for COORDINATION_ADVISOR_FACTS_BACKEND=postgres without ClickHouse configuration.
    const cfg = advisorConfig({ COORDINATION_ADVISOR_ENABLED: "true", COORDINATION_ADVISOR_FACTS_BACKEND: "postgres" });
    expect(productionIo.backend(cfg, {})(asService(db)).kind).toBe("postgres");
  });

  test("candidates: the workspace allowlist and the per-workspace cap apply in SQL", async () => {
    await db.query(
      `INSERT INTO sessions.session_directory (org_id, workspace_id, harness, session_id, created_at, last_activity_at, project_id)
       SELECT 'org', 'ws1', 'claude', 's' || g, $1, $2::timestamptz - make_interval(secs => g), 'proj' FROM generate_series(1, $3::int) g`,
      [at(-120), at(-1), CANDIDATES_PER_WORKSPACE + 5]);
    await dir("org", "ws2", "only", "proj", -3);
    await dir("org", "ws3", "other", "proj", -2);
    const store = sqlAdvisorStore(asService(db));
    const since = new Date(NOW.getTime() - 2 * 3_600_000);
    const all = await store.candidates(since, 10_000, null);
    expect(all.filter((r) => r.workspaceId === "ws1")).toHaveLength(CANDIDATES_PER_WORKSPACE);
    expect(all.filter((r) => r.workspaceId === "ws1").at(-1)!.sessionId).toBe(`s${CANDIDATES_PER_WORKSPACE}`);
    expect(all.filter((r) => r.workspaceId !== "ws1").map((r) => r.sessionId).sort()).toEqual(["only", "other"]);
    expect((await store.candidates(since, 10_000, ["ws2"])).map((r) => r.sessionId)).toEqual(["only"]);
    expect(await store.candidates(since, 10_000, [])).toEqual([]);
  });

  test("no downgrade: a LOW upsert over an existing HIGH row leaves it high", async () => {
    const store = sqlAdvisorStore(asService(db));
    const row = { advisory_id: "00000000000000aa", harness: "claude", session_id: "a", peer_harness: "claude", peer_session_id: "b",
      urgency: "high" as const, kind: "concurrent_edit", artifact: "src/x/shared.ts", evidence: [] };
    expect(await store.upsert("org", "ws1", row)).toEqual({ inserted: 1, upgraded: 0, skipped: 0 });
    expect(await store.upsert("org", "ws1", { ...row, urgency: "low" })).toEqual({ inserted: 0, upgraded: 0, skipped: 1 });
    expect((await rows())[0]!.urgency).toBe("high");
    expect(await store.markDelivered("org", "ws1", row.advisory_id, { harness: "claude", sessionId: "a" })).toBe(true);
    expect(await store.markDelivered("org", "ws2", row.advisory_id, { harness: "claude", sessionId: "a" })).toBe(false);
    expect(await store.sweep()).toEqual({ expired: 0, deleted: 0 });
  });
});
