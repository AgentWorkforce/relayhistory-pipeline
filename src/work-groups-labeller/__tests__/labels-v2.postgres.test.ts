/**
 * 20261208013000 on a real, disposable loopback PostgreSQL (run on 15, 16 and 17): the full chain applies, two
 * workers racing for the last budget unit cannot both reserve, publish_v2/page_v2 serve a semantic group whole or not
 * at all, and the guarded down refuses while spend is in flight, then restores the exact prior controls surface.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import pg from "pg";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import d from "../../shared/work-groups/fixtures/v2-d-semantic-shared.json";
import { G2 } from "./support.ts";

const url = process.env.SESSION_INGEST_TEST_PG_URL;
if (process.env.SESSION_INGEST_TEST_PG_REQUIRED === "1" && !url)
  throw Error("SESSION_INGEST_TEST_PG_URL required (SESSION_INGEST_TEST_PG_REQUIRED=1)");
if (url) {
  const parsed = new URL(url);
  if (!["127.0.0.1", "localhost", "[::1]"].includes(parsed.hostname) || parsed.username !== "postgres" ||
      parsed.password || parsed.pathname !== "/postgres" || parsed.search || parsed.hash)
    throw Error("owned_loopback_fixture_required");
}

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const FILE = "20261208013000_work_group_labels_v2.sql";
const UP = read(`supabase/migrations/${FILE}`);
const DOWN = read("supabase/rollbacks/20261208013000_work_group_labels_v2.down.sql");
const STEP = `upstream:${FILE}`;
const ORG = "org-a";
const WS = "example-workspace";
const cleanup: Array<() => Promise<void>> = [];
afterEach(async () => { for (const dispose of cleanup.splice(0).reverse()) await dispose(); }, 120_000);

async function database() {
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  const name = `work_group_labels_v2_${crypto.randomUUID().replaceAll("-", "")}`;
  await admin.query(`CREATE DATABASE ${name}`);
  const target = new URL(url!);
  target.pathname = `/${name}`;
  const pool = new pg.Pool({ connectionString: target.toString(), max: 4 });
  pool.on("error", () => {});
  cleanup.push(async () => { await pool.end(); await admin.query(`DROP DATABASE ${name} WITH (FORCE)`); await admin.end(); });
  await pool.query(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await pool.query(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort()) await pool.query(read(`supabase/migrations/${file}`));
  await pool.query(read("supabase/bootstrap/session_read_api_role.sql").split("\n").filter((line) => !line.startsWith("\\")).join("\n"));
  // The raw apply has no runner ledger; the down only needs this step's own row.
  await pool.query(`CREATE TABLE sessions.__96bulls_migrations(
    name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())`);
  await pool.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)",
    [STEP, createHash("sha256").update(UP).digest("hex")]);
  return pool;
}

/**
 * TEST DATA ONLY: synthetic semantic snapshot rows written by the test superuser into an already published snapshot.
 * Every phase-2 callable body refuses semantic input until option 3 ships its own publisher; these rows stand in for
 * what that publisher would freeze. No production function writes them.
 */
async function seedSyntheticSemanticRowsForTest(pool: pg.Pool, snapshotId: string, group: any) {
  await pool.query(`INSERT INTO sessions.work_group_snapshot_semantic_groups (org_id, workspace_id, snapshot_id, group_id, expires_at, body)
    VALUES ($1,$2,$3,$4,$5::timestamptz,$6::jsonb)`, [ORG, WS, snapshotId, group.id, group.freshness.expiresAt, JSON.stringify(group)]);
  for (const member of group.members)
    await pool.query(`INSERT INTO sessions.work_group_snapshot_semantic_members (org_id, workspace_id, snapshot_id, group_id, source, session_id)
      VALUES ($1,$2,$3,$4,$5,$6)`, [ORG, WS, snapshotId, group.id, member.session.source, member.session.sessionId]);
}

const big = { calls: 1_000, inputTokens: 10_000_000, outputTokens: 1_000_000, currencyMicros: 1_000_000_000 };
const request = (id: string, workspaceCalls: number) => JSON.stringify({
  requestId: id, groupId: `group-${id}`, audienceHash: `sha256:${"a".repeat(64)}`, inputsFingerprint: `sha256:${"b".repeat(64)}`,
  modelAlias: "example-label", worst: { calls: 1, inputTokens: 4_000, outputTokens: 256, currencyMicros: 1_000 },
  ceilings: { workspace: { ...big, calls: workspaceCalls }, org: big, global: big }, variant: { minIntervalSeconds: 0, dailyMax: 12 },
});

async function waitUntilBlocked(observer: pg.Pool, waiter: number, blocker: number) {
  for (let attempt = 0; attempt < 250; attempt++) {
    const row = (await observer.query<{ blocked: boolean }>(
      "SELECT $2=ANY(pg_blocking_pids($1)) AS blocked", [waiter, blocker])).rows[0];
    if (row?.blocked) return;
    await Bun.sleep(20);
  }
  throw new Error("work_group_labels_lock_wait_not_observed");
}

describe.skipIf(!url)("work group labels v2 on actual PostgreSQL", () => {
  test("two workers racing for the last unit: exactly one reserves, the other is refused after the lock", async () => {
    const pool = await database();
    const a = await pool.connect();
    const b = await pool.connect();
    cleanup.push(async () => { a.release(true); b.release(true); });
    await a.query("SET statement_timeout='30s'; BEGIN; SET LOCAL ROLE service_role");
    await b.query("SET statement_timeout='30s'; BEGIN; SET LOCAL ROLE service_role");
    expect((await a.query("SELECT sessions.work_group_label_reserve_v1($1,$2,$3::jsonb) AS r", [ORG, WS, request("ra", 1)])).rows)
      .toEqual([{ r: "reserved" }]);
    const second = b.query("SELECT sessions.work_group_label_reserve_v1($1,$2,$3::jsonb) AS r", [ORG, WS, request("rb", 1)]);
    await waitUntilBlocked(pool, b.processID, a.processID);
    await a.query("COMMIT");
    expect((await second).rows).toEqual([{ r: "budget" }]);
    await b.query("COMMIT");
    expect((await pool.query("SELECT request_id, status FROM sessions.work_group_label_reservations")).rows)
      .toEqual([{ request_id: "ra", status: "reserved" }]);
  }, 120_000);

  test("publish_v2/page_v2: the semantic group is served whole to a full viewer and omitted for a partial one", async () => {
    const pool = await database();
    for (const session of ["session-a", "session-b"]) {
      await pool.query(
        `INSERT INTO sessions.session_index (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
          storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
         VALUES($1,$2,'synthetic',$3,'machine','user',now(),now(),'s3','bucket','manifest-'||$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
        [ORG, WS, session]);
      await pool.query("INSERT INTO sessions.session_directory (org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES($1,$2,'synthetic',$3,now(),now())", [ORG, WS, session]);
      for (const user of session === "session-b" ? ["full"] : ["full", "partial"])
        await pool.query("INSERT INTO sessions.session_directory_users (org_id,workspace_id,harness,session_id,user_id,last_activity_at) VALUES($1,$2,'synthetic',$3,$4,now())", [ORG, WS, session, user]);
    }
    const semantic = { ...d.groups.find((g) => g.kind === "semantic")!, freshness: {
      through: new Date().toISOString(), generatedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 3_600_000).toISOString() } };
    const page = { contract: "session-intel-work-groups/1", workspace: WS, snapshotId: "snap-pg", asOf: new Date().toISOString(),
      sourceCoverage: [], groups: [], nextCursor: null };
    const client = await pool.connect();
    cleanup.push(async () => client.release(true));
    // Every caller, the owner included, is refused semantic input before any write; then the empty path publishes and the
    // semantic group is added as synthetic test rows.
    for (const role of ["service_role", null]) {
      await client.query(role ? "BEGIN; SET LOCAL ROLE service_role" : "BEGIN");
      for (const semanticInput of [JSON.stringify([semantic]), null, JSON.stringify({})]) {
        await client.query("SAVEPOINT s");
        await expect(client.query("SELECT sessions.work_groups_publish_v2($1,$2,$3::jsonb,$4::jsonb)",
          [ORG, WS, JSON.stringify(page), semanticInput])).rejects.toMatchObject({ code: "0A000" });
        await client.query("ROLLBACK TO SAVEPOINT s");
      }
      await client.query("ROLLBACK");
    }
    expect((await pool.query("SELECT count(*)::int AS n FROM sessions.work_group_snapshots")).rows).toEqual([{ n: 0 }]);
    await client.query("BEGIN; SET LOCAL ROLE service_role");
    await client.query("SELECT sessions.work_groups_publish_v2($1,$2,$3::jsonb,'[]'::jsonb)", [ORG, WS, JSON.stringify(page)]);
    await client.query("COMMIT");
    await seedSyntheticSemanticRowsForTest(pool, "snap-pg", semantic);
    const read = async (viewer: string) => {
      await client.query("BEGIN; SET LOCAL ROLE bulls96_read_api");
      await client.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [ORG, WS]);
      const row = (await client.query("SELECT groups, labels_state FROM sessions.work_groups_page_v2($1,$2,$3,NULL,NULL,50)", [ORG, WS, viewer])).rows[0];
      await client.query("ROLLBACK");
      return row;
    };
    expect(await read("full")).toEqual({ groups: [semantic], labels_state: "off" });
    expect(await read("partial")).toEqual({ groups: [], labels_state: "off" });
  }, 120_000);

  test("label write vs erase: either order leaves no label row (shared workspace key and share locks)", async () => {
    const pool = await database();
    for (const session of ["session-c", "session-d"]) {
      await pool.query(
        `INSERT INTO sessions.session_index (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
          storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
         VALUES($1,$2,'synthetic',$3,'machine','user',now(),now(),'s3','bucket','manifest-'||$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
        [ORG, WS, session]);
      await pool.query("INSERT INTO sessions.session_directory (org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES($1,$2,'synthetic',$3,now(),now())", [ORG, WS, session]);
      await pool.query("INSERT INTO sessions.session_directory_users (org_id,workspace_id,harness,session_id,user_id,last_activity_at) VALUES($1,$2,'synthetic',$3,'viewer',now())", [ORG, WS, session]);
    }
    for (const feature of ["work_groups", "work_group_labels"]) {
      await pool.query("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global',$1,true,'test')", [feature]);
      await pool.query("INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,$3,true,'test')", [ORG, WS, feature]);
    }
    const audience = [{ source: "synthetic", sessionId: "session-c" }, { source: "synthetic", sessionId: "session-d" }];
    const publish = async (id: string) => {
      const page = { contract: "session-intel-work-groups/1", workspace: WS, snapshotId: id, asOf: new Date().toISOString(),
        sourceCoverage: [], groups: [G2], nextCursor: null };
      await pool.query("SELECT sessions.work_groups_publish_v2($1,$2,$3::jsonb,'[]'::jsonb)", [ORG, WS, JSON.stringify(page)]);
    };
    const label = async () => {
      const fence = (await pool.query("SELECT sessions.work_group_label_fence_v1($1,$2,$3,$4::jsonb) AS f", [ORG, WS, G2.id, JSON.stringify(audience)])).rows[0].f;
      return JSON.stringify({ groupId: G2.id, audienceHash: `sha256:${"c".repeat(64)}`, audience, inputsFingerprint: `sha256:${"d".repeat(64)}`,
        outcome: "budget", controlGeneration: fence.controlGeneration, memberState: fence.members.map(({ live: _l, ...m }: any) => m) });
    };
    const erase = "UPDATE sessions.session_directory SET deleted_at=now(), search_text='' WHERE session_id='session-c'";
    const labels = async () => (await pool.query("SELECT count(*)::int AS n FROM sessions.work_group_labels")).rows[0].n;
    const a = await pool.connect();
    const b = await pool.connect();
    cleanup.push(async () => { a.release(true); b.release(true); });
    await a.query("SET statement_timeout='30s'");
    await b.query("SET statement_timeout='30s'");

    // Erase first (uncommitted): the write waits on the shared key, then sees the tombstone and refuses.
    await publish("race-1");
    const first = await label();
    await a.query("BEGIN"); await a.query(erase);
    const write = b.query("SELECT sessions.work_group_labels_write_v1($1,$2,$3::jsonb) AS r", [ORG, WS, first]);
    await waitUntilBlocked(pool, b.processID, a.processID);
    await a.query("COMMIT");
    expect((await write).rows).toEqual([{ r: false }]);
    expect(await labels()).toBe(0);

    // Write first (uncommitted): the erase waits on the share lock, then deletes the committed row in its transaction.
    await pool.query("UPDATE sessions.session_directory SET deleted_at=NULL WHERE session_id='session-c'");
    await publish("race-2");
    const second = await label();
    await b.query("BEGIN");
    expect((await b.query("SELECT sessions.work_group_labels_write_v1($1,$2,$3::jsonb) AS r", [ORG, WS, second])).rows).toEqual([{ r: true }]);
    await a.query("BEGIN");
    const erasing = a.query(erase);
    await waitUntilBlocked(pool, a.processID, b.processID);
    await b.query("COMMIT");
    await erasing;
    await a.query("COMMIT");
    expect(await labels()).toBe(0);
  }, 180_000);

  test("a REPEATABLE READ eraser whose snapshot predates committed derived rows aborts (40001); its fresh retry leaves none", async () => {
    const pool = await database();
    for (const session of ["session-c", "session-d"]) {
      await pool.query(
        `INSERT INTO sessions.session_index (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
          storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
         VALUES($1,$2,'synthetic',$3,'machine','user',now(),now(),'s3','bucket','manifest-'||$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
        [ORG, WS, session]);
      await pool.query("INSERT INTO sessions.session_directory (org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES($1,$2,'synthetic',$3,now(),now())", [ORG, WS, session]);
      await pool.query("INSERT INTO sessions.session_directory_users (org_id,workspace_id,harness,session_id,user_id,last_activity_at) VALUES($1,$2,'synthetic',$3,'viewer',now())", [ORG, WS, session]);
    }
    for (const feature of ["work_groups", "work_group_labels"]) {
      await pool.query("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global',$1,true,'test')", [feature]);
      await pool.query("INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,$3,true,'test')", [ORG, WS, feature]);
    }
    const audience = [{ source: "synthetic", sessionId: "session-c" }, { source: "synthetic", sessionId: "session-d" }];
    const evidence = (sessionId: string) => ({ kind: "recorded_summary", session: { source: "synthetic", sessionId },
      summaryVersion: "2000-01-01T00:00:00Z", summarySha256: `sha256:${"e".repeat(64)}`, candidateFingerprint: `sha256:${"f".repeat(64)}` });
    const semantic = { id: "wg_semantic_race", kind: "semantic", evidence: [evidence("session-c"), evidence("session-d")],
      outcome: { state: "unknown", reason: null, evidence: [] }, decisions: [], ownerSessions: [], state: "unknown", memberCount: 2,
      members: ["session-c", "session-d"].map((sessionId) => ({ session: { source: "synthetic", sessionId }, displayName: null,
        registrationRef: null, membershipEvidence: [evidence(sessionId)], role: "unknown", presence: null, lifecycle: "ended",
        outcome: "unknown", humanDecision: "unknown", membershipOrigin: "semantic", confidence: { score: 0.9, version: "v1" } })),
      edges: [], pullRequests: [], confidence: { score: 0.9, version: "v1" },
      freshness: { through: new Date().toISOString(), generatedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 3_600_000).toISOString() } };
    // The production publisher (exact group plus eligible frozen labels, with the generation bump), then the semantic
    // group as synthetic test rows in the same committed snapshot.
    const publish = async (id: string) => {
      await pool.query("SELECT sessions.work_groups_publish_v2($1,$2,$3::jsonb,'[]'::jsonb)", [ORG, WS,
        JSON.stringify({ contract: "session-intel-work-groups/1", workspace: WS, snapshotId: id, asOf: new Date().toISOString(),
          sourceCoverage: [], groups: [G2], nextCursor: null })]);
      await seedSyntheticSemanticRowsForTest(pool, id, semantic);
    };
    const writeLabel = async () => {
      const fence = (await pool.query("SELECT sessions.work_group_label_fence_v1($1,$2,$3,$4::jsonb) AS f", [ORG, WS, G2.id, JSON.stringify(audience)])).rows[0].f;
      return (await pool.query("SELECT sessions.work_group_labels_write_v1($1,$2,$3::jsonb) AS r", [ORG, WS, JSON.stringify({
        groupId: G2.id, audienceHash: `sha256:${"c".repeat(64)}`, audience, inputsFingerprint: `sha256:${"d".repeat(64)}`,
        outcome: "budget", controlGeneration: fence.controlGeneration, memberState: fence.members.map(({ live: _l, ...m }: any) => m) })])).rows[0].r;
    };
    const erase = "UPDATE sessions.session_directory SET deleted_at=now(), search_text='' WHERE session_id='session-c'";
    const derivedFromFreshConnection = async () => {
      const fresh = new pg.Client({ connectionString: (pool as any).options.connectionString });
      await fresh.connect();
      try {
        return (await fresh.query(`SELECT
          (SELECT count(*)::int FROM sessions.work_group_labels WHERE audience @> '[{"source":"synthetic","sessionId":"session-c"}]') AS labels,
          (SELECT count(*)::int FROM sessions.work_group_snapshot_labels WHERE audience @> '[{"source":"synthetic","sessionId":"session-c"}]') AS frozen,
          (SELECT count(*)::int FROM sessions.work_group_snapshot_semantic_members WHERE session_id='session-c') AS semantic,
          (SELECT count(*)::int FROM sessions.work_group_members WHERE session_id='session-c') AS v1_members`)).rows[0];
      } finally { await fresh.end(); }
    };

    await publish("rr-0");
    const eraser = await pool.connect();
    cleanup.push(async () => eraser.release(true));
    await eraser.query("SET statement_timeout='30s'");
    // The eraser's REPEATABLE READ snapshot is established before the label and its publication commit.
    await eraser.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
    await eraser.query("SELECT count(*) FROM sessions.work_group_labels");
    expect(await writeLabel()).toBe(true);
    await publish("rr-1");
    const before = await derivedFromFreshConnection();
    expect(before.labels).toBe(1);
    expect(before.frozen).toBeGreaterThanOrEqual(1);
    expect(before.semantic).toBeGreaterThanOrEqual(1);
    await expect(eraser.query(erase)).rejects.toMatchObject({ code: "40001" });
    await eraser.query("ROLLBACK");
    expect((await derivedFromFreshConnection()).labels).toBe(1); // the refused erase changed nothing

    // The retry runs in a fresh REPEATABLE READ transaction, as a serialization failure requires.
    let attempts = 0;
    for (;;) {
      attempts++;
      try {
        await eraser.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
        await eraser.query(erase);
        await eraser.query("COMMIT");
        break;
      } catch (error) {
        await eraser.query("ROLLBACK");
        if ((error as { code?: string }).code !== "40001" || attempts >= 3) throw error;
      }
    }
    expect(attempts).toBe(1);
    // A committed erase implies every derived row naming the session is gone, seen from a fresh connection with no
    // later write of any kind.
    expect(await derivedFromFreshConnection()).toEqual({ labels: 0, frozen: 0, semantic: 0, v1_members: 0 });
  }, 180_000);

  test("control change vs label write: in-flight disable, disable/re-enable, write-first and an older RR writer snapshot", async () => {
    const pool = await database();
    for (const session of ["session-c", "session-d"]) {
      await pool.query(
        `INSERT INTO sessions.session_index (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
          storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
         VALUES($1,$2,'synthetic',$3,'machine','user',now(),now(),'s3','bucket','manifest-'||$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
        [ORG, WS, session]);
      await pool.query("INSERT INTO sessions.session_directory (org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES($1,$2,'synthetic',$3,now(),now())", [ORG, WS, session]);
      await pool.query("INSERT INTO sessions.session_directory_users (org_id,workspace_id,harness,session_id,user_id,last_activity_at) VALUES($1,$2,'synthetic',$3,'viewer',now())", [ORG, WS, session]);
    }
    for (const feature of ["work_groups", "work_group_labels"]) {
      await pool.query("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global',$1,true,'test')", [feature]);
      await pool.query("INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,$3,true,'test')", [ORG, WS, feature]);
    }
    const audience = [{ source: "synthetic", sessionId: "session-c" }, { source: "synthetic", sessionId: "session-d" }];
    let n = 0;
    const publish = () => pool.query("SELECT sessions.work_groups_publish_v2($1,$2,$3::jsonb,'[]'::jsonb)", [ORG, WS,
      JSON.stringify({ contract: "session-intel-work-groups/1", workspace: WS, snapshotId: `ctl-${++n}`, asOf: new Date().toISOString(),
        sourceCoverage: [], groups: [G2], nextCursor: null })]);
    const capture = async () => {
      const fence = (await pool.query("SELECT sessions.work_group_label_fence_v1($1,$2,$3,$4::jsonb) AS f", [ORG, WS, G2.id, JSON.stringify(audience)])).rows[0].f;
      return JSON.stringify({ groupId: G2.id, audienceHash: `sha256:${"c".repeat(64)}`, audience, inputsFingerprint: `sha256:${"d".repeat(64)}`,
        outcome: "budget", controlGeneration: fence.controlGeneration, memberState: fence.members.map(({ live: _l, ...m }: any) => m) });
    };
    const WRITE = "SELECT sessions.work_group_labels_write_v1($1,$2,$3::jsonb) AS r";
    const DISABLE = "UPDATE sessions.session_intel_controls SET enabled=false WHERE feature='work_group_labels' AND scope='workspace'";
    const ENABLE = "UPDATE sessions.session_intel_controls SET enabled=true WHERE feature='work_group_labels' AND scope='workspace'";
    const durable = async () => {
      const fresh = new pg.Client({ connectionString: (pool as any).options.connectionString });
      await fresh.connect();
      try {
        return (await fresh.query(`SELECT (SELECT count(*)::int FROM sessions.work_group_labels) AS labels,
          (SELECT count(*)::int FROM sessions.work_group_snapshot_labels) AS frozen`)).rows[0];
      } finally { await fresh.end(); }
    };
    const reset = async () => {
      await pool.query("TRUNCATE sessions.work_group_labels, sessions.work_group_snapshot_labels");
      await pool.query(ENABLE);
      await publish();
    };
    const a = await pool.connect();
    const b = await pool.connect();
    cleanup.push(async () => { a.release(true); b.release(true); });
    await a.query("SET statement_timeout='30s'");
    await b.query("SET statement_timeout='30s'");

    // 1. Disable in flight (uncommitted) when the response lands: the write waits on the control row, then refuses.
    await reset();
    let label = await capture();
    await a.query("BEGIN"); await a.query(DISABLE);
    const waiting = b.query(WRITE, [ORG, WS, label]);
    await waitUntilBlocked(pool, b.processID, a.processID);
    await a.query("COMMIT");
    expect((await waiting).rows).toEqual([{ r: false }]);
    expect(await durable()).toEqual({ labels: 0, frozen: 0 });

    // 2. Disable and re-enable during the call: same booleans, new generation, refused; a republish derives nothing.
    await reset();
    label = await capture();
    await pool.query(DISABLE); await pool.query(ENABLE);
    expect((await b.query(WRITE, [ORG, WS, label])).rows).toEqual([{ r: false }]);
    await publish();
    expect(await durable()).toEqual({ labels: 0, frozen: 0 });

    // 3. Write first (uncommitted): the disable waits for the write to commit; the committed row belongs to the old
    //    generation, so a republish under the new generation attaches nothing and nothing is served.
    await reset();
    label = await capture();
    await b.query("BEGIN");
    expect((await b.query(WRITE, [ORG, WS, label])).rows).toEqual([{ r: true }]);
    await a.query("BEGIN");
    const disabling = a.query(DISABLE);
    await waitUntilBlocked(pool, a.processID, b.processID);
    await b.query("COMMIT");
    await disabling; await a.query("COMMIT");
    await pool.query(ENABLE);
    await publish();
    expect(await durable()).toEqual({ labels: 1, frozen: 0 });

    // 4. A REPEATABLE READ writer whose snapshot predates a committed disable: the locking read fails (40001 inside the
    //    writer), the write refuses and commits nothing; verified from a fresh connection.
    await reset();
    label = await capture();
    await b.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
    await b.query("SELECT count(*) FROM sessions.work_group_labels");
    await pool.query(DISABLE);
    expect((await b.query(WRITE, [ORG, WS, label])).rows).toEqual([{ r: false }]);
    await b.query("COMMIT");
    expect(await durable()).toEqual({ labels: 0, frozen: 0 });
  }, 180_000);

  test("the down refuses while spend is unknown, then restores the exact 20261206210000 controls surface; up re-applies", async () => {
    const pool = await database();
    const controlsBefore = (await pool.query("SELECT prosrc FROM pg_proc WHERE oid='sessions.session_intel_controls_v1(text,text)'::regprocedure")).rows[0];
    const c = await pool.connect();
    cleanup.push(async () => c.release(true));
    await c.query("BEGIN; SET LOCAL ROLE service_role");
    await c.query("SELECT sessions.work_group_label_reserve_v1($1,$2,$3::jsonb)", [ORG, WS, request("ra", 5)]);
    await c.query("SELECT sessions.work_group_label_settle_v1($1,$2,'ra','unknown',NULL,'unknown')", [ORG, WS]);
    await c.query("COMMIT");
    await expect(c.query(DOWN)).rejects.toMatchObject({ code: "55000", message: expect.stringContaining("in flight or unknown") });
    await c.query("ROLLBACK");
    await c.query("UPDATE sessions.work_group_label_reservations SET status='settled', settled_at=now()");
    await c.query(DOWN);
    expect((await pool.query("SELECT to_regclass('sessions.work_group_labels') IS NULL AS gone, to_regprocedure('sessions.work_groups_page_v2(text,text,text,text,text,integer)') IS NULL AS reader_gone")).rows)
      .toEqual([{ gone: true, reader_gone: true }]);
    const after = (await pool.query("SELECT prosrc FROM pg_proc WHERE oid='sessions.session_intel_controls_v1(text,text)'::regprocedure")).rows[0];
    expect(after.prosrc).not.toContain("work_group_labels");
    expect(after.prosrc).toBe(read("supabase/migrations/20261206210000_work_groups.sql").match(/AS \$controls\$([\s\S]*?)\$controls\$/)![1]);
    expect(controlsBefore.prosrc).toContain("work_group_labels");
    expect((await pool.query("SELECT count(*)::int AS n FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([{ n: 0 }]);
    await pool.query(UP);
    expect((await pool.query("SELECT to_regclass('sessions.work_group_labels') IS NOT NULL AS back")).rows).toEqual([{ back: true }]);
  }, 180_000);
});
