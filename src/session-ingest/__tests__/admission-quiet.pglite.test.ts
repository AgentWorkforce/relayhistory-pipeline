/**
 * admission-quiet-dry against the full migrated schema in pglite: real buffered uploads through the ingest route
 * (batches, claim attempts, stage intents, outbox), then test-only owner edits of their times and test-only rows
 * (triggers off, so no ledger side effect) for each rule, the lander's controls among them (a resumed claim attempt
 * after the stop, a replaced outbox or stage row); both reads run for real in REPEATABLE READ READ ONLY transactions,
 * with a change landed between them where the rule needs one. Then backlogOpsRun end to end (OIDC/STS, Cloudflare
 * and GitHub mocked, the stop deploy's readback on disk, the tool in-process against pglite): an idle org under a
 * generic readback is refused, and the receipt and every log line never contain an org id.
 */
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { backlogOpsRun, type ChildSpec } from "../../../scripts/backlog-ops.ts";
import { SCHEMA_RELEASE as P } from "../../hoopdb/schema-release-contract.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { sqlLedger } from "../ledger-sql.ts";
import { BACKLOG_OPS_STOP_READBACK_STATUS, countsOnly } from "../backlog-ops.ts";
import { PRIVATE_INGEST_RELEASE } from "../private-ingest-release.ts";
import { admissionQuietInbox, admissionQuietMain, admissionQuietRead, type QuietSql } from "../admission-quiet.ts";
import { tombstoneInbox } from "../async-admission.ts";
import { objectKey } from "../../shared/vendor.ts";
import { DELIVERY_MAPPING_VERSION } from "../vendor/delivery/delivery-contracts.ts";
import { deliveryAccount } from "../vendor/delivery/prepare.ts";
import { TURN_KIND, TURN_ORIGIN_ID, turnRecordId } from "../turns.ts";
import { scratchStore } from "./support.ts";

setDefaultTimeout(300000);
const root = join(import.meta.dir, "../../.."), generation = "4".repeat(64), epoch = "1".repeat(64), identity = "c".repeat(64), baseline = "a".repeat(64);
// Test fixtures only.
const ORG = "00000000-0000-4000-8000-0000000000a1", OTHER_ORG = "00000000-0000-4000-8000-0000000000b2";
const TENANT = { orgId: ORG, workspaceId: "ws-a", userId: "user-1" };
const SESSION = "5e551011-fa11-4ce5-9d00-0000000000c3";
const open: Array<() => unknown> = [];
afterEach(async () => { for (const close of open.splice(0).reverse()) await close(); });

async function fixture() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(() => db.close());
  const read = (p: string) => readFileSync(join(root, p), "utf8");
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  for (const f of readdirSync(join(root, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort()) await db.exec(read("supabase/migrations/" + f));
  await db.exec(read("supabase/bootstrap/session_read_api_role.sql").split("\n").filter((l) => !l.startsWith("\\")).join("\n"));
  await db.exec("CREATE TABLE sessions.__96bulls_role_validation(name text PRIMARY KEY,generation text,status text);INSERT INTO sessions.__96bulls_role_validation VALUES('session_directory_search_worker','" + generation + "','pass')");
  const owner = async (name: string, p: unknown) => (await db.query("SELECT sessions." + name + "($1::jsonb) AS r", [JSON.stringify(p)])).rows[0];
  await owner("ingest_lazy_policy_set", { baselineMode: "lazy-current", generation, sourceIdentitySha256: identity, controlEpoch: epoch, privacyBaselineSha256: baseline,
    retentionContractSha256: "b".repeat(64), sourceProofSha256: "d".repeat(64), validUntil: new Date(Date.now() + 3600000).toISOString(), issuer: "relayhistory-cloud" });
  await owner("ingest_receipt_seat_initialize", { protocol: "delivery-acceptance-floor-v1", controlEpoch: epoch, capturedAt: "2026-11-04T00:00:00.000000Z",
    sourceSequences: ["sessions.delivery_catalog_acceptance_seq", "sessions.delivery_projection_acceptance_seq"].map((sequenceRegclass, i) => ({ sequenceRegclass,
      sequenceOid: String(i + 1), allocatedHighWater: "9007199254740993", isCalled: true, incrementBy: "1", cycle: false })),
    allocatedHighWater: "9007199254740993", generation, sourceIdentitySha256: identity, sourceProofSha256: "d".repeat(64) });
  const run = async (s: string, p: unknown[] = []) => {
    await db.exec("BEGIN;SET LOCAL ROLE bulls96_session_ingest");
    try { const r = await db.query(s, p as never); await db.exec("COMMIT"); return r as never; } catch (e) { await db.exec("ROLLBACK"); throw e; }
  };
  const ledger = sqlLedger(run, { acceptanceMode: "buffered", expectedGeneration: generation });
  const fs = scratchStore(); open.push(fs.done);
  await db.query("INSERT INTO sessions.ingest_frozen_source_completeness(source_identity_sha256,control_epoch,privacy_baseline_sha256,org_count,record_rows,manifest_sha256,neon_snapshot) VALUES($1,$2,$3,0,0,$4,'{}')",
    [identity, epoch, baseline, "e".repeat(64)]);
  const { createIngestApp } = await import("../app.ts");
  const app = createIngestApp({ identify: () => ({ ...TENANT, scopes: ["rth:sync"] }), deliver: { ledger, acceptanceMode: "buffered" as const, target: { store: fs.store, keyRoot: "96bulls" } },
    log: () => {}, custodySource: "frozen-supabase" });
  let serial = 0;
  /** One accepted buffered turn batch through the real ingest route (ingest_batches, stage intents, outbox). */
  async function upload(turns = 2) {
    const batchId = "b-" + (++serial);
    const records = Array.from({ length: turns }, (_, i) => {
      const record_id = turnRecordId(TENANT.workspaceId, "claude", SESSION, serial * 10 + i), revision = 1_793_000_000_000_000 + serial * 100 + i;
      return { schema_version: 1 as const, origin_id: TURN_ORIGIN_ID, record_id, revision_id: `turnrev:${record_id.slice(5)}:${revision}`, revision, kind: TURN_KIND as never,
        source: "claude", session_id: SESSION, operation: "upsert" as const,
        payload: { id: `${String(serial * 100 + i).padStart(8, "0")}-aaaa-4bbb-8ccc-dddddddddddd`, org_id: TENANT.orgId, workspace_id: TENANT.workspaceId, source: "claude",
          session_id: SESSION, turn_index: serial * 10 + i, session_owner: "user-1", role: "user", content: `turn ${i}`, actor_name: "Ada", actor_role: "owner", metadata_json: "{}",
          ts: "2026-11-05T12:00:00.123Z", tagged: true } };
    });
    const b = { schema_version: 1 as const, origin_id: TURN_ORIGIN_ID, batch_id: batchId, job_id: "relayhistory-turns", generation: 1, destination_id: "relayhistory",
      instance_id: "relayhistory-api", account_id: await deliveryAccount(TENANT), mapping_version: DELIVERY_MAPPING_VERSION, records };
    const r = await app.request("/v1/turns/batches", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ protocolVersion: 1, batch: b }) });
    if (r.status !== 200) throw new Error("upload " + r.status);
    return batchId;
  }
  /** Test-only owner SQL with triggers (and FK triggers) off, so a time edit or a synthetic row has no ledger side effect. */
  const raw = async (sql: string, params: unknown[] = []) => {
    await db.exec("SET session_replication_role = replica");
    try { await db.query(sql, params as never); } finally { await db.exec("SET session_replication_role = origin"); }
  };
  /** A synthetic batch of `org` (test-only): claimed/committed `ago` seconds before now (committed null = pending). */
  const batch = (org: string, id: string, claimedAgoS: number, committedAgoS: number | null) => raw(
    `INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,claimed_at,committed_at)
     VALUES($1,'ws-z','origin-z',$2,'user-z',$3,$4,$5,now() - make_interval(secs => $6::int),
            CASE WHEN $7::int IS NULL THEN NULL ELSE now() - make_interval(secs => $7::int) END)`,
    [org, id, "a".repeat(64), "rhr_" + "b".repeat(64), committedAgoS === null ? "pending" : "committed", claimedAgoS, committedAgoS]);
  const outbox = (org: string, id: string) => raw(
    `INSERT INTO sessions.ingest_buffer_outbox(org_id,workspace_id,origin_id,batch_id,user_id,digest,active_stage_token,state) VALUES($1,'ws-z','origin-z',$2,'user-z',$3,NULL,'erased')`,
    [org, id, "a".repeat(64)]);
  const stage = (org: string, id: string) => raw(
    `INSERT INTO sessions.ingest_stage_intents(stage_token,claim_token,org_id,workspace_id,user_id,origin_id,batch_id,digest,stage_key,stage_sha256,stage_bytes,group_ordinals,reset_epoch,expires_at)
     VALUES(gen_random_uuid(),gen_random_uuid(),$1,'ws-z','user-z','origin-z',$2,$3,'test/' || gen_random_uuid(),$3,1,'[]'::jsonb,0,now() + interval '1 hour')`,
    [org, id, "a".repeat(64)]);
  /** A claim attempt (test-only): a copy of a real attempt row under a new token, for `org`'s batch `id` and its key (a resume). */
  const attempt = (org: string, id: string) => raw(
    `INSERT INTO sessions.ingest_claim_attempts
     SELECT (jsonb_populate_record(NULL::sessions.ingest_claim_attempts,
       to_jsonb(a) || jsonb_build_object('claim_token', gen_random_uuid(), 'org_id', $1::text, 'batch_id', $2::text,
         'workspace_id', coalesce((SELECT b.workspace_id FROM sessions.ingest_batches AS b WHERE b.org_id = $1 AND b.batch_id = $2 LIMIT 1), a.workspace_id),
         'origin_id', coalesce((SELECT b.origin_id FROM sessions.ingest_batches AS b WHERE b.org_id = $1 AND b.batch_id = $2 LIMIT 1), a.origin_id)))).*
       FROM sessions.ingest_claim_attempts AS a ORDER BY a.claim_token LIMIT 1`, [org, id]);
  const sql: QuietSql = { query: (text, params) => db.query(text, params as never) as never };
  return { db, upload, raw, batch, outbox, stage, attempt, sql, store: fs.store };
}

type Fixture = Awaited<ReturnType<typeof fixture>>;
const H = 3600;
/** Real uploads for ORG, then their times moved: claimed and committed 2 h ago, before a stop 1 h ago. */
async function quietOrg(f: Fixture) {
  await f.upload(2); await f.upload(1);
  await f.raw("UPDATE sessions.ingest_batches SET claimed_at = now() - interval '2 hours', committed_at = now() - interval '2 hours' WHERE org_id = $1", [ORG]);
  await f.raw("UPDATE sessions.ingest_buffer_outbox SET created_at = now() - interval '2 hours' WHERE org_id = $1", [ORG]);
  await f.raw("UPDATE sessions.ingest_stage_intents SET created_at = now() - interval '2 hours' WHERE org_id = $1", [ORG]);
}
const stopAt = () => Date.now() - H * 1000;

/** A tool clock from the real time that a sleep advances (no real wait), so the measured gap is the full window. */
const fakeClock = () => { let t = Date.now(); return { now: () => t, sleep: async (ms: number) => { t += ms; } }; };

/**
 * The tool body on pglite: all three SQL reads for real; `between` lands before SQL 2. No real sleep. `inbox(org, list)`
 * answers each LIST (list 0 or 1); by default the real admissionQuietInbox over the fixture's scratch store.
 */
async function quiet(f: Fixture, orgs: string[], between: () => Promise<unknown> = async () => {},
  inbox?: (org: string, list: number) => Promise<number>, beforeRead3: () => Promise<unknown> = async () => {}, stop: number = stopAt()) {
  let reads = 0, lists = 0;
  const out = await admissionQuietMain(["--dry-run", "--bucket", "test-locker-bucket", "--region", "us-east-1", "--stop-at-ms", String(stop),
    "--quiet-seconds", "300", "--statement-timeout-ms", "60000", ...orgs.flatMap((o) => ["--org", o])], JSON.stringify({ dbUrl: "postgresql://unused" }),
  { ...fakeClock(), connect: async () => { ++reads; if (reads === 2) await between(); if (reads === 3) await beforeRead3(); return f.sql; },
    inbox: async (_args, org) => { const list = Math.floor(lists++ / orgs.length); return inbox ? inbox(org, list) : admissionQuietInbox(f.store, org); } });
  return { code: out.code, s: JSON.parse(out.line) };
}
/** An org's admission inbox attempt object (a pending admission: over 256 bytes at an attempt key). */
const inboxKey = (org: string, n: number) =>
  `96bulls/.admission-inbox/${org}/v1/ws=ws-a/m=srv_1/r=${"c".repeat(64)}/a=${String(n).padStart(15, "0")}-0123456789abcdef.ndjson.zst`;
/** stop_at + s seconds, as seconds before now (the fixture's batch/raw helpers take ages). */
const afterStop = (s: number) => H - s;

test("both reads on the migrated schema: real uploads before the stop are quiet; an in-flight finisher passes; per org, keyed by position", async () => {
  const f = await fixture();
  await quietOrg(f);
  const r = await admissionQuietRead(f.sql, [ORG, OTHER_ORG].sort(), stopAt(), 60000);
  expect(r.orgs[0]!.outbox).toBeGreaterThan(0);
  expect(r.orgs[0]!.stage).toBeGreaterThan(0);
  expect(r.orgs[0]!.attempts).toBeGreaterThan(0);
  expect(r.orgs[0]!.outbox_fp).not.toBe("0");
  expect(r.orgs[1]).toMatchObject({ claims_after_stop: 0, outbox: 0, outbox_fp: "0", stage: 0, attempts: 0, outbox_after_stop: 0, last_activity_ms: null });
  expect(r.orgs[0]!.last_activity_ms).toBeLessThan(stopAt());
  expect(Math.abs(r.nowMs - Date.now())).toBeLessThan(60_000);
  const strict = await quiet(f, [ORG, OTHER_ORG]);
  expect([strict.code, strict.s.gate, strict.s.guarantee]).toEqual([0, "quiet_observation", "observed_quiet"]);
  // A finisher: claimed before the stop, committed 30 s after it, its outbox row and stage intent created at its commit.
  await f.batch(ORG, "inflight", 2 * H, afterStop(30));
  await f.outbox(ORG, "inflight"); await f.stage(ORG, "inflight"); await f.attempt(ORG, "inflight");
  await f.raw("UPDATE sessions.ingest_buffer_outbox SET created_at = now() - make_interval(secs => $1::int) WHERE batch_id = 'inflight'", [afterStop(31)]);
  await f.raw("UPDATE sessions.ingest_stage_intents SET created_at = now() - make_interval(secs => $1::int) WHERE batch_id = 'inflight'", [afterStop(29)]);
  const ok = await quiet(f, [ORG, OTHER_ORG]);
  expect([ok.code, ok.s.verdict, ok.s.guarantee, ok.s.orgs, Object.keys(ok.s.org_results)]).toEqual([0, "pass", "observed_quiet_settle", 2, ["org_1", "org_2"]]);
  expect(ok.s.org_results.org_1).toMatchObject({ verdict: "pass", guarantee: "observed_quiet_settle", claims_after_stop: 0, commits_after_stop: 1, inflight_finishers: 1,
    late_finishers: 0, finishers_multi_attempt: 0, commits_after_read1: 0, committed_same: true, batches_same: true,
    activity_after_stop: 0, outbox_same: true, stage_same: true, attempts_same: true, uncommitted_recent: 0 });
  expect(ok.s.org_results.org_2.guarantee).toBe("observed_quiet");
  expect(JSON.stringify(ok.s)).not.toMatch(/strict/u);
  expect(ok.s.org_results.org_1.outbox_r1).toBe(r.orgs[0]!.outbox + 1);
  expect(ok.s.org_results.org_2).toMatchObject({ verdict: "pass", outbox_r1: 0, stage_r1: 0, attempts_r1: 0, last_activity_ms: null });
  expect(ok.s.gap_ms).toBeGreaterThanOrEqual(300_000);
  expect(countsOnly(ok.s)).toEqual(ok.s);
  const line = JSON.stringify(ok.s);
  for (const id of [ORG, OTHER_ORG, "0000000000a1", "0000000000b2", "ws-a", "user-1", "b-1"]) expect(line).not.toContain(id);
});

test("both reads on the migrated schema: a real upload after the stop fails (a claim after it, outbox, stages and attempts moved)", async () => {
  const f = await fixture();
  await quietOrg(f);
  const r = await quiet(f, [ORG], () => f.upload(1));
  expect([r.code, r.s.verdict, r.s.org_results.org_1.reason, r.s.org_results.org_1.claims_after_stop]).toEqual([1, "fail", "claim_after_stop", 1]);
  expect(r.s.org_results.org_1.outbox_r2).toBe(r.s.org_results.org_1.outbox_r1 + 1);
  expect([r.s.org_results.org_1.stage_same, r.s.org_results.org_1.attempts_same]).toEqual([false, false]);
});

test("the lander's control: a resumed claim attempt after the stop fails, between the reads or before read 1 (also on a stale batch)", async () => {
  const f = await fixture();
  await quietOrg(f);
  // Between the reads, a new attempt on a batch claimed and committed before the stop (no other trace): attempts moved.
  const between = await quiet(f, [ORG], () => f.attempt(ORG, "b-1"));
  expect([between.code, between.s.org_results.org_1.reason, between.s.org_results.org_1.attempts_same]).toEqual([1, "attempts_moved", false]);
  expect((await quiet(f, [ORG])).code).toBe(0);
  // Before read 1, a resume of a batch claimed before the stop and still open: its stage intent is after the stop.
  await f.batch(ORG, "resumed", 2 * H, null);
  await f.attempt(ORG, "resumed"); await f.stage(ORG, "resumed");
  const open = await quiet(f, [ORG]);
  expect([open.code, open.s.org_results.org_1.reason, open.s.org_results.org_1.activity_after_stop, open.s.org_results.org_1.uncommitted_recent]).toEqual([1, "activity_after_stop", 1, 1]);
  // The same resume on a STALE batch (claimed 30 h ago, which uncommitted_recent does not see): still fails.
  await f.raw("DELETE FROM sessions.ingest_stage_intents WHERE batch_id = 'resumed'");
  await f.raw("UPDATE sessions.ingest_batches SET claimed_at = now() - interval '30 hours' WHERE batch_id = 'resumed'");
  expect((await quiet(f, [ORG])).s.org_results.org_1).toMatchObject({ verdict: "pass", stale_uncommitted: 1, guarantee: "observed_quiet_with_stale" });
  await f.stage(ORG, "resumed");
  const stale = await quiet(f, [ORG]);
  expect([stale.code, stale.s.org_results.org_1.reason, stale.s.org_results.org_1.stale_uncommitted, stale.s.org_results.org_1.stale_active]).toEqual([1, "stale_batch_active", 1, 1]);
  // A resumed batch that commits between the reads, stamped now: a late finisher (a resume, not in flight at the stop).
  await f.raw("DELETE FROM sessions.ingest_stage_intents WHERE batch_id = 'resumed'");
  await f.raw("DELETE FROM sessions.ingest_batches WHERE batch_id = 'resumed'");
  await f.batch(ORG, "late", 2 * H, null);
  const late = await quiet(f, [ORG], () => f.raw("UPDATE sessions.ingest_batches SET state = 'committed', committed_at = now() WHERE batch_id = 'late'"));
  expect([late.code, late.s.org_results.org_1.reason, late.s.org_results.org_1.late_finishers]).toEqual([1, "finisher_late", 1]);
  // A finisher committed after the settle window, already visible at SQL 1: late too (a resume that completed before read 1).
  await f.raw("UPDATE sessions.ingest_batches SET committed_at = now() - make_interval(secs => $1::int) WHERE batch_id = 'late'", [afterStop(600)]);
  const resumedBeforeRead1 = await quiet(f, [ORG]);
  expect([resumedBeforeRead1.code, resumedBeforeRead1.s.org_results.org_1.reason]).toEqual([1, "finisher_late"]);
});

test("the lander's control: a pre-stop batch whose commit becomes visible between the snapshots with an OLDER committed_at fails", async () => {
  const f = await fixture();
  await quietOrg(f);
  await f.batch(ORG, "slow", 2 * H, null);
  // Between SQL 1 and SQL 2 the commit lands, carrying a committed_at (its transaction start) 30 s after the stop,
  // which is before SQL 1's snapshot: a timestamp comparison would call it a finisher done before read 1.
  const r = await quiet(f, [ORG], () => f.raw(
    "UPDATE sessions.ingest_batches SET state = 'committed', committed_at = now() - make_interval(secs => $1::int) WHERE batch_id = 'slow'", [afterStop(30)]));
  const o = r.s.org_results.org_1;
  expect([r.code, o.reason, o.inflight_finishers, o.late_finishers, o.committed_same, o.commits_after_read1, o.committed_r2 - o.committed_r1]).toEqual(
    [1, "commit_after_read1", 1, 0, false, 1, 1]);
});

test("the lander's control: an admission pending in the inbox during SQL 2 that claims and is tombstoned before the last LIST is caught (real inbox store)", async () => {
  const f = await fixture();
  await quietOrg(f);
  const key = inboxKey(ORG, 1);
  // LIST 1 finds nothing; the object arrives after it and is still pending (unclaimed) through SQL 2; right before LIST 2
  // reads ORG the consumer claims it (a real buffered upload after the stop) and tombstones it, so LIST 2 finds nothing.
  const r = await quiet(f, [ORG], async () => { await f.store.put(objectKey(key), new Uint8Array(4096)); }, async (org, list) => {
    if (list === 1) {
      expect(await admissionQuietInbox(f.store, org)).toBe(1);     // pending through SQL 2
      await f.upload(1);
      await tombstoneInbox(f.store, key);
    }
    return admissionQuietInbox(f.store, org);
  });
  const o = r.s.org_results.org_1;
  expect([r.code, o.reason, o.inbox_r1, o.inbox_r2, o.claims_after_stop, o.attempts_same]).toEqual([1, "claim_after_stop", 0, 0, 1, false]);
  // Without SQL 3 the claim would not be seen: SQL 2 had none.
  const fresh = await admissionQuietRead(f.sql, [ORG], stopAt(), 60000);
  expect(fresh.orgs[0]!.claims_after_stop).toBe(1);
  // The same object left pending at LIST 2 is counted there, at any age.
  await f.store.put(objectKey(inboxKey(ORG, 2)), new Uint8Array(4096));
  const pending = await quiet(f, [ORG]);
  expect([pending.code, pending.s.org_results.org_1.inbox_r1]).toEqual([1, 1]);
});

test("the lander's control: a REPLACED outbox or stage row between the reads fails though the counts are equal", async () => {
  const f = await fixture();
  await quietOrg(f);
  // Outbox: delete one row and insert another for a different batch (same count).
  await f.batch(ORG, "old-1", 3 * H, 3 * H); await f.batch(ORG, "old-2", 3 * H, 3 * H);
  await f.outbox(ORG, "old-1");
  await f.raw("UPDATE sessions.ingest_buffer_outbox SET created_at = now() - interval '3 hours' WHERE batch_id = 'old-1'");
  expect((await quiet(f, [ORG])).code).toBe(0);
  const outbox = await quiet(f, [ORG], async () => {
    await f.raw("DELETE FROM sessions.ingest_buffer_outbox WHERE batch_id = 'old-1'");
    await f.outbox(ORG, "old-2");
    await f.raw("UPDATE sessions.ingest_buffer_outbox SET created_at = now() - interval '3 hours' WHERE batch_id = 'old-2'");
  });
  const o = outbox.s.org_results.org_1;
  expect([outbox.code, o.reason, o.outbox_r1 === o.outbox_r2, o.outbox_same]).toEqual([1, "outbox_moved", true, false]);
  // Stage: delete one intent and insert another (same count, same created_at window).
  expect((await quiet(f, [ORG])).code).toBe(0);
  const stage = await quiet(f, [ORG], async () => {
    await f.raw(`DELETE FROM sessions.ingest_stage_intents WHERE stage_token = (SELECT stage_token FROM sessions.ingest_stage_intents WHERE org_id = $1 ORDER BY stage_token LIMIT 1)`, [ORG]);
    await f.stage(ORG, "old-1");
    await f.raw("UPDATE sessions.ingest_stage_intents SET created_at = now() - interval '3 hours' WHERE batch_id = 'old-1'");
  });
  const st = stage.s.org_results.org_1;
  expect([stage.code, st.reason, st.stage_r1 === st.stage_r2, st.stage_same]).toEqual([1, "stage_moved", true, false]);
});

test("both reads on the migrated schema: outbox and stage inserts fail, a recent uncommitted batch fails, a stale one is reported only", async () => {
  const f = await fixture();
  await quietOrg(f);
  await f.batch(ORG, "old-1", 3 * H, 3 * H);
  const outbox = await quiet(f, [ORG], () => f.outbox(ORG, "old-1"));
  expect([outbox.code, outbox.s.org_results.org_1.reason]).toEqual([1, "outbox_moved"]);
  await f.raw("UPDATE sessions.ingest_buffer_outbox SET created_at = now() - interval '3 hours' WHERE batch_id = 'old-1'");
  const stage = await quiet(f, [ORG], () => f.stage(ORG, "old-1"));
  expect([stage.code, stage.s.org_results.org_1.reason]).toEqual([1, "stage_moved"]);
  await f.raw("UPDATE sessions.ingest_stage_intents SET created_at = now() - interval '3 hours' WHERE batch_id = 'old-1'");
  expect((await quiet(f, [ORG])).code).toBe(0);
  await f.batch(ORG, "stale", 30 * H, null);
  const stale = await quiet(f, [ORG]);
  expect([stale.code, stale.s.org_results.org_1.stale_uncommitted, stale.s.org_results.org_1.uncommitted_recent, stale.s.totals.stale_uncommitted]).toEqual([0, 1, 0, 1]);
  await f.batch(ORG, "recent", 2 * H, null);
  const recent = await quiet(f, [ORG]);
  expect([recent.code, recent.s.org_results.org_1.reason, recent.s.org_results.org_1.uncommitted_recent]).toEqual([1, "uncommitted_recent", 1]);
  await f.batch(OTHER_ORG, "x", 60, 30);
  const two = await quiet(f, [OTHER_ORG, ORG]);
  expect([two.s.org_results.org_1.reason, two.s.org_results.org_2.reason, two.s.totals.orgs_fail]).toEqual(["uncommitted_recent", "claim_after_stop", 2]);
});

test("REPEATABLE READ READ ONLY: a write inside the read's transaction is refused (25006) and nothing is written", async () => {
  const f = await fixture();
  await quietOrg(f);
  let n = 0;
  const writer: QuietSql = { query: (text, params) => (++n === 5 ? f.db.query("DELETE FROM sessions.ingest_buffer_outbox") : f.db.query(text, params as never)) as never };
  const e = await admissionQuietRead(writer, [ORG], stopAt(), 60000).then(() => null, (e) => e as { code?: string });
  expect(e?.code).toBe("25006");
  expect((await f.db.query<{ n: number }>("SELECT count(*)::int n FROM sessions.ingest_buffer_outbox")).rows[0]!.n).toBeGreaterThan(0);
});

test("the lander's control: a stale batch resumed after the stop, with a late stage intent landing before SQL 3, fails stale_batch_active", async () => {
  const f = await fixture();
  await quietOrg(f);
  await f.batch(ORG, "stale", 30 * H, null);
  expect((await quiet(f, [ORG])).s).toMatchObject({ verdict: "pass", guarantee: "observed_quiet_with_stale" });
  // The resume's attempt lands before SQL 1 (no other trace yet); its stage intent lands between SQL 2 and SQL 3.
  await f.attempt(ORG, "stale");
  const r = await quiet(f, [ORG], async () => {}, undefined, () => f.stage(ORG, "stale"));
  const o = r.s.org_results.org_1;
  expect([r.code, o.reason, o.stale_active, o.stage_r2, o.stage_r3 - o.stage_r2]).toEqual([1, "stale_batch_active", 1, o.stage_r2, 1]);
  // A resume of it between the reads with no stage at all: its attempt set moves.
  await f.raw("DELETE FROM sessions.ingest_stage_intents WHERE batch_id = 'stale'");
  const resumed = await quiet(f, [ORG], () => f.attempt(ORG, "stale"));
  expect([resumed.code, resumed.s.org_results.org_1.reason, resumed.s.org_results.org_1.stale_attempts_same]).toEqual([1, "stale_batch_active", false]);
});

test("the lander's control: an inbox object placed after LIST 2 and before SQL 3, still pending at the end, fails at LIST 3 (real inbox store)", async () => {
  const f = await fixture();
  await quietOrg(f);
  const r = await quiet(f, [ORG], async () => {}, async (org, list) => {
    const n = await admissionQuietInbox(f.store, org);
    if (list === 1) await f.store.put(objectKey(inboxKey(ORG, 9)), new Uint8Array(4096));   // after LIST 2 read it, before SQL 3
    return n;
  });
  const o = r.s.org_results.org_1;
  expect([r.code, o.reason, o.inbox_r1, o.inbox_r2, o.inbox_r3]).toEqual([1, "inbox_pending", 0, 0, 1]);
});

test("backlogOpsRun end to end: an idle org under a generic readback is refused; a stopped scope passes; no org id in the receipt or a log line", async () => {
  const f = await fixture();
  await quietOrg(f);
  const sha = "3".repeat(40), stopSha = "4".repeat(40);
  const now = Date.now(), created = now - 2 * H * 1000, stopOn = created + 240_000;
  await f.raw("UPDATE sessions.ingest_batches SET claimed_at = to_timestamp($1::double precision / 1000), committed_at = to_timestamp($1::double precision / 1000) WHERE org_id = $2", [created - 60_000, ORG]);
  const LIVE = { deploymentId: "00000000-0000-4000-8000-00000000d001", versionId: "00000000-0000-4000-8000-00000000d002" };
  const xml = "<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>" +
    `<SessionToken>token</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`;
  const fetcher = (async (url: string) => url.startsWith("https://token.example/") ? new Response(JSON.stringify({ value: "a.b.c" })) : new Response(xml)) as unknown as typeof fetch;
  /** The live Worker: the readback's deployment and version, stopping `stopped`. */
  const cloudflare = (stopped: string) => (async (url: string) => {
    if (!url.startsWith(`https://api.cloudflare.com/client/v4/accounts/${PRIVATE_INGEST_RELEASE.accountId}/workers/scripts/`)) return new Response("{}", { status: 404 });
    if (url.endsWith("/deployments")) return new Response(JSON.stringify({ success: true, result: { deployments: [{ id: LIVE.deploymentId, versions: [{ version_id: LIVE.versionId, percentage: 100 }] }] } }));
    return new Response(JSON.stringify({ success: true, result: { id: LIVE.versionId, resources: { bindings: [{ name: "INGEST_HTTP_ADMISSION_STOPPED_ORGS", type: "plain_text", text: stopped }] } } }));
  }) as unknown as typeof fetch;
  const github = async () => ({ total_count: 1, workflow_runs: [{ id: 666, display_title: `private-ingest deploy ${stopSha}`, status: "completed", conclusion: "success",
    created_at: new Date(created).toISOString() }] });
  const lines: string[] = [];
  const saved = { log: console.log, error: console.error, warn: console.warn, info: console.info, write: process.stdout.write, ewrite: process.stderr.write };
  const capture = (...a: unknown[]) => { lines.push(a.map(String).join(" ")); };
  const temps: string[] = [];
  const runOnce = async (stopped: string, extra: Record<string, string> = {}) => {
    const temp = mkdtempSync(join(process.env.TMPDIR ?? tmpdir(), "admission-quiet-")); temps.push(temp);
    mkdirSync(join(temp, "backlog-ops-bound", "stop"), { recursive: true });
    // A generic readback: a real deploy's, which says nothing about which orgs it stopped.
    writeFileSync(join(temp, "backlog-ops-bound", "stop", "private-ingest-readback.json"), JSON.stringify({ status: BACKLOG_OPS_STOP_READBACK_STATUS, ...LIVE,
      createdOn: new Date(stopOn).toISOString(), at: new Date(stopOn + 30_000).toISOString(), sourceCommit: stopSha }));
    const env: Record<string, string> = {
      BACKLOG_OPS_MODE: "admission-quiet-dry", BACKLOG_OPS_SHA: sha, BACKLOG_OPS_STOP_DEPLOY_RUN: "666", BACKLOG_OPS_QUIET_SECONDS: "300",
      BACKLOG_OPS_ORGS: `${OTHER_ORG},${ORG}`, GITHUB_SHA: sha, GITHUB_RUN_ID: "77", RUNNER_TEMP: temp, PATH: "/usr/bin",
      BACKLOG_OPS_STOP_RUN_CREATED_MS: String(created), BACKLOG_OPS_STOP_RUN_UPDATED_MS: String(created + 600_000), BACKLOG_OPS_STOP_RUN_SHA: stopSha,
      BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: "cf-read-token-fixture-0000000000", GITHUB_TOKEN: "ghs_fixture",
      BACKLOG_OPS_BUCKET: "96bulls-aws-sessions-prod-transcripts-000000000000", BACKLOG_OPS_REGION: "us-east-1",
      BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000",
      BACKLOG_OPS_DRY_ROLE_ARN: "arn:aws:iam::000000000000:role/96bulls-aws-sessions-prod-backlog-ops-read",
      BACKLOG_OPS_EXECUTE_ROLE_ARN: "arn:aws:iam::000000000000:role/96bulls-aws-sessions-prod-backlog-ops-write",
      SUPABASE_MIGRATION_OWNER_URL: `postgresql://${P.owner}.${P.project}:pw@${P.host}:${P.port}/${P.database}?sslmode=verify-full`,
      ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "req", ...extra,
    };
    let spawned: ChildSpec | null = null;
    const inProcess = async (c: ChildSpec) => {
      spawned = c;
      // The real tool body on the child's own argv and stdin, against pglite (the URL is never dialled; no real wait; an empty inbox).
      const out = await admissionQuietMain(c.args.slice(1), c.input ?? "", { connect: async () => f.sql, inbox: async () => 0, ...fakeClock() });
      process.stdout.write(out.line + "\n");
      return { code: out.code, stdout: out.line + "\n" };
    };
    const result = await backlogOpsRun(env, { fetcher, cloudflare: cloudflare(stopped), github, runChild: inProcess })
      .then((c) => ({ c }), (e) => ({ refused: (e as { code?: string }).code ?? "?" }));
    let receipt = "";
    try { receipt = readFileSync(join(temp, "backlog-ops-out", readdirSync(join(temp, "backlog-ops-out"))[0]!), "utf8"); } catch { /* refused before a receipt */ }
    return { result, receipt, spawned: spawned as ChildSpec | null };
  };
  console.log = capture; console.error = capture; console.warn = capture; console.info = capture;
  process.stdout.write = ((chunk: unknown) => { lines.push(String(chunk)); return true; }) as typeof process.stdout.write;
  process.stderr.write = ((chunk: unknown) => { lines.push(String(chunk)); return true; }) as typeof process.stderr.write;
  const results: Array<Awaited<ReturnType<typeof runOnce>>> = [];
  try {
    results.push(await runOnce(`${ORG},${OTHER_ORG}`));                     // both stopped: pass
    results.push(await runOnce(ORG));                                         // OTHER_ORG idle and not stopped: refused, the tool never runs
    results.push(await runOnce(`${ORG},${OTHER_ORG}`, { BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: "" }));  // no token
  } finally {
    Object.assign(console, { log: saved.log, error: saved.error, warn: saved.warn, info: saved.info });
    process.stdout.write = saved.write; process.stderr.write = saved.ewrite;
    for (const t of temps) rmSync(t, { recursive: true, force: true });
  }
  expect(results.map((r) => r.result)).toEqual([{ c: 0 }, { refused: "backlog_ops_stop_scope" }, { refused: "backlog_ops_stop_live_token" }]);
  expect([results[1]!.spawned, results[1]!.receipt, results[2]!.spawned]).toEqual([null, "", null]);
  const ok = JSON.parse(results[0]!.receipt);
  expect([ok.mode, ok.exitCode, ok.stop_deploy_run, ok.stop_in_force, ok.gate, ok.summary.gate, ok.summary.verdict, ok.summary.guarantee, ok.summary.stop_at,
    ok.summary.quiet_seconds, ok.summary.orgs]).toEqual(["admission-quiet-dry", 0, "666", true, "quiet_observation", "quiet_observation", "pass", "observed_quiet", stopOn, 300, 2]);
  expect(results[0]!.receipt).not.toMatch(/strict/u);
  expect(results[0]!.spawned!.args.slice(1, 8)).toEqual(["--dry-run", "--bucket", "96bulls-aws-sessions-prod-transcripts-000000000000", "--region", "us-east-1", "--stop-at-ms", String(stopOn)]);
  expect(countsOnly(ok.summary)).toEqual(ok.summary);
  expect(lines.some((l) => l.startsWith("backlog_ops_receipt "))).toBe(true);
  // GitHub's ::add-mask:: commands are how the step masks each org (never printed by the runner); nothing else names one.
  for (const value of [ORG, OTHER_ORG, "0000000000a1", "0000000000b2", "cf-read-token-fixture"]) {
    for (const r of results) expect(r.receipt).not.toContain(value);
    for (const l of lines.filter((l) => !l.startsWith("::add-mask::"))) expect(l).not.toContain(value);
  }
});

// ---- marker-stop.ts: why a later stop_at is NOT safe (Skip's review of the marker-stop core) ----
// A stop_at later than the real enforcement time relaxes both cutoffs (L30-48): it is at most a common observation
// boundary, never a proof of enforcement. These tests pin the relaxation so no caller can rely on the opposite.

/** A batch of `org` with its outbox row and stage intent, all at `ageS` seconds before now (claimed and committed). */
async function trace(f: Fixture, org: string, id: string, claimedAgoS: number, committedAgoS: number) {
  await f.batch(org, id, claimedAgoS, committedAgoS);
  await f.outbox(org, id); await f.stage(org, id); await f.attempt(org, id);
  await f.raw("UPDATE sessions.ingest_buffer_outbox SET created_at = now() - make_interval(secs => $1::int) WHERE batch_id = $2", [committedAgoS, id]);
  await f.raw("UPDATE sessions.ingest_stage_intents SET created_at = now() - make_interval(secs => $1::int) WHERE batch_id = $2", [committedAgoS, id]);
}
const LATER_S = 600; // a later boundary: 10 min ago, against the real stop 1 h ago

test("counterexample 1: a claim between the real stop and a later stop_at reads as pre-stop and passes", async () => {
  const f = await fixture();
  await quietOrg(f);
  await trace(f, ORG, "after-real-stop", 1800, 1800); // claimed and committed 30 min ago: after the real stop
  const real = await quiet(f, [ORG]);
  expect([real.code, real.s.org_results.org_1.reason]).toEqual([1, "claim_after_stop"]);
  const later = await quiet(f, [ORG], undefined, undefined, undefined, Date.now() - LATER_S * 1000);
  expect([later.code, later.s.verdict]).toEqual([0, "pass"]);
});

test("counterexample 2: a pre-stop batch committing between the two settle deadlines passes under the later stop_at", async () => {
  const f = await fixture();
  await quietOrg(f);
  await trace(f, ORG, "late-finisher", 2 * H, LATER_S - 30); // claimed 2 h ago, committed 30 s after the later boundary
  const real = await quiet(f, [ORG]);
  expect([real.code, real.s.org_results.org_1.reason]).toEqual([1, "finisher_late"]);
  const later = await quiet(f, [ORG], undefined, undefined, undefined, Date.now() - LATER_S * 1000);
  expect([later.code, later.s.verdict, later.s.org_results.org_1.inflight_finishers]).toEqual([0, "pass", 1]);
});

test("staggered two-org scope: the shared max hides an org's post-enforcement claim; only its own time catches it", async () => {
  const f = await fixture();
  await quietOrg(f);
  // ORG was stopped 1 h ago, OTHER_ORG only 10 min ago; ORG has a claim 30 min ago, after its own stop.
  await trace(f, ORG, "staggered", 1800, 1800);
  const shared = await quiet(f, [ORG, OTHER_ORG], undefined, undefined, undefined, Date.now() - LATER_S * 1000);
  expect([shared.code, shared.s.verdict]).toEqual([0, "pass"]);
  const own = await quiet(f, [ORG]);
  expect([own.code, own.s.org_results.org_1.reason]).toEqual([1, "claim_after_stop"]);
});

// ---- admission-quiet-marker-dry end to end (scripts/backlog-ops.ts markerQuietRun) ----

test("backlogOpsRun admission-quiet-marker-dry: PRE refusals spawn nothing; overlap moves the start to PRE; a marker rewritten during the tool fails the receipt; nothing of the tool is printed before POST", async () => {
  const f = await fixture();
  await quietOrg(f);
  const { orgFenceAuthorityKey } = await import("../ledger-s3.ts");
  const { orgMarkerDoc } = await import("../fence-authority-marker.ts");
  const sha = "3".repeat(40), now = Date.now();
  const createdOn = now - H * 1000, writtenAt = now - 40 * 60_000, lastMod = now - 30 * 60_000;
  const LIVE = { deploymentId: "00000000-0000-4000-8000-00000000d001", versionId: "00000000-0000-4000-8000-00000000d002" };
  const xml = "<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>" +
    `<SessionToken>token</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`;
  const fetcher = (async (url: string) => url.startsWith("https://token.example/") ? new Response(JSON.stringify({ value: "a.b.c" })) : new Response(xml)) as unknown as typeof fetch;
  const cloudflare = (flag: string | null) => (async (url: string) => {
    if (!url.startsWith(`https://api.cloudflare.com/client/v4/accounts/${PRIVATE_INGEST_RELEASE.accountId}/workers/scripts/`)) return new Response("{}", { status: 404 });
    if (url.endsWith("/deployments")) return new Response(JSON.stringify({ success: true, result: { deployments: [{ id: LIVE.deploymentId, created_on: new Date(createdOn).toISOString(),
      versions: [{ version_id: LIVE.versionId, percentage: 100 }] }] } }));
    return new Response(JSON.stringify({ success: true, result: { id: LIVE.versionId, resources: { bindings:
      flag === null ? [] : [{ name: "INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", type: "plain_text", text: flag }] } } }));
  }) as unknown as typeof fetch;
  const iso = (ms: number) => new Date(ms).toISOString().replace(/\.\d{3}Z$/u, "Z");
  /** The deploy workflow's history: one deploy whose attempts ended at `ends()` (read on every call), and a plan. */
  const github = (ends: () => number[]) => async (path: string) => {
    const e = ends();
    if (path.includes("/workflows/")) return { total_count: 2, workflow_runs: [{ id: 501, display_title: `private-ingest plan ${"5".repeat(40)}`, run_attempt: 1 },
      { id: 500, display_title: `private-ingest deploy ${"5".repeat(40)}`, run_attempt: e.length }] };
    const n = Number(/\/attempts\/(\d+)/u.exec(path)![1]), end = e[n - 1]!;
    if (path.includes("/jobs")) return { total_count: 1, jobs: [{ id: 9000 + n, run_attempt: n, status: "completed", completed_at: iso(end) }] };
    return { id: 500, run_attempt: n, status: "completed", run_started_at: iso(end - 120_000), updated_at: iso(end) };
  };
  // Markers in a scratch store, read through a wrapper that reports an S3 VersionId and lastModified (the fs store has neither).
  const versions = new Map<string, string>();
  const markerStore = {
    ...f.store,
    getObject: async (key: never, ...rest: never[]) => {
      const r = await (f.store.getObject as (...a: unknown[]) => Promise<any>)(key, ...rest);
      return { ...r, meta: { ...r.meta, lastModified: new Date(lastMod), version: { eTag: '"e1"', version: versions.get(String(key)) ?? "v1" } } };
    },
  } as typeof f.store;
  const putMarker = (org: string) => f.store.put(objectKey(orgFenceAuthorityKey("96bulls", org)), new TextEncoder().encode(JSON.stringify(orgMarkerDoc(org, writtenAt))));
  await putMarker(ORG); await putMarker(OTHER_ORG);
  const lines: string[] = [];
  const saved = { log: console.log, error: console.error, warn: console.warn, info: console.info, write: process.stdout.write, ewrite: process.stderr.write };
  const capture = (...a: unknown[]) => { lines.push(a.map(String).join(" ")); };
  const temps: string[] = [];
  let deployEnds: number[] = [];
  const runOnce = async (o: { flag?: string | null; deployEnd?: number; orgs?: string; duringTool?: () => Promise<unknown> | unknown; toolThrows?: boolean;
    cloudflareAfterTool?: typeof fetch; preseed?: string; envExtra?: Record<string, string> } = {}) => {
    deployEnds = [o.deployEnd ?? now - 3 * 86_400_000];
    let toolDone = false;
    const temp = mkdtempSync(join(process.env.TMPDIR ?? tmpdir(), "marker-quiet-")); temps.push(temp);
    // A prior passing receipt already in the upload path (as if left by something earlier in the job).
    if (o.preseed !== undefined) { mkdirSync(join(temp, "backlog-ops-out"), { recursive: true }); writeFileSync(join(temp, "backlog-ops-out", "backlog-ops-receipt.json"), o.preseed); }
    const env: Record<string, string> = {
      BACKLOG_OPS_MODE: "admission-quiet-marker-dry", BACKLOG_OPS_SHA: sha, BACKLOG_OPS_QUIET_SECONDS: "300",
      BACKLOG_OPS_ORGS: o.orgs ?? `${OTHER_ORG},${ORG}`, GITHUB_SHA: sha, GITHUB_RUN_ID: "78", RUNNER_TEMP: temp, PATH: "/usr/bin",
      BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: "cf-read-token-fixture-0000000000", GITHUB_TOKEN: "ghs_fixture",
      BACKLOG_OPS_BUCKET: "96bulls-aws-sessions-prod-transcripts-000000000000", BACKLOG_OPS_REGION: "us-east-1",
      BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000",
      BACKLOG_OPS_DRY_ROLE_ARN: "arn:aws:iam::000000000000:role/96bulls-aws-sessions-prod-backlog-ops-read",
      BACKLOG_OPS_EXECUTE_ROLE_ARN: "arn:aws:iam::000000000000:role/96bulls-aws-sessions-prod-backlog-ops-write",
      SUPABASE_MIGRATION_OWNER_URL: `postgresql://${P.owner}.${P.project}:pw@${P.host}:${P.port}/${P.database}?sslmode=verify-full`,
      ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "req", ...o.envExtra,
    };
    let spawned: ChildSpec | null = null, linesAtSpawnEnd = -1;
    const linesAtStart = lines.length;
    const inProcess = async (c: ChildSpec) => {
      spawned = c;
      const out = await admissionQuietMain(c.args.slice(1), c.input ?? "", { connect: async () => f.sql, inbox: async () => 0, ...fakeClock() });
      await o.duringTool?.();
      if (o.toolThrows) throw new Error("tool crashed");
      toolDone = true;
      linesAtSpawnEnd = lines.length;
      // The real runner pipes the child's stdout into memory (runChild): nothing is printed here.
      return { code: out.code, stdout: out.line + "\n" };
    };
    const cf = cloudflare(o.flag === undefined ? "true" : o.flag);
    const cfSwitch = (async (url: string, init?: RequestInit) => (toolDone && o.cloudflareAfterTool ? o.cloudflareAfterTool : cf)(url, init)) as typeof fetch;
    const result = await backlogOpsRun(env, { fetcher, cloudflare: cfSwitch, github: github(() => deployEnds), runChild: inProcess, markerStore }).then((c) => ({ c }), (e) => ({ refused: (e as { code?: string }).code ?? "?" }));
    let receipt = "", outFiles: string[] = [];
    try { outFiles = readdirSync(join(temp, "backlog-ops-out")); receipt = readFileSync(join(temp, "backlog-ops-out", outFiles[0]!), "utf8"); } catch { /* refused before a receipt */ }
    const printed = lines.slice(linesAtStart).filter((l) => l.startsWith("backlog_ops_receipt "));
    return { result, receipt, outFiles, printed, spawned: spawned as ChildSpec | null, linesAtSpawnEnd, linesAtStart };
  };
  console.log = capture; console.error = capture; console.warn = capture; console.info = capture;
  process.stdout.write = ((chunk: unknown) => { lines.push(String(chunk)); return true; }) as typeof process.stdout.write;
  process.stderr.write = ((chunk: unknown) => { lines.push(String(chunk)); return true; }) as typeof process.stderr.write;
  const r: Array<Awaited<ReturnType<typeof runOnce>>> = [];
  try {
    r.push(await runOnce());                                                   // 0 pass, no overlap
    r.push(await runOnce({ deployEnd: now - 20 * 60_000 }));                    // 1 overlap: a deploy ended after the boundary
    r.push(await runOnce({ flag: null }));                                      // 2 flag absent: PRE refuses
    r.push(await runOnce({ orgs: `${ORG},${"00000000-0000-4000-8000-0000000000c3"}` })); // 3 a scoped org with no marker
    r.push(await runOnce({ duringTool: () => versions.set(orgFenceAuthorityKey("96bulls", ORG), "v2") })); // 4 rewritten during the tool
    versions.clear();
    r.push(await runOnce({ deployEnd: Date.now() + 60_000 }));                  // 5 a deploy ending at/after PRE: refuses
    r.push(await runOnce({ duringTool: () => { deployEnds = [...deployEnds, Date.now()]; } })); // 6 a deploy rerun during the tool
    r.push(await runOnce({ cloudflareAfterTool: (async () => { throw new Error("network down"); }) as unknown as typeof fetch })); // 7 POST read fails
    r.push(await runOnce({ toolThrows: true }));                                // 8 the tool itself throws
    const priorPass = r[0]!.receipt;
    r.push(await runOnce({ preseed: priorPass, flag: null }));                  // 9 a prior pass present, PRE would refuse
    r.push(await runOnce({ preseed: priorPass, toolThrows: true }));            // 10 a prior pass present, the tool would fail
    r.push(await runOnce({ preseed: priorPass, envExtra: { BACKLOG_OPS_BUCKET: "Not A Bucket" } }));   // 11 prior pass + invalid target
    r.push(await runOnce({ preseed: priorPass, envExtra: { BACKLOG_OPS_STOP_DEPLOY_RUN: "666" } }));   // 12 prior pass + malformed dispatch
    r.push(await runOnce({ envExtra: { BACKLOG_OPS_BUCKET: "Not A Bucket" } }));                        // 13 invalid target, no prior file
  } finally {
    Object.assign(console, { log: saved.log, error: saved.error, warn: saved.warn, info: saved.info });
    process.stdout.write = saved.write; process.stderr.write = saved.ewrite;
    for (const t of temps) rmSync(t, { recursive: true, force: true });
  }
  expect(r.map((x) => x.result)).toEqual([{ c: 0 }, { c: 0 }, { refused: "backlog_ops_marker_stop_flag" }, { refused: "backlog_ops_marker_stop_marker" }, { c: 1 },
    { refused: "backlog_ops_marker_runs_overlap_pre" }, { c: 1 }, { c: 1 }, { refused: "?" }, { refused: "backlog_ops_receipt_exists" }, { refused: "backlog_ops_receipt_exists" },
    { refused: "backlog_ops_target_bucket" }, { refused: "backlog_ops_stop_deploy_run" }, { refused: "backlog_ops_target_bucket" }]);
  // The upload path (if: always()) only ever holds a FAILING receipt after a PRE refusal, an exception, or a prior file:
  // the placeholder written before any credential, or the prior file overwritten. Never a pass, and no receipt line.
  for (const [i, code] of [[2, "backlog_ops_marker_quiet_incomplete"], [3, "backlog_ops_marker_quiet_incomplete"], [5, "backlog_ops_marker_quiet_incomplete"],
    [8, "backlog_ops_marker_quiet_incomplete"], [9, "backlog_ops_receipt_exists"], [10, "backlog_ops_receipt_exists"],
    // A prior pass with a refusal BEFORE the scope or targets are even read (an invalid ledger target, a malformed
    // dispatch): the upload path was already claimed with a failing receipt of this invocation.
    [11, "backlog_ops_receipt_exists"], [12, "backlog_ops_receipt_exists"], [13, "backlog_ops_marker_quiet_incomplete"]] as const) {
    const f = JSON.parse(r[i]!.receipt);
    expect([r[i]!.outFiles, r[i]!.printed, f.mode, f.gate, f.exitCode, f.summary.verdict, f.summary.refused, "marker_stop" in f])
      .toEqual([["backlog-ops-receipt.json"], [], "admission-quiet-marker-dry", "marker_quiet_observation", 1, "fail", code, false]);
    expect(r[i]!.receipt).not.toContain('"pass"');
  }
  for (const i of [2, 3, 5, 9, 10, 11, 12, 13]) expect(r[i]!.spawned).toBeNull();
  // Marker drift (4), deploy drift (6) and a failed POST read (7): the serialized artifact AND the printed line fail at
  // the top; the tool's pass survives only nested under subordinate_tool_summary.
  for (const [i, code] of [[4, "backlog_ops_marker_stop_changed"], [6, "backlog_ops_marker_runs_changed"], [7, "backlog_ops_stop_live_read"]] as const) {
    const fromFile = JSON.parse(r[i]!.receipt), fromLog = JSON.parse(r[i]!.printed.at(-1)!.slice("backlog_ops_receipt ".length));
    expect(fromLog).toEqual(fromFile);
    expect([fromFile.exitCode, fromFile.summary.verdict, fromFile.summary.refused, fromFile.summary.subordinate_tool_summary.verdict, fromFile.marker_stop.held, fromFile.marker_stop.refused])
      .toEqual([1, "fail", code, "pass", false, code]);
    expect(Object.entries(fromFile).filter(([k, v]) => k !== "summary" && JSON.stringify(v).includes('"pass"'))).toEqual([]);
    expect(r[i]!.outFiles.length).toBe(1);
  }
  const ok = JSON.parse(r[0]!.receipt);
  expect([ok.mode, ok.exitCode, ok.gate, ok.summary.verdict, ok.summary.stop_at, "stop_deploy_run" in ok, "stop_in_force" in ok])
    .toEqual(["admission-quiet-marker-dry", 0, "marker_quiet_observation", "pass", lastMod, false, false]);
  expect(ok.marker_stop).toEqual({ enforcement_timing: "unproven", continuity: "endpoints_only", visibility: "deploy_workflow_only", boundary_ms: lastMod,
    quiet_stop_at_ms: lastMod, overlap: false, deploy_runs_seen: 2, org_evidence: { org_1: lastMod, org_2: lastMod }, held: true });
  expect(r[0]!.spawned!.args).toContain(String(lastMod));
  const ov = JSON.parse(r[1]!.receipt);
  expect([ov.marker_stop.overlap, ov.marker_stop.boundary_ms, ov.marker_stop.quiet_stop_at_ms > lastMod, ov.summary.stop_at]).toEqual([true, lastMod, true, ov.marker_stop.quiet_stop_at_ms]);

  // Nothing of the tool reached the log before POST: no line before the receipt carries its verdict or gate.
  for (const x of [r[0]!, r[4]!]) {
    expect(x.linesAtSpawnEnd).toBeGreaterThanOrEqual(x.linesAtStart);
    expect(lines.slice(x.linesAtStart, x.linesAtSpawnEnd).some((l) => /verdict|quiet_observation/u.test(l))).toBe(false);
  }
  expect(countsOnly(ok.summary)).toEqual(ok.summary);
  expect(countsOnly(ok.marker_stop)).toEqual(ok.marker_stop);
  for (const value of [ORG, OTHER_ORG, "0000000000a1", "0000000000b2", "cf-read-token-fixture"]) {
    for (const x of r) expect(x.receipt).not.toContain(value);
    for (const l of lines.filter((l) => !l.startsWith("::add-mask::"))) expect(l).not.toContain(value);
  }
});
