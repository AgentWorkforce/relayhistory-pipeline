/**
 * Restricted design R (supabase/proposals/fanout-proof-r, a placeholder, not a migration) on real PostgreSQL
 * (SESSION_INGEST_TEST_PG_URL; run.ts gives disposable 15/16/17): two independent connections, every block proven
 * from pg_locks (hold-harness), never from timing. Synthetic custodian and attestations only.
 *   1 claim first: an enrollment waits for an in-flight canonical claim (the org key SHARED), then refuses on it
 *   2 enrollment first: a canonical claim waits for it (the key EXCLUSIVE), then refuses with R's own refusal and
 *     writes nothing
 *   3 an unrelated org's canonical claim is never blocked by an enrollment
 *   4 the install's proof: on the install transaction, under the key, after _install, the proof reads true for an
 *     enrolled org and false otherwise; 062320's under-key install refusal on a pending batch is unchanged
 *   6 (below 5) the installer principal is the owner: it reads the proof, the ingest role is refused 42501, no grants
 *   5 no apply window: a canonical claim behind the apply waits for it and is recorded; an in-flight claim blocks
 *     the apply
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { readFileSync } from "node:fs";
import { fixturePgUrl, migrateAsOwner, scratchDatabase, type ScratchDatabase } from "./hold-harness/pg.ts";
import { expectBlocks, expectNotBlocked, openPair, type Pair } from "./hold-harness/two-conn.ts";
import { fanoutProofR } from "../fanout-proof-r.ts";

setDefaultTimeout(300_000);
const url = fixturePgUrl();
const ORG = "org-r", OTHER = "org-free";
const UP = readFileSync("supabase/proposals/fanout-proof-r/fanout-proof-r.up.sql", "utf8");
const DOWN = readFileSync("supabase/proposals/fanout-proof-r/fanout-proof-r.down.sql", "utf8");
const H = (c: string) => c.repeat(64);
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); }, 120_000);

async function database(): Promise<ScratchDatabase> {
  const db = await scratchDatabase(url!, { bootstrap: true, prefix: "fanr" });
  cleanups.push(() => db.drop());
  await migrateAsOwner(db.ownerUrl);
  const o = await client(db.ownerUrl);
  await o.query(UP);
  await o.query("SELECT sessions.ingest_fanout_r_custodian_accept('custodian-a',ARRAY['erased_history','presql_buffered'],$1)", [H("f")]);
  for (const org of [ORG, OTHER]) for (const [kind, d] of [["erased_history", H("1")], ["presql_buffered", H("2")]] as const)
    await o.query("SELECT sessions.ingest_fanout_r_attest($1,$2,'custodian-a',$3,'-infinity','infinity')", [org, kind, d]);
  return db;
}
async function client(u: string) {
  const c = new pg.Client({ connectionString: u }); await c.connect();
  cleanups.push(() => c.end());
  return c;
}
const loginUrl = (db: ScratchDatabase, user: string) => { const u = new URL(db.fixtureUrl); u.username = user; return u.href; };
/** A real login of the ingest role, as a pair (a, b) observed by the fixture superuser. */
async function workers(db: ScratchDatabase): Promise<Pair> {
  const su = await client(db.fixtureUrl);
  const worker = `worker_fanr_${db.name.slice(-8)}`;
  await su.query(`CREATE ROLE ${worker} LOGIN IN ROLE bulls96_session_ingest`);
  cleanups.push(() => su.query(`DROP ROLE IF EXISTS ${worker}`));
  const w = await openPair({ url: loginUrl(db, worker), observerUrl: db.fixtureUrl });
  cleanups.push(() => w.close());
  return w;
}
async function owners(db: ScratchDatabase): Promise<Pair> {
  const p = await openPair({ url: db.ownerUrl, observerUrl: db.fixtureUrl });
  cleanups.push(() => p.close());
  return p;
}
const claim = (org: string, id: string) => async (c: { query: pg.Client["query"] }) => {
  await c.query("SET LOCAL ROLE bulls96_session_ingest");
  return c.query("SELECT sessions.ingest_claim_batch($1::jsonb) r", [JSON.stringify({
    tenant: { orgId: org, workspaceId: "ws", userId: "u" }, originId: "origin-1", batchId: id, batchDigest: H("c"), receiptId: "rhr_" + H("d"),
    sessions: [["claude", "s-" + id]], records: [{ source: "claude", sessionId: "s-" + id, recordId: "r-" + id, revisionId: "r-" + id + ":1", revision: 1, digest: H("e") }] })]);
};
const enroll = (org: string) => (c: { query: pg.Client["query"] }) =>
  c.query("SELECT sessions.ingest_fanout_r_enroll($1,gen_random_uuid(),$2,$3)", [org, H("1"), H("2")]);
const count = async (c: pg.Client, sql: string, p: unknown[]) => (await c.query(sql, p)).rows[0].n as number;

describe.skipIf(!url)("fanout-proof-r two-connection orderings (real PostgreSQL)", () => {
  test("1. claim first: the enrollment waits for the in-flight canonical claim, then refuses on it", async () => {
    const db = await database();
    const w = await workers(db), p = await owners(db);
    const r = await expectBlocks(p, { holder: w.a, waiter: p.b, hold: claim(ORG, "b1"), wait: enroll(ORG) });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.holderEnded.ok).toBe(true);
    expect(r.waited).toMatchObject({ ok: false, error: { code: "55000", message: "fanout r: org has canonical history" } });
    const o = await client(db.ownerUrl);
    expect(await count(o, "SELECT count(*)::int n FROM sessions.ingest_fanout_r_enrollments WHERE enrolled_org=$1", [ORG])).toBe(0);
  });

  test("2. enrollment first: a canonical claim waits for it, then refuses with R's refusal and writes nothing", async () => {
    const db = await database();
    const w = await workers(db), p = await owners(db);
    const r = await expectBlocks(p, { holder: p.a, waiter: w.b, hold: enroll(ORG), wait: claim(ORG, "b2") });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.holderEnded.ok).toBe(true);
    expect(r.waited).toMatchObject({ ok: false, error: { code: "55000", message: "fanout r: canonical work refused for an enrolled org" } });
    const o = await client(db.ownerUrl);
    expect(await count(o, "SELECT count(*)::int n FROM sessions.ingest_batches WHERE org_id=$1", [ORG])).toBe(0);
    expect(await count(o, "SELECT count(*)::int n FROM sessions.ingest_fanout_r_canonical_events WHERE event_org=$1", [ORG])).toBe(0);
    expect(await fanoutProofR(ORG, async (t, v) => (await o.query(t, v as unknown[])).rows)).toBe(true);
  });

  test("3. an unrelated org's canonical claim is never blocked by an enrollment, and is recorded", async () => {
    const db = await database();
    const w = await workers(db), p = await owners(db);
    const r = await expectNotBlocked(p, { holder: p.a, waiter: w.b, hold: enroll(ORG), wait: claim(OTHER, "o1") });
    expect(r.waited.ok).toBe(true);
    const o = await client(db.ownerUrl);
    expect(await count(o, "SELECT count(*)::int n FROM sessions.ingest_fanout_r_canonical_events WHERE event_org=$1 AND kind='claim'", [OTHER])).toBe(1);
    expect(await count(o, "SELECT count(*)::int n FROM sessions.ingest_fanout_r_enrollments WHERE enrolled_org=$1", [ORG])).toBe(1);
  });

  test("4. the install's proof under the key: true for an enrolled org, false otherwise; a pending batch still refuses the install", async () => {
    const db = await database();
    const o = await client(db.ownerUrl);
    await enroll(ORG)(o);
    const q = async (t: string, v: readonly unknown[]) => (await o.query(t, v as unknown[])).rows;
    for (const [org, want] of [[ORG, true], [OTHER, false]] as const) {
      await o.query("BEGIN");
      await o.query("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())", [org]);
      expect(await fanoutProofR(org, q)).toBe(want);
      await o.query("ROLLBACK");
    }
    await o.query(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,publication_state)
      VALUES($1,'ws','o','b-pending','u',$2,$3,'pending','buffered')`, [ORG, H("d"), "rhr_" + H("f")]);
    await expect(o.query("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())", [ORG])).rejects.toMatchObject({ code: "RH042", message: "session ingest: org admission hold needs no pending batch" });
    expect(await fanoutProofR(ORG, q)).toBe(false);
  });

  test("6. the installer principal is the owner (_install is owner-only): it reads the proof; the ingest role cannot", async () => {
    const db = await database();
    const o = await client(db.ownerUrl);
    await enroll(ORG)(o);
    expect(await fanoutProofR(ORG, async (t, v) => (await o.query(t, v as unknown[])).rows)).toBe(true);
    const w = await workers(db);
    for (const sql of ["SELECT sessions.ingest_fanout_r_proven($1)", "SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())",
      "SELECT sessions.ingest_fanout_r_enroll($1, gen_random_uuid(), repeat('1',64), repeat('2',64))",
      "SELECT count(*) FROM sessions.ingest_fanout_r_enrollments WHERE enrolled_org=$1"]) {
      await w.a.query("BEGIN"); await w.a.query("SET LOCAL ROLE bulls96_session_ingest");
      await expect(w.a.query(sql, [ORG])).rejects.toMatchObject({ code: "42501" });
      await w.a.query("ROLLBACK");
    }
    // No grant on any R object to any runtime role (the proposal grants nothing).
    expect(await count(o, `SELECT count(*)::int n FROM information_schema.role_routine_grants WHERE routine_schema='sessions'
      AND routine_name LIKE 'ingest_fanout_r%' AND grantee <> (SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE proname='ingest_fanout_r_proven')`, [])).toBe(0);
    expect(await count(o, `SELECT count(*)::int n FROM information_schema.role_table_grants WHERE table_schema='sessions'
      AND table_name LIKE 'ingest_fanout_r%' AND grantee <> (SELECT tableowner FROM pg_tables WHERE tablename='ingest_fanout_r_enrollments')`, [])).toBe(0);
  });

  test("5. coverage has no apply window: a canonical claim behind the apply waits for it, then is recorded", async () => {
    const db = await database();
    const o = await client(db.ownerUrl);
    await o.query(DOWN);
    const w = await workers(db), p = await owners(db);
    // The apply holds SHARE ROW EXCLUSIVE on ingest_batches (CREATE TRIGGER) until it commits; the claim's batch insert
    // waits on that relation lock, then fires the new trigger.
    const r = await expectBlocks(p, { holder: p.a, waiter: w.b, hold: (c) => c.query(UP), wait: claim(OTHER, "w1") });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "relation" });
    expect(r.holderEnded.ok).toBe(true);
    expect(r.waited.ok).toBe(true);
    expect(await count(o, "SELECT count(*)::int n FROM sessions.ingest_fanout_r_canonical_events WHERE event_org=$1 AND kind='claim'", [OTHER])).toBe(1);
    // And an in-flight claim blocks the apply: the apply cannot start coverage under an uncommitted claim.
    await o.query(DOWN);
    const s = await expectBlocks(p, { holder: w.a, waiter: p.b, hold: claim(OTHER, "w2"), wait: (c) => c.query(UP) });
    expect(s.receipt.waiting[0]).toMatchObject({ locktype: "relation" });
    expect(s.waited.ok).toBe(true);
  });
});
