/**
 * 20261105062320 per-org admission hold on real PostgreSQL (SESSION_INGEST_TEST_PG_URL; run.ts gives disposable
 * 15/16/17), two independent connections, every block proven from pg_stat_activity/pg_locks (hold-harness), never from
 * timing. The single-connection semantics and the TS round trip are in org-admission-hold.pglite.test.ts.
 *   1 install waits for an in-flight admission, then refuses on pending / proceeds on committed
 *   2 an admission waits for an install, then gets RH042
 *   3 seal waits for an in-flight publication; publication refused after
 *   4 release waits for an in-flight erase; the erasure watermark refuses a release read before the erase committed
 *   5 the mirror gate at the privilege boundary: a non-mirror login refused while sealed (with or without the GUC),
 *     a member of bulls96_session_ingest_mirror passes
 *   6 REPEATABLE READ / SERIALIZABLE admission refused 40001
 *   7 the down vs lifecycle: a down waits for an in-flight install; a lifecycle call blocked behind a down refuses
 *   8 an unrelated org is never blocked by an install
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { readFileSync } from "node:fs";
import { fixturePgUrl, migrateAsOwner, rollBackLaterSlots, scratchDatabase, type ScratchDatabase } from "./hold-harness/pg.ts";
import { expectBlocks, expectNotBlocked, openPair, start, waitUntilBlocked, type Pair } from "./hold-harness/two-conn.ts";

setDefaultTimeout(300_000);
const url = fixturePgUrl();
const ORG = "org-hold", OTHER = "org-free";
const EVIDENCE = "e".repeat(64);
const DOWN = readFileSync("supabase/rollbacks/20261105062320_ingest_org_admission_fences.down.sql", "utf8");
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); }, 120_000);

async function database(): Promise<ScratchDatabase> {
  const db = await scratchDatabase(url!, { bootstrap: true, prefix: "hold" });
  cleanups.push(() => db.drop());
  await migrateAsOwner(db.ownerUrl);
  // 062320's own semantics: later slots (062340, the erasure history, replaces its release) are rolled back first;
  // org-erasure-history.postgres.test.ts proves the release with 062340 applied.
  await rollBackLaterSlots(db.ownerUrl, "20261105062320_ingest_org_admission_fences");
  return db;
}
async function pair(db: ScratchDatabase, ownerSide = true): Promise<Pair> {
  const p = await openPair({ url: ownerSide ? db.ownerUrl : db.fixtureUrl, observerUrl: db.fixtureUrl });
  cleanups.push(() => p.close());
  return p;
}
async function owner(db: ScratchDatabase) {
  const c = new pg.Client({ connectionString: db.ownerUrl }); await c.connect();
  cleanups.push(() => c.end());
  return c;
}
const loginUrl = (db: ScratchDatabase, user: string) => { const u = new URL(db.fixtureUrl); u.username = user; return u.href; };
const install = (c: { query: pg.Client["query"] }, org = ORG) =>
  c.query("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())::text AS e", [org]).then((r) => r.rows[0].e as string);
const insertBatch = (state: "pending" | "committed", id: string, org = ORG) =>
  `INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state${state === "committed" ? ",committed_at" : ""})
   VALUES('${org}','ws','o','${id}','u','${"d".repeat(64)}','rhr_${"f".repeat(64)}','${state}'${state === "committed" ? ",clock_timestamp()" : ""})`;

test.skipIf(!url)("advisor rollback sees a later ledger row committed while it waits for the migrator lock", async () => {
  const db = await scratchDatabase(url!, { bootstrap: true, prefix: "advisor_down" });
  cleanups.push(() => db.drop());
  const slot = "20261206194818_coordination_advisor_dirty_workspaces";
  const advisor = `upstream:${slot}.sql`;
  const later = "upstream:20990101000000_advisor_down_race_probe.sql";
  const down = readFileSync(`supabase/rollbacks/${slot}.down.sql`, "utf8");
  await migrateAsOwner(db.ownerUrl);
  await rollBackLaterSlots(db.ownerUrl, slot);
  const p = await pair(db);
  await p.a.query("INSERT INTO sessions.coordination_advisor_dirty_workspaces (org_id, workspace_id) VALUES ('org-advisor', 'ws')");
  await p.b.query("SET default_transaction_isolation = 'repeatable read'");
  await p.a.query("BEGIN; SELECT pg_advisory_xact_lock(961996,1)");

  const pending = start(p.b, (c) => c.query(down));
  const block = await waitUntilBlocked(p.observer, p.b, p.a, pending);
  expect(block.waiting).toContainEqual(expect.objectContaining({
    locktype: "advisory", mode: "ExclusiveLock", classid: 961996, objid: 1, objsubid: 2,
  }));
  await p.a.query("INSERT INTO sessions.__96bulls_migrations (name, sha256) VALUES ($1, $2)", [later, "f".repeat(64)]);
  await p.a.query("COMMIT");

  expect(await pending.promise).toMatchObject({ ok: false, error: {
    code: "55000", message: "advisor dirty workspaces: a later migration is applied",
  } });
  const names = (await p.a.query<{ name: string }>(
    "SELECT name FROM sessions.__96bulls_migrations WHERE name = ANY($1::text[]) ORDER BY name", [[advisor, later]],
  )).rows.map((r) => r.name);
  expect(names).toEqual([advisor, later]);
  expect((await p.a.query("SELECT org_id, workspace_id FROM sessions.coordination_advisor_dirty_workspaces")).rows)
    .toEqual([{ org_id: "org-advisor", workspace_id: "ws" }]);
});

describe.skipIf(!url)("062320 two-connection orderings (real PostgreSQL)", () => {
  test("1. install waits for an in-flight admission; then refuses on its pending batch, or proceeds once it committed", async () => {
    const db = await database();
    const p = await pair(db);
    // The admission: the entry check (shared key) and the batch INSERT (backstop trigger, same key) in one transaction.
    const admitPending = async (c: any) => { await c.query("SELECT sessions.ingest_org_admission_hold_check($1,'admission')", [ORG]); await c.query(insertBatch("pending", "b-pending")); };
    const r1 = await expectBlocks(p, { holder: p.a, waiter: p.b, hold: admitPending, wait: (c) => install(c) });
    expect(r1.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r1.waited).toMatchObject({ ok: false, error: { code: "RH042" } }); // the committed pending batch refuses install
    const o = await owner(db);
    await o.query("UPDATE sessions.ingest_batches SET state='committed', committed_at=clock_timestamp() WHERE batch_id='b-pending'");
    const admitCommitted = async (c: any) => { await c.query("SELECT sessions.ingest_org_admission_hold_check($1,'admission')", [ORG]); await c.query(insertBatch("committed", "b-done")); };
    const r2 = await expectBlocks(p, { holder: p.a, waiter: p.b, hold: admitCommitted, wait: (c) => install(c) });
    expect(r2.waited.ok).toBe(true); // nothing pending: the hold installs after the admission ended
  });

  test("2. an admission waits for an install, then gets RH042 (fresh snapshot after the grant)", async () => {
    const db = await database();
    const p = await pair(db);
    const r = await expectBlocks(p, { holder: p.a, waiter: p.b, hold: (c) => install(c),
      wait: (c) => c.query("SELECT sessions.ingest_org_admission_hold_check($1,'admission')", [ORG]) });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.waited).toMatchObject({ ok: false, error: { code: "RH042" } });
    // The backstop on a direct batch INSERT, too.
    const o = await owner(db);
    await expect(o.query(insertBatch("pending", "late"))).rejects.toMatchObject({ code: "RH042" });
  });

  test("3. seal waits for an in-flight publication; publication is refused after the seal", async () => {
    const db = await database();
    const o = await owner(db);
    const e = await install(o);
    const p = await pair(db);
    const r = await expectBlocks(p, { holder: p.a, waiter: p.b,
      hold: (c) => c.query("SELECT sessions.ingest_org_admission_hold_check($1,'publication')", [ORG]),
      wait: (c) => c.query("SELECT sessions.ingest_org_admission_hold_seal($1,$2::uuid,'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')", [ORG, e]) });
    expect(r.waited.ok).toBe(true);
    await expect(o.query("SELECT sessions.ingest_org_admission_hold_check($1,'publication')", [ORG])).rejects.toMatchObject({ code: "RH042" });
  });

  test("4. release waits for an in-flight erase; an erasure committed after the bridge's count refuses bridge_complete", async () => {
    const db = await database();
    const o = await owner(db);
    const e = await install(o);
    await o.query("SELECT sessions.ingest_org_admission_hold_seal($1,$2::uuid,'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')", [ORG, e]);
    await o.query("SELECT sessions.ingest_org_admission_hold_marker_attempt($1,$2::uuid,'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc')", [ORG, e]);
    const seen = Number((await o.query("SELECT (sessions.ingest_org_admission_hold_status($1)->>'erasures')::bigint n", [ORG])).rows[0].n);
    const p = await pair(db);
    // The REAL erase entry (owner-only operator_user_erase_begin): its first statement is the erasure check (shared key),
    // and it records the durable operator_user_erasures row, in one transaction.
    const erase = (c: any) => c.query("SELECT sessions.operator_user_erase_begin('erase-1',$1,'ws','u')", [ORG]);
    const r = await expectBlocks(p, { holder: p.a, waiter: p.b, hold: erase,
      wait: (c) => c.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'bridge_complete',$3,NULL,$4)", [ORG, e, EVIDENCE, seen]) });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.waited).toMatchObject({ ok: false, error: { code: "55000" } }); // erasures not replayed: the count moved
    await o.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'bridge_complete',$3,NULL,$4)", [ORG, e, EVIDENCE, seen + 1]);
  });

  test("5. the mirror gate is the role: a non-mirror login is refused while sealed (GUC or not), a mirror member passes", async () => {
    const db = await database();
    const o = await owner(db);
    const e = await install(o);
    await o.query("SELECT sessions.ingest_org_admission_hold_seal($1,$2::uuid,'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')", [ORG, e]);
    const su = new pg.Client({ connectionString: db.fixtureUrl }); await su.connect(); cleanups.push(() => su.end());
    const tag = db.name.slice(-8);
    const plain = `worker_plain_${tag}`, mirror = `worker_mirror_${tag}`;
    await su.query(`CREATE ROLE ${plain} LOGIN IN ROLE bulls96_session_ingest`);
    await su.query(`DO $m$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='bulls96_session_ingest_mirror') THEN CREATE ROLE bulls96_session_ingest_mirror NOLOGIN; END IF; END $m$`);
    await su.query(`CREATE ROLE ${mirror} LOGIN IN ROLE bulls96_session_ingest, bulls96_session_ingest_mirror`);
    cleanups.push(async () => { await su.query(`DROP ROLE IF EXISTS ${plain}`); await su.query(`DROP ROLE IF EXISTS ${mirror}`); });
    const control = async (user: string, guc: boolean) => {
      const c = new pg.Client({ connectionString: loginUrl(db, user) }); await c.connect();
      try {
        await c.query("BEGIN");
        if (guc) await c.query("SELECT set_config('bulls96.s3_fence_mirror','on',true)");
        await c.query("SET LOCAL ROLE bulls96_session_ingest");
        await c.query("SELECT sessions.ingest_set_session_uploads($1::jsonb)", [JSON.stringify({ tenant: { orgId: ORG, workspaceId: "ws", userId: "u" } })]);
        return "passed";
      } catch (x) { return String((x as { code?: unknown }).code); } finally { await c.query("ROLLBACK").catch(() => {}); await c.end(); }
    };
    expect(await control(plain, false)).toBe("RH042");
    expect(await control(plain, true)).toBe("RH042"); // an authorized direct SQL caller setting the GUC is still refused
    expect(await control(mirror, false)).not.toBe("RH042"); // past the gate (the empty selection then refuses 22023)
  });

  test("6. REPEATABLE READ and SERIALIZABLE admissions are refused 40001 before reading the hold", async () => {
    const db = await database();
    const o = await owner(db);
    await install(o);
    for (const level of ["REPEATABLE READ", "SERIALIZABLE"]) {
      await o.query(`BEGIN ISOLATION LEVEL ${level}`);
      await expect(o.query("SELECT sessions.ingest_org_admission_hold_check($1,'admission')", [ORG])).rejects.toMatchObject({ code: "40001" });
      await o.query("ROLLBACK");
    }
  });

  test("7a. the down waits for an in-flight install and then refuses: a hold is live", async () => {
    const db = await database();
    const p = await pair(db);
    const body = DOWN.replace(/^BEGIN;$/mu, "").replace(/^COMMIT;$/mu, "");
    // The install holds (961996,1) SHARED and the org key; the down waits on (961996,1), then refuses on the live hold.
    const a = await expectBlocks(p, { holder: p.a, waiter: p.b, hold: (c) => install(c), wait: (c) => c.query(body) });
    expect(a.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(a.waited).toMatchObject({ ok: false, error: { code: "55000" } });
  });

  test("7b. a lifecycle call behind a down in progress refuses once the down commits (fresh slot check)", async () => {
    // One scratch database at a time: the migrator's role check refuses while another database grants to the runtime roles.
    const db = await database();
    const p = await pair(db);
    const body = DOWN.replace(/^BEGIN;$/mu, "").replace(/^COMMIT;$/mu, "");
    // No live hold: the down holds (961996,1) EXCLUSIVE through its DDL; an install waits on it; after the down commits,
    // the install refuses (its fresh slot check finds no ledger row, or its function is gone) and writes nothing.
    const b = await expectBlocks(p, { holder: p.a, waiter: p.b, hold: (c) => c.query(body), wait: (c) => install(c, "org-after-down") });
    expect(b.holderEnded.ok).toBe(true);
    expect(b.waited.ok).toBe(false);
    expect(["55000", "42883"]).toContain((b.waited as { error: { code: string } }).error.code);
    const o = await owner(db);
    expect((await o.query("SELECT count(*)::int n FROM sessions.ingest_org_admission_holds WHERE held_org='org-after-down'")).rows[0].n).toBe(0);
    // The history survived the down (retained, inert).
    expect((await o.query("SELECT to_regclass('sessions.ingest_org_admission_hold_events') IS NOT NULL ok")).rows[0].ok).toBe(true);
  });

  test("2b. the real origin entry takes the org key FIRST: blocked behind an install it holds no origin lock and writes no mark", async () => {
    const db = await database();
    const p = await pair(db);
    // The waiter is a real login of the ingest role (the origin wrapper requires it; the NOINHERIT owner cannot SET ROLE).
    const su = new pg.Client({ connectionString: db.fixtureUrl }); await su.connect(); cleanups.push(() => su.end());
    const worker = `worker_origin_${db.name.slice(-8)}`;
    await su.query(`CREATE ROLE ${worker} LOGIN IN ROLE bulls96_session_ingest`);
    cleanups.push(() => su.query(`DROP ROLE IF EXISTS ${worker}`));
    const w = await openPair({ url: loginUrl(db, worker), observerUrl: db.fixtureUrl });
    cleanups.push(() => w.close());
    const payload = JSON.stringify({ tenant: { orgId: ORG, workspaceId: "ws", userId: "u" }, originId: "origin-1" });
    const originKey = "SELECT ((k>>32)&4294967295)::bigint c,(k&4294967295)::bigint o FROM(SELECT hashtextextended(jsonb_build_array('96bulls:ingest-origin-claim-v1',$1::text,'ws','u','origin-1')::text,0) k)s";
    const r = await expectBlocks(p, { holder: p.a, waiter: w.a, hold: (c) => install(c),
      wait: async (c) => { await c.query("SET LOCAL ROLE bulls96_session_ingest"); return c.query("SELECT sessions.ingest_origin_claim_buffered_batch($1::jsonb)", [payload]); },
      whileBlocked: async () => {
        const k = (await p.observer.query(originKey, [ORG])).rows[0];
        const held = await p.observer.query("SELECT count(*)::int n FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND classid=$2::bigint::oid AND objid=$3::bigint::oid AND objsubid=1", [w.a.pid, k.c, k.o]);
        expect(held.rows[0].n).toBe(0); // the origin advisory is not taken yet
        const marks = await p.observer.query("SELECT count(*)::int n FROM sessions.ingest_origin_claim_marks");
        expect(marks.rows[0].n).toBe(0);
      } });
    expect(r.receipt.waiting[0]).toMatchObject({ locktype: "advisory" });
    expect(r.waited).toMatchObject({ ok: false, error: { code: "RH042" } });
  });

  test("7c. a reapply refuses a retained history that drifted (one constraint removed), nothing applied", async () => {
    const db = await database();
    const o = await owner(db);
    await o.query(DOWN);
    await o.query("ALTER TABLE sessions.ingest_org_admission_hold_events DROP CONSTRAINT ingest_org_admission_hold_events_epoch_fkey");
    let error: { code?: string; message?: string } | null = null;
    try { await migrateAsOwner(db.ownerUrl); } catch (e) { error = e as { code?: string; message?: string }; }
    expect(error).not.toBeNull();
    expect(String(error?.message ?? "") + String(error?.code ?? "")).toMatch(/hold history is not this slot|55000/u);
    expect((await o.query("SELECT count(*)::int n FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062320_ingest_org_admission_fences.sql'")).rows[0].n).toBe(0);
    expect((await o.query("SELECT to_regprocedure('sessions.ingest_org_admission_hold_check(text,text)') IS NULL gone")).rows[0].gone).toBe(true);
  });

  async function probeRole(db: ScratchDatabase) {
    const su = new pg.Client({ connectionString: db.fixtureUrl }); await su.connect(); cleanups.push(() => su.end());
    const role = `hold_probe_${db.name.slice(-8)}`;
    await su.query(`CREATE ROLE ${role} NOLOGIN`);
    cleanups.push(() => su.query(`DROP OWNED BY ${role}; DROP ROLE IF EXISTS ${role}`));
    return { su, role };
  }
  const applied = async (o: pg.Client) => Number((await o.query("SELECT count(*)::int n FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062320_ingest_org_admission_fences.sql'")).rows[0].n);
  const checkFn = async (o: pg.Client) => (await o.query("SELECT to_regprocedure('sessions.ingest_org_admission_hold_check(text,text)') IS NOT NULL ok")).rows[0].ok as boolean;

  test("7d. the down refuses (nothing changed) while any non-owner grant exists on the retained history", async () => {
    const db = await database();
    const o = await owner(db);
    const { su, role } = await probeRole(db);
    await su.query(`GRANT SELECT ON sessions.ingest_org_admission_hold_events TO ${role}`);
    await expect(o.query(DOWN)).rejects.toMatchObject({ code: "55000" });
    await o.query("ROLLBACK").catch(() => {});
    expect(await applied(o)).toBe(1);
    expect(await checkFn(o)).toBe(true);
  });

  test("7e. a grant added after the down (table and column level) does not survive a reapply", async () => {
    const db = await database();
    const o = await owner(db);
    const { su, role } = await probeRole(db);
    await o.query(DOWN);
    await su.query(`GRANT SELECT ON sessions.ingest_org_admission_hold_events TO ${role}`);
    await su.query(`GRANT SELECT (held_org) ON sessions.ingest_org_admission_holds TO ${role}`);
    await su.query(`GRANT EXECUTE ON FUNCTION sessions.ingest_org_admission_hold_guard() TO ${role}`);
    await migrateAsOwner(db.ownerUrl);
    expect(await applied(o)).toBe(1);
    const priv = (await su.query(`SELECT has_table_privilege($1,'sessions.ingest_org_admission_hold_events','SELECT') t,
      has_column_privilege($1,'sessions.ingest_org_admission_holds','held_org','SELECT') c,
      has_function_privilege($1,'sessions.ingest_org_admission_hold_guard()','EXECUTE') f`, [role])).rows[0];
    expect(priv).toEqual({ t: false, c: false, f: false });
  });

  test("7f. a reapply refuses a retained history whose column default drifted, nothing applied", async () => {
    const db = await database();
    const o = await owner(db);
    await o.query(DOWN);
    await o.query("ALTER TABLE sessions.ingest_org_admission_hold_events ALTER COLUMN at DROP DEFAULT");
    let error: { code?: string; message?: string } | null = null;
    try { await migrateAsOwner(db.ownerUrl); } catch (e) { error = e as { code?: string; message?: string }; }
    expect(String(error?.message ?? "") + String(error?.code ?? "")).toMatch(/hold history is not this slot|55000/u);
    expect(await applied(o)).toBe(0);
    expect(await checkFn(o)).toBe(false);
  });

  test("7g. with BOTH timestamp defaults dropped before the down, the down refuses and keeps its ledger row and check", async () => {
    const db = await database();
    const o = await owner(db);
    await o.query("ALTER TABLE sessions.ingest_org_admission_holds ALTER COLUMN installed_at DROP DEFAULT");
    await o.query("ALTER TABLE sessions.ingest_org_admission_hold_events ALTER COLUMN at DROP DEFAULT");
    await expect(o.query(DOWN)).rejects.toMatchObject({ code: "55000" });
    await o.query("ROLLBACK").catch(() => {});
    expect(await applied(o)).toBe(1);
    expect(await checkFn(o)).toBe(true);
  });

  test("7h. with BOTH timestamp defaults dropped after the down, the reapply refuses and leaves them absent", async () => {
    const db = await database();
    const o = await owner(db);
    await o.query(DOWN);
    await o.query("ALTER TABLE sessions.ingest_org_admission_holds ALTER COLUMN installed_at DROP DEFAULT");
    await o.query("ALTER TABLE sessions.ingest_org_admission_hold_events ALTER COLUMN at DROP DEFAULT");
    let error: { code?: string; message?: string } | null = null;
    try { await migrateAsOwner(db.ownerUrl); } catch (e) { error = e as { code?: string; message?: string }; }
    expect(String(error?.message ?? "") + String(error?.code ?? "")).toMatch(/hold history is not this slot|55000/u);
    expect(await applied(o)).toBe(0);
    expect(await checkFn(o)).toBe(false);
    expect(Number((await o.query("SELECT count(*)::int n FROM pg_attrdef WHERE adrelid IN ('sessions.ingest_org_admission_holds'::regclass,'sessions.ingest_org_admission_hold_events'::regclass)")).rows[0].n)).toBe(0);
  });

  test("8. an install never blocks another org's admission", async () => {
    const db = await database();
    const p = await pair(db);
    const r = await expectNotBlocked(p, { holder: p.a, waiter: p.b, hold: (c) => install(c),
      wait: (c) => c.query("SELECT sessions.ingest_org_admission_hold_check($1,'admission')", [OTHER]) });
    expect(r.waited.ok).toBe(true);
  });
});
