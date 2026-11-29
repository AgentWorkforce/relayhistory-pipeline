/**
 * The hold installer's PRODUCTION entry (scripts/backlog-hold.ts main: argument parsing, the wave scope check, stdin,
 * the owner session pool, pgHoldSession's own BEGIN READ COMMITTED / SET LOCAL / COMMIT, holdRun with the CLI's
 * HOLD_FANOUT_PROOF = design R) against real PostgreSQL (SESSION_INGEST_TEST_PG_URL; run.ts gives disposable 15/16/17)
 * on the OWNER login migrateAsOwner provisions. The client config uses local PostgreSQL without TLS, and the
 * accepted-stage preflight uses a fresh in-memory object store instead of S3.
 *   1 R's proposal SQL absent (production today): the dry reports unproven; the install refuses (42883, fail closed)
 *     and writes no hold
 *   2 R's SQL present, no custodian accepted: the install refuses hold_fanout_unproven, under the key, no hold
 *   3 a SYNTHETIC enrolled control (an invented custodian, attestations and enrollment): the dry reads proven and the
 *     install installs; the hold is live under the owner session's epoch
 *   4 the enrolled org has PUBLISHED BUFFERED history (canonical, buffer_receipt_kind staged): it still installs (the
 *     canonical-history count is canonical acceptance only, as R's own enroll and proof)
 *   5 a genuinely canonical org (an acceptance row, kind NULL): R refuses to enroll it, and the CLI install refuses
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { readFileSync } from "node:fs";
import { fixturePgUrl, migrateAsOwner, scratchDatabase, type ScratchDatabase } from "./hold-harness/pg.ts";
import { VersionedMemoryStore } from "./versioned-store.ts";
import { evidenceHash } from "../authority-evidence.ts";
import { epochHash } from "../erasure-window.ts";
import { main } from "../../../scripts/backlog-hold.ts";

setDefaultTimeout(300_000);
const url = fixturePgUrl();
const ORG = "5e5e5e5e-0000-4000-8000-0000000000f1";
const SHA = "1".repeat(40), DRY = "901";
const H = (o: string) => evidenceHash("org", o);
const SEQ = [H(ORG), "h_" + "2".repeat(32), "h_" + "3".repeat(32)];
const LISTS = { marker: SEQ, hold: SEQ }; // SYNTHETIC three-org sequence, tests only
const UP = readFileSync("supabase/proposals/fanout-proof-r/fanout-proof-r.up.sql", "utf8");
const hx = (c: string) => c.repeat(64);
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanups.splice(0).reverse()) await c().catch(() => {}); }, 120_000);

async function database(): Promise<{ db: ScratchDatabase; o: pg.Client }> {
  const db = await scratchDatabase(url!, { bootstrap: true, prefix: "holdr" });
  cleanups.push(() => db.drop());
  await migrateAsOwner(db.ownerUrl);
  const o = new pg.Client({ connectionString: db.ownerUrl }); await o.connect();
  cleanups.push(() => o.end());
  return { db, o };
}
const storeArgs = ["--bucket", "synthetic-bucket", "--region", "us-east-1"];
/** The CLI's own main, using the owner login and an isolated object store. */
const cli = (db: ScratchDatabase, argv: string[], stdin: Record<string, unknown>) =>
  main(argv, { stdin: () => JSON.stringify({ dbUrl: db.ownerUrl, ...stdin }), enabledOrgHashes: LISTS,
    store: new VersionedMemoryStore(),
    ownerConfig: (u) => ({ connectionString: u, options: "-c idle_in_transaction_session_timeout=60000" }) });
const dry = (db: ScratchDatabase) => cli(db, ["dry", ...storeArgs, "--sha", SHA, "--org", ORG], {});
const install = (db: ScratchDatabase) => cli(db, ["install", ...storeArgs, "--sha", SHA, "--dry-run", DRY, "--org", ORG, "--wave-org", H(ORG)],
  { approved: [{ orgHash: H(ORG), epochHash: null }] });
const status = async (o: pg.Client) => (await o.query("SELECT sessions.ingest_org_admission_hold_status($1) s", [ORG])).rows[0].s;

describe.skipIf(!url)("hold install through the production CLI with fan-out proof R (real PostgreSQL, owner session)", () => {
  test("1. R's proposal absent (production today): the dry reports unproven; the install refuses fail-closed and writes no hold", async () => {
    const { db, o } = await database();
    const d = await dry(db);
    expect(d.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "hold_fanout_unproven", fanout: "unproven", hold: "absent" });
    const i = await install(db);
    expect(i.ok).toBe(false);
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "hold_install_failed", hold: "not_read", epoch_hash: null });
    expect((await status(o)).hold).toBeNull();
    // The function really is absent here (what the installer hit: 42883).
    expect(await o.query("SELECT sessions.ingest_fanout_r_proven($1)", [ORG]).then(() => "ok", (e) => e.code)).toBe("42883");
  });

  test("2. R's SQL present, no custodian accepted: the install refuses hold_fanout_unproven and writes no hold", async () => {
    const { db, o } = await database();
    await o.query(UP);
    expect((await dry(db)).summary.per_org[0]).toMatchObject({ refused: "hold_fanout_unproven", fanout: "unproven" });
    const i = await install(db);
    expect(i.ok).toBe(false);
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "hold_fanout_unproven", fanout: "unproven", hold: "not_read", epoch_hash: null });
    expect((await status(o)).hold).toBeNull();
  });

  test("3. a SYNTHETIC enrolled control: the dry reads proven and the CLI install installs the hold on the owner session", async () => {
    const { db, o } = await database();
    await o.query(UP);
    // Invented custodian, attestations and enrollment (synthetic fixtures only; production has none).
    await o.query("SELECT sessions.ingest_fanout_r_custodian_accept('custodian-a',ARRAY['erased_history','presql_buffered'],$1)", [hx("f")]);
    for (const [kind, d] of [["erased_history", hx("1")], ["presql_buffered", hx("2")]] as const)
      await o.query("SELECT sessions.ingest_fanout_r_attest($1,$2,'custodian-a',$3,'-infinity','infinity')", [ORG, kind, d]);
    await o.query("SELECT sessions.ingest_fanout_r_enroll($1,gen_random_uuid(),$2,$3)", [ORG, hx("1"), hx("2")]);
    expect((await dry(db)).summary.per_org[0]).toMatchObject({ verdict: "ready", fanout: "proven", hold: "absent" });
    const i = await install(db);
    expect(i.ok).toBe(true);
    const live = (await status(o)).hold;
    expect(live).toMatchObject({ state: "held" });
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "installed", hold: "held", fanout: "proven", epoch_hash: epochHash(live.epoch) });
  });

  const enrolled = async (o: pg.Client) => {
    await o.query(UP);
    await o.query("SELECT sessions.ingest_fanout_r_custodian_accept('custodian-a',ARRAY['erased_history','presql_buffered'],$1)", [hx("f")]);
    for (const [kind, d] of [["erased_history", hx("1")], ["presql_buffered", hx("2")]] as const)
      await o.query("SELECT sessions.ingest_fanout_r_attest($1,$2,'custodian-a',$3,'-infinity','infinity')", [ORG, kind, d]);
    return () => o.query("SELECT sessions.ingest_fanout_r_enroll($1,gen_random_uuid(),$2,$3)", [ORG, hx("1"), hx("2")]);
  };
  const batch = (o: pg.Client, id: string, kind: string | null) => o.query(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,committed_at,publication_state,buffer_receipt_kind)
    VALUES($1,'ws','o',$2,'u',$3,$4,'committed',clock_timestamp(),'canonical',$5)`, [ORG, id, hx("d"), "rhr_" + hx("e"), kind]);

  test("4. an enrolled org with PUBLISHED BUFFERED history (canonical, receipt kind staged) installs through the CLI", async () => {
    const { db, o } = await database();
    const enroll = await enrolled(o);
    await batch(o, "b-published-buffered", "staged"); // published by ingest_publication_claim: canonical, receipt kind kept
    await enroll(); // R enrolls it: no canonical acceptance
    expect((await dry(db)).summary.per_org[0]).toMatchObject({ verdict: "ready", canonical_committed: 0, fanout: "proven" });
    const i = await install(db);
    expect(i.ok).toBe(true);
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "installed", hold: "held", canonical_committed: 0, fanout: "proven" });
  });

  test("5. a genuinely canonical org (an acceptance row, receipt kind NULL): R refuses to enroll it and the CLI install refuses", async () => {
    const { db, o } = await database();
    const enroll = await enrolled(o);
    await batch(o, "b-canonical-acceptance", null);
    expect(await enroll().then(() => "ok", (e) => e.code)).toBe("55000"); // R: org has canonical history
    const d = await dry(db);
    expect(d.summary.per_org[0]).toMatchObject({ verdict: "refused", canonical_committed: 1 });
    const i = await install(db);
    expect(i.ok).toBe(false);
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "hold_fanout_unproven", hold: "not_read" }); // R unproven refuses first
    expect((await status(o)).hold).toBeNull();
  });
});
