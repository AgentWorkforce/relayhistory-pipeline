/**
 * Restricted design R (docs/design/fanout-proof.md section 8.2) on PGlite: every migration, then the placeholder
 * supabase/proposals/fanout-proof-r/fanout-proof-r.up.sql. Synthetic fixtures only: the custodian, its acceptance
 * digest and the attestations are invented here to exercise the trusted positive path; production has none.
 * Canonical claims, commits and fan-out fences go through the real sqlLedger as the ingest role.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { sqlLedger } from "../ledger-sql.ts";
import { fanoutProofR } from "../fanout-proof-r.ts";
import { TENANT } from "./support.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

setDefaultTimeout(90000);
const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8");
const UP = "supabase/proposals/fanout-proof-r/fanout-proof-r.up.sql";
const DOWN = "supabase/proposals/fanout-proof-r/fanout-proof-r.down.sql";
const cleanups: Array<() => Promise<unknown> | void> = [];
afterEach(async () => { for (const c of cleanups.splice(0)) await c(); });
const H = (c: string) => c.repeat(64);
const ORG = TENANT.orgId, OTHER = "org-other";
const ERASED = H("1"), PRESQL = H("2");
const MACHINE = "srv_" + "a".repeat(32);

async function fixture() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } }); cleanups.push(() => db.close());
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  for (const f of readdirSync(join(root, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort()) await db.exec(read("supabase/migrations/" + f));
  await db.exec(`CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text);
    INSERT INTO sessions.__96bulls_migrations(name) VALUES('upstream:20261105062320_ingest_org_admission_fences.sql') ON CONFLICT DO NOTHING;`);
  await db.exec(read(UP));
  const raw: string[] = [];
  const run = async (sql: string, params: unknown[]) => {
    await db.exec("BEGIN;SET LOCAL ROLE bulls96_session_ingest");
    try { const r = await db.query(sql, params as never); await db.exec("COMMIT"); return r as never; }
    catch (e) { raw.push(String((e as Error).message)); await db.exec("ROLLBACK"); throw e; }
  };
  const ledger = sqlLedger(run as never);
  const code = (p: Promise<unknown>) => p.then(() => "ok", (e: any) => String(e?.code ?? e?.cause?.code ?? e?.message));
  const one = async (sql: string, p: unknown[] = []) => (await db.query<Record<string, any>>(sql, p)).rows[0]!;
  const events = async (org: string) => (await one("SELECT count(*)::int n FROM sessions.ingest_fanout_r_canonical_events WHERE event_org=$1", [org])).n as number;
  /** A canonical claim, then (optionally) its commit, for `org`. */
  const canonical = async (org: string, id: string, commit = true) => {
    const tenant = { ...TENANT, orgId: org };
    const claim = await ledger.claim({ tenant, originId: "origin-1", batchId: id, batchDigest: H("c"), receiptId: "rhr_" + H("d"),
      sessions: [["claude", "s-" + id]], records: [{ source: "claude", sessionId: "s-" + id, recordId: "r-" + id, revisionId: "r-" + id + ":1", revision: 1, digest: H("e") }] }) as any;
    expect(claim.kind).toBe("claimed");
    if (commit) await ledger.commit({ tenant, originId: "origin-1", batchId: id, batchDigest: H("c"), claimToken: claim.claimToken,
      sessions: [["claude", "s-" + id]], records: [], machineId: MACHINE });
    return { tenant, claimToken: claim.claimToken as string };
  };
  const accept = (c = "custodian-a", kinds = ["erased_history", "presql_buffered"]) =>
    db.query("SELECT sessions.ingest_fanout_r_custodian_accept($1,$2::text[],$3)", [c, kinds, H("f")]);
  const attest = (org: string, kind: string, digest: string, from = "-infinity", until = "infinity", c = "custodian-a") =>
    db.query("SELECT sessions.ingest_fanout_r_attest($1,$2,$3,$4,$5::timestamptz,$6::timestamptz)", [org, kind, c, digest, from, until]);
  const attestBoth = async (org: string) => { await attest(org, "erased_history", ERASED); await attest(org, "presql_buffered", PRESQL); };
  const enroll = (org: string, erased: string | null = ERASED, presql: string | null = PRESQL, req?: string) =>
    db.query("SELECT sessions.ingest_fanout_r_enroll($1,$2::uuid,$3,$4)", [org, req ?? crypto.randomUUID(), erased, presql]);
  const proven = async (org: string) => fanoutProofR(org, async (t, p) => (await db.query(t, p as never)).rows as never);
  /** The ledger's code, and that the database refused with R's own message. */
  const refusedByR = async (p: Promise<unknown>) => {
    const n = raw.length, c = await code(p);
    return c === "ledger_sqlstate_55000" && raw.length > n && raw.at(-1) === "fanout r: canonical work refused for an enrolled org";
  };
  return { db, ledger, code, refusedByR, one, events, canonical, accept, attest, attestBoth, enroll, proven };
}

describe("fanout-proof-r enrollment refuses without trusted, gapless evidence", () => {
  test("two well-formed digests with zero extant rows still refuse when no custodian is accepted (production today)", async () => {
    const f = await fixture();
    expect(await f.code(f.enroll(ORG))).toBe("55000");
    expect(await f.code(f.attest(ORG, "erased_history", ERASED))).toBe("55000"); // nobody may attest
    expect(await f.proven(ORG)).toBe(false);
  });

  test("missing or malformed digests are 22023; a custodian not accepted for a kind cannot attest it", async () => {
    const f = await fixture();
    expect(await f.code(f.enroll(ORG, "x".repeat(64)))).toBe("22023");
    expect(await f.code(f.enroll(ORG, null))).toBe("22023");
    expect(await f.code(f.enroll(ORG, ERASED, null))).toBe("22023");
    await f.accept("custodian-e", ["erased_history"]);
    expect(await f.code(f.attest(ORG, "presql_buffered", PRESQL, "-infinity", "infinity", "custodian-e"))).toBe("55000");
    // One kind attested, the other missing: refused even with zero extant rows.
    await f.attest(ORG, "erased_history", ERASED, "-infinity", "infinity", "custodian-e");
    expect(await f.code(f.enroll(ORG))).toBe("55000");
  });

  test("wrong org, wrong kind, unrecognized digest and a gapped interval each refuse; the trusted path enrolls", async () => {
    const f = await fixture();
    await f.accept();
    // Wrong org: full attestations exist, but for another org.
    await f.attestBoth(OTHER);
    expect(await f.code(f.enroll(ORG))).toBe("55000");
    // Wrong kind: each digest is attested, but under the other kind.
    await f.attest("org-kind", "erased_history", PRESQL); await f.attest("org-kind", "presql_buffered", ERASED);
    expect(await f.code(f.enroll("org-kind"))).toBe("55000");
    // Unrecognized digest for one kind.
    await f.attestBoth("org-digest");
    expect(await f.code(f.enroll("org-digest", ERASED, H("9")))).toBe("55000");
    // Gapped: presql attested to 2020 and from 2021 on, never 2020 to 2021, though the named receipt reaches the fence.
    const G = "org-gap";
    await f.attest(G, "erased_history", ERASED);
    await f.attest(G, "presql_buffered", H("3"), "-infinity", "2020-01-01");
    await f.attest(G, "presql_buffered", H("4"), "2021-01-01", "infinity");
    expect(await f.code(f.enroll(G, ERASED, H("4")))).toBe("55000");
    // The gap closed: the handoff receipt enrolls; a receipt that stops before coverage start never does.
    await f.attest(G, "presql_buffered", H("5"), "2019-06-01", "2021-06-01");
    expect(await f.code(f.enroll(G, ERASED, H("3")))).toBe("55000");
    const req = crypto.randomUUID();
    expect(await f.code(f.enroll(G, ERASED, H("4"), req))).toBe("ok");
    expect(await f.code(f.enroll(G, ERASED, H("4"), req))).toBe("ok"); // the same request: a no-op
    expect(await f.code(f.enroll(G, ERASED, H("4")))).toBe("55000"); // another request
    expect(await f.proven(G)).toBe(true);
    expect(await f.proven("org-digest")).toBe(false);
  });

  test("a named receipt must itself contain the handoff: a future-only digest refuses even with otherwise complete coverage", async () => {
    const f = await fixture();
    await f.accept();
    // Complete, gapless coverage of both kinds by other receipts, and a future-only presql receipt.
    await f.attestBoth(ORG);
    await f.attest(ORG, "presql_buffered", H("6"), "2999-01-01", "infinity");
    expect(await f.code(f.enroll(ORG, ERASED, H("6")))).toBe("55000");
    await f.attest(ORG, "erased_history", H("7"), "2999-01-01", "infinity");
    expect(await f.code(f.enroll(ORG, H("7"), PRESQL))).toBe("55000");
    expect(await f.code(f.enroll(ORG))).toBe("ok"); // the receipts that do contain the handoff
  });

  test("attestations that stop before coverage start leave a gap through the fence", async () => {
    const f = await fixture();
    await f.accept();
    await f.attest(ORG, "erased_history", ERASED, "-infinity", "2000-01-01");
    await f.attest(ORG, "presql_buffered", PRESQL);
    expect(await f.code(f.enroll(ORG))).toBe("55000");
  });
});

describe("fanout-proof-r ledger, fence and predicate", () => {
  test("canonical history refuses enrollment: a committed batch, or only a ledger event after the batch was erased", async () => {
    const f = await fixture();
    await f.accept();
    await f.attestBoth(ORG); await f.attestBoth(OTHER);
    await f.canonical(ORG, "b1");
    expect(await f.events(ORG)).toBe(2); // claim + commit
    expect(await f.code(f.enroll(ORG))).toBe("55000");
    // Erase the batch rows (as a user erase would): the ledger still remembers, so enrollment still refuses.
    await f.db.query("DELETE FROM sessions.ingest_batches WHERE org_id=$1", [ORG]);
    expect(await f.code(f.enroll(ORG))).toBe("55000");
    // The ledger itself is insert-only.
    expect(await f.code(f.db.query("DELETE FROM sessions.ingest_fanout_r_canonical_events"))).toBe("55000");
    expect(await f.code(f.db.query("UPDATE sessions.ingest_fanout_r_canonical_events SET event_org='x'"))).toBe("55000");
    expect(await f.code(f.db.query("TRUNCATE sessions.ingest_fanout_r_canonical_events"))).toBe("55000");
    expect(await f.code(f.db.query("DELETE FROM sessions.ingest_fanout_r_attestations"))).toBe("55000");
    // An unrelated org with no canonical history enrolls and is proven.
    expect(await f.code(f.enroll(OTHER))).toBe("ok");
    expect(await f.proven(OTHER)).toBe(true);
    expect(await f.proven(ORG)).toBe(false);
  });

  test("a pending canonical claim refuses enrollment; a published buffered batch does not", async () => {
    const f = await fixture();
    await f.accept();
    await f.attestBoth(ORG); await f.attestBoth(OTHER);
    await f.canonical(ORG, "p1", false);
    expect(await f.code(f.enroll(ORG))).toBe("55000");
    expect((await f.one("SELECT count(*)::int n FROM sessions.ingest_fanout_r_canonical_events WHERE event_org=$1 AND kind='claim'", [ORG])).n).toBe(1);
    // A buffered batch after publication reads publication_state 'canonical' with a 'staged' buffer receipt.
    await f.db.query(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,committed_at,publication_state,buffer_receipt_kind)
      VALUES($1,$2,'origin-1','buf-1',$3,$4,$5,'committed',now(),'canonical','staged')`, [OTHER, TENANT.workspaceId, TENANT.userId, H("c"), "rhr_" + H("d")]);
    expect(await f.code(f.enroll(OTHER))).toBe("ok");
    expect(await f.proven(OTHER)).toBe(true);
  });

  test("an enrolled org's canonical claim, commit and fan-out fence refuse and record nothing; other orgs proceed", async () => {
    const f = await fixture();
    await f.accept();
    await f.attestBoth(ORG);
    expect(await f.code(f.enroll(ORG))).toBe("ok");
    const tenant = { ...TENANT, orgId: ORG }, token = crypto.randomUUID();
    expect(await f.refusedByR(f.canonical(ORG, "after"))).toBe(true);
    expect(await f.refusedByR(f.ledger.commit({ tenant, originId: "origin-1", batchId: "after", batchDigest: H("c"), claimToken: token,
      sessions: [["claude", "s-after"]], records: [], machineId: MACHINE } as never))).toBe(true);
    expect(await f.refusedByR(f.ledger.fanoutFence(tenant, "origin-1", [["claude", "s-after"]], { batchDigest: H("c"), claimToken: token } as never))).toBe(true);
    expect(await f.events(ORG)).toBe(0);
    expect((await f.one("SELECT count(*)::int n FROM sessions.ingest_batches WHERE org_id=$1", [ORG])).n).toBe(0);
    expect(await f.proven(ORG)).toBe(true);
    await f.canonical(OTHER, "o1");
    expect((await f.one("SELECT array_agg(kind ORDER BY kind)::text k FROM sessions.ingest_fanout_r_canonical_events WHERE event_org=$1", [OTHER])).k).toBe("{claim,commit}");
  });

  test("the predicate fails closed: coverage ended or restarted after enrollment, unknown org, malformed rows", async () => {
    const f = await fixture();
    await f.accept();
    await f.attestBoth(ORG);
    await f.enroll(ORG);
    expect(await f.proven(ORG)).toBe(true);
    expect(await f.proven("org-unknown")).toBe(false);
    expect(await fanoutProofR("", async () => [{ proven: true }])).toBe(false);
    expect(await fanoutProofR(ORG, async () => [{ proven: "true" }])).toBe(false);
    expect(await fanoutProofR(ORG, async () => [{ proven: true }, { proven: true }])).toBe(false);
    expect(await fanoutProofR(ORG, async () => [])).toBe(false);
    await f.db.query("SELECT pg_sleep(0.002)");
    await f.db.exec("INSERT INTO sessions.ingest_fanout_r_coverage(kind) VALUES('ended')");
    expect(await f.proven(ORG)).toBe(false);
    await f.db.query("SELECT pg_sleep(0.002)");
    await f.db.exec("INSERT INTO sessions.ingest_fanout_r_coverage(kind) VALUES('started')");
    expect(await f.proven(ORG)).toBe(false); // a coverage gap after enrollment: no longer proven
  });

  test("repeated canonical work keeps one ledger row per org and kind", async () => {
    const f = await fixture();
    for (const id of ["r1", "r2", "r3"]) await f.canonical(OTHER, id);
    expect(await f.events(OTHER)).toBe(2);
  });

  test("the down restores 062320's two entries exactly, drops the trigger and keeps the records; a reapply restarts coverage", async () => {
    const f = await fixture();
    await f.accept(); await f.attestBoth(ORG); await f.enroll(ORG);
    const src = read("supabase/migrations/20261105062320_ingest_org_admission_fences.sql");
    const body = (name: string, tag: string) => {
      const i = src.lastIndexOf(`CREATE OR REPLACE FUNCTION sessions.${name}(p jsonb)`); const o = src.indexOf(`$${tag}$`, i) + tag.length + 2;
      return src.slice(o, src.indexOf(`$${tag}$`, o));
    };
    // Applied: each entry is 062320's body with exactly one marked line after its hold check.
    const mark = " PERFORM sessions.ingest_org_admission_hold_check(sessions.ingest_identifier(p#>'{tenant,orgId}',false),'admission'); -- 062320 org admission hold\n";
    for (const [n, t, k] of [["ingest_commit_batch", "commit", "commit"], ["ingest_fanout_fence", "ffence", "fence"]] as const) {
      const orig = body(n, t);
      expect(orig.split(mark).length).toBe(2);
      expect((await f.one("SELECT prosrc s FROM pg_proc WHERE oid=$1::regprocedure", [`sessions.${n}(jsonb)`])).s)
        .toBe(orig.replace(mark, mark + ` PERFORM sessions.ingest_fanout_r_canonical(sessions.ingest_identifier(p#>'{tenant,orgId}',false),'${k}'); -- fanout-proof-r\n`));
    }
    await f.db.query("SELECT pg_sleep(0.002)");
    await f.db.exec(read(DOWN));
    for (const [n, t] of [["ingest_commit_batch", "commit"], ["ingest_fanout_fence", "ffence"]] as const)
      expect((await f.one("SELECT prosrc s FROM pg_proc WHERE oid=$1::regprocedure", [`sessions.${n}(jsonb)`])).s).toBe(body(n, t));
    expect((await f.one("SELECT count(*)::int n FROM pg_trigger WHERE tgname='ingest_fanout_r_batch_ledger'")).n).toBe(0);
    expect((await f.one("SELECT to_regprocedure('sessions.ingest_fanout_r_proven(text)') IS NULL AS gone")).gone).toBe(true);
    expect((await f.one("SELECT count(*)::int n FROM sessions.ingest_fanout_r_enrollments")).n).toBe(1);
    // While the slot is down, canonical work is not recorded; a reapply starts a new coverage that postdates the
    // enrollment, so the old enrollment no longer proves anything.
    await f.canonical(OTHER, "gap");
    expect(await f.events(OTHER)).toBe(0);
    await f.db.query("SELECT pg_sleep(0.002)");
    await f.db.exec(read(UP));
    expect(await f.proven(ORG)).toBe(false);
    expect(await f.proven(OTHER)).toBe(false);
  });
});
