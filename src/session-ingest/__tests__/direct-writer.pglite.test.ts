/**
 * DISPOSABLE OFFLINE NEGATIVE PROOFS of the direct-writer contract (design 2c; lander 8c9446631a3f, e3bab38c64a6).
 * Stand-in only: schema direct_proof (direct-writer-standin.ts) over every real migration, the erasure always a real
 * SQL-only source write (upload_deletions -> the 062340 trigger). The S3 batch record is modelled as the durable jsonb
 * the activator re-reads: {state, attempt, token, digest, fenceInstance, groups: [{chunkKey, sessionKey, eligible,
 * epoch, resets}]}, the per-group eligibility the commit must persist. The applied marker is the fence's explicit set
 * of applied erasure-history xids for one fence instance. No product code, no live apply.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { authorityFixture } from "./privacy-authority-support.ts";
import { DIRECT_STAND_IN } from "./direct-writer-standin.ts";

setDefaultTimeout(180_000);
const open: Array<() => unknown> = [];
afterEach(async () => { for (const c of open.splice(0).reverse()) await c(); });
const SLOTS = ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"];
const ORG = "org-direct";
const DIGEST = "d".repeat(64);

/** What the claim read and recorded (the S3 fence read): carried unchanged through prepare. */
interface Claim { attempt: number; token: string; bound: string; instance: string; epoch: number; resets: number; applied: string[] }
interface Group { chunkKey: string; sessionKey: string; eligible: boolean; epoch: number; resets: number }

async function fixture() {
  const f = await authorityFixture();
  open.push(f.close);
  await f.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const s of SLOTS) await f.db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [s]);
  await f.db.exec(DIRECT_STAND_IN);
  await f.db.query("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())", [ORG]);
  const q = async (sql: string, p: unknown[] = []) => (await f.db.query<Record<string, unknown>>(sql, p as never)).rows[0]!;
  const snap = async () => String((await q("SELECT pg_current_snapshot()::text s")).s);
  /** A SQL-only erasure; returns the per-effect identities of the history rows it created (the fence certifies these). */
  const erase = async (...sessions: string[]) => {
    const before = new Set(await ids());
    // One transaction: several sessions give several effects sharing ONE xid.
    await f.db.exec("BEGIN");
    for (const s of sessions) await f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,'ws','u','o','claude',$2)", [ORG, s]);
    await f.db.exec("COMMIT");
    return (await ids()).filter((i) => !before.has(i));
  };
  const ids = async () => (await f.db.query<{ i: string }>("SELECT direct_proof.effect_id(xid, ctid) i FROM sessions.ingest_org_erasure_history WHERE erased_org = $1", [ORG])).rows.map((r) => r.i);
  const claim = async (attempt: number, token: string, o: Partial<Claim> = {}): Promise<Claim> =>
    ({ attempt, token, bound: o.bound ?? await snap(), instance: o.instance ?? "F1", epoch: o.epoch ?? 0, resets: o.resets ?? 0, applied: o.applied ?? [] });
  const prepare = async (chunk: string, session: string, c: Claim, o: { digest?: string; sha?: string } = {}) =>
    String((await q("SELECT direct_proof.prepare($1,$2,$3,$4,$5,$6,$7,$8::pg_snapshot,$9,$10,$11,$12::text[]) r",
      [ORG, chunk, session, o.digest ?? DIGEST, o.sha ?? `sha-${chunk}`, c.attempt, c.token, c.bound, c.instance, c.epoch, c.resets, c.applied])).r);
  /** The re-read batch record of claim `c`, committed, with its per-group entries. */
  const record = (c: Claim, groups: Group[], o: { state?: string; digest?: string; instance?: string } = {}) =>
    ({ state: o.state ?? "committed", attempt: c.attempt, token: c.token, digest: o.digest ?? DIGEST, fenceInstance: o.instance ?? c.instance, groups });
  const grp = (chunkKey: string, sessionKey: string, eligible = true, epoch = 0, resets = 0): Group => ({ chunkKey, sessionKey, eligible, epoch, resets });
  const activate = async (chunk: string, c: Claim, evidence: unknown) =>
    String((await q("SELECT direct_proof.activate($1,$2,$3,$4,$5::jsonb) r", [ORG, chunk, c.attempt, c.token, evidence === null ? null : JSON.stringify(evidence)])).r);
  const verdict = async (chunk: string) => String((await q("SELECT direct_proof.verdict($1,$2) r", [ORG, chunk])).r);
  return { q, snap, erase, claim, prepare, record, grp, activate, verdict };
}

describe("direct writer: prepare never serves; activation binds the exact group entry of the committed record (stand-in)", () => {
  test("between prepare and commit, and after a lost commit ack, the reader answers absent; activation from the re-read record serves, idempotently", async () => {
    const x = await fixture();
    const c = await x.claim(1, "T1");
    expect(await x.prepare("c-s1", "s1", c)).toBe("prepared");
    expect(await x.verdict("c-s1")).toBe("absent");
    const rec = x.record(c, [x.grp("c-s1", "s1")]);
    expect(await x.verdict("c-s1")).toBe("absent"); // committed, its ack lost, not activated
    expect(await x.activate("c-s1", c, rec)).toBe("visible");
    expect(await x.activate("c-s1", c, rec)).toBe("visible"); // activation ack lost: idempotent
    expect((await x.q("SELECT count(*)::int n FROM direct_proof.effects WHERE chunk_key = 'c-s1'")).n).toBe(1);
    expect(await x.prepare("c-s2", "s2", c)).toBe("prepared");
    expect(await x.activate("c-s2", c, x.record(c, [x.grp("c-s2", "s2")], { state: "pending" }))).toBe("refused_evidence");
    expect(await x.activate("c-s2", c, null)).toBe("refused_evidence");
    expect(await x.verdict("c-s2")).toBe("absent");
  });

  test("a mixed batch, only s2 fenced at commit: s2 never activates (also on the retry); evidence that does not bind THIS chunk's entry is refused", async () => {
    const x = await fixture();
    const c = await x.claim(1, "T1");
    for (const s of ["s1", "s2", "s3"]) expect(await x.prepare(`c-${s}`, s, c)).toBe("prepared");
    const rec = x.record(c, [x.grp("c-s1", "s1"), x.grp("c-s2", "s2", false), x.grp("c-s3", "s3")]);
    expect(await x.activate("c-s1", c, rec)).toBe("visible");
    expect(await x.activate("c-s2", c, rec)).toBe("refused_fenced");
    expect(await x.activate("c-s2", c, rec)).toBe("refused"); // lost ack, same durable record: still refused
    expect(await x.activate("c-s3", c, x.record(c, [x.grp("c-s1", "s1")]))).toBe("refused_evidence"); // no entry for c-s3
    expect(await x.activate("c-s3", c, x.record(c, [x.grp("c-s3", "s1")]))).toBe("refused_evidence"); // another session
    expect(await x.activate("c-s3", c, x.record(c, [x.grp("c-s3", "s3", true, 1, 0)]))).toBe("refused_evidence"); // another epoch
    expect(await x.activate("c-s3", c, x.record(c, [x.grp("c-s3", "s3"), x.grp("c-s3", "s3")]))).toBe("refused_evidence"); // ambiguous
    expect(await x.activate("c-s3", c, x.record(c, [x.grp("c-s3", "s3")], { digest: "e".repeat(64) }))).toBe("refused_evidence");
    expect(await x.activate("c-s3", c, x.record(c, [x.grp("c-s3", "s3")]))).toBe("visible");
    expect([await x.verdict("c-s1"), await x.verdict("c-s2"), await x.verdict("c-s3")]).toEqual(["visible", "absent", "visible"]);
  });

  test("ordering is the authority's: a delayed prepare of an older attempt never supersedes its successor", async () => {
    const x = await fixture();
    const c1 = await x.claim(1, "T1"), c2 = await x.claim(2, "T2");
    expect(await x.prepare("c-s1", "s1", c1)).toBe("prepared");
    expect(await x.prepare("c-s1", "s1", c2)).toBe("prepared");
    expect(await x.prepare("c-s1", "s1", c1)).toBe("refused_delayed");
    expect(await x.prepare("c-s1", "s1", { ...c2, token: "T9" })).toBe("refused_token");
    expect(await x.activate("c-s1", c1, x.record(c1, [x.grp("c-s1", "s1")]))).toBe("refused_token");
    expect(await x.activate("c-s1", c2, x.record(c2, [x.grp("c-s1", "s1")]))).toBe("visible");
    expect(await x.prepare("c-s1", "s1", await x.claim(3, "T3"))).toBe("refused_already_visible");
  });

  test("attribution is immutable: the same chunk key under another session, batch or chunk digest is refused", async () => {
    const x = await fixture();
    const c = await x.claim(1, "T1"), c2 = await x.claim(2, "T2");
    expect(await x.prepare("c-k", "s1", c)).toBe("prepared");
    expect(await x.prepare("c-k", "s2", c)).toBe("refused_conflict");
    expect(await x.prepare("c-k", "s1", c2, { digest: "e".repeat(64) })).toBe("refused_conflict");
    expect(await x.prepare("c-k", "s1", c2, { sha: "other" })).toBe("refused_conflict");
    expect(await x.q("SELECT session_key, batch_digest, attempt FROM direct_proof.effects WHERE chunk_key = 'c-k'")).toEqual({ session_key: "s1", batch_digest: DIGEST, attempt: 1 });
  });

  test("replay barrier: an erase in the bound that the claim's fence does not certify as applied refuses; a later replay cannot qualify the stale claim; a new claim can", async () => {
    const x = await fixture();
    const e1 = await x.erase("s-other");
    expect(e1).toHaveLength(1);
    const stale = await x.claim(1, "T1", { applied: [] });
    expect(await x.prepare("c-s1", "s1", stale)).toBe("prepared");
    expect(await x.activate("c-s1", stale, x.record(stale, [x.grp("c-s1", "s1")]))).toBe("refused_stale_claim");
    expect(await x.activate("c-s1", stale, x.record(stale, [x.grp("c-s1", "s1")]))).toBe("refused_stale_claim"); // the replay since does not help
    expect(await x.verdict("c-s1")).toBe("absent");
    const fresh = await x.claim(2, "T2", { applied: e1 });
    expect(await x.prepare("c-s1", "s1", fresh)).toBe("prepared");
    expect(await x.activate("c-s1", fresh, x.record(fresh, [x.grp("c-s1", "s1")]))).toBe("visible");
  });

  test("delayed earlier erase (a hole): the fence certifies a LATER erase but not an earlier one, and the barrier refuses; membership, not a watermark", async () => {
    const x = await fixture();
    const early = await x.erase("s-a");
    const late = await x.erase("s-b");
    const c = await x.claim(1, "T1", { applied: late });
    expect(await x.prepare("c-s1", "s1", c)).toBe("prepared");
    expect(await x.activate("c-s1", c, x.record(c, [x.grp("c-s1", "s1")]))).toBe("refused_stale_claim");
    const full = await x.claim(2, "T2", { applied: [...late, ...early] });
    expect(await x.prepare("c-s1", "s1", full)).toBe("prepared");
    expect(await x.activate("c-s1", full, x.record(full, [x.grp("c-s1", "s1")]))).toBe("visible");
  });

  test("fence recreation: the commit's record names another fence instance than the claim read, so it is refused; a claim on the new instance must re-certify", async () => {
    const x = await fixture();
    const e1 = await x.erase("s-x");
    const c = await x.claim(1, "T1", { instance: "F1", applied: e1 });
    expect(await x.prepare("c-s1", "s1", c)).toBe("prepared");
    expect(await x.activate("c-s1", c, x.record(c, [x.grp("c-s1", "s1")], { instance: "F2" }))).toBe("refused_evidence");
    const onF2 = await x.claim(2, "T2", { instance: "F2", applied: [] });
    expect(await x.prepare("c-s1", "s1", onF2)).toBe("prepared");
    expect(await x.activate("c-s1", onF2, x.record(onF2, [x.grp("c-s1", "s1")]))).toBe("refused_stale_claim");
    expect(await x.verdict("c-s1")).toBe("absent");
  });

  test("an erase after the bound refuses activation; an idempotent activate after a revocation answers revoked, never visible", async () => {
    const x = await fixture();
    const c = await x.claim(1, "T1");
    expect(await x.prepare("c-s1", "s1", c)).toBe("prepared");
    const e = await x.erase("s1");
    expect(await x.activate("c-s1", c, x.record(c, [x.grp("c-s1", "s1")]))).toBe("refused_erased");
    expect(await x.verdict("c-s1")).toBe("absent");
    const c2 = await x.claim(1, "T1", { applied: e });
    expect(await x.prepare("c-s2", "s2", c2)).toBe("prepared");
    expect(await x.activate("c-s2", c2, x.record(c2, [x.grp("c-s2", "s2")]))).toBe("visible");
    await x.erase("s2");
    expect(await x.activate("c-s2", c2, x.record(c2, [x.grp("c-s2", "s2")]))).toBe("revoked");
    expect(await x.verdict("c-s2")).toBe("revoked");
  });

  test("two erasure effects of one org in ONE transaction (one shared xid): applying only one never certifies the other; replay after a crash between applications", async () => {
    const x = await fixture();
    const both = await x.erase("s-a", "s-b"); // one transaction, two effects
    expect(both).toHaveLength(2);
    expect(new Set(both.map((i) => i.split(":")[0])).size).toBe(1); // the same xid
    // The mirror applied the first effect, then crashed before the second: the fence certifies one effect only.
    const half = await x.claim(1, "T1", { applied: [both[0]!] });
    expect(await x.prepare("c-s1", "s1", half)).toBe("prepared");
    expect(await x.activate("c-s1", half, x.record(half, [x.grp("c-s1", "s1")]))).toBe("refused_stale_claim");
    // MUTATION: a per-xid certificate would have passed here (the shared xid is already "applied").
    const perXid = await x.q(`SELECT EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = $1
      AND NOT (h.xid::text = ANY ($2::text[]))) AS stale`, [ORG, [both[0]!.split(":")[0]]]);
    expect(perXid.stale).toBe(false);
    // The replay after the crash applies the second effect; the stale claim stays refused, a new claim proceeds.
    expect(await x.activate("c-s1", half, x.record(half, [x.grp("c-s1", "s1")]))).toBe("refused_stale_claim");
    const complete = await x.claim(2, "T2", { applied: both });
    expect(await x.prepare("c-s1", "s1", complete)).toBe("prepared");
    expect(await x.activate("c-s1", complete, x.record(complete, [x.grp("c-s1", "s1")]))).toBe("visible");
  });
});
