/**
 * DISPOSABLE OFFLINE NEGATIVE PROOFS of the direct-writer contract (design 2c; lander 8c9446631a3f). Stand-in only:
 * schema direct_proof (direct-writer-standin.ts) over every real migration, the erasure always a real SQL-only source
 * write (upload_deletions -> the 062340 trigger). The S3 batch record is modelled as a durable object carrying, at
 * commit, the per-effect ELIGIBILITY (which session groups the commit's fence recheck did not fence): the evidence an
 * activation needs, preserved across a lost commit acknowledgement. No product code, no live apply.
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

/** The durable S3 batch record (ledger-s3 BatchDoc, extended): written at commit, re-readable after a lost ack. */
interface BatchRecord { state: "pending" | "committed"; attempt: number; token: string; digest: string; eligible: Record<string, boolean> }

async function fixture() {
  const f = await authorityFixture();
  open.push(f.close);
  await f.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const s of SLOTS) await f.db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [s]);
  await f.db.exec(DIRECT_STAND_IN);
  await f.db.query("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())", [ORG]);
  const q = async (sql: string, p: unknown[] = []) => (await f.db.query<Record<string, unknown>>(sql, p as never)).rows[0]!;
  const snap = async () => String((await q("SELECT pg_current_snapshot()::text s")).s);
  const erase = (session: string) => f.db.query(
    "INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,'ws','u','o','claude',$2)", [ORG, session]);
  const prepare = async (chunk: string, session: string, attempt: number, token: string, bound: string, applied: string, o: { digest?: string; sha?: string } = {}) =>
    String((await q("SELECT direct_proof.prepare($1,$2,$3,$4,$5,$6,$7,$8::pg_snapshot,$9::pg_snapshot) r",
      [ORG, chunk, session, o.digest ?? DIGEST, o.sha ?? `sha-${chunk}`, attempt, token, bound, applied])).r);
  const activate = async (chunk: string, session: string, attempt: number, token: string, rec: BatchRecord | null) =>
    String((await q("SELECT direct_proof.activate($1,$2,$3,$4,$5,$6,$7,$8) r",
      [ORG, chunk, attempt, token, rec?.state ?? null, rec?.attempt ?? null, rec?.token ?? null, rec ? rec.eligible[session] ?? null : null])).r);
  const verdict = async (chunk: string) => String((await q("SELECT direct_proof.verdict($1,$2) r", [ORG, chunk])).r);
  return { f, q, snap, erase, prepare, activate, verdict };
}

describe("direct writer: prepare never serves; activation needs commit-bound per-effect eligibility (stand-in)", () => {
  test("between prepare and commit, and after a lost commit ack, the reader answers absent; activation from the re-read record serves", async () => {
    const x = await fixture();
    const bound = await x.snap(), applied = bound;
    expect(await x.prepare("c-s1", "s1", 1, "T1", bound, applied)).toBe("prepared");
    expect(await x.verdict("c-s1")).toBe("absent"); // prepared: not servable
    // The S3 commit lands, its acknowledgement is lost: no activation yet.
    const rec: BatchRecord = { state: "committed", attempt: 1, token: "T1", digest: DIGEST, eligible: { s1: true } };
    expect(await x.verdict("c-s1")).toBe("absent");
    // Recovery (the retry, or the reconciler) re-reads the durable record and activates.
    expect(await x.activate("c-s1", "s1", 1, "T1", rec)).toBe("visible");
    expect(await x.verdict("c-s1")).toBe("visible");
    // Activation ack lost: the retry is idempotent (visible, one row).
    expect(await x.activate("c-s1", "s1", 1, "T1", rec)).toBe("visible");
    expect((await x.q("SELECT count(*)::int n FROM direct_proof.effects WHERE chunk_key = 'c-s1'")).n).toBe(1);
    // Without commit evidence (the record still pending, or unreadable): refused, closed.
    expect(await x.prepare("c-s2", "s2", 1, "T1", bound, applied)).toBe("prepared");
    expect(await x.activate("c-s2", "s2", 1, "T1", { ...rec, state: "pending" })).toBe("refused_evidence");
    expect(await x.activate("c-s2", "s2", 1, "T1", null)).toBe("refused_evidence");
    expect(await x.verdict("c-s2")).toBe("absent");
  });

  test("a mixed batch where only one group was fenced at commit: the fenced effect is never activated, even after a lost ack", async () => {
    const x = await fixture();
    const bound = await x.snap();
    for (const s of ["s1", "s2"]) expect(await x.prepare(`c-${s}`, s, 1, "T1", bound, bound)).toBe("prepared");
    // The commit's fence recheck fenced s2 only (its epoch moved): the record carries that per effect, durably.
    const rec: BatchRecord = { state: "committed", attempt: 1, token: "T1", digest: DIGEST, eligible: { s1: true, s2: false } };
    expect(await x.activate("c-s1", "s1", 1, "T1", rec)).toBe("visible");
    expect(await x.activate("c-s2", "s2", 1, "T1", rec)).toBe("refused_fenced");
    // Lost ack, retry from the SAME durable record: still refused (a batch token and digest alone could not tell).
    expect(await x.activate("c-s2", "s2", 1, "T1", rec)).toBe("refused");
    expect([await x.verdict("c-s1"), await x.verdict("c-s2")]).toEqual(["visible", "absent"]);
    // Negative control: evidence WITHOUT per-effect eligibility (undefined for s2) is not enough.
    expect(await x.prepare("c-s3", "s3", 1, "T1", bound, bound)).toBe("prepared");
    expect(await x.activate("c-s3", "s3", 1, "T1", { ...rec, eligible: {} })).toBe("refused_fenced");
  });

  test("ordering is the authority's: a delayed prepare of an older attempt never supersedes its successor", async () => {
    const x = await fixture();
    const bound = await x.snap();
    expect(await x.prepare("c-s1", "s1", 1, "T1", bound, bound)).toBe("prepared");
    expect(await x.prepare("c-s1", "s1", 2, "T2", bound, bound)).toBe("prepared"); // successor supersedes (unactivated)
    expect(await x.prepare("c-s1", "s1", 1, "T1", bound, bound)).toBe("refused_delayed"); // the old claim, late
    expect(await x.prepare("c-s1", "s1", 2, "T9", bound, bound)).toBe("refused_token"); // same attempt, other token
    const rec1: BatchRecord = { state: "committed", attempt: 1, token: "T1", digest: DIGEST, eligible: { s1: true } };
    expect(await x.activate("c-s1", "s1", 1, "T1", rec1)).toBe("refused_token"); // the old attempt cannot activate
    const rec2: BatchRecord = { state: "committed", attempt: 2, token: "T2", digest: DIGEST, eligible: { s1: true } };
    expect(await x.activate("c-s1", "s1", 2, "T2", rec2)).toBe("visible");
    // Once visible, no later attempt re-prepares over it.
    expect(await x.prepare("c-s1", "s1", 3, "T3", bound, bound)).toBe("refused_already_visible");
  });

  test("attribution is immutable: the same chunk key under another session, batch or digest is refused", async () => {
    const x = await fixture();
    const bound = await x.snap();
    expect(await x.prepare("c-k", "s1", 1, "T1", bound, bound)).toBe("prepared");
    expect(await x.prepare("c-k", "s2", 1, "T1", bound, bound)).toBe("refused_conflict");
    expect(await x.prepare("c-k", "s1", 2, "T2", bound, bound, { digest: "e".repeat(64) })).toBe("refused_conflict");
    expect(await x.prepare("c-k", "s1", 2, "T2", bound, bound, { sha: "other" })).toBe("refused_conflict");
    const row = await x.q("SELECT session_key, batch_digest, attempt FROM direct_proof.effects WHERE chunk_key = 'c-k'");
    expect(row).toEqual({ session_key: "s1", batch_digest: DIGEST, attempt: 1 });
  });

  test("replay barrier: a SQL-first erase before the bound that the claim's fence read did not include refuses; a later receipt cannot qualify the stale claim; a new claim can", async () => {
    const x = await fixture();
    const applied = await x.snap(); // what the claim's S3 fence read had applied
    await x.erase("s-other"); // a SQL-first erasure, committed BEFORE the bound, not yet in the S3 fence
    const bound = await x.snap();
    expect(await x.prepare("c-s1", "s1", 1, "T1", bound, applied)).toBe("prepared");
    const rec: BatchRecord = { state: "committed", attempt: 1, token: "T1", digest: DIGEST, eligible: { s1: true } };
    expect(await x.activate("c-s1", "s1", 1, "T1", rec)).toBe("refused_stale_claim");
    // The replay lands afterwards (the fence now includes the erase): the STALE claim stays refused. Its applied
    // snapshot is the one recorded at prepare, never replaced by a later receipt.
    expect(await x.activate("c-s1", "s1", 1, "T1", rec)).toBe("refused_stale_claim");
    expect(await x.verdict("c-s1")).toBe("absent");
    // A NEW claim, reading the fence after the replay (applied now includes the erase), may proceed.
    const applied2 = await x.snap(), bound2 = await x.snap();
    expect(await x.prepare("c-s1", "s1", 2, "T2", bound2, applied2)).toBe("prepared");
    expect(await x.activate("c-s1", "s1", 2, "T2", { ...rec, attempt: 2, token: "T2" })).toBe("visible");
  });

  test("an erase after the bound refuses activation; an idempotent activate after a revocation answers revoked, never visible", async () => {
    const x = await fixture();
    const bound = await x.snap();
    expect(await x.prepare("c-s1", "s1", 1, "T1", bound, bound)).toBe("prepared");
    await x.erase("s1");
    const rec: BatchRecord = { state: "committed", attempt: 1, token: "T1", digest: DIGEST, eligible: { s1: true } };
    expect(await x.activate("c-s1", "s1", 1, "T1", rec)).toBe("refused_erased");
    expect(await x.verdict("c-s1")).toBe("absent");
    // Visible first, then revoked: a repeated (idempotent) activate rechecks revocation.
    const b2 = await x.snap();
    expect(await x.prepare("c-s2", "s2", 1, "T1", b2, b2)).toBe("prepared");
    const rec2: BatchRecord = { ...rec, eligible: { s2: true } };
    expect(await x.activate("c-s2", "s2", 1, "T1", rec2)).toBe("visible");
    await x.erase("s2");
    expect(await x.activate("c-s2", "s2", 1, "T1", rec2)).toBe("revoked");
    expect(await x.verdict("c-s2")).toBe("revoked");
  });
});
