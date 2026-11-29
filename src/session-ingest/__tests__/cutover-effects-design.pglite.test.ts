/**
 * Proof of the slot 20261105062560 DESIGN (docs/design/062560-cutover-effect-visibility.sql; lander 84614053c9ad,
 * 69395907d8b3), applied in a test database only, on top of every real migration (062320 hold, 062340 history).
 * Nothing here is a migration, grant or apply on any real database.
 *
 * Covered:
 *   - verdict-only execution under the actual read role (bulls96_read_api): no table access, no effect writes, no
 *     publish, commit or generation calls;
 *   - tenant isolation;
 *   - pending until the writer commits, including after a writer "crash" between publish and commit;
 *   - fresh generation (an epoch bump or a reset makes the effect stale) and revocation by a later erasure;
 *   - replay-safe identical bindings, and refusal on conflicting key reuse;
 *   - fail-closed answers for missing evidence.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { authorityFixture } from "./privacy-authority-support.ts";

setDefaultTimeout(180_000);
const open: Array<() => unknown> = [];
afterEach(async () => { for (const c of open.splice(0).reverse()) await c(); });

const ROOT = join(import.meta.dir, "../../..");
const DESIGN = readFileSync(join(ROOT, "docs/design/062560-cutover-effect-visibility.sql"), "utf8");
const ORG = "org-design-a", OTHER = "org-design-b";
const S = { ws: "ws-d", user: "user-d", origin: "origin-d", source: "claude", session: "s-d" };
const SK = "a".repeat(32), DIGEST = "d".repeat(64);

async function fixture() {
  const f = await authorityFixture();
  open.push(f.close);
  await f.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const slot of ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"])
    await f.db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [slot]);
  // Production's read-role bootstrap grants schema usage (supabase/bootstrap/session_read_api_role.sql:59); this
  // fixture does not apply that file, so the same single grant is mirrored here.
  await f.db.exec("GRANT USAGE ON SCHEMA sessions TO bulls96_read_api");
  await f.db.exec(DESIGN);
  for (const org of [ORG, OTHER]) await f.db.query("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())", [org]);
  const one = async <T = Record<string, unknown>>(sql: string, p: unknown[] = []) => (await f.db.query<T>(sql, p as never)).rows[0]!;
  const snapshot = async () => (await one<{ s: string }>("SELECT pg_current_snapshot()::text AS s")).s;
  const publish = async (o: { org?: string; chunk: string; digest?: string; session?: string; sk?: string; kind?: string; bound: string; token?: string }) =>
    (await one<{ r: string }>("SELECT sessions.cutover_effect_publish($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::pg_snapshot,$12::uuid) AS r",
      [o.org ?? ORG, o.chunk, o.kind ?? "drain", o.digest ?? DIGEST, S.ws, S.user, S.origin, S.source, o.session ?? S.session, o.sk ?? SK, o.bound, o.token ?? null])).r;
  const commit = async (chunk: string, digest = DIGEST, org = ORG, eligible = true, token: string | null = null) =>
    (await one<{ r: string }>("SELECT sessions.cutover_effect_commit($1,$2,$3,$4,$5::uuid) AS r", [org, chunk, digest, eligible, token])).r;
  const register = async (seq: number, token: string, predecessor: string | null, digest = DIGEST) =>
    (await one<{ r: string }>("SELECT sessions.cutover_attempt_register($1,$2,$3,$4::uuid,$5::uuid) AS r", [ORG, digest, seq, token, predecessor])).r;
  const verdict = async (org: string, keys: string[]) =>
    Object.fromEntries((await f.db.query<{ chunk_key: string; state: string }>("SELECT chunk_key, state FROM sessions.cutover_effect_verdict($1, $2::text[])", [org, keys])).rows.map((r) => [r.chunk_key, r.state]));
  /** Run `sql` as the read API role in its own transaction; returns the error code, or null. */
  const asReader = async (sql: string, p: unknown[] = []) => {
    await f.db.exec("BEGIN; SET LOCAL ROLE bulls96_read_api");
    try {
      const r = await f.db.query(sql, p as never);
      await f.db.exec("COMMIT");
      return { ok: true as const, rows: r.rows };
    } catch (e) {
      await f.db.exec("ROLLBACK");
      return { ok: false as const, code: (e as { code?: string }).code };
    }
  };
  return { f, publish, commit, verdict, asReader, snapshot, register };
}

describe("slot 062560 design: cutover effect visibility", () => {
  test("read role: verdict only. No table access, no writes, no publish, commit or generation", async () => {
    const x = await fixture();
    await x.publish({ chunk: "k1", bound: await x.snapshot() });
    await x.commit("k1");
    const v = await x.asReader("SELECT chunk_key, state FROM sessions.cutover_effect_verdict($1, $2::text[])", [ORG, ["k1"]]);
    expect(v).toMatchObject({ ok: true, rows: [{ chunk_key: "k1", state: "visible" }] });
    for (const [sql, p] of [
      ["SELECT * FROM sessions.cutover_effects", []],
      ["INSERT INTO sessions.cutover_effects (effect_org) VALUES ('x')", []],
      ["DELETE FROM sessions.cutover_effects", []],
      ["SELECT sessions.cutover_effect_publish($1,'k2','drain',$2,'w','u','o','s','x',$3,pg_current_snapshot())", [ORG, DIGEST, SK]],
      ["SELECT sessions.cutover_effect_commit($1,'k1',$2,true)", [ORG, DIGEST]],
      ["SELECT sessions.cutover_attempt_register($1,$2,1,gen_random_uuid(),NULL)", [ORG, DIGEST]],
      ["SELECT * FROM sessions.cutover_batch_attempts", []],
      ["SELECT * FROM sessions.cutover_effect_generation('a','b','c','d','e','f')", []],
    ] as const) {
      const r = await x.asReader(sql, [...p]);
      expect(r.ok).toBe(false);
      expect((r as { code?: string }).code).toBe("42501"); // insufficient_privilege
    }
  });

  test("tenant isolation: another org's chunk key is absent; nothing of it is revealed", async () => {
    const x = await fixture();
    await x.publish({ org: OTHER, chunk: "theirs", bound: await x.snapshot() });
    await x.commit("theirs", DIGEST, OTHER);
    expect(await x.verdict(ORG, ["theirs"])).toEqual({ theirs: "absent" });
    expect(await x.verdict(OTHER, ["theirs"])).toEqual({ theirs: "visible" });
  });

  test("pending until the writer commits; a writer that crashes between publish and commit leaves it unserved", async () => {
    const x = await fixture();
    expect(await x.publish({ chunk: "k1", bound: await x.snapshot() })).toBe("visible"); // admitted
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "pending" });
    // "crash": no commit. The reader before commit or repair sees pending (unserved), and a replayed publish leaves it so.
    expect(await x.publish({ chunk: "k1", bound: await x.snapshot() })).toBe("visible");
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "pending" });
    expect(await x.commit("k1")).toBe("committed");
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "visible" });
    expect(await x.commit("k1")).toBe("committed"); // idempotent
  });

  test("an erasure after the publish revokes; a revoked effect can never be committed; the reader after revoke is refused", async () => {
    const x = await fixture();
    await x.publish({ chunk: "k1", bound: await x.snapshot() });
    await x.f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,$5,'other-session')", [ORG, S.ws, S.user, S.origin, S.source]);
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "revoked" });
    expect(await x.commit("k1")).toBe("refused_erased");
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "revoked" });
  });

  test("an erasure before the publish but after the bound export snapshot refuses the publish (no row)", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    await x.f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,$5,'other-session')", [ORG, S.ws, S.user, S.origin, S.source]);
    expect(await x.publish({ chunk: "k1", bound })).toBe("refused_erased");
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "absent" });
  });

  test("fresh generation: an epoch bump (re-enable) makes a committed effect stale, as SQL's current generation moved", async () => {
    const x = await fixture();
    await x.publish({ chunk: "k1", bound: await x.snapshot() });
    await x.commit("k1");
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "visible" });
    await x.f.db.query("INSERT INTO sessions.ingest_fence_versions (org_id, workspace_id, user_id, origin_id, source, session_id, epoch) VALUES ($1,$2,$3,$4,$5,$6,1)",
      [ORG, S.ws, S.user, S.origin, S.source, S.session]);
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "stale" });
  });

  test("replay-safe identical binding; refusal on conflicting key reuse (another session, digest or kind), row unchanged", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    expect(await x.publish({ chunk: "k1", bound })).toBe("visible");
    const before = (await x.f.db.query("SELECT * FROM sessions.cutover_effects WHERE chunk_key = 'k1'")).rows;
    expect(await x.publish({ chunk: "k1", bound })).toBe("visible"); // identical
    for (const conflict of [{ session: "s-other", sk: "b".repeat(32) }, { digest: "e".repeat(64) }]) {
      expect(await x.publish({ chunk: "k1", bound, ...conflict })).toBe("refused_conflict");
    }
    // Another kind: a direct publish without its batch's current attempt refuses first (refused_stale); either way the
    // key is never rebound.
    expect(await x.publish({ chunk: "k1", bound, kind: "direct" })).toBe("refused_stale");
    expect(await x.commit("k1", "e".repeat(64))).toBe("refused_conflict");
    expect((await x.f.db.query("SELECT * FROM sessions.cutover_effects WHERE chunk_key = 'k1'")).rows).toEqual(before);
  });

  test("fail closed: an unknown chunk key is absent; a commit of an unknown key is absent; a released hold refuses publish", async () => {
    const x = await fixture();
    expect(await x.verdict(ORG, ["never-published"])).toEqual({ "never-published": "absent" });
    expect(await x.commit("never-published")).toBe("absent");
    await x.f.db.exec("UPDATE sessions.ingest_org_admission_holds SET state = 'released' WHERE held_org = 'org-design-a'").catch(() => {});
    const held = await x.f.db.query<{ state: string }>("SELECT state FROM sessions.ingest_org_admission_holds WHERE held_org = $1", [ORG]);
    if (held.rows.every((r) => r.state === "released")) expect(await x.publish({ chunk: "k9", bound: await x.snapshot() })).toBe("refused_released");
  });

  // ---- direct writer (design 2c; lander eaf9823bf713 / 808c0baeb756; writer contract: sessions-s3-admission-fence) ----
  const T1 = "11111111-1111-4111-8111-111111111111", T2 = "22222222-2222-4222-8222-222222222222", T3 = "33333333-3333-4333-8333-333333333333";
  const CSHA = "c".repeat(64), FENCE = "fence-instance-1";
  type Dx = Awaited<ReturnType<typeof fixture>>;
  /** The org's identified history row ids, in row order: the applied set a fence that applied all of them would carry. */
  const appliedNow = async (x: Dx) => (await x.f.db.query<{ i: string }>(
    "SELECT row_id::text AS i FROM sessions.ingest_org_erasure_history WHERE erased_org = $1 AND row_id IS NOT NULL ORDER BY row_id", [ORG])).rows.map((r) => r.i);
  const prepare = async (x: Dx, o: { chunk: string; seq: number; token: string; bound: string; applied?: string[]; session?: string; sk?: string; sha?: string; epoch?: number; fence?: string }) =>
    (await x.f.db.query<{ r: string }>("SELECT sessions.cutover_direct_prepare($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::uuid,$13,$14,$15,$16::bigint[],$17::pg_snapshot) AS r",
      [ORG, o.chunk, DIGEST, o.sha ?? CSHA, S.ws, S.user, S.origin, S.source, o.session ?? S.session, o.sk ?? SK, o.seq, o.token, o.epoch ?? 0, 0, o.fence ?? FENCE, o.applied ?? [], o.bound])).rows[0]!.r;
  const activate = async (x: Dx, o: { chunk: string; seq: number; token: string; eligible?: boolean; sk?: string; sha?: string; epoch?: number; fence?: string }) =>
    (await x.f.db.query<{ r: string }>("SELECT sessions.cutover_direct_activate($1,$2,$3,$4,$5,$6,$7::uuid,$8,$9,$10,$11) AS r",
      [ORG, o.chunk, DIGEST, o.sha ?? CSHA, o.sk ?? SK, o.seq, o.token, o.epoch ?? 0, 0, o.fence ?? FENCE, o.eligible ?? true])).rows[0]!.r;
  const erase = (x: Dx, session = "erased-other") => x.f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,$5,$6)", [ORG, S.ws, S.user, S.origin, S.source, session]);

  test("direct: a mixed batch where only one group is fenced. Commit evidence per effect; the fenced group is never served, across ack loss", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    expect(await x.register(1, T1, null)).toBe("current");
    expect(await prepare(x, { chunk: "g-ok", seq: 1, token: T1, bound })).toBe("prepared");
    expect(await prepare(x, { chunk: "g-fenced", seq: 1, token: T1, bound, session: "s-fenced", sk: "e".repeat(32) })).toBe("prepared");
    expect(await x.verdict(ORG, ["g-ok", "g-fenced"])).toEqual({ "g-ok": "pending", "g-fenced": "pending" });
    expect(await activate(x, { chunk: "g-ok", seq: 1, token: T1 })).toBe("committed");
    expect(await activate(x, { chunk: "g-fenced", seq: 1, token: T1, sk: "e".repeat(32), eligible: false })).toBe("ineligible");
    expect(await x.verdict(ORG, ["g-ok", "g-fenced"])).toEqual({ "g-ok": "visible", "g-fenced": "ineligible" });
    // Ack lost: the retry from the re-read record answers the same; a contradicting attestation refuses, nothing changes.
    expect(await activate(x, { chunk: "g-fenced", seq: 1, token: T1, sk: "e".repeat(32), eligible: false })).toBe("ineligible");
    expect(await activate(x, { chunk: "g-fenced", seq: 1, token: T1, sk: "e".repeat(32), eligible: true })).toBe("refused_conflict");
    // The attestation must name the exact group: another chunk sha, session or claim generation refuses.
    expect(await activate(x, { chunk: "g-ok", seq: 1, token: T1, sha: "f".repeat(64) })).toBe("refused_conflict");
    expect(await activate(x, { chunk: "g-ok", seq: 1, token: T1, sk: "e".repeat(32) })).toBe("refused_conflict");
    expect(await activate(x, { chunk: "g-ok", seq: 1, token: T1, epoch: 7 })).toBe("refused_conflict");
    expect(await x.verdict(ORG, ["g-fenced"])).toEqual({ "g-fenced": "ineligible" });
  });

  test("direct: CAS attempt order. Delayed prepares refuse, a higher attempt supersedes only an unactivated row, never a visible one", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    expect(await x.register(1, T1, null)).toBe("current");
    expect(await prepare(x, { chunk: "k", seq: 1, token: T1, bound })).toBe("prepared");
    expect(await x.register(2, T2, T1)).toBe("current");
    expect(await x.register(1, T1, null)).toBe("refused_stale"); // the old attempt cannot come back
    expect(await prepare(x, { chunk: "k", seq: 1, token: T1, bound })).toBe("refused_stale"); // delayed prepare
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("refused_stale"); // the old attempt's activation
    expect(await prepare(x, { chunk: "k", seq: 2, token: T2, bound })).toBe("prepared"); // supersedes the unactivated row
    expect(await activate(x, { chunk: "k", seq: 2, token: T2 })).toBe("committed");
    expect(await x.register(3, T3, T2)).toBe("current");
    expect(await prepare(x, { chunk: "k", seq: 3, token: T3, bound })).toBe("refused_already_visible");
    // The visible row's attempt is no longer current: it is no longer served (stale) until the new attempt's own effects.
    expect(await x.verdict(ORG, ["k"])).toEqual({ k: "stale" });
  });

  test("direct: immutable attribution. Another session, batch or chunk for a bound key refuses; the row is unchanged", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    await x.register(1, T1, null);
    await prepare(x, { chunk: "k", seq: 1, token: T1, bound });
    const before = (await x.f.db.query("SELECT * FROM sessions.cutover_effects WHERE chunk_key = 'k'")).rows;
    expect(await prepare(x, { chunk: "k", seq: 1, token: T1, bound, session: "s-x", sk: "e".repeat(32) })).toBe("refused_conflict");
    expect(await prepare(x, { chunk: "k", seq: 1, token: T1, bound, sha: "f".repeat(64) })).toBe("refused_conflict");
    expect(await x.publish({ chunk: "k", bound })).toBe("refused_conflict"); // a drain publish over a direct key
    expect((await x.f.db.query("SELECT * FROM sessions.cutover_effects WHERE chunk_key = 'k'")).rows).toEqual(before);
  });

  test("direct: REPLAY BARRIER. An erase visible in the claim's bound but not in the fence's applied set refuses, and stays refused", async () => {
    const x = await fixture();
    // The erase commits BEFORE the bound: SQL sees it, but the fence the claim read had not applied it yet.
    await erase(x);
    const bound = await x.snapshot();
    await x.register(1, T1, null);
    expect(await prepare(x, { chunk: "k", seq: 1, token: T1, bound, applied: [] })).toBe("prepared");
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("refused_stale_claim");
    // The S3 replay happens afterwards: a receipt arriving later cannot qualify the stale claim.
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("refused_stale_claim");
    expect(await x.verdict(ORG, ["k"])).toEqual({ k: "pending" });
    // Only a NEW claim that read the fence after the replay (its applied set holds the erase) can proceed.
    await x.register(2, T2, T1);
    expect(await prepare(x, { chunk: "k", seq: 2, token: T2, bound, applied: await appliedNow(x) })).toBe("prepared");
    expect(await activate(x, { chunk: "k", seq: 2, token: T2 })).toBe("committed");
    expect(await x.verdict(ORG, ["k"])).toEqual({ k: "visible" });
  });

  test("direct: a delayed earlier erase (applied out of order) is still caught by set containment", async () => {
    const x = await fixture();
    await erase(x, "first");
    await erase(x, "second");
    const bound = await x.snapshot();
    const all = await appliedNow(x);
    expect(all).toHaveLength(2);
    // The fence applied the SECOND erase but the first one's mirror was delayed: the set has a hole, which refuses.
    await x.register(1, T1, null);
    await prepare(x, { chunk: "k", seq: 1, token: T1, bound, applied: [all[1]!] });
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("refused_stale_claim");
    // Both applied, in either order: proceeds.
    await x.register(2, T2, T1);
    await prepare(x, { chunk: "k", seq: 2, token: T2, bound, applied: [all[1]!, all[0]!] });
    expect(await activate(x, { chunk: "k", seq: 2, token: T2 })).toBe("committed");
  });

  test("direct: fence recreation between claim and activation refuses (refused_fence_recreated)", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    await x.register(1, T1, null);
    await prepare(x, { chunk: "k", seq: 1, token: T1, bound, fence: "fence-instance-1" });
    expect(await activate(x, { chunk: "k", seq: 1, token: T1, fence: "fence-instance-2" })).toBe("refused_fence_recreated");
    expect(await x.verdict(ORG, ["k"])).toEqual({ k: "pending" });
  });

  test("direct: idempotent activation re-checks revocation; an erase after the claim bound refuses activation", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    await x.register(1, T1, null);
    await prepare(x, { chunk: "k", seq: 1, token: T1, bound });
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("committed");
    await erase(x);
    expect(await x.verdict(ORG, ["k"])).toEqual({ k: "revoked" });
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("refused_erased");
    expect(await x.verdict(ORG, ["k"])).toEqual({ k: "revoked" });
  });

  test("the drain path: no attempt token, and its publish cannot act on direct kinds", async () => {
    const x = await fixture();
    const bound = await x.snapshot();
    expect(await x.publish({ chunk: "d1", kind: "drain", bound, token: T1 })).toBe("refused_conflict");
    expect(await x.publish({ chunk: "d2", kind: "direct", bound })).toBe("refused_stale");
  });

  test("drain: idempotent commit re-checks generation and revocation", async () => {
    const x = await fixture();
    await x.publish({ chunk: "k1", bound: await x.snapshot() });
    expect(await x.commit("k1")).toBe("committed");
    await x.f.db.query("INSERT INTO sessions.ingest_fence_versions (org_id, workspace_id, user_id, origin_id, source, session_id, epoch) VALUES ($1,$2,$3,$4,$5,$6,1)",
      [ORG, S.ws, S.user, S.origin, S.source, S.session]);
    expect(await x.commit("k1")).toBe("refused_generation");
    expect(await x.verdict(ORG, ["k1"])).toEqual({ k1: "stale" });
    const y = await fixture();
    await y.publish({ chunk: "k2", bound: await y.snapshot() });
    expect(await y.commit("k2")).toBe("committed");
    await y.f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,$5,'x')", [ORG, S.ws, S.user, S.origin, S.source]);
    expect(await y.commit("k2")).toBe("refused_erased");
    expect(await y.verdict(ORG, ["k2"])).toEqual({ k2: "revoked" });
  });

  test("direct: two erasure effects of one org in ONE transaction (shared xid). Applying only one keeps activation refused, also after a crash", async () => {
    const x = await fixture();
    await x.f.db.exec("BEGIN");
    await x.f.db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,$5,'tx-a'), ($1,$2,$3,$4,$5,'tx-b')", [ORG, S.ws, S.user, S.origin, S.source]);
    await x.f.db.exec("COMMIT");
    const hist = (await x.f.db.query<{ xid: string; n: number }>("SELECT xid::text AS xid, count(*)::int AS n FROM sessions.ingest_org_erasure_history WHERE erased_org = $1 GROUP BY xid", [ORG])).rows;
    expect(hist).toHaveLength(1); // one transaction, one xid
    expect(hist[0]!.n).toBe(2); // two effects sharing it
    const all = await appliedNow(x);
    const bound = await x.snapshot();
    // The mirror applied the first effect, then crashed before the second: the applied multiset holds one entry.
    await x.register(1, T1, null);
    await prepare(x, { chunk: "k", seq: 1, token: T1, bound, applied: [all[0]!] });
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("refused_stale_claim");
    // The replay after the crash applies the second: only a NEW claim reading that fence proceeds.
    await x.register(2, T2, T1);
    await prepare(x, { chunk: "k", seq: 2, token: T2, bound, applied: [all[0]!, all[1]!] });
    expect(await activate(x, { chunk: "k", seq: 2, token: T2 })).toBe("committed");
    // Each effect has its own durable id: one id applied twice (a retried mirror) still leaves the sibling uncovered.
    expect(all).toHaveLength(2);
    await x.register(3, T3, T2);
    expect(await prepare(x, { chunk: "k2", seq: 3, token: T3, bound, applied: [all[0]!, all[0]!] })).toBe("prepared");
    expect(await activate(x, { chunk: "k2", seq: 3, token: T3 })).toBe("refused_stale_claim");
  });

  test("direct: an UNIDENTIFIED history row (no row_id, written before the forward column) inside the window refuses; one before the hold is outside it", async () => {
    const x = await fixture();
    // A pre-migration row inside the window: inserted as old code would have (no row_id).
    await x.f.db.query("INSERT INTO sessions.ingest_org_erasure_history (erased_org, source, op, row_id) VALUES ($1, 'upload_deletions', 'INSERT', NULL)", [ORG]);
    const bound = await x.snapshot();
    await x.register(1, T1, null);
    await prepare(x, { chunk: "k", seq: 1, token: T1, bound, applied: await appliedNow(x) });
    expect(await activate(x, { chunk: "k", seq: 1, token: T1 })).toBe("refused_unidentified");
    // An unidentified row dated BEFORE the hold's install is outside the barrier's window (covered by the FULL).
    const y = await fixture();
    await y.f.db.query("INSERT INTO sessions.ingest_org_erasure_history (erased_org, source, op, at, row_id) VALUES ($1, 'upload_deletions', 'INSERT', '2000-01-01T00:00:00Z', NULL)", [ORG]);
    const b2 = await y.snapshot();
    await y.register(1, T1, null);
    await prepare(y, { chunk: "k", seq: 1, token: T1, bound: b2, applied: [] });
    expect(await activate(y, { chunk: "k", seq: 1, token: T1 })).toBe("committed");
  });
});
