/**
 * Proof of the slot 20261105062560 DESIGN (docs/design/062560-cutover-effect-visibility.sql and its .down.sql;
 * lander 84614053c9ad, 69395907d8b3, 6fbfb004dd91, 99a9bdd96399; 062340 owner review bee89c85eb5c), applied in a test
 * database only, on top of every real migration (062320 hold, 062340 history). Nothing here is a migration, grant or
 * apply on any real database.
 *
 * Covered:
 *   - verdict-only execution under the actual read role (bulls96_read_api); NULL inputs refused under the actual
 *     ingest role (bulls96_session_ingest) and omitted arguments resolve no function;
 *   - tenant isolation; pending until commit (writer crash); revocation; fresh generation, and a direct claim's S3
 *     generation ahead of or behind SQL's (both refuse, never visible);
 *   - replay-safe identical bindings and immutable attribution; CAS attempt order; per-effect eligibility;
 *   - the replay barrier per erasure effect (shared xid, holes, two-valued membership), bound to the hold epoch, its
 *     immutable 062340 binding and the coverage period: release/reinstall, an erase on each side of an install,
 *     a coverage restart, unidentified legacy rows and their requalification by a fresh hold;
 *   - non-reusable ids: old S3 evidence against new rows after a restore (and on a fork), and after the rollback
 *     chain 062560 down, 062340 down, both reapplied.
 * Not here: PostgreSQL two-connection orderings (an erase in flight across a publish or an install); those need a
 * claim-ci PG17 lane (062340's own PG suite proves the install waits out in-flight recorders).
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { plan, runMigrations, type MigrationClient, type MigrationProfile } from "../../hoopdb/migrate.ts";
import { authorityFixture } from "./privacy-authority-support.ts";

setDefaultTimeout(240_000);
const open: Array<() => unknown> = [];
afterEach(async () => { for (const c of open.splice(0).reverse()) await c(); });

const ROOT = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(ROOT, p), "utf8");
const DESIGN = read("docs/design/062560-cutover-effect-visibility.sql");
const DESIGN_DOWN = read("docs/design/062560-cutover-effect-visibility.down.sql");
const ORG = "org-design-a", OTHER = "org-design-b";
const S = { ws: "ws-d", user: "user-d", origin: "origin-d", source: "claude", session: "s-d" };
const SK = "a".repeat(32), DIGEST = "d".repeat(64);
const SEAL = "b".repeat(64);
const T1 = "11111111-1111-4111-8111-111111111111", T2 = "22222222-2222-4222-8222-222222222222", T3 = "33333333-3333-4333-8333-333333333333";
const CSHA = "c".repeat(64), FENCE = "fence-instance-1";

type Db = Pick<PGlite, "query" | "exec">;
const one = async <T = Record<string, unknown>>(db: Db, sql: string, p: unknown[] = []) => (await db.query<T>(sql, p as never)).rows[0]!;
const r = async (db: Db, sql: string, p: unknown[]) => (await one<{ r: string }>(db, sql, p)).r;
const code = (p: Promise<unknown>) => p.then(() => "ok", (e: { code?: string }) => String(e.code));
const snapshot = async (db: Db) => (await one<{ s: string }>(db, "SELECT pg_current_snapshot()::text AS s")).s;

/** install, then (2 ms later, so a FULL start fits between) seal and bind: the hold a direct claim can bind to. */
/** The enrollment request hash (ledger-s3 orgEnrollmentRequestHash) of each installed hold, by epoch. */
const REQ = new Map<string, string>();
const reqSha = (requestId: string) => createHash("sha256").update(`96bulls:org-enrollment-request-v1:${requestId}`).digest("hex");
async function install(db: Db, org: string) {
  const request = randomUUID();
  const e = (await one<{ e: string }>(db, "SELECT sessions.ingest_org_admission_hold_install($1, $2::uuid)::text AS e", [org, request])).e;
  REQ.set(e, reqSha(request));
  return e;
}
async function sealBind(db: Db, org: string, e: string) {
  await db.query("SELECT pg_sleep(0.003)");
  await db.query(`SELECT sessions.ingest_org_admission_hold_seal($1,$2::uuid,'${SEAL}')`, [org, e]);
  await db.query(`SELECT sessions.ingest_org_erasure_history_bind($1,$2::uuid,'full-run-1',
    (SELECT floor(extract(epoch FROM installed_at) * 1000)::bigint + 1 FROM sessions.ingest_org_admission_holds WHERE epoch=$2::uuid),'${SEAL}')`, [org, e]);
}
const installBound = async (db: Db, org: string) => { const e = await install(db, org); await sealBind(db, org, e); return e; };
/** marker attempt, then release bridge_complete with the window's exact erasure count: direct writes may begin. */
async function bridge(db: Db, org: string, e: string) {
  await db.query(`SELECT sessions.ingest_org_admission_hold_marker_attempt($1,$2::uuid,'${"c".repeat(64)}')`, [org, e]);
  const n = (await one<{ n: number }>(db, `SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history h, sessions.ingest_org_erasure_history_bindings b
    WHERE b.epoch = $2::uuid AND h.erased_org = $1 AND h.at >= b.fence_at`, [org, e])).n;
  await db.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'bridge_complete',$3,NULL,$4)", [org, e, "e".repeat(64), n]);
}
const installBridged = async (db: Db, org: string) => { const e = await installBound(db, org); await bridge(db, org, e); return e; };
const rollback = (db: Db, org: string, e: string) =>
  db.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'verified_rollback',$3,NULL,NULL)", [org, e, "e".repeat(64)]);

/** An erasure of `session` (default: the effects' own session S.session, which revokes them under scoped revocation). */
const erase = (db: Db, session = S.session, org = ORG) => db.query(
  "INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,$5,$6)", [org, S.ws, S.user, S.origin, S.source, session]);
const bumpEpoch = (db: Db, epoch: number) => db.query(
  "INSERT INTO sessions.ingest_fence_versions (org_id, workspace_id, user_id, origin_id, source, session_id, epoch) VALUES ($1,$2,$3,$4,$5,$6,$7)",
  [ORG, S.ws, S.user, S.origin, S.source, S.session, epoch]);
/** The org's identified history ids: the applied set of a fence that applied every one of them. */
const appliedNow = async (db: Db, org = ORG) => (await db.query<{ i: string }>(
  "SELECT row_id::text AS i FROM sessions.ingest_org_erasure_history WHERE erased_org = $1 AND row_id IS NOT NULL ORDER BY at, row_id", [org])).rows.map((x) => x.i);

const publish = (db: Db, o: { org?: string; chunk: string; digest?: string; session?: string; sk?: string; kind?: string; bound: string; token?: string; lease?: number }) =>
  r(db, "SELECT sessions.cutover_effect_publish($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::pg_snapshot,$12::bigint,$13::uuid) AS r",
    [o.org ?? ORG, o.chunk, o.kind ?? "drain", o.digest ?? DIGEST, S.ws, S.user, S.origin, S.source, o.session ?? S.session, o.sk ?? SK, o.bound, o.lease ?? 1, o.token ?? null]);
const commit = (db: Db, chunk: string, digest = DIGEST, org = ORG, eligible = true, token: string | null = null, lease = 1) =>
  r(db, "SELECT sessions.cutover_effect_commit($1,$2,$3,$4,$5::bigint,$6::uuid) AS r", [org, chunk, digest, eligible, lease, token]);
const register = (db: Db, seq: number, token: string, predecessor: string | null, digest = DIGEST) =>
  r(db, "SELECT sessions.cutover_attempt_register($1,$2,$3,$4::uuid,$5::uuid) AS r", [ORG, digest, seq, token, predecessor]);
/** The reader's ACTIVE enrollment request: by default the org's latest hold's (a reader whose enrollment read is current). */
const activeReq = async (db: Db, org: string) => (await one<{ r: string | null }>(db, "SELECT request_sha256 AS r FROM sessions.cutover_latest_hold($1)", [org])).r ?? "0".repeat(64);
const verdict = async (db: Db, org: string, keys: string[], req?: string) =>
  Object.fromEntries((await db.query<{ chunk_key: string; state: string }>("SELECT chunk_key, state FROM sessions.cutover_effect_verdict($1, $2, $3::text[])",
    [org, req ?? await activeReq(db, org), keys])).rows.map((x) => [x.chunk_key, x.state]));
const adopt = (db: Db, chunk: string, hold: string, fence: string | null = FENCE, req?: string) =>
  r(db, "SELECT sessions.cutover_effect_adopt($1,$2,$3::uuid,$4,$5) AS r", [ORG, chunk, hold, req ?? REQ.get(hold) ?? "0".repeat(64), fence]);
type Prep = { chunk: string; seq: number; token: string; hold: string; req?: string; bound: string; applied?: string[]; session?: string; sk?: string; sha?: string; epoch?: number; resets?: number; fence?: string };
const PREPARE = "SELECT sessions.cutover_direct_prepare($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::uuid,$13,$14,$15,$16::uuid,$17,$18::uuid[],$19::pg_snapshot) AS r";
const prepareArgs = (o: Prep) => [ORG, o.chunk, DIGEST, o.sha ?? CSHA, S.ws, S.user, S.origin, S.source, o.session ?? S.session, o.sk ?? SK,
  o.seq, o.token, o.epoch ?? 0, o.resets ?? 0, o.fence ?? FENCE, o.hold, o.req ?? REQ.get(o.hold) ?? "0".repeat(64), o.applied ?? [], o.bound];
const prepare = (db: Db, o: Prep) => r(db, PREPARE, prepareArgs(o));
type Act = { chunk: string; seq: number; token: string; hold: string; req?: string; eligible?: boolean; sk?: string; sha?: string; epoch?: number; resets?: number; fence?: string };
const ACTIVATE = "SELECT sessions.cutover_direct_activate($1,$2,$3,$4,$5,$6,$7::uuid,$8,$9,$10,$11::uuid,$12,$13) AS r";
const activateArgs = (o: Act) => [ORG, o.chunk, DIGEST, o.sha ?? CSHA, o.sk ?? SK, o.seq, o.token, o.epoch ?? 0, o.resets ?? 0, o.fence ?? FENCE, o.hold,
  o.req ?? REQ.get(o.hold) ?? "0".repeat(64), o.eligible ?? true];
const activate = (db: Db, o: Act) => r(db, ACTIVATE, activateArgs(o));
const rowOf = async (db: Db, chunk: string) => (await db.query("SELECT * FROM sessions.cutover_effects WHERE chunk_key = $1", [chunk])).rows;

/** Run `sql` as `role` in its own transaction; the rows, or the error code. */
async function as(db: Db, role: "bulls96_read_api" | "bulls96_session_ingest", sql: string, p: unknown[] = []) {
  await db.exec(`BEGIN; SET LOCAL ROLE ${role}`);
  try {
    const x = await db.query(sql, p as never);
    await db.exec("COMMIT");
    return { ok: true as const, rows: x.rows as Record<string, unknown>[] };
  } catch (e) {
    await db.exec("ROLLBACK");
    return { ok: false as const, code: (e as { code?: string }).code };
  }
}

/**
 * Every real migration, the design, and a hold for each org. `legacy` runs after ORG's install but BEFORE the design
 * (history it writes is pre-062560: unidentified). `bound` false leaves ORG's hold unsealed and unbound. `direct`
 * bridges ORG's hold (released bridge_complete), the state every legitimate direct write is in.
 */
async function fixture(o: { legacy?: (db: Db) => Promise<unknown>; bound?: boolean; direct?: boolean } = {}) {
  const f = await authorityFixture();
  open.push(f.close);
  const db = f.db as unknown as PGlite;
  await db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const slot of ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"])
    await db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [slot]);
  // Production's read-role bootstrap grants schema usage (supabase/bootstrap/session_read_api_role.sql:59); this
  // fixture does not apply that file, so the same single grant is mirrored here.
  await db.exec("GRANT USAGE ON SCHEMA sessions TO bulls96_read_api");
  const holds: Record<string, string> = { [ORG]: await install(db, ORG), [OTHER]: await install(db, OTHER) };
  if (o.legacy) await o.legacy(db);
  await db.exec(DESIGN);
  for (const org of [ORG, OTHER]) await db.query("SELECT sessions.cutover_drain_lease_register($1, 1)", [org]); // the drain lease, token 1
  if (o.bound !== false) await sealBind(db, ORG, holds[ORG]!);
  await sealBind(db, OTHER, holds[OTHER]!);
  // Direct writes happen only after bridge_complete (ledger-s3 enrolledGate): `direct` releases ORG's hold so.
  if (o.direct) await bridge(db, ORG, holds[ORG]!);
  return { db, hold: holds[ORG]!, holds };
}

describe("slot 062560 design: roles, NULL inputs and omitted arguments", () => {
  test("read role: verdict only. No table access, no writes, no publish, commit, generation or hold lookups", async () => {
    const { db } = await fixture();
    await publish(db, { chunk: "k1", bound: await snapshot(db) });
    await commit(db, "k1");
    expect(await as(db, "bulls96_read_api", "SELECT chunk_key, state FROM sessions.cutover_effect_verdict($1, $2, $3::text[])", [ORG, await activeReq(db, ORG), ["k1"]]))
      .toMatchObject({ ok: true, rows: [{ chunk_key: "k1", state: "visible" }] });
    for (const [sql, p] of [
      ["SELECT * FROM sessions.cutover_effects", []],
      ["INSERT INTO sessions.cutover_effects (effect_org) VALUES ('x')", []],
      ["DELETE FROM sessions.cutover_effects", []],
      ["SELECT sessions.cutover_effect_publish($1,'k2','drain',$2,'w','u','o','s','x',$3,pg_current_snapshot(),1)", [ORG, DIGEST, SK]],
      ["SELECT sessions.cutover_effect_commit($1,'k1',$2,true,1)", [ORG, DIGEST]],
      ["SELECT sessions.cutover_drain_lease_register($1, 99)", [ORG]],
      ["SELECT * FROM sessions.cutover_drain_leases", []],
      ["SELECT sessions.cutover_attempt_register($1,$2,1,gen_random_uuid(),NULL)", [ORG, DIGEST]],
      ["SELECT * FROM sessions.cutover_batch_attempts", []],
      ["SELECT * FROM sessions.cutover_effect_generation('a','b','c','d','e','f')", []],
      ["SELECT sessions.cutover_live_hold($1)", [ORG]],
      ["SELECT * FROM sessions.cutover_latest_hold($1)", [ORG]],
      ["SELECT sessions.cutover_effect_adopt($1,'k1',gen_random_uuid(),$2,NULL)", [ORG, DIGEST]],
      ["SELECT * FROM sessions.cutover_effect_adoptions", []],
      ["SELECT row_id FROM sessions.ingest_org_erasure_history", []],
    ] as const) {
      const x = await as(db, "bulls96_read_api", sql, [...p]);
      expect(x).toEqual({ ok: false, code: "42501" }); // insufficient_privilege
    }
  });

  test("verdict: a NULL org, NULL key array or NULL key raises 22004 under the read role (never an empty answer)", async () => {
    const { db } = await fixture();
    const V = "SELECT * FROM sessions.cutover_effect_verdict($1, $2, $3::text[])", q = await activeReq(db, ORG);
    expect(await as(db, "bulls96_read_api", V, [null, q, ["k1"]])).toEqual({ ok: false, code: "22004" });
    expect(await as(db, "bulls96_read_api", V, [ORG, null, ["k1"]])).toEqual({ ok: false, code: "22004" });
    expect(await as(db, "bulls96_read_api", V, [ORG, q, null])).toEqual({ ok: false, code: "22004" });
    expect(await as(db, "bulls96_read_api", V, [ORG, q, ["k1", null]])).toEqual({ ok: false, code: "22004" });
    expect(await as(db, "bulls96_read_api", V, [ORG, q, Array.from({ length: 10001 }, (_, i) => `k${i}`)])).toEqual({ ok: false, code: "22023" });
  });

  test("ingest role: every NULL attempt, token, session key, eligibility, hold, bound or applied set refuses (refused_invalid), nothing written", async () => {
    const { db, hold } = await fixture({ direct: true });
    const bound = await snapshot(db);
    const ing = (sql: string, p: unknown[]) => as(db, "bulls96_session_ingest", sql, p).then((x) => (x.ok ? x.rows[0]!.r : x.code));
    // register: NULL seq or token.
    expect(await ing("SELECT sessions.cutover_attempt_register($1,$2,$3,$4::uuid,NULL) AS r", [ORG, DIGEST, null, T1])).toBe("refused_invalid");
    expect(await ing("SELECT sessions.cutover_attempt_register($1,$2,$3,$4::uuid,NULL) AS r", [ORG, DIGEST, 1, null])).toBe("refused_invalid");
    expect(await ing("SELECT sessions.cutover_attempt_register($1,$2,$3,$4::uuid,NULL) AS r", [ORG, DIGEST, 1, T1])).toBe("current");
    // prepare: each required field NULL in turn, and a NULL element in the applied set (the UNKNOWN membership hole).
    const base: Prep = { chunk: "k", seq: 1, token: T1, hold, bound, applied: [] };
    const idx = { seq: 10, token: 11, sk: 9, hold: 15, req: 16, applied: 17, bound: 18, epoch: 12, fence: 14, sha: 3 } as const;
    for (const [name, i] of Object.entries(idx)) {
      const args = prepareArgs(base);
      args[i] = null as never;
      expect([name, await ing(PREPARE, args)]).toEqual([name, "refused_invalid"]);
    }
    const holed = prepareArgs({ ...base, applied: ["44444444-4444-4444-8444-444444444444"] });
    (holed[17] as unknown as (string | null)[]).push(null);
    expect(await ing(PREPARE, holed)).toBe("refused_invalid");
    expect(await rowOf(db, "k")).toEqual([]);
    expect(await ing(PREPARE, prepareArgs(base))).toBe("prepared");
    // activate: NULL token, session key, eligibility, hold; the row stays pending.
    for (const i of [6, 4, 12, 10, 11, 5]) {
      const args = activateArgs({ chunk: "k", seq: 1, token: T1, hold });
      args[i] = null as never;
      expect([i, await ing(ACTIVATE, args)]).toEqual([i, "refused_invalid"]);
    }
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "pending" });
    // drain (OTHER: its hold is live, the drain phase): NULL bound or session key on publish, NULL eligibility on commit.
    expect(await ing("SELECT sessions.cutover_effect_publish($1,'d1','drain',$2,'w','u','o','s','x',$3,NULL,1) AS r", [OTHER, DIGEST, SK])).toBe("refused_invalid");
    expect(await ing("SELECT sessions.cutover_effect_publish($1,'d1','drain',$2,'w','u','o','s','x',NULL,$3::pg_snapshot,1) AS r", [OTHER, DIGEST, bound])).toBe("refused_invalid");
    expect(await ing("SELECT sessions.cutover_effect_publish($1,'d1','drain',$2,'w','u','o','s','x',$3,$4::pg_snapshot,1) AS r", [OTHER, DIGEST, SK, bound])).toBe("visible");
    expect(await ing("SELECT sessions.cutover_effect_commit($1,'d1',$2,NULL,1) AS r", [OTHER, DIGEST])).toBe("refused_invalid");
    expect(await verdict(db, OTHER, ["d1"])).toEqual({ d1: "pending" });
    // Omitted arguments resolve no function (42883): the pre-review signatures and a commit without eligibility.
    expect(await as(db, "bulls96_session_ingest", "SELECT sessions.cutover_effect_commit($1,'d1',$2)", [ORG, DIGEST])).toEqual({ ok: false, code: "42883" });
    expect(await as(db, "bulls96_session_ingest", "SELECT sessions.cutover_direct_activate($1,'k',$2,$3,$4,1,$5::uuid,0,0,$6,$7::uuid,true)", [ORG, DIGEST, CSHA, SK, T1, FENCE, hold]))
      .toEqual({ ok: false, code: "42883" });
  });

  test("defence in depth: the table refuses a NULL id element and a direct row missing claim fields; history refuses an explicit NULL row_id", async () => {
    const { db, hold } = await fixture({ direct: true });
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound });
    expect(await code(db.query("UPDATE sessions.cutover_effects SET applied_row_ids = ARRAY[NULL]::uuid[] WHERE chunk_key = 'k'"))).toBe("23514");
    expect(await code(db.query("UPDATE sessions.cutover_effects SET coverage_start = NULL WHERE chunk_key = 'k'"))).toBe("23514");
    expect(await code(db.query("UPDATE sessions.cutover_effects SET eligible = true WHERE chunk_key = 'k'"))).toBe("23514");
    // The NOT VALID check enforces every new history insert, the owner's included.
    expect(await code(db.query("INSERT INTO sessions.ingest_org_erasure_history (erased_org, source, op, row_id) VALUES ($1,'upload_deletions','INSERT',NULL)", [ORG]))).toBe("23514");
  });
});

describe("slot 062560 design: drain path", () => {
  test("tenant isolation: another org's chunk key is absent; nothing of it is revealed", async () => {
    const { db } = await fixture();
    await publish(db, { org: OTHER, chunk: "theirs", bound: await snapshot(db) });
    await commit(db, "theirs", DIGEST, OTHER);
    expect(await verdict(db, ORG, ["theirs"])).toEqual({ theirs: "absent" });
    expect(await verdict(db, OTHER, ["theirs"])).toEqual({ theirs: "visible" });
  });

  test("pending until the writer commits; a writer that crashes between publish and commit leaves it unserved", async () => {
    const { db } = await fixture();
    expect(await publish(db, { chunk: "k1", bound: await snapshot(db) })).toBe("visible"); // admitted
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "pending" });
    expect(await publish(db, { chunk: "k1", bound: await snapshot(db) })).toBe("visible");
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "pending" });
    expect(await commit(db, "k1")).toBe("committed");
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "visible" });
    expect(await commit(db, "k1")).toBe("committed"); // idempotent
  });

  test("an erasure after the publish revokes; a revoked effect is never committed; an erasure after the bound refuses the publish", async () => {
    const { db } = await fixture();
    await publish(db, { chunk: "k1", bound: await snapshot(db) });
    await erase(db);
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "revoked" });
    expect(await commit(db, "k1")).toBe("refused_erased");
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "revoked" });
    const bound = await snapshot(db);
    await erase(db, "second");
    expect(await publish(db, { chunk: "k2", bound })).toBe("refused_erased");
    expect(await verdict(db, ORG, ["k2"])).toEqual({ k2: "absent" });
  });

  test("fresh generation: an epoch bump makes a committed effect stale; the idempotent commit re-checks generation", async () => {
    const { db } = await fixture();
    await publish(db, { chunk: "k1", bound: await snapshot(db) });
    await commit(db, "k1");
    await bumpEpoch(db, 1);
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "stale" });
    expect(await commit(db, "k1")).toBe("refused_generation");
  });

  test("replay-safe identical binding; conflicting key reuse refuses and leaves the row unchanged", async () => {
    const { db } = await fixture();
    const bound = await snapshot(db);
    expect(await publish(db, { chunk: "k1", bound })).toBe("visible");
    const before = await rowOf(db, "k1");
    expect(await publish(db, { chunk: "k1", bound })).toBe("visible");
    for (const conflict of [{ session: "s-other", sk: "b".repeat(32) }, { digest: "e".repeat(64) }])
      expect(await publish(db, { chunk: "k1", bound, ...conflict })).toBe("refused_conflict");
    expect(await publish(db, { chunk: "k1", bound, kind: "direct" })).toBe("refused_stale");
    expect(await publish(db, { chunk: "k1", bound, token: T1 })).toBe("refused_conflict");
    expect(await commit(db, "k1", "e".repeat(64))).toBe("refused_conflict");
    expect(await rowOf(db, "k1")).toEqual(before);
  });

  test("DRAIN LEASE FENCING: only the current registered token publishes or commits; a superseded holder's pending effect is committed by the winner, never by it", async () => {
    const { db } = await fixture(); // token 1 registered
    const bound = await snapshot(db);
    // The old holder (token 1) published, then was parked; the new holder took the lease (token 2).
    expect(await publish(db, { chunk: "k1", bound, lease: 1 })).toBe("visible"); // pending
    expect(await r(db, "SELECT sessions.cutover_drain_lease_register($1, 2) AS r", [ORG])).toBe("current");
    expect(await r(db, "SELECT sessions.cutover_drain_lease_register($1, 1) AS r", [ORG])).toBe("refused_stale"); // never back
    expect(await r(db, "SELECT sessions.cutover_drain_lease_register($1, NULL) AS r", [ORG])).toBe("refused_invalid");
    // The old holder resumes: its commit and any new publish refuse; nothing of it becomes visible.
    expect(await commit(db, "k1", DIGEST, ORG, true, null, 1)).toBe("refused_lease_stale");
    expect(await publish(db, { chunk: "k-old", bound, lease: 1 })).toBe("refused_lease_stale");
    expect(await verdict(db, ORG, ["k1", "k-old"])).toEqual({ k1: "pending", "k-old": "absent" });
    // The winner replays the same stage: an identical binding of the same chunk key, committed under token 2.
    expect(await publish(db, { chunk: "k1", bound, lease: 2 })).toBe("visible");
    expect(await commit(db, "k1", DIGEST, ORG, true, null, 2)).toBe("committed");
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "visible" });
    expect(await commit(db, "k1", DIGEST, ORG, true, null, 1)).toBe("refused_lease_stale"); // still refused afterwards
    // After the release, a stale holder meets two independent refusals (fence owner minor 5): released, then stale.
    expect(await publish(db, { org: OTHER, chunk: "o1", bound, lease: 7 })).toBe("refused_lease_stale");
  });

  test("hold binding: a release then reinstall between publish and commit refuses the commit and the re-publish", async () => {
    const { db, hold } = await fixture();
    expect(await commit(db, "never-published")).toBe("absent");
    await publish(db, { chunk: "k1", bound: await snapshot(db) });
    await rollback(db, ORG, hold);
    expect(await commit(db, "k1")).toBe("refused_hold_changed"); // no live hold
    expect(await publish(db, { chunk: "k9", bound: await snapshot(db) })).toBe("refused_released");
    await install(db, ORG);
    expect(await commit(db, "k1")).toBe("refused_hold_changed"); // another hold
    expect(await publish(db, { chunk: "k1", bound: await snapshot(db) })).toBe("refused_hold_changed");
    expect(await verdict(db, ORG, ["k1"])).toEqual({ k1: "stale" }); // an earlier generation's effect: closed
  });
});

describe("slot 062560 design: direct path", () => {
  test("a mixed batch where only one group is fenced: commit evidence per effect; the fenced group is never served, across ack loss", async () => {
    const { db, hold } = await fixture({ direct: true });
    const bound = await snapshot(db);
    expect(await register(db, 1, T1, null)).toBe("current");
    expect(await prepare(db, { chunk: "g-ok", seq: 1, token: T1, hold, bound })).toBe("prepared");
    expect(await prepare(db, { chunk: "g-fenced", seq: 1, token: T1, hold, bound, session: "s-fenced", sk: "e".repeat(32) })).toBe("prepared");
    expect(await verdict(db, ORG, ["g-ok", "g-fenced"])).toEqual({ "g-ok": "pending", "g-fenced": "pending" });
    expect(await activate(db, { chunk: "g-ok", seq: 1, token: T1, hold })).toBe("committed");
    expect(await activate(db, { chunk: "g-fenced", seq: 1, token: T1, hold, sk: "e".repeat(32), eligible: false })).toBe("ineligible");
    expect(await verdict(db, ORG, ["g-ok", "g-fenced"])).toEqual({ "g-ok": "visible", "g-fenced": "ineligible" });
    expect(await activate(db, { chunk: "g-fenced", seq: 1, token: T1, hold, sk: "e".repeat(32), eligible: false })).toBe("ineligible");
    expect(await activate(db, { chunk: "g-fenced", seq: 1, token: T1, hold, sk: "e".repeat(32), eligible: true })).toBe("refused_conflict");
    // The attestation must name the exact group: another chunk sha, session, claim generation or hold epoch refuses.
    expect(await activate(db, { chunk: "g-ok", seq: 1, token: T1, hold, sha: "f".repeat(64) })).toBe("refused_conflict");
    expect(await activate(db, { chunk: "g-ok", seq: 1, token: T1, hold, sk: "e".repeat(32) })).toBe("refused_conflict");
    expect(await activate(db, { chunk: "g-ok", seq: 1, token: T1, hold, epoch: 7 })).toBe("refused_conflict");
    expect(await activate(db, { chunk: "g-ok", seq: 1, token: T1, hold: T3 })).toBe("refused_conflict");
    expect(await verdict(db, ORG, ["g-fenced"])).toEqual({ "g-fenced": "ineligible" });
  });

  test("CAS attempt order: delayed prepares refuse, a higher attempt supersedes only an unactivated row, never a visible one", async () => {
    const { db, hold } = await fixture({ direct: true });
    const bound = await snapshot(db);
    expect(await register(db, 1, T1, null)).toBe("current");
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound })).toBe("prepared");
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, fence: "fence-instance-9" })).toBe("refused_conflict"); // same attempt, other attestation
    expect(await register(db, 2, T2, T1)).toBe("current");
    expect(await register(db, 1, T1, null)).toBe("refused_stale");
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound })).toBe("refused_stale");
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_stale");
    expect(await prepare(db, { chunk: "k", seq: 2, token: T2, hold, bound })).toBe("prepared");
    expect(await activate(db, { chunk: "k", seq: 2, token: T2, hold })).toBe("committed");
    expect(await register(db, 3, T3, T2)).toBe("current");
    expect(await prepare(db, { chunk: "k", seq: 3, token: T3, hold, bound })).toBe("refused_already_visible");
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "stale" });
  });

  test("immutable attribution: another session, chunk or a drain publish over a bound key refuses; the row is unchanged", async () => {
    const { db, hold } = await fixture({ direct: true });
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound });
    const before = await rowOf(db, "k");
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, session: "s-x", sk: "e".repeat(32) })).toBe("refused_conflict");
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, sha: "f".repeat(64) })).toBe("refused_conflict");
    expect(await publish(db, { chunk: "k", bound })).toBe("refused_released"); // the drain has no live hold after the bridge; never rebinds
    expect(await rowOf(db, "k")).toEqual(before);
  });

  test("generation, S3 AHEAD of SQL and S3 BEHIND it: both refuse at prepare and at activation; never visible", async () => {
    const { db, hold } = await fixture({ direct: true });
    let bound = await snapshot(db);
    await register(db, 1, T1, null);
    // S3 ahead: the claim carries epoch 1 or resets 1, SQL still 0.
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, epoch: 1 })).toBe("refused_generation");
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, resets: 1 })).toBe("refused_generation");
    // S3 behind: SQL's epoch moved to 1 (a re-enable the mirror has not delivered), the claim still says 0.
    await bumpEpoch(db, 1);
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound })).toBe("refused_generation");
    // S3 behind on resets: SQL recorded a reset (an erasure source, so it needs its applied id), the claim says 0.
    await db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id) VALUES ($1,$2,$3,'req-reset-1')", [ORG, S.ws, S.user]);
    bound = await snapshot(db);
    const applied = await appliedNow(db);
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, applied, epoch: 1 })).toBe("refused_generation");
    expect(await rowOf(db, "k")).toEqual([]);
    // Matching: prepared. Then SQL moves under the prepared claim (ahead of it): activation refuses, nothing served.
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, applied, epoch: 1, resets: 1 })).toBe("prepared");
    await db.query("UPDATE sessions.ingest_fence_versions SET epoch = 2 WHERE org_id = $1 AND session_id = $2", [ORG, S.session]);
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold, epoch: 1, resets: 1 })).toBe("refused_generation");
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "stale" });
    // A claim attesting the NEW generation over the old prepared row is a different attestation (refused_conflict).
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold, epoch: 2, resets: 1 })).toBe("refused_conflict");
  });
});

describe("slot 062560 design: the replay barrier, bound to the hold, its binding and coverage", () => {
  test("an erase in the window that the fence had not applied refuses, and stays refused; only a new claim proceeds", async () => {
    const { db, hold } = await fixture({ direct: true });
    await erase(db);
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, applied: [] })).toBe("prepared");
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_stale_claim");
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_stale_claim");
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "pending" });
    await register(db, 2, T2, T1);
    expect(await prepare(db, { chunk: "k", seq: 2, token: T2, hold, bound, applied: await appliedNow(db) })).toBe("prepared");
    expect(await activate(db, { chunk: "k", seq: 2, token: T2, hold })).toBe("committed");
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "visible" });
  });

  test("set containment: a hole (delayed earlier erase), and two effects in ONE transaction where one is applied (or one twice)", async () => {
    const { db, hold } = await fixture({ direct: true });
    await erase(db, "first");
    await db.exec("BEGIN");
    await db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,$5,'tx-a'), ($1,$2,$3,$4,$5,'tx-b')", [ORG, S.ws, S.user, S.origin, S.source]);
    await db.exec("COMMIT");
    const all = await appliedNow(db);
    expect(all).toHaveLength(3);
    const bound = await snapshot(db);
    let seq = 0, prev: string | null = null;
    const claim = async (applied: string[]) => {
      const token = crypto.randomUUID();
      expect(await register(db, ++seq, token, prev)).toBe("current");
      prev = token;
      expect(await prepare(db, { chunk: `k${seq}`, seq, token, hold, bound, applied })).toBe("prepared");
      return activate(db, { chunk: `k${seq}`, seq, token, hold });
    };
    expect(await claim([all[1]!, all[2]!])).toBe("refused_stale_claim"); // the first erase's mirror delayed: a hole
    expect(await claim([all[0]!, all[1]!])).toBe("refused_stale_claim"); // one of the shared-xid pair missing
    expect(await claim([all[0]!, all[1]!, all[1]!])).toBe("refused_stale_claim"); // one id twice is not its sibling
    expect(await claim([all[2]!, all[0]!, all[1]!])).toBe("committed"); // all, any order
  });

  test("POST-BRIDGE LIFECYCLE: visible only after bridge_complete; refused while held, after a verified_rollback, and for a stale G after a reinstall", async () => {
    const { db, hold } = await fixture(); // ORG's hold is LIVE (sealed and bound): the drain's phase
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    // (b) while held: refused, as ledger-s3's enrolledGate already refuses.
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound })).toBe("refused_not_bridged");
    // A wrong enrollment request (another generation's requestSha256) never binds to this hold.
    await bridge(db, ORG, hold);
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, req: "9".repeat(64) })).toBe("refused_hold_changed");
    // (a) after bridge_complete: the ordinary direct write becomes visible.
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound })).toBe("prepared");
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("committed");
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "visible" });
    // (d) a NEW hold installed for G+1: the older released epoch is stale, live or bridged.
    await register(db, 2, T2, T1);
    expect(await prepare(db, { chunk: "k2", seq: 2, token: T2, hold, bound: await snapshot(db) })).toBe("prepared");
    const g2 = await installBound(db, ORG);
    expect(await activate(db, { chunk: "k2", seq: 2, token: T2, hold })).toBe("refused_hold_changed");
    await bridge(db, ORG, g2);
    expect(await activate(db, { chunk: "k2", seq: 2, token: T2, hold })).toBe("refused_hold_changed");
    expect(await verdict(db, ORG, ["k2"])).toEqual({ k2: "stale" });
    await register(db, 3, T3, T2);
    expect(await prepare(db, { chunk: "k2", seq: 3, token: T3, hold, bound: await snapshot(db) })).toBe("refused_hold_changed");
    expect(await prepare(db, { chunk: "k2", seq: 3, token: T3, hold: g2, bound: await snapshot(db) })).toBe("prepared");
    expect(await activate(db, { chunk: "k2", seq: 3, token: T3, hold: g2 })).toBe("committed");
    // (c) a verified_rollback: refused.
    const r = await fixture();
    await rollback(r.db, ORG, r.hold);
    await register(r.db, 1, T1, null);
    expect(await prepare(r.db, { chunk: "k", seq: 1, token: T1, hold: r.hold, bound: await snapshot(r.db) })).toBe("refused_rolled_back");
  });

  test("CONTINUITY (lander c82427c59989 / b21ecb700666): G's visible effects are CLOSED under G+1 until adopted; a same-generation control stays visible; the reader's enrollment binds the verdict", async () => {
    const { db, hold: g } = await fixture();
    // Two previously visible effects of G: a drain effect (published under the live G) and, after G's bridge, a direct one.
    await publish(db, { chunk: "drain-g", bound: await snapshot(db) });
    expect(await commit(db, "drain-g")).toBe("committed");
    await bridge(db, ORG, g);
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "direct-g", seq: 1, token: T1, hold: g, bound: await snapshot(db) });
    expect(await activate(db, { chunk: "direct-g", seq: 1, token: T1, hold: g })).toBe("committed");
    const gReq = REQ.get(g)!;
    expect(await verdict(db, ORG, ["drain-g", "direct-g"], gReq)).toEqual({ "drain-g": "visible", "direct-g": "visible" });
    // G+1 installed: both closed, for a reader on G+1's enrollment AND for a reader still on G's.
    const g2 = await install(db, ORG);
    expect(await verdict(db, ORG, ["drain-g", "direct-g"])).toEqual({ "drain-g": "stale", "direct-g": "stale" });
    expect(await verdict(db, ORG, ["drain-g", "direct-g"], gReq)).toEqual({ "drain-g": "stale", "direct-g": "stale" });
    // The same-generation control: G+1's own drain effect is visible to G+1's reader only.
    await publish(db, { chunk: "drain-g2", digest: "e".repeat(64), bound: await snapshot(db) });
    expect(await commit(db, "drain-g2", "e".repeat(64))).toBe("committed");
    expect(await verdict(db, ORG, ["drain-g2"])).toEqual({ "drain-g2": "visible" });
    expect(await verdict(db, ORG, ["drain-g2"], gReq)).toEqual({ "drain-g2": "stale" });
    // Adoption needs G+1's bound FULL, G+1's own request, and (direct) the same fence instance.
    expect(await adopt(db, "direct-g", g2)).toBe("refused_unbound");
    await sealBind(db, ORG, g2);
    expect(await adopt(db, "direct-g", g2, FENCE, gReq)).toBe("refused_hold_changed");
    expect(await adopt(db, "direct-g", g, FENCE)).toBe("refused_hold_changed");
    expect(await adopt(db, "direct-g", g2, "fence-instance-2")).toBe("refused_fence_recreated");
    expect(await adopt(db, "direct-g", g2)).toBe("adopted");
    expect(await adopt(db, "direct-g", g2)).toBe("adopted"); // idempotent
    expect(await verdict(db, ORG, ["drain-g", "direct-g", "drain-g2"])).toEqual({ "drain-g": "stale", "direct-g": "visible", "drain-g2": "visible" });
    expect(await adopt(db, "drain-g", g2, null)).toBe("adopted");
    await bridge(db, ORG, g2);
    expect(await verdict(db, ORG, ["drain-g", "direct-g", "drain-g2"])).toEqual({ "drain-g": "visible", "direct-g": "visible", "drain-g2": "visible" });
    // An erase revokes every one of them, adopted or not, whatever hold is live.
    await erase(db);
    expect(await verdict(db, ORG, ["drain-g", "direct-g", "drain-g2"])).toEqual({ "drain-g": "revoked", "direct-g": "revoked", "drain-g2": "revoked" });
  });

  test("CONTINUITY fails closed: a rolled-back G, a coverage gap (also after adoption), an erased or uncommitted effect", async () => {
    // G rolled back: its drain effect can never be adopted.
    const r = await fixture();
    await publish(r.db, { chunk: "drain-g", bound: await snapshot(r.db) });
    await commit(r.db, "drain-g");
    await rollback(r.db, ORG, r.hold);
    const r2 = await installBound(r.db, ORG);
    expect(await adopt(r.db, "drain-g", r2, null)).toBe("refused_not_bridged");
    expect(await verdict(r.db, ORG, ["drain-g"])).toEqual({ "drain-g": "stale" });
    // A coverage gap after adoption closes the adopted effect again, and refuses a new adoption.
    const { db, hold: g } = await fixture();
    await publish(db, { chunk: "a", bound: await snapshot(db) });
    await commit(db, "a");
    await publish(db, { chunk: "b", digest: "e".repeat(64), bound: await snapshot(db) }); // never committed
    await bridge(db, ORG, g);
    const g2 = await installBound(db, ORG);
    expect(await adopt(db, "b", g2, null)).toBe("refused_not_committed");
    expect(await adopt(db, "a", g2, null)).toBe("adopted");
    expect(await verdict(db, ORG, ["a"])).toEqual({ a: "visible" });
    await db.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('truncated')");
    expect(await verdict(db, ORG, ["a"])).toEqual({ a: "stale" });
    expect(await adopt(db, "a", g2, null)).toBe("refused_uncovered");
    // An erased G effect is refused (revoked takes precedence in the verdict).
    const e = await fixture();
    await publish(e.db, { chunk: "x", bound: await snapshot(e.db) });
    await commit(e.db, "x");
    await bridge(e.db, ORG, e.hold);
    await erase(e.db);
    const e2 = await installBound(e.db, ORG);
    expect(await adopt(e.db, "x", e2, null)).toBe("refused_erased");
    expect(await verdict(e.db, ORG, ["x"])).toEqual({ x: "revoked" });
  });

  test("A CLAIM PREPARED UNDER G, THEN A REINSTALL: the bound window does not move (a recomputed max(installed_at) would drop its unapplied erase)", async () => {
    const { db, hold } = await fixture({ direct: true });
    await erase(db, "post-release"); // after G's fence (and after its release), not applied by the claim's fence
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, applied: [] })).toBe("prepared");
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_stale_claim");
    const g2 = await installBridged(db, ORG); // G+1's fence is after the erase
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_hold_changed");
    // A fresh claim against G+1 proceeds: the erase is before G+1's fence, covered by its FULL.
    await register(db, 2, T2, T1);
    expect(await prepare(db, { chunk: "k", seq: 2, token: T2, hold: g2, bound: await snapshot(db) })).toBe("prepared");
    expect(await activate(db, { chunk: "k", seq: 2, token: T2, hold: g2 })).toBe("committed");
  });

  test("POST-RELEASE ERASES: coverage continues after the release; an erase before the claim's bound must be applied, one after it revokes", async () => {
    const { db, hold } = await fixture({ direct: true });
    expect((await one<{ c: boolean }>(db, `SELECT sessions.ingest_org_erasure_history_covers(fence_at) AND sessions.ingest_org_erasure_history_recording() AS c
      FROM sessions.ingest_org_erasure_history_bindings WHERE epoch = $1::uuid`, [hold])).c).toBe(true);
    await erase(db, "after-release");
    const after = await appliedNow(db);
    expect(after).toHaveLength(1); // recorded after the release, inside the window
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound, applied: [] });
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_stale_claim");
    await register(db, 2, T2, T1);
    await prepare(db, { chunk: "k", seq: 2, token: T2, hold, bound, applied: after });
    await erase(db); // between prepare and activate (the in-flight ordering is the PG17 suite's)
    expect(await activate(db, { chunk: "k", seq: 2, token: T2, hold })).toBe("refused_erased");
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "revoked" });
  });

  test("ERASE ON EACH SIDE OF AN INSTALL: committed before the fence is outside the window (the FULL covers it); after it, inside", async () => {
    const { db, hold } = await fixture();
    await rollback(db, ORG, hold);
    await erase(db, "before-install"); // commits before the install: 062340's install waits out in-flight recorders
    const g2 = await install(db, ORG);
    await erase(db, "after-install");
    await sealBind(db, ORG, g2);
    await bridge(db, ORG, g2);
    const ids = await appliedNow(db);
    expect(ids).toHaveLength(2);
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold: g2, bound, applied: [ids[0]!] }); // only the pre-install one
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold: g2 })).toBe("refused_stale_claim");
    await register(db, 2, T2, T1);
    await prepare(db, { chunk: "k", seq: 2, token: T2, hold: g2, bound, applied: [ids[1]!] }); // only the in-window one
    expect(await activate(db, { chunk: "k", seq: 2, token: T2, hold: g2 })).toBe("committed");
  });

  test("a coverage restart refuses: at prepare (refused_uncovered), and after prepare at activation", async () => {
    const { db, hold } = await fixture({ direct: true });
    await register(db, 1, T1, null);
    expect(await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound: await snapshot(db) })).toBe("prepared");
    // A new coverage period (what a permitted truncate, or a 062340 down and reapply, records).
    await db.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('truncated')");
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_uncovered");
    await register(db, 2, T2, T1);
    expect(await prepare(db, { chunk: "k", seq: 2, token: T2, hold, bound: await snapshot(db) })).toBe("refused_uncovered");
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "pending" });
  });

  test("fence recreation between claim and activation refuses (refused_fence_recreated)", async () => {
    const { db, hold } = await fixture({ direct: true });
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound: await snapshot(db) });
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold, fence: "fence-instance-2" })).toBe("refused_fence_recreated");
  });

  test("the idempotent activation re-checks revocation: an erase after the claim bound revokes", async () => {
    const { db, hold } = await fixture({ direct: true });
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound: await snapshot(db) });
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("committed");
    await erase(db);
    expect(await verdict(db, ORG, ["k"])).toEqual({ k: "revoked" });
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_erased");
  });

  test("LEGACY: an unidentified (pre-062560) row in an old hold's window refuses permanently; a fresh hold requalifies the org", async () => {
    const { db, hold } = await fixture({ legacy: (d) => erase(d, "legacy"), direct: true });
    const legacy = await db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history WHERE erased_org = $1 AND row_id IS NULL", [ORG]);
    expect(legacy.rows[0]!.n).toBe(1);
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold, bound: await snapshot(db), applied: await appliedNow(db) });
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_unidentified");
    // Requalify (the documented rollout): a NEW hold after 062560, fresh FULL, seal, bind, bridge.
    const g2 = await installBridged(db, ORG);
    await register(db, 2, T2, T1);
    await prepare(db, { chunk: "k", seq: 2, token: T2, hold: g2, bound: await snapshot(db) });
    expect(await activate(db, { chunk: "k", seq: 2, token: T2, hold: g2 })).toBe("committed");
  });
});

describe("slot 062560 design: scoped revocation (exact row_id binding, fail closed)", () => {
  /** A committed drain effect for S.session, on a fixture whose hold is live. */
  async function visibleEffect() {
    const x = await fixture();
    await publish(x.db, { chunk: "k", bound: await snapshot(x.db) });
    expect(await commit(x.db, "k")).toBe("committed");
    expect(await verdict(x.db, ORG, ["k"])).toEqual({ k: "visible" });
    return x;
  }
  const state = async (db: Db) => (await verdict(db, ORG, ["k"])).k;
  const insertAs = (db: Db, table: string, cols: Record<string, string>) =>
    db.query(`INSERT INTO sessions.${table} (${Object.keys(cols).join(",")}) VALUES (${Object.keys(cols).map((_, i) => `$${i + 1}`).join(",")})`, Object.values(cols));

  test("062340's recording() and the companion's fingerprint are TRUE after the up; every post-062560 history row is bound to exactly one scope", async () => {
    const { db } = await fixture();
    expect(await one<{ a: boolean; b: boolean }>(db, "SELECT sessions.ingest_org_erasure_history_recording() AS a, sessions.cutover_scope_recording() AS b")).toEqual({ a: true, b: true });
    await erase(db, "s-1");
    await db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id) VALUES ($1,$2,'other-user','r1')", [ORG, S.ws]);
    const n = await one<{ h: number; s: number }>(db, `SELECT (SELECT count(*)::int FROM sessions.ingest_org_erasure_history WHERE row_id IS NOT NULL) AS h,
      (SELECT count(*)::int FROM sessions.cutover_erasure_scopes s JOIN sessions.ingest_org_erasure_history h USING (row_id)) AS s`);
    expect(n.h).toBeGreaterThanOrEqual(2);
    expect(n.s).toBe(n.h);
    expect(await code(db.query("INSERT INTO sessions.cutover_erasure_scopes (row_id, erased_org, scope_kind) SELECT row_id, erased_org, 'org' FROM sessions.cutover_erasure_scopes LIMIT 1"))).toBe("23505"); // never two
    expect(await code(db.query("UPDATE sessions.cutover_erasure_scopes SET scope_kind = 'org'"))).toBe("55000"); // immutable
  });

  test("scope rules (062340 owner mapping): another session or user is not revoked; the same session, its user, or its operator session erase is", async () => {
    const x = await visibleEffect();
    await erase(x.db, "other-session");
    await x.db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id) VALUES ($1,$2,'other-user','r1')", [ORG, S.ws]);
    await insertAs(x.db, "session_erasure_fences", { org_id: ORG, workspace_id: S.ws, source: S.source, session_id: "other-session" });
    expect(await state(x.db)).toBe("visible");
    await erase(x.db); // the effect's own session (full ingest key)
    expect(await state(x.db)).toBe("revoked");
    const u = await visibleEffect(); // its user (user scope)
    await u.db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id) VALUES ($1,$2,$3,'r2')", [ORG, S.ws, S.user]);
    expect(await state(u.db)).toBe("revoked");
    const o = await visibleEffect(); // an operator session erase of (ws, source, session): every user and origin
    await insertAs(o.db, "session_erasure_fences", { org_id: ORG, workspace_id: S.ws, source: S.source, session_id: S.session });
    expect(await state(o.db)).toBe("revoked");
  });

  test("org-recorded sources (unconfirmed identity spaces) revoke even when they name another session", async () => {
    const x = await visibleEffect();
    await insertAs(x.db, "relayfacts_erasure_fences", { org_id: ORG, workspace_id: S.ws, source: S.source, session_id: "other-session", request_id: "rf-1" });
    expect(await state(x.db)).toBe("revoked");
    const sc = await one<{ k: string }>(x.db, "SELECT scope_kind AS k FROM sessions.cutover_erasure_scopes s JOIN sessions.ingest_org_erasure_history h USING (row_id) WHERE h.source = 'relayfacts_erasure_fences'");
    expect(sc.k).toBe("org");
  });

  test("ambiguous events fail closed: an owner history insert, an UPDATE that moves the scope, a shared xid with an unbound row", async () => {
    const h = await visibleEffect();
    await h.db.query("INSERT INTO sessions.ingest_org_erasure_history (erased_org, source, op) VALUES ($1,'upload_deletions','INSERT')", [ORG]);
    expect(await state(h.db)).toBe("revoked");
    const m = await visibleEffect();
    await erase(m.db, "other-session");
    expect(await state(m.db)).toBe("visible");
    await m.db.query("UPDATE sessions.upload_deletions SET session_id = 'other-session-2' WHERE org_id = $1 AND session_id = 'other-session'", [ORG]);
    expect(await state(m.db)).toBe("revoked"); // the UPDATE moved scope: org
    const t = await visibleEffect();
    await t.db.exec("BEGIN");
    await erase(t.db, "other-1");
    await erase(t.db, "other-2");
    await t.db.exec("COMMIT");
    expect(await state(t.db)).toBe("visible"); // two scoped erasures of other sessions in one xid
    await t.db.exec("BEGIN");
    await erase(t.db, "other-3");
    await t.db.query("INSERT INTO sessions.ingest_org_erasure_history (erased_org, source, op) VALUES ($1,'upload_deletions','INSERT')", [ORG]);
    await t.db.exec("COMMIT");
    expect(await state(t.db)).toBe("revoked"); // one of the two same-group rows stays unbound, whichever it is
  });

  test("the companion never refuses an erasure: a failing scope write commits the erase and leaves it unbound (revokes)", async () => {
    const x = await visibleEffect();
    await x.db.exec("ALTER TABLE sessions.cutover_erasure_scopes ADD CONSTRAINT force_fail CHECK (false) NOT VALID");
    expect(await code(erase(x.db, "other-session"))).toBe("ok");
    expect((await one<{ n: number }>(x.db, "SELECT count(*)::int AS n FROM sessions.upload_deletions WHERE org_id = $1 AND session_id = 'other-session'", [ORG])).n).toBe(1);
    expect(await state(x.db)).toBe("revoked");
  });

  test("a caller-set degraded flag only makes its own events unbound (fail closed); the monitor counts unbound rows", async () => {
    const x = await visibleEffect();
    expect((await one<{ n: string }>(x.db, "SELECT sessions.cutover_scope_unbound($1)::text AS n", [ORG])).n).toBe("0");
    await x.db.exec("BEGIN; SELECT set_config('cutover.scope_degraded', 'on', true)");
    await erase(x.db, "other-session");
    await x.db.exec("COMMIT");
    expect((await one<{ n: string }>(x.db, "SELECT sessions.cutover_scope_unbound($1)::text AS n", [ORG])).n).toBe("1");
    expect(await state(x.db)).toBe("revoked");
  });

  test("SET CONSTRAINTS ALL IMMEDIATE (the companion at statement end): the erase commits and the result is still fail closed", async () => {
    const x = await visibleEffect();
    await x.db.exec("BEGIN; SET CONSTRAINTS ALL IMMEDIATE");
    await erase(x.db, "other-session");
    await x.db.exec("COMMIT");
    expect((await one<{ n: number }>(x.db, "SELECT count(*)::int AS n FROM sessions.upload_deletions WHERE org_id = $1 AND session_id = 'other-session'", [ORG])).n).toBe(1);
    // Whichever order the two triggers ran in: an unbound row revokes; only a bound, non-covering one leaves it visible.
    const bound = (await one<{ n: number }>(x.db, `SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history h JOIN sessions.cutover_erasure_scopes s USING (row_id)
      WHERE h.erased_org = $1 AND h.source = 'upload_deletions'`, [ORG])).n;
    console.log("IMMEDIATE companion bound rows:", bound);
    expect(await state(x.db)).toBe(bound === 1 ? "visible" : "revoked");
  });

  test("continuity breaks are permanent: a companion disable then re-enable falls back to org-wide; 062340's recorder disabled closes the org", async () => {
    const x = await visibleEffect();
    await x.db.exec("ALTER TABLE sessions.upload_resets DISABLE TRIGGER cutover_erasure_scope_record");
    await x.db.exec("ALTER TABLE sessions.upload_resets ENABLE TRIGGER cutover_erasure_scope_record");
    expect((await one<{ b: boolean }>(x.db, "SELECT sessions.cutover_scope_recording() AS b")).b).toBe(false);
    await erase(x.db, "other-session"); // bound and scoped, but the fingerprint broke: org-wide
    expect(await state(x.db)).toBe("revoked");
    const y = await visibleEffect();
    await y.db.exec("ALTER TABLE sessions.upload_deletions DISABLE TRIGGER ingest_org_erasure_history_record");
    expect(await state(y.db)).toBe("stale"); // erasures may be missing from the history: nothing is served
  });

  test("the write side stays org-wide: an unrelated erase after the bound refuses the drain publish (retry with a new bound)", async () => {
    const x = await fixture();
    const bound = await snapshot(x.db);
    await erase(x.db, "unrelated");
    expect(await publish(x.db, { chunk: "k2", bound })).toBe("refused_erased");
    expect(await publish(x.db, { chunk: "k2", bound: await snapshot(x.db) })).toBe("visible");
  });
});

describe("slot 062560 design: ids are never reused (restore, fork, rollback and reapply)", () => {
  test("RESTORE and FORK: old S3 evidence never covers a row written after the restore point", async () => {
    const { db, hold } = await fixture({ direct: true });
    await erase(db, "e1");
    const pg = db as PGlite;
    const dump = await pg.dumpDataDir();
    await erase(db, "e2"); // after the restore point: the S3 fence applied it, the restored database never saw it
    const s3Evidence = await appliedNow(db);
    expect(s3Evidence).toHaveLength(2);
    const restored = new PGlite({ loadDataDir: dump, extensions: { btree_gin, pg_trgm } });
    open.push(() => restored.close());
    await erase(restored, "e3"); // the restored database's next erasure: a NEW row
    const e3 = (await appliedNow(restored)).filter((i) => !s3Evidence.includes(i));
    expect(e3).toHaveLength(1); // a random id: never the id e2 had (a sequence would have handed e2's number to e3)
    await register(restored, 1, T1, null);
    await prepare(restored, { chunk: "k", seq: 1, token: T1, hold, bound: await snapshot(restored), applied: s3Evidence });
    expect(await activate(restored, { chunk: "k", seq: 1, token: T1, hold })).toBe("refused_stale_claim");
    // The fork (the original) and the restored copy diverge with disjoint new ids.
    await erase(db, "e3-on-original");
    const forkIds = await appliedNow(db), restoredIds = await appliedNow(restored);
    expect(forkIds.filter((i) => restoredIds.includes(i))).toEqual(s3Evidence.slice(0, 1)); // only the shared pre-restore row
  });

  test("ROLLBACK CHAIN: 062560 down restores 062340's exact shape; 062340 down; both reapplied; old evidence covers nothing new", async () => {
    const LOCAL: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
    const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
    open.push(() => db.close());
    const client: MigrationClient = { async query<R>(text: string, params?: unknown[]) {
      if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
      return { rows: ((await db.exec(text)).at(-1)?.rows ?? []) as R[] };
    } };
    await runMigrations(client, { profile: LOCAL });
    await db.exec(DESIGN);
    const h1 = await installBound(db, ORG);
    // The down is refused while a hold is live.
    expect(await code(db.exec(DESIGN_DOWN))).toBe("55000");
    await db.exec("ROLLBACK");
    await bridge(db, ORG, h1);
    await erase(db, "before-rollback"); // a post-release erase the S3 fence applied
    const oldEvidence = await appliedNow(db);
    expect(oldEvidence).toHaveLength(1);
    const HISTORY = "upstream:20261105062340_ingest_org_erasure_history.sql";
    const later = (await plan(LOCAL)).filter((s) => s.name.startsWith("upstream:") && s.name > HISTORY).reverse();
    const downOf = (name: string) => read(`supabase/rollbacks/${name.slice("upstream:".length).replace(/\.sql$/, ".down.sql")}`);
    for (const step of later) await db.exec(downOf(step.name));
    // Without 062560's down, 062340's down refuses: its retained-shape check sees the added column.
    expect(await code(db.exec(downOf(HISTORY)))).toBe("55000");
    await db.exec("ROLLBACK");
    await db.exec(DESIGN_DOWN);
    // 062340 owner: its recorders' fingerprint is untouched by 062560's companion triggers, after the up and the down.
    expect((await one<{ a: boolean }>(db, "SELECT sessions.ingest_org_erasure_history_recording() AS a")).a).toBe(true);
    expect((await one<{ n: number }>(db, "SELECT count(*)::int AS n FROM pg_trigger WHERE tgname = 'cutover_erasure_scope_record'")).n).toBe(0);
    await db.exec(downOf(HISTORY)); // the exact retained shape: accepted
    await runMigrations(client, { profile: LOCAL }); // 062340 (and the later steps) reapplied: its shape check passes
    await db.exec(DESIGN);
    expect(await one<{ a: boolean; b: boolean }>(db, "SELECT sessions.ingest_org_erasure_history_recording() AS a, sessions.cutover_scope_recording() AS b")).toEqual({ a: true, b: true });
    // The retained row is unidentified again: its old id is gone for good.
    const kept = await db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history WHERE erased_org = $1 AND row_id IS NULL", [ORG]);
    expect(kept.rows[0]!.n).toBe(1);
    const h2 = await installBridged(db, ORG);
    await erase(db, "after-reapply");
    const fresh = await appliedNow(db);
    expect(fresh).toHaveLength(1);
    expect(fresh).not.toEqual(oldEvidence);
    const bound = await snapshot(db);
    await register(db, 1, T1, null);
    await prepare(db, { chunk: "k", seq: 1, token: T1, hold: h2, bound, applied: oldEvidence });
    expect(await activate(db, { chunk: "k", seq: 1, token: T1, hold: h2 })).toBe("refused_stale_claim");
    await register(db, 2, T2, T1);
    await prepare(db, { chunk: "k", seq: 2, token: T2, hold: h2, bound, applied: fresh });
    expect(await activate(db, { chunk: "k", seq: 2, token: T2, hold: h2 })).toBe("committed");
  });
});

describe("slot 062560 design: cutover_restore_watermark (T192 reader restore; lander 465909dea960)", () => {
  const W = "SELECT state, watermark_sha256, count::int AS count, covered, in_flight FROM sessions.cutover_restore_watermark($1, $2)";
  type Wm = { state: string; watermark_sha256: string | null; count: number; covered: boolean; in_flight: boolean };
  const wm = async (db: Db, req?: string) => one<Wm>(db, W, [ORG, req ?? await activeReq(db, ORG)]);
  const digest = (ids: string[]) => createHash("sha256").update("[" + [...ids].sort().map((i) => JSON.stringify(i)).join(",") + "]").digest("hex");
  const windowIds = async (db: Db) => (await db.query<{ i: string }>(`SELECT h.row_id::text AS i FROM sessions.ingest_org_erasure_history h, sessions.ingest_org_erasure_history_bindings b,
    sessions.cutover_latest_hold($1) l WHERE b.epoch = l.epoch AND h.erased_org = $1 AND h.at >= b.fence_at AND h.row_id IS NOT NULL`, [ORG])).rows.map((r) => r.i);

  test("current enrollment: empty set hashes [], erasures advance count and digest (exact JCS bytes), ANY org row moves it (org-scoped)", async () => {
    const { db } = await fixture();
    expect(await wm(db)).toEqual({ state: "current", watermark_sha256: digest([]), count: 0, covered: true, in_flight: false });
    expect(digest([])).toBe(createHash("sha256").update("[]").digest("hex"));
    await erase(db, "another-session"); // a SCOPED erase of another session still moves the org watermark
    await db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id) VALUES ($1,$2,'other-user','r1')", [ORG, S.ws]);
    const ids = await windowIds(db);
    expect(ids).toHaveLength(2);
    expect(await wm(db)).toEqual({ state: "current", watermark_sha256: digest(ids), count: 2, covered: true, in_flight: false });
    await erase(db, "other-org-session", OTHER); // another org's row does not move this org's watermark
    expect((await wm(db)).watermark_sha256).toBe(digest(ids));
  });

  test("condition (i): a request that does not name the org's LATEST hold is stale (covered false), including after a G+1 install", async () => {
    const { db, hold } = await fixture();
    expect(await wm(db, "9".repeat(64))).toEqual({ state: "stale", watermark_sha256: null, count: 0, covered: false, in_flight: false });
    const gReq = REQ.get(hold)!;
    expect((await wm(db, gReq)).state).toBe("current");
    await rollback(db, ORG, hold);
    await install(db, ORG); // G+1: the old request is stale
    expect((await wm(db, gReq)).state).toBe("stale");
  });

  test("covered = false: no binding yet, a coverage gap, a broken 062340 or 062560 recorder, an unidentified row in the window", async () => {
    const u = await fixture({ bound: false });
    expect(await wm(u.db)).toMatchObject({ state: "current", covered: false, watermark_sha256: null });
    const g = await fixture();
    await g.db.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('truncated')");
    expect((await wm(g.db)).covered).toBe(false);
    const r = await fixture();
    await r.db.exec("ALTER TABLE sessions.upload_deletions DISABLE TRIGGER cutover_erasure_scope_record");
    expect((await wm(r.db)).covered).toBe(false);
    const r2 = await fixture();
    await r2.db.exec("ALTER TABLE sessions.upload_deletions DISABLE TRIGGER ingest_org_erasure_history_record");
    expect((await wm(r2.db)).covered).toBe(false);
    const legacy = await fixture({ legacy: (d) => erase(d, "legacy") }); // a pre-062560 (unidentified) row after the install
    expect((await wm(legacy.db)).covered).toBe(false);
  });

  test("in_flight: the advisory-key mapping matches pg_locks; the caller's OWN holding is excluded (single session); READ COMMITTED only; NULLs raise; read role can execute", async () => {
    const { db } = await fixture();
    await db.exec("BEGIN");
    await db.query("SELECT pg_advisory_xact_lock_shared(sessions.ingest_org_admission_hold_key($1))", [ORG]);
    // The same predicate as cutover_hold_key_holders without its pid filter finds exactly the lock just taken.
    const mapped = await one<{ n: number }>(db, `SELECT count(*)::int AS n FROM pg_locks l, (SELECT sessions.ingest_org_admission_hold_key($1) AS k) key
      WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 AND l.classid::bigint = ((key.k >> 32) & 4294967295) AND l.objid::bigint = (key.k & 4294967295)`, [ORG]);
    expect(mapped.n).toBe(1);
    expect((await wm(db)).in_flight).toBe(false); // own backend excluded (two-session cases: the PG17 suite)
    await db.exec("COMMIT");
    await db.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
    expect(await code(db.query(W, [ORG, await activeReq(db, ORG)]))).toBe("40001");
    await db.exec("ROLLBACK");
    expect(await code(db.query(W, [null, "x"]))).toBe("22004");
    expect(await as(db, "bulls96_read_api", W, [ORG, await activeReq(db, ORG)])).toMatchObject({ ok: true });
    expect(await as(db, "bulls96_read_api", "SELECT sessions.cutover_hold_key_holders($1)", [ORG])).toEqual({ ok: false, code: "42501" });
  });
});
