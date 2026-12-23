/**
 * 20261208000000 (buffered GC defer over budget) through the real migrator: the claim's catalog identity is kept,
 * the sentinel tracks the exact body, and the checksum-pinned down restores 20261105058010's exact body, refuses
 * under a later migration or a different applied checksum, and re-applies. Synthetic, secret-free data only.
 */
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { MIGRATION_SENTINELS, NON_CREATE_STEPS } from "../../hoopdb/migration-sentinels.ts";
import { runMigrations, type MigrationClient, type MigrationProfile } from "../../hoopdb/migrate.ts";

setDefaultTimeout(300_000);
const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const FILE = "20261208000000_buffered_gc_defer_over_budget.sql";
const STEP = `upstream:${FILE}`;
const DOWN = read("supabase/rollbacks/20261208000000_buffered_gc_defer_over_budget.down.sql");
const HOSTED_EVIDENCE_STEP = "upstream:20261208010000_work_group_hosted_evidence.sql";
const HOSTED_EVIDENCE_DOWN = read("supabase/rollbacks/20261208010000_work_group_hosted_evidence.down.sql");
const EVIDENCE_CATCH_UP_STEP = "upstream:20261208011000_work_group_evidence_catch_up.sql";
const EVIDENCE_CATCH_UP_DOWN = read("supabase/rollbacks/20261208011000_work_group_evidence_catch_up.down.sql");
const EVIDENCE_ACTIVATION_STEP = "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql";
const EVIDENCE_ACTIVATION_DOWN = read("supabase/rollbacks/20261208012000_work_group_evidence_bootstrap_activation.down.sql");
const UNVERIFIED_RECEIPTS_STEP = "upstream:20261208030000_operator_erase_unverified_receipts.sql";
const UNVERIFIED_RECEIPTS_DOWN = read("supabase/rollbacks/20261208030000_operator_erase_unverified_receipts.down.sql");
// 20261211001000 (owner session erase): its down comes off before the hosted-evidence chain's.
const OWNER_ERASE_STEP = "upstream:20261211001000_owner_session_erase.sql";
const OWNER_ERASE_DOWN = read("supabase/rollbacks/20261211001000_owner_session_erase.down.sql");
// 20261216060000 (share check) sits above it and comes off first.
const SHARE_CHECK_STEP = "upstream:20261216060000_session_share_check.sql";
const SHARE_CHECK_DOWN = read("supabase/rollbacks/20261216060000_session_share_check.down.sql");
// 20261222010000 (operator erase transition reclassify) sits above it and comes off before it.
const RECLASSIFY_STEP = "upstream:20261222010000_operator_erase_transition_reclassify.sql";
const RECLASSIFY_DOWN = read("supabase/rollbacks/20261222010000_operator_erase_transition_reclassify.down.sql");
// 20261223120000 (session.created.v1) is the tip now and comes off before that.
const CREATED_V1_STEP = "upstream:20261223120000_session_created_v1.sql";
const CREATED_V1_DOWN = read("supabase/rollbacks/20261223120000_session_created_v1.down.sql");
const LOCAL: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
const CLAIM = "sessions.ingest_buffer_gc_claim(jsonb)";
const PREIMAGE = "897cf68a127dc331dfbf2170aae11a1405d515641349ae5ba30092bdc0fdfcfc";
const RESULT = "978dd079df1101125b64fee277671e40552797f6396d4f465c9fafae38561bfe";
const sha = (s: string) => createHash("sha256").update(s).digest("hex");
const ledger = "sessions.__96bulls_migrations";

const open: PGlite[] = [];
afterEach(async () => { for (const db of open.splice(0)) await db.close(); });
function client(db: PGlite): MigrationClient {
  return { async query<R>(text: string, params?: unknown[]) {
    if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
    const results = await db.exec(text);
    return { rows: (results.at(-1)?.rows ?? []) as R[] };
  } };
}
const failure = (p: Promise<unknown>) => p.then(() => null, (e: { code?: string; message?: string }) => ({ code: e.code, message: String(e.message) }));
const claimBody = (file: string) => {
  const src = read(`supabase/migrations/${file}`);
  const start = src.search(/CREATE OR REPLACE FUNCTION sessions\.ingest_buffer_gc_claim\(/);
  const open = src.indexOf("$claim$", start) + "$claim$".length;
  return src.slice(open, src.indexOf("$claim$", open));
};

test("defer migration: exact body, kept catalog identity, sentinel, checksum-pinned down and reapply", async () => {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await runMigrations(client(db), { profile: LOCAL });
  const definition = async () => (await db.query<{ prosrc: string; owner: string; config: string[] | null; acl: string; secdef: boolean }>(
    "SELECT prosrc, proowner::regrole::text AS owner, proconfig AS config, proacl::text AS acl, prosecdef AS secdef FROM pg_proc WHERE oid=$1::regprocedure",
    [CLAIM],
  )).rows[0]!;
  const applied = async () => (await db.query<{ applied: boolean }>(MIGRATION_SENTINELS[STEP]!.sql)).rows[0]!.applied;
  const appliedDigest = async () => (await db.query<{ sha256: string }>(`SELECT sha256 FROM ${ledger} WHERE name=$1`, [STEP])).rows[0]?.sha256;
  const digest = sha(read(`supabase/migrations/${FILE}`));
  expect(NON_CREATE_STEPS).toContain(STEP);

  const up = await definition();
  expect(sha(up.prosrc)).toBe(RESULT);
  expect(up.secdef).toBe(true);
  expect(up.prosrc).toContain("'deferred',v_deferred");
  expect(await applied()).toBe(true);
  expect(await appliedDigest()).toBe(digest);
  // The complete hosted-evidence chain is newer and must come off newest-first
  // before this checksum-pinned down. The migrator restores all four steps in
  // timestamp order below. 20261208030000 (operator erase unverified receipts)
  // sorts between the work-group chain and the owner erase.
  expect((await db.query<{ name: string }>(
    `SELECT name FROM ${ledger} WHERE name LIKE 'upstream:%' AND name COLLATE "C" > $1 ORDER BY name`, [STEP],
  )).rows).toEqual([
    { name: HOSTED_EVIDENCE_STEP },
    { name: EVIDENCE_CATCH_UP_STEP },
    { name: EVIDENCE_ACTIVATION_STEP },
    { name: UNVERIFIED_RECEIPTS_STEP },
    { name: OWNER_ERASE_STEP },
    { name: SHARE_CHECK_STEP },
    { name: RECLASSIFY_STEP },
    { name: CREATED_V1_STEP },
  ]);
  await db.exec(CREATED_V1_DOWN);
  await db.exec(RECLASSIFY_DOWN);
  await db.exec(SHARE_CHECK_DOWN);
  await db.exec(OWNER_ERASE_DOWN);
  await db.exec(UNVERIFIED_RECEIPTS_DOWN);
  await db.exec(EVIDENCE_ACTIVATION_DOWN);
  await db.exec(EVIDENCE_CATCH_UP_DOWN);
  await db.exec(HOSTED_EVIDENCE_DOWN);
  expect((await db.query<{ n: number }>(`SELECT count(*)::int n FROM ${ledger} WHERE name LIKE 'upstream:%' AND name COLLATE "C" > $1`, [STEP])).rows[0]!.n).toBe(0);

  const refuses = async (message: string) => {
    const result = await failure(db.exec(DOWN));
    await db.exec("ROLLBACK");
    expect(result).toMatchObject({ code: "55000", message: expect.stringContaining(message) });
    expect(await definition()).toEqual(up);
  };
  const later = "upstream:20990101000000_gc_defer_rollback_probe.sql";
  await db.query(`INSERT INTO ${ledger}(name, sha256) VALUES($1,$2)`, [later, digest]);
  await refuses("a later migration is applied");
  await db.query(`DELETE FROM ${ledger} WHERE name=$1`, [later]);
  await db.query(`UPDATE ${ledger} SET sha256=$2 WHERE name=$1`, [STEP, "0".repeat(64)]);
  await refuses("own applied checksum required");
  await db.query(`UPDATE ${ledger} SET sha256=$2 WHERE name=$1`, [STEP, digest]);

  // A drifted live body is refused before anything is replaced.
  const drifted = up.prosrc.replace("v_deferred:=1;", "v_deferred:=1; ");
  await db.exec((await db.query<{ d: string }>("SELECT pg_get_functiondef($1::regprocedure) d", [CLAIM])).rows[0]!.d.replace("v_deferred:=1;", "v_deferred:=1; "));
  expect((await definition()).prosrc).toBe(drifted);
  const driftRefusal = await failure(db.exec(DOWN));
  await db.exec("ROLLBACK");
  expect(driftRefusal).toMatchObject({ code: "55000", message: expect.stringContaining("unexpected claim definition") });
  expect(await appliedDigest()).toBe(digest);
  await db.exec((await db.query<{ d: string }>("SELECT pg_get_functiondef($1::regprocedure) d", [CLAIM])).rows[0]!.d.replace("v_deferred:=1; ", "v_deferred:=1;"));
  expect(await definition()).toEqual(up);

  await db.exec(DOWN);
  const down = await definition();
  expect(sha(down.prosrc)).toBe(PREIMAGE);
  expect(down.prosrc).toBe(claimBody("20261105058010_operator_user_erase.sql"));
  expect({ ...down, prosrc: null }).toEqual({ ...up, prosrc: null });
  expect(await applied()).toBe(false);
  expect(await appliedDigest()).toBeUndefined();
  await refuses_after_down();

  // The up refuses an unexpected preimage and changes nothing.
  const upSql = read(`supabase/migrations/${FILE}`);
  await db.exec("BEGIN");
  await db.exec((await db.query<{ d: string }>("SELECT pg_get_functiondef($1::regprocedure) d", [CLAIM])).rows[0]!.d.replace("EXIT; -- At most ONE", "EXIT;  -- At most ONE"));
  expect(await failure(db.exec(upSql))).toMatchObject({ code: "55000", message: expect.stringContaining("unexpected claim definition") });
  await db.exec("ROLLBACK");
  expect(await definition()).toEqual(down);

  await runMigrations(client(db), { profile: LOCAL });
  expect(await definition()).toEqual(up);
  expect(await appliedDigest()).toBe(digest);
  expect(await applied()).toBe(true);
  expect((await db.query<{ name: string }>(
    `SELECT name FROM ${ledger} WHERE name=ANY($1::text[]) ORDER BY name`,
    [[HOSTED_EVIDENCE_STEP, EVIDENCE_CATCH_UP_STEP, EVIDENCE_ACTIVATION_STEP, UNVERIFIED_RECEIPTS_STEP, OWNER_ERASE_STEP, SHARE_CHECK_STEP, RECLASSIFY_STEP, CREATED_V1_STEP]],
  )).rows).toEqual([
    { name: HOSTED_EVIDENCE_STEP },
    { name: EVIDENCE_CATCH_UP_STEP },
    { name: EVIDENCE_ACTIVATION_STEP },
    { name: UNVERIFIED_RECEIPTS_STEP },
    { name: OWNER_ERASE_STEP },
    { name: SHARE_CHECK_STEP },
    { name: RECLASSIFY_STEP },
    { name: CREATED_V1_STEP },
  ]);

  async function refuses_after_down() {
    const result = await failure(db.exec(DOWN));
    await db.exec("ROLLBACK");
    expect(result).toMatchObject({ code: "55000", message: expect.stringContaining("own applied checksum required") });
    expect(await definition()).toEqual(down);
  }
});
