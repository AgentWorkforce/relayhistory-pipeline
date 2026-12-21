/** 20261221010000 org ledger state: one read-only ingest-only function, the marker's empty-ledger predicate, rollback. */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { MARKER_EMPTY_ORGS_SQL } from "../../session-ingest/fence-authority-marker.ts";
import { MIGRATION_SENTINELS } from "../migration-sentinels.ts";
import { plan, runMigrations, type MigrationClient, type MigrationProfile } from "../migrate.ts";

setDefaultTimeout(300_000);
const root = join(import.meta.dir, "../../..");
const FILE = "20261221010000_ingest_org_ledger_state.sql";
const STEP = `upstream:${FILE}`;
const SQL = readFileSync(join(root, "supabase/migrations", FILE), "utf8");
const DOWN = readFileSync(join(root, "supabase/rollbacks/20261221010000_ingest_org_ledger_state.down.sql"), "utf8");
const FN = "sessions.ingest_org_has_ledger_state(jsonb)";
const LOCAL: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
const open: PGlite[] = [];

afterEach(async () => { await Promise.all(open.splice(0).map((db) => db.close())); });
const failure = async (run: Promise<unknown>) =>
  (await run.then(() => null, (caught: unknown) => caught)) as { code?: string; message?: string } | null;
function client(db: PGlite): MigrationClient {
  return { async query<R>(text: string, params?: unknown[]) {
    if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
    const results = await db.exec(text);
    return { rows: (results.at(-1)?.rows ?? []) as R[] };
  } };
}
const chain = async () => (await plan(LOCAL)).filter((step) => !step.name.startsWith("verify:"));
async function upTo(include: (name: string) => boolean) {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  const steps = (await chain()).filter((step) => step.name.startsWith("upstream:") ? include(step.name) : true);
  await runMigrations(client(db), { profile: LOCAL, steps });
  return db;
}
const through = () => upTo((name) => name <= STEP);
/** The function as the ingest runtime role calls it. */
async function asIngest(db: PGlite, p: unknown): Promise<boolean> {
  await db.exec("SET ROLE bulls96_session_ingest");
  try {
    return (await db.query<{ v: boolean }>(`SELECT sessions.ingest_org_has_ledger_state($1::jsonb) v`, [JSON.stringify(p)])).rows[0]!.v;
  } finally {
    await db.exec("RESET ROLE");
  }
}
const tablesOf = (sql: string) => [...sql.matchAll(/FROM sessions\.([a-z_]+) WHERE org_id/g)].map((m) => m[1]!).sort();

describe("20261221010000 org ledger state", () => {
  test("one function, ingest-only, the marker's exact empty-ledger tables; sentinel and checksum-bound rollback", () => {
    expect([...SQL.matchAll(/CREATE\s+FUNCTION\s+(sessions\.[a-z_]+)/gi)].map((m) => m[1])).toEqual(["sessions.ingest_org_has_ledger_state"]);
    expect(SQL).not.toMatch(/CREATE\s+TABLE|ALTER\s+TABLE|CREATE\s+OR\s+REPLACE/i);
    expect(SQL).toMatch(/SECURITY DEFINER SET search_path=pg_catalog,pg_temp/);
    expect(tablesOf(SQL)).toEqual(tablesOf(MARKER_EMPTY_ORGS_SQL));
    expect(tablesOf(SQL)).toHaveLength(7);
    expect(MIGRATION_SENTINELS[STEP]?.sql).toContain(FN);
    expect(DOWN).toContain(createHash("sha256").update(SQL, "utf8").digest("hex"));
    expect(DOWN).toContain(`DROP FUNCTION ${FN}`);
  });

  test("false for an org with no SQL state, true once one row names it, and per org only", async () => {
    const db = await through();
    expect(await asIngest(db, { orgId: "org-new" })).toBe(false);
    await db.exec(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state)
      VALUES('org-known','ws','origin','batch','user','${"a".repeat(64)}','rhr_${"b".repeat(64)}','pending')`);
    expect(await asIngest(db, { orgId: "org-known" })).toBe(true);
    expect(await asIngest(db, { orgId: "org-new" })).toBe(false);
  });

  test("EXECUTE for the ingest role only; any other caller and any malformed input refuse", async () => {
    const db = await through();
    const can = async (role: string) =>
      (await db.query<{ p: boolean }>(`SELECT has_function_privilege('${role}','${FN}','EXECUTE') p`)).rows[0]!.p;
    expect(await can("bulls96_session_ingest")).toBe(true);
    for (const role of ["anon", "authenticated", "bulls96_session_ingest_seeder"]) expect([role, await can(role)]).toEqual([role, false]);
    // The owner calling it directly is refused by the role guard.
    expect(await failure(db.query(`SELECT sessions.ingest_org_has_ledger_state('{"orgId":"o"}'::jsonb)`))).not.toBeNull();
    for (const bad of [{}, { orgId: "o", extra: 1 }, { org: "o" }, { orgId: "" }, { orgId: 7 }, []]) {
      expect([JSON.stringify(bad), await failure(asIngest(db, bad)) !== null]).toEqual([JSON.stringify(bad), true]);
    }
  });

  test("the rollback drops only the function and its ledger row", async () => {
    const db = await through();
    expect((await db.query(`SELECT to_regprocedure('${FN}') IS NOT NULL AS ok`)).rows).toEqual([{ ok: true }]);
    await db.exec(DOWN);
    expect((await db.query(`SELECT to_regprocedure('${FN}') IS NOT NULL AS ok`)).rows).toEqual([{ ok: false }]);
    expect((await db.query(`SELECT count(*)::int n FROM sessions.__96bulls_migrations WHERE name=$1`, [STEP])).rows).toEqual([{ n: 0 }]);
  });
});
