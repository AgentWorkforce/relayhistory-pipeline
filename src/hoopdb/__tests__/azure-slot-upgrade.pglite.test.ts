/**
 * The Azure steps (20261205174326/174327/174328) publication_gc_origin (174329) and publication_azure_gc (174330) through the REAL migrator on PGlite, as an upgrade from a
 * database already at the main prefix (through 20261204201052, ledgered, with a populated pointer row), distinct from
 * a fresh install: every old ledger row and old pointer value survives, the Azure steps are ledgered with their exact
 * file sha256, an unchanged rerun is a no-op, and a changed applied Azure file is refused without touching the ledger.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { plan, runMigrations, sha256Text, type MigrationClient, type MigrationProfile } from "../migrate.ts";

setDefaultTimeout(300_000);
const root = join(import.meta.dir, "../../..");
const LOCAL: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: true, runtimeRole: "postgres" };
const RELEVANCE = "upstream:20261204201052_transcript_search_relevance.sql";
// The last main step before the Azure slots: the populated "main" prefix ends here, and the Azure steps follow it directly.
const MAIN_TIP = "upstream:20261205000000_buffered_gc_native_key_lookup.sql";
const AZURE = [
  "upstream:20261205174326_ingest_publication_azure_provider.sql",
  "upstream:20261205174327_operator_azure_namespace.sql",
  "upstream:20261205174328_publication_azure_namespace.sql",
  // publication_gc_origin (registry v3 slot after the Azure steps; was 062590 on the 8fc53335 source).
  "upstream:20261205174329_publication_gc_origin.sql",
  // Azure publication GC qualified on the stored origin (registry v3 slot 174330).
  "upstream:20261205174330_publication_azure_gc.sql",
];
const ADVISOR = "upstream:20261206194818_coordination_advisor_dirty_workspaces.sql";
// The bookkeeping cleanup pages (20261206200000) sort after the advisor and are applied by the same upgrade.
const CLEANUP = "upstream:20261206200000_ingest_bookkeeping_cleanup_pages.sql";
const scratch = () => {
  const base = join(process.env.HOME ?? ".", ".agent-tmp", "tmp");
  mkdirSync(base, { recursive: true });
  return mkdtempSync(join(base, "azure-slot-"));
};

const open: PGlite[] = [];
afterEach(async () => { await Promise.all(open.splice(0).map((db) => db.close())); });
function client(db: PGlite): MigrationClient {
  return {
    async query<R>(text: string, params?: unknown[]) {
      if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
      const results = await db.exec(text);
      return { rows: (results.at(-1)?.rows ?? []) as R[] };
    },
  };
}
const failure = async (run: Promise<unknown>) =>
  (await run.then(() => null, (caught: unknown) => caught)) as { code?: string; message?: string } | null;
const ledger = async (db: PGlite) =>
  (await db.query<{ name: string; sha256: string }>("SELECT name, sha256 FROM sessions.__96bulls_migrations ORDER BY name")).rows;
const canonical = (v: unknown): unknown =>
  Array.isArray(v) ? v.map(canonical)
    : v && typeof v === "object"
      ? Object.fromEntries(Object.keys(v as object).sort().map((k) => [k, canonical((v as Record<string, unknown>)[k])]))
      : v;

/** A database at the main prefix: every upstream step through 20261204201052 applied and ledgered, none later. */
async function mainPrefix(): Promise<PGlite> {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  const all = (await plan(LOCAL)).filter((s) => !s.name.startsWith("verify:"));
  const steps = all.filter((s) => !(s.name.startsWith("upstream:") && s.name > MAIN_TIP));
  expect(steps.some((s) => s.name === RELEVANCE)).toBe(true);
  expect(steps.some((s) => s.name === MAIN_TIP)).toBe(true);
  expect(steps.some((s) => AZURE.includes(s.name))).toBe(false);
  expect(await failure(runMigrations(client(db), { profile: { ...LOCAL, verify: false }, steps }))).toBeNull();
  return db;
}

describe("Azure slots 174326/174327/174328/174329/174330: upgrade from a populated main prefix (through 20261205000000)", () => {
  test("fresh-install order: the Azure steps sort directly after main's 20261205000000, in slot order", async () => {
    const names = (await plan(LOCAL)).map((s) => s.name).filter((n) => n.startsWith("upstream:"));
    const at = names.indexOf(MAIN_TIP);
    expect(at).toBeGreaterThan(-1);
    expect(names.slice(at + 1, at + 1 + AZURE.length)).toEqual(AZURE);
  });

  test("upgrade keeps every old ledger row and pointer value, ledgers the Azure steps with their file sha256, and an unchanged rerun is a no-op", async () => {
    const db = await mainPrefix();
    await db.query(`INSERT INTO sessions.session_index
      (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,revision)
      VALUES ('org-upgrade','ws','claude','sess-upgrade','m','u',now(),now(),'s3','bucket','96bulls/org-upgrade/v1/ws=ws/m=m/h=claude/d=2026/12/05/s=sess-upgrade/manifest.json',gen_random_uuid(),3)`);
    const beforeLedger = await ledger(db);
    const beforeRows = (await db.query<{ row: Record<string, unknown> }>("SELECT to_jsonb(i) AS row FROM sessions.session_index i")).rows;
    expect(beforeLedger.some((r) => r.name === RELEVANCE)).toBe(true);

    expect(await failure(runMigrations(client(db), { profile: LOCAL }))).toBeNull();
    const afterLedger = await ledger(db);
    // The full upgrade preserves old rows and ledgers every planned slot after the main prefix.
    expect(afterLedger.filter((r) => beforeLedger.some((b) => b.name === r.name))).toEqual(beforeLedger);
    const planned = (await plan(LOCAL)).map((s) => s.name).filter((n) => n.startsWith("upstream:") && n > MAIN_TIP);
    expect(planned.slice(0, AZURE.length + 2)).toEqual([...AZURE, ADVISOR, CLEANUP]);
    const added = afterLedger.filter((r) => !beforeLedger.some((b) => b.name === r.name)).map((r) => r.name);
    expect(added.filter((n) => n.startsWith("upstream:"))).toEqual(planned);
    for (const name of planned)
      expect(afterLedger.find((r) => r.name === name)!.sha256).toBe(sha256Text(readFileSync(join(root, "supabase/migrations", name.slice("upstream:".length)), "utf8")));
    // The populated pointer keeps every old value; the only added field is the NULL namespace stamp.
    const afterRows = (await db.query<{ row: Record<string, unknown> }>("SELECT to_jsonb(i) AS row FROM sessions.session_index i")).rows;
    expect(canonical(afterRows)).toEqual(canonical(beforeRows.map((r) => ({ row: { ...r.row, storage_namespace_sha256: null } }))));

    // Unchanged rerun: no new ledger row, nothing re-applied.
    expect(await failure(runMigrations(client(db), { profile: LOCAL }))).toBeNull();
    expect(await ledger(db)).toEqual(afterLedger);
  });

  test("a changed applied Azure file is refused and the ledger is left exactly as it was", async () => {
    const db = await mainPrefix();
    expect(await failure(runMigrations(client(db), { profile: LOCAL }))).toBeNull();
    const applied = await ledger(db);
    const dir = scratch();
    for (const target of AZURE) {
      const steps = (await plan(LOCAL)).map((s) => {
        if (s.name !== target) return s;
        const copy = join(dir, s.name.slice("upstream:".length));
        writeFileSync(copy, readFileSync(s.path, "utf8") + "\n-- drift\n");
        return { ...s, path: copy };
      });
      const refused = await failure(runMigrations(client(db), { profile: LOCAL, steps }));
      expect([target, refused?.code]).toEqual([target, "migration_changed"]);
      expect(await ledger(db)).toEqual(applied);
    }
  });
});
