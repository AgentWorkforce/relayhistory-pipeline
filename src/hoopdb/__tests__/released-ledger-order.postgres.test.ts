/**
 * Real PostgreSQL: the cut-1 self-host release and main each recorded upstream steps the other lacks
 * (migrate-guards MIGRATION_LATE_INSERTIONS). A database migrated by either line, upgraded in place to this
 * tree, must end with exactly the catalog a fresh database gets in file order: every object, definition,
 * privilege and ledger row. Run by pg-proof on PostgreSQL 15, 16 and 17 (RELEASED_LEDGER_PG_URL, a disposable
 * server: each case creates its own database and drops it, with every role it created).
 */
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { disposable as disposableOn } from "../../../scripts/transcript-relevance-catalog.ts";
import { plan, runMigrations, type MigrationProfile } from "../migrate.ts";

setDefaultTimeout(600_000);
const url = process.env.RELEASED_LEDGER_PG_URL;
const profile: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
type ReleasedLedger = { source: string; steps: string[] };
const ledgerOf = (file: string): ReleasedLedger =>
  JSON.parse(readFileSync(join(import.meta.dir, "fixtures/released-ledgers", file), "utf8"));
const isSchema = (name: string) => name.startsWith("upstream:") || name.startsWith("96bulls:");

/**
 * Every object outside the system schemas, by name, with its full definition and privileges; never an OID or
 * a timestamp. Column order (attnum) is included: a `SELECT *` view and row types depend on it.
 */
const CATALOG = `
WITH ns AS (SELECT oid, nspname FROM pg_namespace
             WHERE nspname NOT IN ('pg_catalog','information_schema','pg_toast') AND nspname NOT LIKE 'pg_temp%' AND nspname NOT LIKE 'pg_toast_temp%')
SELECT 'schema'::text AS kind, n.nspname::text AS name, coalesce(n.nspacl::text,'') AS def FROM pg_namespace n JOIN ns ON ns.oid=n.oid
UNION ALL
SELECT 'relation', ns.nspname||'.'||c.relname, c.relkind::text||' '||c.relpersistence::text||' rls='||c.relrowsecurity||'/'||c.relforcerowsecurity||' acl='||coalesce(c.relacl::text,'')
  FROM pg_class c JOIN ns ON ns.oid=c.relnamespace WHERE c.relkind IN ('r','p','v','m','S','f')
UNION ALL
SELECT 'column', ns.nspname||'.'||c.relname||'.'||a.attname,
       a.attnum||' '||format_type(a.atttypid,a.atttypmod)||' notnull='||a.attnotnull||' default='||coalesce(pg_get_expr(d.adbin,d.adrelid),'')
       ||' collation='||coalesce(a.attcollation::regcollation::text,'')||' acl='||coalesce(a.attacl::text,'')
  FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN ns ON ns.oid=c.relnamespace
  LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
 WHERE a.attnum>0 AND NOT a.attisdropped AND c.relkind IN ('r','p','v','m','f')
UNION ALL
SELECT 'view', ns.nspname||'.'||c.relname, pg_get_viewdef(c.oid) FROM pg_class c JOIN ns ON ns.oid=c.relnamespace WHERE c.relkind IN ('v','m')
UNION ALL
SELECT 'constraint', ns.nspname||'.'||c.relname||'.'||k.conname, pg_get_constraintdef(k.oid)
  FROM pg_constraint k JOIN pg_class c ON c.oid=k.conrelid JOIN ns ON ns.oid=c.relnamespace
UNION ALL
SELECT 'index', ns.nspname||'.'||i.relname, pg_get_indexdef(i.oid) FROM pg_index x JOIN pg_class i ON i.oid=x.indexrelid JOIN ns ON ns.oid=i.relnamespace
UNION ALL
SELECT 'trigger', ns.nspname||'.'||c.relname||'.'||t.tgname, pg_get_triggerdef(t.oid)||' enabled='||t.tgenabled::text
  FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN ns ON ns.oid=c.relnamespace WHERE NOT t.tgisinternal
UNION ALL
SELECT 'policy', ns.nspname||'.'||c.relname||'.'||p.polname,
       p.polcmd::text||' permissive='||p.polpermissive||' roles='||p.polroles::regrole[]::text||' using='||coalesce(pg_get_expr(p.polqual,p.polrelid),'')
       ||' check='||coalesce(pg_get_expr(p.polwithcheck,p.polrelid),'')
  FROM pg_policy p JOIN pg_class c ON c.oid=p.polrelid JOIN ns ON ns.oid=c.relnamespace
UNION ALL
SELECT 'function', p.oid::regprocedure::text,
       pg_get_functiondef(p.oid)||' acl='||coalesce(p.proacl::text,'')||' owner='||p.proowner::regrole::text
  FROM pg_proc p JOIN ns ON ns.oid=p.pronamespace WHERE p.prokind IN ('f','p')
UNION ALL
SELECT 'aggregate', p.oid::regprocedure::text, coalesce(p.proacl::text,'') FROM pg_proc p JOIN ns ON ns.oid=p.pronamespace WHERE p.prokind='a'
UNION ALL
SELECT 'type', ns.nspname||'.'||t.typname, t.typtype::text||' '||coalesce(t.typacl::text,'')
  FROM pg_type t JOIN ns ON ns.oid=t.typnamespace WHERE t.typtype IN ('e','d','c') AND (t.typrelid=0 OR EXISTS(SELECT 1 FROM pg_class c WHERE c.oid=t.typrelid AND c.relkind='c'))
UNION ALL
SELECT 'event_trigger', e.evtname, e.evtevent||' '||e.evtenabled::text||' '||e.evtfoid::regprocedure::text||' '||coalesce(e.evttags::text,'') FROM pg_event_trigger e
UNION ALL
SELECT 'default_acl', coalesce(ns.nspname,'*')||'.'||d.defaclobjtype::text||'.'||d.defaclrole::regrole::text, d.defaclacl::text
  FROM pg_default_acl d LEFT JOIN ns ON ns.oid=d.defaclnamespace
ORDER BY 1, 2`;

const fingerprint = async (db: pg.Client) => {
  const rows = (await db.query<{ kind: string; name: string; def: string }>(CATALOG)).rows;
  const ledger = (await db.query<{ name: string; sha256: string }>(
    "SELECT name, sha256 FROM sessions.__96bulls_migrations ORDER BY name COLLATE \"C\"",
  )).rows;
  return { rows, ledger };
};

/** The image's migrator run: every non-schema step of this tree (shim and bootstrap), and only `ledger`'s schema steps. */
const migrateAs = async (db: pg.Client, ledger?: ReleasedLedger) => {
  const keep = ledger ? new Set(ledger.steps) : undefined;
  const steps = (await plan(profile)).filter((s) => !keep || !isSchema(s.name) || keep.has(s.name));
  return await runMigrations(db, { profile, steps });
};

const schemaNames = async (db: pg.Client) =>
  (await db.query<{ name: string }>("SELECT name FROM sessions.__96bulls_migrations ORDER BY name COLLATE \"C\"")).rows
    .map((r) => r.name).filter(isSchema);

if (!url) {
  test.skip("released ledger order needs a disposable RELEASED_LEDGER_PG_URL", () => {});
} else {
  const disposable = <T>(work: (db: pg.Client) => Promise<T>) => disposableOn(url, work);

  test("a cut-1 ledger and a main ledger each upgrade in place to the fresh file-order catalog", async () => {
    const tree = (await plan(profile)).map((s) => s.name).filter(isSchema).sort();
    const fresh = await disposable(async (db) => {
      await migrateAs(db);
      expect(await schemaNames(db)).toEqual(tree);
      return await fingerprint(db);
    });
    expect(fresh.rows.length).toBeGreaterThan(1000);
    for (const file of ["selfhost-cut1-36d1e3d4.json", "main-fcfc5fb2.json"]) {
      const ledger = ledgerOf(file);
      const upgraded = await disposable(async (db) => {
        await migrateAs(db, ledger);
        expect(await schemaNames(db)).toEqual([...ledger.steps].sort());
        await migrateAs(db);
        expect(await schemaNames(db)).toEqual(tree);
        // A second run is a no-op on the upgraded ledger.
        await migrateAs(db);
        return await fingerprint(db);
      });
      expect([file, upgraded.ledger]).toEqual([file, fresh.ledger]);
      const key = (r: { kind: string; name: string }) => `${r.kind} ${r.name}`;
      const freshDefs = new Map(fresh.rows.map((r) => [key(r), r.def]));
      const upgradedDefs = new Map(upgraded.rows.map((r) => [key(r), r.def]));
      const differences = [...new Set([...freshDefs.keys(), ...upgradedDefs.keys()])]
        .filter((k) => freshDefs.get(k) !== upgradedDefs.get(k))
        .map((k) => `${k}: ${freshDefs.has(k) ? "" : "only upgraded"}${upgradedDefs.has(k) ? "" : "only fresh"}`);
      expect([file, differences]).toEqual([file, []]);
    }
  });
}
