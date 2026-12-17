#!/usr/bin/env bun
/**
 * Derives what the consumer bootstrap leaves on search_index.transcript_events by running the real
 * migrations up to the last one before 20261204201052 and then the complete bootstrap, on disposable
 * databases, and writes src/hoopdb/transcript-relevance-expected.ts and
 * scripts/sql/transcript-relevance-check.sql. Every given server must give the same rows.
 *
 *   bun scripts/transcript-relevance-catalog.ts postgres://postgres@127.0.0.1:5415/postgres [more servers]
 *
 * Run it twice: the check file is rendered from the rows the first run wrote. LOCAL servers only:
 * it creates and drops a database and the roles the local migration profile creates.
 */
import { readFileSync, writeFileSync } from "node:fs";
import pg from "pg";
import { createPostgresSearchIndex } from "../packages/pipeline/src/search-index/postgres.ts";
import { plan, runMigrations, type MigrationProfile } from "../src/hoopdb/migrate.ts";
import {
  readCatalog, TRANSCRIPT_RELEVANCE_ACTUAL_SQL, TRANSCRIPT_RELEVANCE_CHECK_FILE, type CatalogRow,
} from "../src/hoopdb/transcript-relevance-catalog.ts";
import { bootstrapCheckOwner, bootstrapLock, ensureServiceTables, runBootstrap, stripPsqlMeta } from "../src/session-pipeline/consumer-bootstrap.ts";
import { postgresSearchState } from "../src/session-pipeline/postgres-search-state.ts";

const root = new URL("../", import.meta.url);
export const EXPECTED_FILE = new URL("src/hoopdb/transcript-relevance-expected.ts", root);
export const CHECK_FILE = new URL("scripts/sql/transcript-relevance-check.sql", root);
const PROFILE: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
const LAST_BEFORE = "upstream:20261105062220_coordination_advisories_incarnation.sql";

/** A database of its own on a disposable server, removed afterwards with every role the work created. */
export async function disposable<T>(url: string, work: (db: pg.Client) => Promise<T>): Promise<T> {
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  const roles = async () => (await admin.query<{ rolname: string }>("SELECT rolname FROM pg_roles")).rows.map((r) => r.rolname);
  const before = new Set(await roles());
  const name = `relevance_order_${process.pid}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
  await admin.query(`CREATE DATABASE "${name}"`);
  const target = new URL(url); target.pathname = `/${name}`;
  const db = new pg.Client({ connectionString: target.toString() });
  try {
    await db.connect();
    await db.query("CREATE EXTENSION pg_trgm");
    return await work(db);
  } finally {
    await db.end().catch(() => {});
    try {
      await admin.query(`DROP DATABASE "${name}"`);
      const created = (await roles()).filter((role) => !before.has(role));
      if (created.length) await admin.query(`DROP ROLE ${created.map(pg.escapeIdentifier).join(", ")}`);
    } finally { await admin.end(); }
  }
}

/** A ledger from before the relevance migration: the upstream lane up to 062220 and the whole 96Bulls lane. */
export async function migrateBeforeRelevance(db: pg.Client): Promise<void> {
  const steps = (await plan(PROFILE)).filter((s) => !s.name.startsWith("upstream:") || s.name <= LAST_BEFORE);
  await runMigrations(db, { profile: PROFILE, steps });
}

/** The bootstrap's own sequence, role SQL included; only its final verification of the role is left out,
 * because it also demands functions of migrations that come later. */
export async function fullBootstrap(db: pg.Client): Promise<void> {
  const owner = { query: async <R>(sql: string, params?: unknown[]) => ({ rows: (await db.query(sql, params)).rows as R[] }) };
  await db.query("BEGIN");
  await runBootstrap({
    owner,
    lock: () => bootstrapLock(owner),
    checkOwner: () => bootstrapCheckOwner(owner),
    ensureIndexSchema: () => createPostgresSearchIndex({ client: owner }).ensureSchema(),
    ensureProjectionState: (o) => postgresSearchState({ backendId: "catalog", fromMs: 0 }).ensureSchema(o),
    ensureServiceTables,
    ensureRole: (o) => o.query(stripPsqlMeta(readFileSync(new URL("supabase/bootstrap/session_consumer_role.sql", root), "utf8"))).then(() => {}),
    verifyRole: async () => {},
    generation: "catalog",
  });
  await db.query("COMMIT");
}

export const deriveExpected = (url: string): Promise<CatalogRow[]> => disposable(url, async (db) => {
  await migrateBeforeRelevance(db);
  await fullBootstrap(db);
  return await readCatalog<CatalogRow>(db, TRANSCRIPT_RELEVANCE_ACTUAL_SQL);
});

if (import.meta.main) {
  const urls = process.argv.slice(2);
  if (!urls.length || urls.some((u) => !["127.0.0.1", "localhost", "[::1]"].includes(new URL(u).hostname)))
    throw new Error("usage: transcript-relevance-catalog.ts <local postgres url>...");
  const derived: string[] = [];
  for (const url of urls) derived.push((await deriveExpected(url)).map((r) => `  ${JSON.stringify(r)},`).join("\n"));
  if (new Set(derived).size !== 1) throw new Error("the servers disagree: one expected set cannot serve them all");
  writeFileSync(EXPECTED_FILE, `// Generated by scripts/transcript-relevance-catalog.ts. Do not edit.
export const TRANSCRIPT_RELEVANCE_EXPECTED: readonly { own: boolean; kind: string; name: string; def: string }[] = [
${derived[0]}
];
`);
  writeFileSync(CHECK_FILE, TRANSCRIPT_RELEVANCE_CHECK_FILE);
}
