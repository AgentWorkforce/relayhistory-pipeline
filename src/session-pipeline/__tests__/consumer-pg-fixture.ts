/**
 * Shared real-Postgres fixture for the owner-bootstrap proofs
 * (session-consumer-writer.postgres.test.ts and
 * consumer-bootstrap-idempotence.postgres.test.ts). Test-only.
 */
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import type pg from "pg";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

/**
 * Self-provisioning for CI and reruns: the test database gains the migrated
 * schema (shim, bootstrap roles, every Supabase + HoopDb migration) when it
 * is absent, exactly like the PGlite migratedPg fixture but on real
 * Postgres. The migrator's own PUBLIC-EXECUTE revoke runs too, mirroring the
 * hardening migrate performs before this bootstrap ever runs.
 * Fresh-cluster discipline: the writer role is cluster-global and the
 * rollback test drops it, so reruns need a cluster where no other database
 * holds the role's dependents (DROP ROLE refuses with cross-db 2BP01).
 */
export const repoRoot = join(import.meta.dir, "../../..");
export const readSql = (path: string): string =>
  readFileSync(join(repoRoot, path), "utf8")
    .split("\n")
    .filter((line) => !line.startsWith("\\"))
    .join("\n");

// Single-sourced bootstrap chain (session-bootstrap-chain.ts): mirrors
// migrate's bootstrap-before-schema order — the consumer grant migration
// needs the bare role to exist (migrations never create roles).
const BASE_ROLE_FILES: readonly string[] = SESSION_BOOTSTRAP_FILES;

export async function ensureProvisioned(pool: pg.Pool): Promise<void> {
  const { rows } = await pool.query<{ r: string | null }>(
    `SELECT to_regclass('sessions.session_index') AS r`,
  );
  if (rows[0]?.r) return;
  // The shim's service_role carries BYPASSRLS, which only a superuser can
  // create: when the base roles are absent the connected user must be a
  // superuser (CI pre-provisions them in its setup step, so the owner run
  // skips this branch). The bare consumer role needs no privilege to
  // create, so the owner provisions just it when the shim is present but
  // the role is not (CI setup versions that predate the roles file, or a
  // database created before the grant migration existed).
  const base = await pool.query<{ n: string }>(
    `SELECT count(*) AS n FROM pg_roles WHERE rolname IN ('service_role', 'anon', 'authenticated')`,
  );
  const consumer = await pool.query<{ n: string }>(
    `SELECT count(*) AS n FROM pg_roles WHERE rolname = 'search_consumer_runtime'`,
  );
  if (base.rows[0]?.n !== "3") {
    const [{ rolsuper }] = (await pool.query(`SELECT rolsuper FROM pg_roles WHERE rolname = current_user`)).rows as { rolsuper: boolean }[];
    if (!rolsuper)
      throw new Error("writer proof needs its base roles once (service_role/anon/authenticated, incl BYPASSRLS): apply supabase_shim + the five bootstrap role files as a superuser, then rerun");
    await pool.query(readSql("supabase/tests/supabase_shim.sql"));
    for (const file of BASE_ROLE_FILES) await pool.query(readSql(file));
  } else if (consumer.rows[0]?.n !== "1") {
    // The grant migration FAILs without a grantee and migrations never
    // create roles, so the sentinel covers the bare role too: a present
    // shim with an absent consumer role means the provisioner predates the
    // roles file, and the owner (CREATEROLE suffices) closes the gap here.
    await pool.query(readSql("supabase/bootstrap/session_consumer_roles.sql"));
  }
  await pool.query("CREATE EXTENSION IF NOT EXISTS pg_trgm; CREATE EXTENSION IF NOT EXISTS btree_gin");
  for (const file of readdirSync(join(repoRoot, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort())
    await pool.query(readSql(`supabase/migrations/${file}`));
  for (const file of readdirSync(join(repoRoot, "src/hoopdb/migrations")).filter((f) => f.endsWith(".sql")).sort())
    await pool.query(readSql(`src/hoopdb/migrations/${file}`));
  await pool.query("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC");
  await pool.query(
    `CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text NOT NULL);
     CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation(name text PRIMARY KEY, generation text, status text, updated_at timestamptz DEFAULT now())`,
  );
}

