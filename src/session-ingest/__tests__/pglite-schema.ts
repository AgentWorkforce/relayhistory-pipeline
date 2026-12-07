/**
 * TEST-ONLY schema helper for the PGlite suites: the Supabase shim, the role bootstrap chain
 * (SESSION_BOOTSTRAP_FILES, the list migrate.ts plan() runs)
 * and the sorted supabase/migrations, optionally cut off at one migration.
 *
 * HOOPDB_MIGRATE_UNTIL=<migration filename> (or `{ until }`) applies the migrations up to and
 * including that file and nothing after it. It exists to prove that the session-ingest Worker
 * runs on a database that has not yet applied later migrations (the G4 set:
 * 20261105043800_lazy_ack_clock_no_key_update.sql, see g4-only-schema.pglite.test.ts).
 * Unset: every migration, exactly as the existing suites apply them. An unknown filename throws,
 * so a typo can never silently run the full set.
 *
 * Production never reads it: src/hoopdb/migrate.ts has no cutoff, and its plan / generation are
 * unchanged. Only test fixtures import this file.
 */
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import type { PGlite } from "@electric-sql/pglite";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

export const REPO_ROOT = join(import.meta.dir, "../../..");
/** The last migration of the G4 set (55 files plus bootstrap). */
export const G4_LAST_MIGRATION = "20261105043800_lazy_ack_clock_no_key_update.sql";
/** Every supabase/migrations/*.sql filename under `root`, sorted (the migrator's apply order). */
export function sortedMigrations(root = REPO_ROOT): string[] {
  return readdirSync(join(root, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort();
}
/**
 * The migrations G4 excludes, DERIVED: every sorted migration after G4_LAST_MIGRATION. A migration
 * that lands on main after the cutoff joins this list (and so the G4 suite's absence checks and
 * function-body scan) automatically; g4-only-schema.pglite.test.ts pins the expected names so that
 * drift is a visible test failure, never a silent skip. At the time of writing: 043850 (#332),
 * 043860 (#338), 043870 (#339), 043880 (#327), 043890 (#384) and 043900 (#336).
 */
export const POST_G4_MIGRATIONS: readonly string[] = (() => {
  const all = sortedMigrations();
  const g4Index = all.indexOf(G4_LAST_MIGRATION);
  if (g4Index < 0) throw new Error(`G4_LAST_MIGRATION names no migration: ${G4_LAST_MIGRATION}`);
  return Object.freeze(all.slice(g4Index + 1));
})();

/**
 * The sorted migration filenames, cut off (inclusive) at `until`. `until` omitted (undefined): the
 * HOOPDB_MIGRATE_UNTIL environment variable, if set. `null`: every migration, whatever the environment.
 */
export function migrationFiles(root = REPO_ROOT, until?: string | null): string[] {
  const all = sortedMigrations(root);
  const cut = until === undefined ? process.env.HOOPDB_MIGRATE_UNTIL || null : until;
  if (cut === null) return all;
  const at = all.indexOf(cut);
  if (at < 0) throw new Error(`HOOPDB_MIGRATE_UNTIL names no migration: ${cut}`);
  return all.slice(0, at + 1);
}

/** Shim, bootstraps, then the (optionally cut-off) migrations. Returns the applied filenames. */
export async function applySupabaseSchema(db: Pick<PGlite, "exec">, options: { until?: string | null; root?: string } = {}): Promise<string[]> {
  const root = options.root ?? REPO_ROOT;
  const read = (p: string) => readFileSync(join(root, p), "utf8");
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  const files = migrationFiles(root, options.until);
  for (const f of files) await db.exec(read(`supabase/migrations/${f}`));
  return files;
}

/** Back a migrated fixture down to a known prefix by executing the real downs newest first. */
export async function rollbackPgliteMigrationsAfter(db: Pick<PGlite, "query" | "exec">, cutoff: string): Promise<void> {
  const migrations = sortedMigrations();
  if (!migrations.includes(cutoff)) throw new Error(`Unknown fixture migration cutoff: ${cutoff}`);
  const { rows } = await db.query<{ filename: string }>(
    "SELECT substr(name, 10) AS filename FROM sessions.__96bulls_migrations " +
    "WHERE name LIKE 'upstream:%' AND name COLLATE \"C\" > $1 ORDER BY name COLLATE \"C\" DESC",
    [`upstream:${cutoff}`],
  );
  for (const { filename } of rows) {
    if (!migrations.includes(filename)) throw new Error(`Unknown applied fixture migration: ${filename}`);
    const down = readFileSync(join(REPO_ROOT, "supabase/rollbacks", filename.replace(/\.sql$/, ".down.sql")), "utf8");
    await db.exec(down);
  }
}

/** undefined_function, undefined_table, undefined_column, undefined_object. */
export const UNDEFINED_OBJECT_SQLSTATES: ReadonlySet<string> = new Set(["42883", "42P01", "42703", "42704"]);
export interface UndefinedObjectError { code: string; message: string; sql: string }

/**
 * Wraps `db.query` / `db.exec` so every statement that fails with an undefined-object SQLSTATE is
 * recorded (and still thrown). Every caller of the instance (sqlLedger's run, the fixtures) goes
 * through it. A plpgsql EXCEPTION block that swallows the error is invisible here; the G4 proof
 * covers that with a pg_proc source scan.
 */
export function guardUndefinedObjects(db: PGlite): UndefinedObjectError[] {
  const seen: UndefinedObjectError[] = [];
  for (const method of ["query", "exec"] as const) {
    const original = (db[method] as (...a: unknown[]) => Promise<unknown>).bind(db);
    (db as unknown as Record<string, unknown>)[method] = async (...args: unknown[]) => {
      try {
        return await original(...args);
      } catch (error) {
        const code = (error as { code?: unknown })?.code;
        if (typeof code === "string" && UNDEFINED_OBJECT_SQLSTATES.has(code))
          seen.push({ code, message: String((error as { message?: unknown }).message), sql: String(args[0]).slice(0, 200) });
        throw error;
      }
    };
  }
  return seen;
}
