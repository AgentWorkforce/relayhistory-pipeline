import { expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { createPostgresSearchIndex } from "../../../packages/pipeline/src/search-index/postgres.ts";
import { bootstrapLock } from "../../session-pipeline/consumer-bootstrap.ts";
import { plan, runMigrations, type MigrationProfile } from "../migrate.ts";

setDefaultTimeout(120_000);
const url = process.env.SEARCH_CONFORMANCE_PG_URL;
const profile: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
const RELEVANCE = "upstream:20261204201052_transcript_search_relevance.sql";
const LAST_OLD = "upstream:20261105062220_coordination_advisories_incarnation.sql";

async function disposable<T>(work: (db: pg.Client) => Promise<T>): Promise<T> {
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  const rolesBefore = new Set((await admin.query<{ rolname: string }>("SELECT rolname FROM pg_roles")).rows.map((r) => r.rolname));
  const name = `relevance_order_${process.pid}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
  await admin.query(`CREATE DATABASE "${name}"`);
  const target = new URL(url!); target.pathname = `/${name}`;
  const db = new pg.Client({ connectionString: target.toString() });
  try {
    await db.connect();
    await db.query("CREATE EXTENSION pg_trgm");
    return await work(db);
  } finally {
    await db.end().catch(() => {});
    try {
      await admin.query(`DROP DATABASE "${name}"`);
      // Local-profile migrations create cluster roles. Remove only the roles
      // this disposable proof introduced, before the later pg-proof lanes run.
      const created = (await admin.query<{ rolname: string }>("SELECT rolname FROM pg_roles")).rows
        .map((r) => r.rolname).filter((role) => !rolesBefore.has(role));
      if (created.length) await admin.query(`DROP ROLE ${created.map(pg.escapeIdentifier).join(", ")}`);
    } finally { await admin.end(); }
  }
}
const recorded = async (db: pg.Client) => Number((await db.query(
  "SELECT count(*)::int n FROM sessions.__96bulls_migrations WHERE name=$1", [RELEVANCE],
)).rows[0].n) === 1;
const migrate = async (db: pg.Client, prefix = false) => {
  const steps = prefix ? (await plan(profile)).filter((s) =>
    !s.name.startsWith("upstream:") && !s.name.startsWith("96bulls:") ||
    s.name.startsWith("upstream:") && s.name <= LAST_OLD) : undefined;
  return await runMigrations(db, { profile, ...(steps ? { steps } : {}) });
};

if (!url) {
  test.skip("transcript relevance order needs disposable SEARCH_CONFORMANCE_PG_URL", () => {});
} else {
  test("062220 ledger: exact bootstrap is adopted and a changed index refuses", () => disposable(async (db) => {
    await migrate(db, true);
    const bootstrap = createPostgresSearchIndex({ client: db });
    await bootstrap.ensureSchema();
    expect(await recorded(db)).toBe(false);
    await db.query("DROP INDEX search_index.transcript_events_search_vector_gin");
    await db.query("CREATE INDEX transcript_events_search_vector_gin ON search_index.transcript_events USING btree (org_id)");
    await expect(migrate(db)).rejects.toMatchObject({ code: "unledgered_schema" });
    expect(await recorded(db)).toBe(false);
    await db.query("DROP INDEX search_index.transcript_events_search_vector_gin");
    await db.query("CREATE INDEX transcript_events_search_vector_gin ON search_index.transcript_events USING gin (content_search_vector)");
    await migrate(db);
    expect(await recorded(db)).toBe(true);
  }));

  test("migrate first on an existing legacy table and both fresh orders converge", async () => {
    await disposable(async (db) => {
      await migrate(db, true);
      const bootstrap = createPostgresSearchIndex({ client: db });
      await bootstrap.ensureSchema();
      await db.query(`DROP INDEX search_index.transcript_events_search_folded_trgm;
        DROP INDEX search_index.transcript_events_search_fold_pending;
        DROP INDEX search_index.transcript_events_search_vector_gin;
        DROP TRIGGER invalidate_transcript_search_folded ON search_index.transcript_events;
        ALTER TABLE search_index.transcript_events DROP COLUMN content_search_folded, DROP COLUMN content_search_vector;
        DROP FUNCTION search_index.invalidate_transcript_search_folded_v1();
        DROP FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[])`);
      await migrate(db);
      await bootstrap.ensureSchema();
      expect(await recorded(db)).toBe(true);
    });
    for (const first of ["migrate", "bootstrap"] as const) await disposable(async (db) => {
      const bootstrap = createPostgresSearchIndex({ client: db });
      if (first === "migrate") { await migrate(db); await bootstrap.ensureSchema(); }
      else { await bootstrap.ensureSchema(); await migrate(db); }
      expect(await recorded(db)).toBe(true);
      expect((await db.query("SELECT count(*)::int n FROM pg_index WHERE indexrelid=to_regclass('search_index.transcript_events_search_vector_gin')")).rows[0].n).toBe(1);
    });
  });

  test("concurrent migrate waits for the bootstrap transaction before preflight", () => disposable(async (db) => {
    await migrate(db, true);
    const name = (await db.query("SELECT current_database() AS name")).rows[0].name as string;
    const target = new URL(url); target.pathname = `/${name}`;
    const second = new pg.Client({ connectionString: target.toString() });
    await second.connect();
    try {
      await db.query("BEGIN");
      await bootstrapLock(db);
      await createPostgresSearchIndex({ client: db }).ensureSchema();
      let settled = false;
      const running = migrate(second).finally(() => { settled = true; });
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(settled).toBe(false);
      await db.query("COMMIT");
      await running;
      expect(await recorded(db)).toBe(true);
    } finally {
      await db.query("ROLLBACK").catch(() => {});
      await second.end();
    }
  }));

  test("bootstrap sets its timeout before waiting when the migrator holds the lock", () => disposable(async (db) => {
    await migrate(db, true);
    const name = (await db.query("SELECT current_database() AS name")).rows[0].name as string;
    const target = new URL(url); target.pathname = `/${name}`;
    const second = new pg.Client({ connectionString: target.toString() });
    await second.connect();
    try {
      await db.query("SELECT pg_advisory_lock(961996, 1)");
      await second.query("BEGIN");
      const statements: string[] = [];
      const owner = { query: async <R>(sql: string, params?: unknown[]) => {
        statements.push(sql);
        const result = await second.query(sql, params);
        return { rows: result.rows as R[] };
      } };
      let settled = false;
      const waiting = bootstrapLock(owner).finally(() => { settled = true; });
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(statements.slice(0, 2)).toEqual([
        "SET LOCAL lock_timeout = '30s'",
        "SELECT pg_advisory_xact_lock(961996, 1)",
      ]);
      expect(settled).toBe(false);
      await db.query("SELECT pg_advisory_unlock(961996, 1)");
      await waiting;
      expect((await second.query("SHOW lock_timeout")).rows[0].lock_timeout).toBe("30s");
    } finally {
      await db.query("SELECT pg_advisory_unlock(961996, 1)").catch(() => {});
      await second.query("ROLLBACK").catch(() => {});
      await second.end();
    }
  }));
}
