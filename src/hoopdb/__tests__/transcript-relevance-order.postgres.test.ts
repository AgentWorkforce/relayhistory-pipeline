import { readFileSync } from "node:fs";
import { expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { createPostgresSearchIndex } from "../../../packages/pipeline/src/search-index/postgres.ts";
import { logLine } from "../../shared/log.ts";
import { bootstrapLock } from "../../session-pipeline/consumer-bootstrap.ts";
import { CHECK_FILE, deriveExpected, disposable as disposableOn, fullBootstrap, migrateBeforeRelevance } from "../../../scripts/transcript-relevance-catalog.ts";
import { TRANSCRIPT_RELEVANCE_CHECK_FILE } from "../transcript-relevance-catalog.ts";
import { TRANSCRIPT_RELEVANCE_EXPECTED } from "../transcript-relevance-expected.ts";
import { migrateExitLogFields, plan, runMigrations, type MigrationProfile } from "../migrate.ts";

setDefaultTimeout(120_000);
const url = process.env.SEARCH_CONFORMANCE_PG_URL;
const profile: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };
const RELEVANCE = "upstream:20261204201052_transcript_search_relevance.sql";
const LAST_OLD = "upstream:20261105062220_coordination_advisories_incarnation.sql";

const disposable = <T>(work: (db: pg.Client) => Promise<T>) => disposableOn(url!, work);
const recorded = async (db: pg.Client) => Number((await db.query(
  "SELECT count(*)::int n FROM sessions.__96bulls_migrations WHERE name=$1", [RELEVANCE],
)).rows[0].n) === 1;
const migrate = async (db: pg.Client, prefix = false) => {
  const steps = prefix ? (await plan(profile)).filter((s) =>
    !s.name.startsWith("upstream:") && !s.name.startsWith("96bulls:") ||
    s.name.startsWith("upstream:") && s.name <= LAST_OLD) : undefined;
  return await runMigrations(db, { profile, ...(steps ? { steps } : {}) });
};

test("the operator's check file is the one the preflight's query renders", () => {
  expect(readFileSync(CHECK_FILE, "utf8")).toBe(TRANSCRIPT_RELEVANCE_CHECK_FILE);
});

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

  const TABLE = "search_index.transcript_events";
  const VECTOR = "search_index.transcript_search_vector_v1(text,text,text,text[],text[])";
  const INVALIDATE = "search_index.invalidate_transcript_search_folded_v1()";
  const VECTOR_NAME = "function transcript_search_vector_v1(body text, title text, tool text, files text[], labels text[])";
  const refusals: [string, string, string][] = [
    // Something else on the table.
    ["additional index on a column of this step", `CREATE INDEX extra_vector_gin ON ${TABLE} USING gin (content_search_vector)`, "unexpected index extra_vector_gin"],
    ["additional index on an older column", `CREATE INDEX extra_kind_idx ON ${TABLE} (kind)`, "unexpected index extra_kind_idx"],
    ["additional unique constraint", `ALTER TABLE ${TABLE} ADD CONSTRAINT extra_unique UNIQUE (org_id, event_id)`, "unexpected constraint extra_unique"],
    ["additional unique index", `CREATE UNIQUE INDEX extra_unique_idx ON ${TABLE} (org_id, event_id)`, "unexpected index extra_unique_idx"],
    ["additional CHECK", `ALTER TABLE ${TABLE} ADD CONSTRAINT extra_check CHECK (version > 0) NOT VALID`, "unexpected constraint extra_check"],
    ["additional foreign key", `CREATE TABLE public.parent (id text COLLATE "C" PRIMARY KEY); ALTER TABLE ${TABLE} ADD CONSTRAINT extra_fk FOREIGN KEY (org_id) REFERENCES public.parent`, "unexpected constraint extra_fk"],
    ["additional trigger", `CREATE TRIGGER extra_trigger BEFORE INSERT ON ${TABLE} FOR EACH ROW EXECUTE FUNCTION ${INVALIDATE}`, "unexpected trigger extra_trigger"],
    ["additional constraint trigger", `CREATE CONSTRAINT TRIGGER extra_constraint_trigger AFTER INSERT ON ${TABLE} FOR EACH ROW EXECUTE FUNCTION ${INVALIDATE}`, "unexpected trigger extra_constraint_trigger"],
    ["additional rewrite rule", `CREATE RULE extra_rule AS ON DELETE TO ${TABLE} DO INSTEAD NOTHING`, "unexpected rule extra_rule"],
    ["additional policy", `CREATE POLICY extra_policy ON ${TABLE} USING (true)`, "unexpected policy extra_policy"],
    ["additional column", `ALTER TABLE ${TABLE} ADD COLUMN extra_column text`, "unexpected column extra_column"],
    ["additional NOT NULL column", `ALTER TABLE ${TABLE} ADD COLUMN extra_required text NOT NULL`, "unexpected column extra_required"],
    ["unlogged table", `ALTER TABLE ${TABLE} SET UNLOGGED`, "changed table transcript_events"],
    ["table that inherits", `CREATE TABLE public.parent (org_id text COLLATE "C" NOT NULL); ALTER TABLE ${TABLE} INHERIT public.parent`, "changed table transcript_events"],
    ["overload of a function of this step", "CREATE FUNCTION search_index.transcript_search_vector_v1(text) RETURNS text LANGUAGE sql AS 'SELECT $1'", "unexpected function transcript_search_vector_v1(text)"],
    ["dropped earlier index", "DROP INDEX search_index.transcript_events_scope_idx", "missing index transcript_events_scope_idx"],
    ["changed earlier index", `DROP INDEX search_index.transcript_events_scope_idx; CREATE INDEX transcript_events_scope_idx ON ${TABLE} (org_id)`, "changed index transcript_events_scope_idx"],
    ["dropped primary key", `ALTER TABLE ${TABLE} DROP CONSTRAINT transcript_events_pkey`, "missing constraint transcript_events_pkey"],
    ["dropped policy", `DROP POLICY tenant_only ON ${TABLE}`, "missing policy tenant_only"],
    ["policy that admits everyone", `ALTER POLICY tenant_only ON ${TABLE} USING (true)`, "changed policy tenant_only"],
    ["policy for one role", `ALTER POLICY tenant_only ON ${TABLE} TO search_consumer_runtime`, "changed policy tenant_only"],
    ["row security off", `ALTER TABLE ${TABLE} DISABLE ROW LEVEL SECURITY`, "changed table transcript_events"],
    ["row security not forced", `ALTER TABLE ${TABLE} NO FORCE ROW LEVEL SECURITY`, "changed table transcript_events"],
    ["inheriting table", `CREATE TABLE public.child () INHERITS (${TABLE})`, "changed table transcript_events"],
    ["dropped column", `ALTER TABLE ${TABLE} DROP COLUMN actor_role`, "missing column actor_role"],
    ["column without NOT NULL", `ALTER TABLE ${TABLE} ALTER COLUMN version DROP NOT NULL`, "changed column version"],
    ["column with another type", `ALTER TABLE ${TABLE} ALTER COLUMN content_bytes TYPE bigint`, "changed column content_bytes"],
    ["column without its default", `ALTER TABLE ${TABLE} ALTER COLUMN indexed_at DROP DEFAULT`, "changed column indexed_at"],
    ["name that is not a plain identifier", `CREATE INDEX "Extra /secret" ON ${TABLE} (kind)`, "unexpected index with an unprintable name"],
    // This step's own objects.
    ["grant option for the consumer", `GRANT EXECUTE ON FUNCTION ${VECTOR} TO search_consumer_runtime WITH GRANT OPTION`, `changed ${VECTOR_NAME}`],
    ["grant to PUBLIC", `GRANT EXECUTE ON FUNCTION ${VECTOR} TO PUBLIC`, `changed ${VECTOR_NAME}`],
    ["trigger function granted to the consumer", `GRANT EXECUTE ON FUNCTION ${INVALIDATE} TO search_consumer_runtime`, "changed function invalidate_transcript_search_folded_v1()"],
    ["another function owner", `ALTER FUNCTION ${INVALIDATE} OWNER TO search_consumer_runtime`, "changed function invalidate_transcript_search_folded_v1()"],
    ["another table owner", `ALTER TABLE ${TABLE} OWNER TO search_consumer_runtime`, "changed table owner transcript_events"],
    ["another schema owner", "ALTER SCHEMA search_index OWNER TO search_consumer_runtime", "changed schema owner search_index"],
    ["vector column on a same-named function in public", `CREATE FUNCTION public.transcript_search_vector_v1(body text, title text, tool text, files text[], labels text[])
        RETURNS tsvector LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path=pg_catalog AS $x$ SELECT ''::tsvector $x$;
      ALTER TABLE ${TABLE} DROP COLUMN content_search_vector;
      ALTER TABLE ${TABLE} ADD COLUMN content_search_vector tsvector GENERATED ALWAYS AS (public.transcript_search_vector_v1(content, task_title, tool_name, files_touched, tags)) STORED;
      CREATE INDEX transcript_events_search_vector_gin ON ${TABLE} USING gin (content_search_vector)`, "changed column content_search_vector"],
    ["trigger on a same-named function in public", `CREATE FUNCTION public.invalidate_transcript_search_folded_v1() RETURNS trigger LANGUAGE plpgsql AS $x$ BEGIN RETURN NEW; END $x$;
      DROP TRIGGER invalidate_transcript_search_folded ON ${TABLE};
      CREATE TRIGGER invalidate_transcript_search_folded BEFORE UPDATE OF content ON ${TABLE} FOR EACH ROW
        WHEN (OLD.content_search_folded IS NOT NULL AND OLD.content_search_folded IS NOT DISTINCT FROM NEW.content_search_folded AND
              left(OLD.content, 65536) IS DISTINCT FROM left(NEW.content, 65536) AND current_setting('bulls96_write.search_folded', true) IS DISTINCT FROM 'on')
        EXECUTE FUNCTION public.invalidate_transcript_search_folded_v1()`, "changed trigger invalidate_transcript_search_folded"],
    ["security definer", `ALTER FUNCTION ${VECTOR} SECURITY DEFINER`, `changed ${VECTOR_NAME}`],
    ["changed volatility", `ALTER FUNCTION ${INVALIDATE} STABLE`, "changed function invalidate_transcript_search_folded_v1()"],
    ["changed search_path", `ALTER FUNCTION ${VECTOR} SET search_path=public`, `changed ${VECTOR_NAME}`],
    ["changed body", `CREATE OR REPLACE FUNCTION ${INVALIDATE} RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $x$ BEGIN RETURN NEW; END $x$`, "changed function invalidate_transcript_search_folded_v1()"],
    ["the migration's own marker", `COMMENT ON FUNCTION ${VECTOR} IS 'Transcript relevance migration 20261204201052'`, `changed ${VECTOR_NAME}`],
    ["disabled trigger", `ALTER TABLE ${TABLE} DISABLE TRIGGER invalidate_transcript_search_folded`, "changed trigger invalidate_transcript_search_folded"],
    ["missing trigger", `DROP TRIGGER invalidate_transcript_search_folded ON ${TABLE}`, "missing trigger invalidate_transcript_search_folded"],
    ["missing folded index", "DROP INDEX search_index.transcript_events_search_folded_trgm", "missing index transcript_events_search_folded_trgm"],
    ["missing pending index", "DROP INDEX search_index.transcript_events_search_fold_pending", "missing index transcript_events_search_fold_pending"],
    ["missing vector index", "DROP INDEX search_index.transcript_events_search_vector_gin", "missing index transcript_events_search_vector_gin"],
    ["invalid vector index", "UPDATE pg_index SET indisvalid=false WHERE indexrelid='search_index.transcript_events_search_vector_gin'::regclass", "changed index transcript_events_search_vector_gin"],
    ["index option", "ALTER INDEX search_index.transcript_events_search_vector_gin SET (fastupdate=off)", "changed index transcript_events_search_vector_gin"],
    ["missing folded column", `ALTER TABLE ${TABLE} DROP COLUMN content_search_folded CASCADE`, "missing column content_search_folded"],
    ["vector column no longer generated", `ALTER TABLE ${TABLE} ALTER COLUMN content_search_vector DROP EXPRESSION`, "changed column content_search_vector"],
    ["default on the folded column", `ALTER TABLE ${TABLE} ALTER COLUMN content_search_folded SET DEFAULT 'x'`, "changed column content_search_folded"],
    ["only one column of this step", `DROP INDEX search_index.transcript_events_search_vector_gin, search_index.transcript_events_search_folded_trgm, search_index.transcript_events_search_fold_pending;
      DROP TRIGGER invalidate_transcript_search_folded ON ${TABLE}; ALTER TABLE ${TABLE} DROP COLUMN content_search_vector;
      DROP FUNCTION ${VECTOR}; DROP FUNCTION ${INVALIDATE}`, "missing column content_search_vector"],
  ];
  for (const [what, change, named] of refusals) test(`refuses and names it: ${what}`, () => disposable(async (db) => {
    await migrateBeforeRelevance(db);
    await createPostgresSearchIndex({ client: db }).ensureSchema();
    await db.query(change);
    const path = (await db.query("SHOW search_path")).rows[0].search_path;
    const error = await migrate(db).then(() => null, (e: unknown) => e as { code?: string; message: string });
    expect(error?.code).toBe("unledgered_schema");
    expect(error!.message).toContain(`${named} on ${TABLE} (${RELEVANCE})`);
    expect(error!.message).not.toContain("secret");
    expect(migrateExitLogFields(error).migration_refusal_detail).toContain(named);
    expect(JSON.parse(logLine("error", "hoopdb migrate exited", migrateExitLogFields(error))).migration_refusal_detail).toContain(named);
    expect((await db.query("SHOW search_path")).rows[0].search_path).toBe(path);
    expect(await recorded(db)).toBe(false);
  }));

  test("columns dropped and added again, as after a rollback and a new bootstrap, are adopted", () => disposable(async (db) => {
    await migrateBeforeRelevance(db);
    await fullBootstrap(db);
    await db.query(`ALTER TABLE ${TABLE} DROP COLUMN content_search_folded CASCADE, DROP COLUMN content_search_vector CASCADE`);
    await fullBootstrap(db);
    await migrate(db);
    expect(await recorded(db)).toBe(true);
  }));

  test("the generated expected rows are what the real migrations and the complete bootstrap leave on this server", async () => {
    expect(TRANSCRIPT_RELEVANCE_EXPECTED.length).toBeGreaterThan(40);
    expect(await deriveExpected(url)).toEqual([...TRANSCRIPT_RELEVANCE_EXPECTED]);
  });

  test("the operator's check file agrees with the preflight, read-only and without privileges", () => disposable(async (db) => {
    const check = async () => {
      await db.query("CREATE ROLE relevance_check_reader; SET ROLE relevance_check_reader");
      try {
        const results = await db.query(readFileSync(CHECK_FILE, "utf8")) as unknown as { command: string; rows: { verdict: string; what: string | null; name: string | null }[] }[];
        return results.find((r) => r.command === "SELECT")!.rows;
      } finally { await db.query("RESET ROLE; DROP ROLE relevance_check_reader"); }
    };
    await migrateBeforeRelevance(db);
    expect((await check())[0]).toMatchObject({ verdict: "absent" });
    await fullBootstrap(db);
    expect(await check()).toMatchObject([{ verdict: "exact", what: null }]);
    await db.query(`CREATE INDEX extra_kind_idx ON ${TABLE} (kind)`);
    expect(await check()).toMatchObject([{ verdict: "different", what: "unexpected", name: "extra_kind_idx" }]);
    await db.query("DROP INDEX search_index.extra_kind_idx");
    await migrate(db);
    expect(await recorded(db)).toBe(true);
  }));

  test("the complete bootstrap is adopted, also with a grant to another reader, storage settings and a constraint's internal triggers", () => disposable(async (db) => {
    await migrateBeforeRelevance(db);
    await fullBootstrap(db);
    await db.query(`GRANT SELECT ON ${TABLE} TO pg_monitor; ALTER TABLE ${TABLE} SET (autovacuum_vacuum_scale_factor=0.01)`);
    await db.query(`CREATE TABLE public.refers (org_id text COLLATE "C", workspace_id text COLLATE "C", ts_ms bigint, session_id text COLLATE "C",
      source text COLLATE "C", machine_id text COLLATE "C", kind text COLLATE "C", event_id text COLLATE "C",
      FOREIGN KEY (org_id, workspace_id, ts_ms, session_id, source, machine_id, kind, event_id) REFERENCES ${TABLE})`);
    expect((await db.query(`SELECT count(*)::int n FROM pg_trigger WHERE tgrelid='${TABLE}'::regclass AND tgisinternal`)).rows[0].n).toBeGreaterThan(0);
    await migrate(db);
    expect(await recorded(db)).toBe(true);
  }));

  test("an additional index on a table without any object of this step does not stop the ordinary migration", () => disposable(async (db) => {
    await migrate(db, true);
    await createPostgresSearchIndex({ client: db }).ensureSchema();
    await db.query(`DROP INDEX search_index.transcript_events_search_folded_trgm, search_index.transcript_events_search_fold_pending, search_index.transcript_events_search_vector_gin;
      DROP TRIGGER invalidate_transcript_search_folded ON ${TABLE};
      ALTER TABLE ${TABLE} DROP COLUMN content_search_folded, DROP COLUMN content_search_vector;
      DROP FUNCTION search_index.invalidate_transcript_search_folded_v1();
      DROP FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[]);
      CREATE INDEX extra_kind_idx ON ${TABLE} (kind)`);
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
