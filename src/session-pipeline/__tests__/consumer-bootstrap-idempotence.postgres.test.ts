/**
 * Native-Postgres proof that the owner bootstrap
 * (SERVICE=session-pipeline-consumer-bootstrap) is idempotent by catalog:
 * it checks the live catalog before each step and issues DDL or a
 * GRANT/REVOKE only for what is missing or has drifted.
 *
 *   SESSION_PIPELINE_TEST_PG_URL           the CREATEROLE schema owner (as in
 *                                          session-consumer-writer.postgres.test.ts)
 *   SESSION_PIPELINE_TEST_OPERATOR_PG_URL  a superuser on the same disposable
 *                                          database: installs the credential
 *                                          probe and an audit event trigger
 *
 * Disposable fixtures only (trust-auth CI service containers or local
 * throwaway containers). Every bootstrap run goes through ownerBootstrap, the
 * exact transaction serve() runs: owner check, advisory lock, ledger check,
 * adapter/projection/service schema, role SQL, verify.
 *
 * Evidence used throughout:
 *   - an event trigger (ddl_command_end) records every DDL, GRANT and REVOKE
 *     the bootstrap issues, by command tag and object, into sbi_audit.ddl;
 *   - the bootstrap's own step log (present/created/repaired per object, and
 *     the role SQL's unchanged/converged NOTICE counts);
 *   - a concurrent "live writer" transaction holding ROW EXCLUSIVE on every
 *     table the writer touches: any CREATE INDEX, CREATE TRIGGER, ALTER TABLE
 *     or policy DDL would block on it.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { composeSearchService } from "../../shared/search-composition.ts";
import { writerTransactionSql } from "../transaction-sql.ts";
import { writerComposition, type WriterProjectionState } from "../consumer-service.ts";
import { CONSUMER_BACKEND_ID_VAR } from "../consumer-config.ts";
import { expectedSchema } from "../../hoopdb/migrate.ts";
import { isPrerequisiteStep } from "../../shared/db.ts";
import { bootstrapStepLog, ownerBootstrap, type LedgerTarget } from "../consumer-bootstrap.ts";
import { ensureProvisioned } from "./consumer-pg-fixture.ts";

const ownerUrl = process.env.SESSION_PIPELINE_TEST_PG_URL;
const operatorUrl = process.env.SESSION_PIPELINE_TEST_OPERATOR_PG_URL;
const BACKEND = "sbi-idempotence";
const ROLE_SQL = readFileSync(fileURLToPath(new URL("../../../supabase/bootstrap/session_consumer_role.sql", import.meta.url)), "utf8");
const VERIFY_SQL = readFileSync(fileURLToPath(new URL("../../../supabase/bootstrap/session_consumer_role_verify.sql", import.meta.url)), "utf8");

/** Every table the writer holds a lock on while it ticks (DML takes ROW EXCLUSIVE). */
const LIVE_TABLES = [
  "search_index.transcript_events", "search_index.projection_state",
  "sessions.search_consumer_pending", "sessions.search_consumer_progress",
  "sessions.session_index", "sessions.session_index_ext", "sessions.session_directory",
  "sessions.session_directory_users", "sessions.session_directory_machines", "sessions.session_directory_agents",
  "sessions.session_directory_relationships", "sessions.session_briefs", "sessions.session_directory_event_pending",
  "sessions.session_directory_event_times", "sessions.session_directory_resurrection_fences",
  "sessions.pipeline_jobs", "sessions.repos", "sessions.repo_names",
];

interface RunResult {
  counts: { present: number; created: number; repaired: number };
  lines: { message: string; fields: Record<string, unknown> }[];
  ddl: { tag: string; object: string | null }[];
}

describe.skipIf(!ownerUrl || !operatorUrl)("owner bootstrap is idempotent by catalog (real Postgres)", () => {
  let owner: pg.Pool;
  let operator: pg.Pool;
  let ledger: LedgerTarget & { generation: string };

  /** One ownerBootstrap on a fresh connection, exactly like serve(), with its evidence. */
  async function bootstrap(opts: { statementTimeoutMs?: number; expected?: LedgerTarget & { generation: string } } = {}): Promise<RunResult> {
    const before = Number((await operator.query<{ n: string }>("SELECT coalesce(max(id), 0) AS n FROM sbi_audit.ddl")).rows[0]!.n);
    const client = await owner.connect();
    const lines: RunResult["lines"] = [];
    const steps = bootstrapStepLog((message, fields) => lines.push({ message, fields }));
    const onNotice = (notice: { message?: string }) => steps.roleNotice(notice.message);
    client.on("notice", onNotice);
    try {
      // Session-level backstop so a blocked statement fails fast instead of waiting out the
      // bootstrap's own 30s lock_timeout.
      if (opts.statementTimeoutMs) await client.query(`SET statement_timeout = ${opts.statementTimeoutMs}`);
      const db = {
        query: async <R>(text: string, params?: unknown[]): Promise<{ rows: R[] }> => {
          const r = await client.query(text, params as unknown[]);
          return { rows: r.rows as R[] };
        },
      };
      const binding = composeSearchService(
        writerComposition(BACKEND, 0),
        { env: { SEARCH_INDEX_BACKEND: "postgres", [CONSUMER_BACKEND_ID_VAR]: BACKEND }, sql: writerTransactionSql(db).sql, secrets: {} },
        "writer",
      );
      await ownerBootstrap({
        owner: db,
        index: binding.index,
        state: binding.state as WriterProjectionState,
        expected: opts.expected ?? ledger,
        roleSql: ROLE_SQL,
        verifySql: VERIFY_SQL,
        steps,
      });
    } finally {
      client.off("notice", onNotice);
      await client.query("RESET statement_timeout").catch(() => {});
      client.release();
    }
    const ddl = (await operator.query<{ tag: string; object: string | null }>(
      "SELECT tag, object FROM sbi_audit.ddl WHERE id > $1 ORDER BY id", [before],
    )).rows;
    return { counts: steps.counts(), lines, ddl };
  }

  /** The role SQL's own NOTICE summary for a section, from the step log. */
  const roleSection = (run: RunResult, section: "grants" | "policies") =>
    run.lines.find((l) => l.fields.stage === `role ${section}`)?.fields as { skipped: number; count: number } | undefined;

  /** A catalog snapshot of everything the bootstrap manages (ACLs, policies, definitions). */
  async function snapshot(): Promise<string> {
    const { rows } = await operator.query(`
      SELECT 'rel ' || c.oid::regclass::text || ' ' || coalesce(c.relacl::text, '') || ' ' || c.relrowsecurity || c.relforcerowsecurity AS line
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname IN ('sessions', 'search_index') AND c.relkind IN ('r', 'p', 'i')
      UNION ALL
      SELECT 'att ' || a.attrelid::regclass::text || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' ' || coalesce(a.attacl::text, '')
        FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname IN ('sessions', 'search_index') AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
      UNION ALL
      SELECT 'pol ' || p.polrelid::regclass::text || ' ' || p.polname || ' ' || p.polcmd::text || ' ' || p.polroles::text || ' '
             || coalesce(pg_get_expr(p.polqual, p.polrelid), '') || ' ' || coalesce(pg_get_expr(p.polwithcheck, p.polrelid), '')
        FROM pg_policy p
      UNION ALL
      SELECT 'fn ' || p.oid::regprocedure::text || ' ' || coalesce(p.proacl::text, '') || ' ' || md5(p.prosrc)
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname IN ('sessions', 'search_index')
      UNION ALL
      SELECT 'idx ' || pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname IN ('sessions', 'search_index')
      UNION ALL
      SELECT 'trg ' || pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'search_index' AND NOT t.tgisinternal
      UNION ALL
      SELECT 'nsp ' || nspname || ' ' || coalesce(nspacl::text, '') FROM pg_namespace WHERE nspname IN ('sessions', 'search_index')
      ORDER BY 1`);
    return rows.map((r: { line: string }) => r.line).join("\n");
  }

  /**
   * The xmin of every catalog row the bootstrap manages (tables, indexes,
   * functions, schemas, policies, triggers, attributes). A GRANT or REVOKE
   * rewrites its object's row even when the ACL ends up the same, so an
   * unchanged set proves no such statement (and no DDL) touched them.
   */
  async function catalogRowVersions(): Promise<string> {
    const { rows } = await operator.query(`
      SELECT 'c ' || c.oid::regclass::text || ' ' || c.xmin::text AS v FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname IN ('sessions', 'search_index')
      UNION ALL SELECT 'p ' || p.oid::regprocedure::text || ' ' || p.xmin::text FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
       WHERE n.nspname IN ('sessions', 'search_index')
      UNION ALL SELECT 'n ' || nspname || ' ' || xmin::text FROM pg_namespace WHERE nspname IN ('sessions', 'search_index')
      UNION ALL SELECT 'pol ' || polrelid::regclass::text || ' ' || polname || ' ' || xmin::text FROM pg_policy
      UNION ALL SELECT 't ' || tgname || ' ' || xmin::text FROM pg_trigger WHERE NOT tgisinternal
      UNION ALL SELECT 'a ' || a.attrelid::regclass::text || '.' || a.attname || ' ' || a.xmin::text
        FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname IN ('sessions', 'search_index') AND a.attnum > 0
      ORDER BY 1`);
    return rows.map((r: { v: string }) => r.v).join("\n");
  }

  beforeAll(async () => {
    owner = new pg.Pool({ connectionString: ownerUrl });
    operator = new pg.Pool({ connectionString: operatorUrl });
    await ensureProvisioned(owner);
    // Start clean, the way the writer proof's rollback test does: no search
    // tables, no service tables, no writer policies or grants, and no writer
    // role, so the first run creates the role itself (CREATEROLE owner). This
    // also covers PostgreSQL 15, where a CREATEROLE creator gets no automatic
    // admin edge and so cannot promote the migrate-provisioned bare role
    // through the credential probe. Run after session-consumer-writer (whose
    // operator ceremony needs the bare role): see .github/workflows/pg-proof.yml.
    await owner.query("DROP SCHEMA IF EXISTS search_index CASCADE");
    await owner.query("DROP TABLE IF EXISTS sessions.search_consumer_pending, sessions.search_consumer_progress");
    const role = await owner.query(`SELECT count(*)::int AS n FROM pg_roles WHERE rolname = 'search_consumer_runtime'`);
    if (role.rows[0].n === 1) {
      for (const table of LIVE_TABLES.filter((t) => t.startsWith("sessions.") && !t.includes("search_consumer")))
        await owner.query(`DROP POLICY IF EXISTS search_consumer_trusted ON ${table}`);
      await owner.query("REVOKE ALL ON SCHEMA sessions FROM search_consumer_runtime");
      await owner.query("REVOKE ALL ON ALL TABLES IN SCHEMA sessions FROM search_consumer_runtime");
      await owner.query("REVOKE ALL ON ALL FUNCTIONS IN SCHEMA sessions FROM search_consumer_runtime");
      await owner.query("DROP ROLE search_consumer_runtime");
    }
    // A real migrator records every planned step in the ledger with its file
    // digest; this fixture applied the same files without one, so it records
    // them exactly as migrate would (names and digests from expectedSchema()).
    const expected = await expectedSchema();
    ledger = { names: expected.names, shas: expected.shas, generation: expected.generation };
    for (const name of expected.names.filter((n) => !isPrerequisiteStep(n)))
      await owner.query("INSERT INTO sessions.__96bulls_migrations(name, sha256) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING", [name, expected.shas![name]]);
    // Audit every DDL/GRANT/REVOKE in this database (superuser-owned, disposable).
    await operator.query(`DROP EVENT TRIGGER IF EXISTS sbi_audit_ddl; DROP SCHEMA IF EXISTS sbi_audit CASCADE;
      CREATE SCHEMA sbi_audit;
      CREATE TABLE sbi_audit.ddl(id bigserial PRIMARY KEY, tag text NOT NULL, object text);
      CREATE FUNCTION sbi_audit.capture() RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $f$
      BEGIN
        INSERT INTO sbi_audit.ddl(tag, object)
          SELECT tg_tag, (SELECT string_agg(coalesce(d.object_identity, d.object_type), ', ') FROM pg_event_trigger_ddl_commands() d);
      END $f$;
      CREATE EVENT TRIGGER sbi_audit_ddl ON ddl_command_end EXECUTE FUNCTION sbi_audit.capture();`);
  }, 300_000);

  afterAll(async () => {
    await operator?.query("DROP EVENT TRIGGER IF EXISTS sbi_audit_ddl; DROP SCHEMA IF EXISTS sbi_audit CASCADE").catch(() => {});
    await operator?.end();
    await owner?.end();
  });

  test("a clean bootstrap creates everything; the second run issues no DDL, GRANT or REVOKE and changes nothing", async () => {
    const first = await bootstrap();
    expect(first.counts.created).toBeGreaterThan(20);
    expect(first.ddl.length).toBeGreaterThan(20);
    expect(roleSection(first, "grants")!.count).toBeGreaterThan(0);
    const before = await snapshot();
    const versions = await catalogRowVersions();
    const second = await bootstrap();
    expect(second.ddl).toEqual([]);
    expect(await catalogRowVersions()).toBe(versions);
    expect(second.counts).toMatchObject({ created: 0, repaired: 0 });
    expect(second.counts.present).toBeGreaterThan(80);
    expect(roleSection(second, "grants")).toMatchObject({ count: 0 });
    expect(roleSection(second, "policies")).toMatchObject({ count: 0 });
    // One sanitized line per skipped step, role grants and policies included,
    // each counted exactly once (the role section totals agree, uncounted).
    const perStep = second.lines.filter((l) => l.message === "pipeline consumer bootstrap step");
    expect(perStep.length).toBe(second.counts.present);
    expect(perStep.every((l) => l.fields.outcome === "present")).toBe(true);
    const roleLines = perStep.filter((l) => String(l.fields.stage).startsWith("role "));
    expect(roleLines.length).toBe(roleSection(second, "grants")!.skipped + roleSection(second, "policies")!.skipped);
    expect(roleLines.map((l) => l.fields.stage)).toEqual(expect.arrayContaining(["role grant sessions.repos", "role policy sessions.repo_names"]));
    expect(await snapshot()).toBe(before);
    // Log lines carry object names and counts only.
    for (const line of second.lines) {
      expect(Object.keys(line.fields).every((k) => ["stage", "outcome", "skipped", "count", "inserted"].includes(k))).toBe(true);
      expect(JSON.stringify(line)).not.toMatch(/postgres(ql)?:\/\/|password/i);
    }
  }, 300_000);

  test("a converged rerun completes while live writers hold their table locks; the old unconditional DDL would block", async () => {
    await bootstrap();
    const live = await operator.connect();
    try {
      await live.query("BEGIN");
      await live.query(`LOCK TABLE ${LIVE_TABLES.join(", ")} IN ROW EXCLUSIVE MODE`);
      const rerun = await bootstrap({ statementTimeoutMs: 10_000 });
      expect(rerun.ddl).toEqual([]);
      expect(rerun.counts).toMatchObject({ created: 0, repaired: 0 });
      // Negative control: the statements the bootstrap used to issue on every
      // run really do wait on the live writer (lock_timeout, 55P03).
      const probe = await owner.connect();
      try {
        for (const statement of [
          "ALTER TABLE search_index.projection_state FORCE ROW LEVEL SECURITY",
          "ALTER TABLE search_index.transcript_events ADD COLUMN IF NOT EXISTS content_search_folded text COLLATE \"C\"",
          "CREATE INDEX IF NOT EXISTS search_consumer_pending_due_idx ON sessions.search_consumer_pending(backend_id,next_at)",
          // Recreating an unchanged writer policy (the old DROP + CREATE).
          "DROP POLICY IF EXISTS search_consumer_trusted ON sessions.repos",
          `CREATE OR REPLACE TRIGGER invalidate_transcript_search_folded BEFORE UPDATE OF content
             ON search_index.transcript_events FOR EACH ROW EXECUTE FUNCTION search_index.invalidate_transcript_search_folded_v1()`,
        ]) {
          await probe.query("BEGIN");
          await probe.query("SET LOCAL lock_timeout = '500ms'");
          await expect(probe.query(statement)).rejects.toMatchObject({ code: "55P03" });
          await probe.query("ROLLBACK");
        }
      } finally {
        probe.release();
      }
    } finally {
      await live.query("ROLLBACK");
      live.release();
    }
  }, 300_000);

  test("one missing grant is repaired alone: only that object's REVOKE/GRANT runs", async () => {
    await bootstrap();
    await owner.query("REVOKE INSERT ON sessions.repos FROM search_consumer_runtime");
    const run = await bootstrap();
    expect(run.ddl.map((d) => d.tag)).toEqual(["REVOKE", "GRANT"]);
    expect(roleSection(run, "grants")!.count).toBe(1);
    expect(roleSection(run, "grants")!.skipped).toBeGreaterThan(30);
    expect(run.lines.some((l) => l.fields.stage === "role grant sessions.repos" && l.fields.outcome === "repaired")).toBe(true);
    const held = await owner.query(`SELECT has_table_privilege('search_consumer_runtime', 'sessions.repos', 'INSERT') AS ok`);
    expect(held.rows[0]).toMatchObject({ ok: true });
    // An extra privilege on a managed object converges the same way.
    await owner.query("GRANT DELETE ON sessions.repo_names TO search_consumer_runtime");
    const extra = await bootstrap();
    expect(extra.ddl.map((d) => d.tag)).toEqual(["REVOKE", "GRANT"]);
    const gone = await owner.query(`SELECT has_table_privilege('search_consumer_runtime', 'sessions.repo_names', 'DELETE') AS ok`);
    expect(gone.rows[0]).toMatchObject({ ok: false });
    expect((await bootstrap()).ddl).toEqual([]);
  }, 300_000);

  test("preexisting partial state is repaired: only the missing objects are touched", async () => {
    await bootstrap();
    const readerPresent = (await owner.query(`SELECT count(*)::int AS n FROM pg_roles WHERE rolname = 'bulls96_read_api'`)).rows[0].n === 1;
    await owner.query("DROP INDEX search_index.transcript_events_scope_idx");
    await owner.query("DROP POLICY search_consumer_trusted ON sessions.repo_names");
    await owner.query("ALTER TABLE search_index.projection_state NO FORCE ROW LEVEL SECURITY");
    await owner.query("ALTER TABLE sessions.search_consumer_progress DROP COLUMN reconcile_key_prefix");
    await owner.query("DROP INDEX sessions.search_consumer_pending_due_idx");
    if (readerPresent) await owner.query("REVOKE SELECT ON search_index.transcript_events FROM bulls96_read_api");
    const run = await bootstrap();
    const touched = run.ddl.map((d) => `${d.tag} ${d.object ?? ""}`.trim());
    expect(touched).toEqual([
      "CREATE INDEX search_index.transcript_events_scope_idx",
      "ALTER TABLE search_index.projection_state",
      ...(readerPresent ? ["GRANT TABLE"] : []),
      "CREATE INDEX sessions.search_consumer_pending_due_idx",
      "ALTER TABLE sessions.search_consumer_progress",
      "DROP POLICY",
      "CREATE POLICY search_consumer_trusted on sessions.repo_names",
    ]);
    const repaired = run.lines.filter((l) => l.fields.outcome !== "present" && l.fields.outcome !== undefined).map((l) => l.fields.stage);
    expect(repaired).toEqual(expect.arrayContaining([
      "index search_index.transcript_events_scope_idx",
      "forced row security search_index.projection_state",
      "index sessions.search_consumer_pending_due_idx",
      "column sessions.search_consumer_progress.reconcile_key_prefix",
      "role policy sessions.repo_names",
    ]));
    expect((await bootstrap()).ddl).toEqual([]);
  }, 300_000);

  test("an unexpected verification error surfaces and rolls back the repairs made before it", async () => {
    await bootstrap();
    await owner.query("DROP INDEX search_index.transcript_events_scope_idx");
    await owner.query("CREATE TABLE sessions.sbi_unlisted(x int)");
    await owner.query("GRANT SELECT ON sessions.sbi_unlisted TO search_consumer_runtime");
    try {
      await expect(bootstrap()).rejects.toMatchObject({ code: "55000", message: expect.stringContaining("unlisted grant sessions.sbi_unlisted SELECT") });
      const index = await owner.query(`SELECT to_regclass('search_index.transcript_events_scope_idx') AS r`);
      expect(index.rows[0]).toMatchObject({ r: null });
    } finally {
      await owner.query("DROP TABLE sessions.sbi_unlisted");
    }
    const repaired = await bootstrap();
    expect(repaired.ddl.map((d) => d.tag)).toEqual(["CREATE INDEX"]);
  }, 300_000);

  test("a newer schema is preserved: extra columns, indexes and ledger steps pass untouched", async () => {
    await bootstrap();
    await owner.query("ALTER TABLE search_index.transcript_events ADD COLUMN sbi_future text");
    await owner.query("CREATE INDEX transcript_events_sbi_future_idx ON search_index.transcript_events (sbi_future)");
    await owner.query("ALTER TABLE sessions.search_consumer_pending ADD COLUMN sbi_future integer");
    await owner.query("INSERT INTO sessions.__96bulls_migrations(name, sha256) VALUES ('upstream:29991231235959_sbi_future.sql', repeat('0', 64))");
    try {
      const run = await bootstrap();
      expect(run.ddl).toEqual([]);
      const kept = await owner.query(`SELECT to_regclass('search_index.transcript_events_sbi_future_idx') IS NOT NULL AS idx,
        EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'search_index.transcript_events'::regclass AND attname = 'sbi_future') AS col`);
      expect(kept.rows[0]).toMatchObject({ idx: true, col: true });
    } finally {
      await owner.query("DROP INDEX search_index.transcript_events_sbi_future_idx");
      await owner.query("ALTER TABLE search_index.transcript_events DROP COLUMN sbi_future");
      await owner.query("ALTER TABLE sessions.search_consumer_pending DROP COLUMN sbi_future");
      await owner.query("DELETE FROM sessions.__96bulls_migrations WHERE name = 'upstream:29991231235959_sbi_future.sql'");
    }
  }, 300_000);

  test("incompatible drift is refused, never replaced, and nothing is changed", async () => {
    await bootstrap();
    const refuses = async (detail: RegExp) => {
      const before = await snapshot();
      await expect(bootstrap()).rejects.toThrow(detail);
      return before;
    };
    // A function body another release (or a hand edit) changed.
    const fn = (await owner.query(`SELECT pg_get_functiondef('search_index.transcript_search_vector_v1(text,text,text,text[],text[])'::regprocedure) AS d`)).rows[0].d as string;
    await owner.query(fn.replace("'A')", "'D')"));
    try {
      const before = await refuses(/function_definition_mismatch/);
      expect(await snapshot()).toBe(before);
    } finally {
      await owner.query(fn);
    }
    // An index of the same name with another definition.
    await owner.query("DROP INDEX search_index.transcript_events_title_trgm");
    await owner.query("CREATE INDEX transcript_events_title_trgm ON search_index.transcript_events (task_title)");
    try {
      await refuses(/index_definition_mismatch/);
    } finally {
      await owner.query("DROP INDEX search_index.transcript_events_title_trgm");
    }
    // A service-table column with another type.
    await owner.query("ALTER TABLE sessions.search_consumer_progress ALTER COLUMN reconcile_window_minutes TYPE bigint");
    try {
      await refuses(/search_consumer_progress.reconcile_window_minutes exists with an incompatible shape/);
    } finally {
      await owner.query("ALTER TABLE sessions.search_consumer_progress ALTER COLUMN reconcile_window_minutes TYPE integer");
    }
    // A same-named function in another schema the comparison strips
    // (public): the trigger reads alike but executes another object.
    const trig = (await owner.query(`SELECT pg_get_triggerdef(oid) AS d FROM pg_trigger WHERE tgname = 'invalidate_transcript_search_folded'`)).rows[0].d as string;
    const inv = (await owner.query(`SELECT pg_get_functiondef('search_index.invalidate_transcript_search_folded_v1()'::regprocedure) AS d`)).rows[0].d as string;
    await owner.query(inv.replace("search_index.", "public."));
    await owner.query(trig.replace("CREATE TRIGGER", "CREATE OR REPLACE TRIGGER")
      .replace("search_index.invalidate_transcript_search_folded_v1()", "public.invalidate_transcript_search_folded_v1()"));
    try {
      await refuses(/trigger_definition_mismatch/);
    } finally {
      await owner.query(trig.replace("CREATE TRIGGER", "CREATE OR REPLACE TRIGGER"));
      await owner.query("DROP FUNCTION public.invalidate_transcript_search_folded_v1()");
    }
    // An object another role owns is refused, not adopted (the old ALTER /
    // CREATE OR REPLACE would have failed 42501 on it).
    const hoop = (await owner.query("SELECT current_user AS u")).rows[0].u as string;
    await operator.query("DO $r$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sbi_foreign') THEN CREATE ROLE sbi_foreign NOLOGIN; END IF; END $r$");
    await operator.query("ALTER TABLE search_index.transcript_events OWNER TO sbi_foreign");
    try {
      await refuses(/owner_mismatch/);
    } finally {
      await operator.query(`ALTER TABLE search_index.transcript_events OWNER TO ${pg.escapeIdentifier(hoop)}`);
    }
    await operator.query("ALTER FUNCTION search_index.invalidate_transcript_search_folded_v1() OWNER TO sbi_foreign");
    try {
      await refuses(/owner_mismatch/);
    } finally {
      await operator.query(`ALTER FUNCTION search_index.invalidate_transcript_search_folded_v1() OWNER TO ${pg.escapeIdentifier(hoop)}`);
    }
    await operator.query("ALTER TABLE search_index.projection_state OWNER TO sbi_foreign");
    try {
      await refuses(/projection_state shape or owner/);
    } finally {
      await operator.query(`ALTER TABLE search_index.projection_state OWNER TO ${pg.escapeIdentifier(hoop)}`);
    }
    await operator.query("DROP ROLE sbi_foreign");
    // The configured schema is behind this image: refused before any DDL.
    const step = ledger.names.filter((n) => !isPrerequisiteStep(n)).at(-1)!;
    const sha = (await owner.query("SELECT sha256 FROM sessions.__96bulls_migrations WHERE name = $1", [step])).rows[0].sha256;
    await owner.query("DELETE FROM sessions.__96bulls_migrations WHERE name = $1", [step]);
    try {
      await expect(bootstrap()).rejects.toMatchObject({ code: "55000", message: expect.stringContaining("behind this image (1 step(s) pending)") });
    } finally {
      await owner.query("INSERT INTO sessions.__96bulls_migrations(name, sha256) VALUES ($1, $2)", [step, sha]);
    }
    // Back to converged: the dropped title index is recreated and nothing else.
    const healed = await bootstrap();
    expect(healed.ddl.map((d) => `${d.tag} ${d.object}`)).toEqual(["CREATE INDEX search_index.transcript_events_title_trgm"]);
    expect((await bootstrap()).ddl).toEqual([]);
  }, 300_000);
});
