import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { describe, expect, it } from "vitest";
import { canonicalSql } from "../src/search-index/postgres-catalog.js";
import { createPostgresSearchIndex, type SqlClient } from "../src/search-index/index.js";
import type { SearchSchemaStep } from "../src/search-index/contracts.js";

describe("canonicalSql: only lexical noise is equal", () => {
  const same = (a: string, b: string, q: string[] = []) => expect(canonicalSql(a, q)).toBe(canonicalSql(b, q));
  const differ = (a: string, b: string, q: string[] = []) => expect(canonicalSql(a, q)).not.toBe(canonicalSql(b, q));

  it("ignores whitespace, comments and keyword case between tokens", () => {
    same("SELECT  a\n  FROM t -- note\n", "select a from t");
    same('"left"(old.content, 10)', "LEFT(OLD.content, 10)");
  });

  it("keeps string and dollar-quoted literal contents exactly", () => {
    differ("x IS DISTINCT FROM 'on'", "x IS DISTINCT FROM 'ON'");
    differ("tool || ' ' || files", "tool || '  ' || files");
    differ("regexp_replace(x, '[^[:alnum:]]+', ' ', 'g')", "regexp_replace(x, '[^[:alnum:]]+', ' ', 'G')");
    differ("$b$ a  b $b$", "$b$ a b $b$");
    same("'it''s'  ", "'it''s'");
    differ("'a' 'b'", "'a''b'");
  });

  it("keeps grouping, casts and operators", () => {
    differ("((a) AND (b OR c))", "((a AND b) OR c)");
    differ("(a > 1)", "(a >= 1)");
    differ("'on'::text", "'on'");
    same("((a IS NULL) AND (b > 1))", "( ( a IS NULL ) AND ( b > 1 ) )");
  });

  it("keeps case-sensitive quoted identifiers distinct from their folded form", () => {
    differ('"Foo"', "foo");
    same('"foo"', "foo");
  });

  it("strips only the given qualifiers, only before a name", () => {
    same("search_index.f(x) public.gin_trgm_ops", "f(x) gin_trgm_ops", ["search_index", "public"]);
    differ("other.f(x)", "f(x)", ["search_index"]);
    differ("'search_index.f'", "'f'", ["search_index"]);
  });
});

describe("postgres ensureSchema refuses literal-only drift (PGlite)", () => {
  async function installed() {
    const db = new PGlite({ extensions: { pg_trgm } });
    await db.exec("CREATE EXTENSION IF NOT EXISTS pg_trgm");
    const adapter = createPostgresSearchIndex({ client: db as unknown as SqlClient });
    await adapter.ensureSchema();
    return { db, adapter };
  }

  it("a converged rerun reports every step present", async () => {
    const { db, adapter } = await installed();
    try {
      const steps: SearchSchemaStep[] = [];
      await adapter.ensureSchema({ onSchemaStep: (s) => steps.push(s) });
      expect(steps.length).toBeGreaterThan(15);
      expect(steps.filter((s) => s.action !== "present")).toEqual([]);
    } finally {
      await db.close();
    }
  }, 60_000);

  it("a trigger whose WHEN literal changed ('on' -> 'ON') is refused", async () => {
    const { db, adapter } = await installed();
    try {
      const def = (await db.query<{ d: string }>(
        "SELECT pg_get_triggerdef(oid) AS d FROM pg_trigger WHERE tgname = 'invalidate_transcript_search_folded'",
      )).rows[0]!.d;
      expect(def).toContain("'on'::text");
      await db.exec(def.replace("CREATE TRIGGER", "CREATE OR REPLACE TRIGGER").replace("'on'::text", "'ON'::text"));
      await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing", detail: "trigger_definition_mismatch" });
    } finally {
      await db.close();
    }
  }, 60_000);

  it("a function body whose literal whitespace changed is refused", async () => {
    const { db, adapter } = await installed();
    try {
      const def = (await db.query<{ d: string }>(
        "SELECT pg_get_functiondef('search_index.transcript_search_vector_v1(text,text,text,text[],text[])'::regprocedure) AS d",
      )).rows[0]!.d;
      expect(def).toContain("tool || ' ' ||");
      await db.exec(def.replace("tool || ' ' ||", "tool || '  ' ||"));
      await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing", detail: "function_definition_mismatch" });
    } finally {
      await db.close();
    }
  }, 60_000);

  it("a partial index whose predicate grouping changed is refused", async () => {
    const { db, adapter } = await installed();
    try {
      await db.exec(`DROP INDEX search_index.transcript_events_search_fold_pending;
        CREATE INDEX transcript_events_search_fold_pending ON search_index.transcript_events
          (org_id, workspace_id, ts_ms, session_id, source, machine_id, kind, event_id)
          WHERE (content_search_folded IS NULL AND char_length(content) > 4096) OR false`);
      await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing", detail: "index_definition_mismatch" });
    } finally {
      await db.close();
    }
  }, 60_000);
});

describe("postgres ensureSchema checks identity, not just shape (PGlite)", () => {
  // Qualifiers the adapter strips when comparing shape (pg_trgm lives in public here).
  const Q = ["search_index", "public", "pg_catalog"];
  async function installed() {
    const db = new PGlite({ extensions: { pg_trgm } });
    await db.exec("CREATE EXTENSION IF NOT EXISTS pg_trgm");
    const adapter = createPostgresSearchIndex({ client: db as unknown as SqlClient });
    await adapter.ensureSchema();
    return { db, adapter };
  }
  const fnDef = async (db: PGlite, sig: string) =>
    (await db.query<{ d: string }>(`SELECT pg_get_functiondef('${sig}'::regprocedure) AS d`)).rows[0]!.d;
  const triggerDef = async (db: PGlite) =>
    (await db.query<{ d: string }>("SELECT pg_get_triggerdef(oid) AS d FROM pg_trigger WHERE tgname = 'invalidate_transcript_search_folded'")).rows[0]!.d;
  const generatedExpr = async (db: PGlite) =>
    (await db.query<{ e: string }>(`SELECT pg_get_expr(d.adbin, d.adrelid) AS e FROM pg_attrdef d JOIN pg_attribute a
       ON a.attrelid = d.adrelid AND a.attnum = d.adnum WHERE a.attname = 'content_search_vector'`)).rows[0]!.e;
  /** Rebuild the generated column (and its index) on `fn`. */
  const regenerate = async (db: PGlite, fn: string) => db.exec(`DROP INDEX search_index.transcript_events_search_vector_gin;
    ALTER TABLE search_index.transcript_events DROP COLUMN content_search_vector;
    ALTER TABLE search_index.transcript_events ADD COLUMN content_search_vector tsvector GENERATED ALWAYS AS
      (${fn}(content, task_title, tool_name, files_touched, tags)) STORED;
    CREATE INDEX transcript_events_search_vector_gin ON search_index.transcript_events USING gin (content_search_vector)`);

  it("a trigger executing a same-named function in another listed schema is refused", async () => {
    const { db, adapter } = await installed();
    try {
      const before = await triggerDef(db);
      await db.exec((await fnDef(db, "search_index.invalidate_transcript_search_folded_v1()")).replace("search_index.", "public."));
      await db.exec(before.replace("CREATE TRIGGER", "CREATE OR REPLACE TRIGGER")
        .replace("search_index.invalidate_transcript_search_folded_v1()", "public.invalidate_transcript_search_folded_v1()"));
      const after = await triggerDef(db);
      expect(after).not.toBe(before);
      expect(canonicalSql(after, Q)).toBe(canonicalSql(before, Q)); // shape alone cannot tell them apart
      await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing", detail: "trigger_definition_mismatch" });
    } finally {
      await db.close();
    }
  }, 60_000);

  it("a generated column on a same-named function in another listed schema is refused", async () => {
    const { db, adapter } = await installed();
    try {
      const before = await generatedExpr(db);
      await db.exec((await fnDef(db, "search_index.transcript_search_vector_v1(text,text,text,text[],text[])")).replace("search_index.", "public."));
      await regenerate(db, "public.transcript_search_vector_v1");
      expect(canonicalSql(await generatedExpr(db), Q)).toBe(canonicalSql(before, Q));
      await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing", detail: "column_shape_mismatch" });
    } finally {
      await db.close();
    }
  }, 60_000);

  it("an expected dependency replaced by a same-named pg_catalog function (absent, not unexpected) is refused", async () => {
    const { db, adapter } = await installed();
    try {
      const before = await generatedExpr(db);
      await db.exec((await fnDef(db, "search_index.transcript_search_vector_v1(text,text,text,text[],text[])")).replace("search_index.", "pg_catalog."));
      await regenerate(db, "pg_catalog.transcript_search_vector_v1");
      expect(canonicalSql(await generatedExpr(db), Q)).toBe(canonicalSql(before, Q));
      await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing", detail: "column_shape_mismatch" });
    } finally {
      await db.close();
    }
  }, 60_000);

  it("an index predicate calling a function that shadows pg_catalog's is refused", async () => {
    const { db, adapter } = await installed();
    try {
      await db.exec(`CREATE FUNCTION search_index.char_length(text) RETURNS integer LANGUAGE sql IMMUTABLE
          AS 'SELECT pg_catalog.char_length($1)';
        DROP INDEX search_index.transcript_events_search_fold_pending;
        CREATE INDEX transcript_events_search_fold_pending ON search_index.transcript_events
          (org_id, workspace_id, ts_ms, session_id, source, machine_id, kind, event_id)
          WHERE content_search_folded IS NULL AND search_index.char_length(content) > 4096`);
      await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing", detail: "index_definition_mismatch" });
    } finally {
      await db.close();
    }
  }, 60_000);
});
