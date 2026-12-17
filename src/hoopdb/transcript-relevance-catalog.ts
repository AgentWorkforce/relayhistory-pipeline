/**
 * What search_index.transcript_events looks like after the 7ee12610 consumer bootstrap and before the
 * ledger row of 20261204201052, compared as a whole. The migrator's preflight and the operator's
 * read-only check (scripts/sql/transcript-relevance-check.sql) run this one query.
 *
 * Compared: the table's kind, row security flags and inheritance; every column (type, collation, NOT
 * NULL, default, generated, identity), constraint, index, non-internal trigger, policy and rewrite
 * rule; every function of this step's two names, with its body, attributes and owner; and that the
 * migrating role owns the table and its schema, as the bootstrap demands.
 *
 * Not compared, because they legitimately differ per installation and change neither what is stored
 * nor what this step builds: grants on the table and its columns, its storage and autovacuum
 * settings, replica identity, statistics, publications and comments on it. The grants on this step's two
 * functions are the exception: EXECUTE for the owner, and on the vector function for the consumer.
 * Internal triggers belong to a constraint; a foreign key of another table is that table's.
 *
 * The expected rows are generated, never edited: scripts/transcript-relevance-catalog.ts.
 */
import { TRANSCRIPT_RELEVANCE_EXPECTED } from "./transcript-relevance-expected.ts";

export interface CatalogRow { own: boolean; kind: string; name: string; def: string }
export interface RelevanceDifference { what: "missing" | "unexpected" | "changed"; kind: string; name: string }
export type RelevanceVerdict = "absent" | "exact" | "different";

/** Objects this step itself creates. If none exists there is nothing to adopt, whatever else the table has. */
const OWN = `(kind, name) IN (
      ('column', 'content_search_folded'), ('column', 'content_search_vector'),
      ('index', 'transcript_events_search_folded_trgm'), ('index', 'transcript_events_search_fold_pending'),
      ('index', 'transcript_events_search_vector_gin'), ('trigger', 'invalidate_transcript_search_folded'))
    OR kind = 'function'`;

/** Needs search_path = pg_catalog: only then does every printed definition name its schema, so that an
 * object of the same name elsewhere reads differently. The vector column and the trigger are also held
 * to the function's OID. Names are looked up in the catalogs, not with to_regclass or to_regprocedure,
 * which fail for a role without USAGE on the schema. */
const ACTUAL = `s AS (
  SELECT n.oid, n.nspowner FROM pg_catalog.pg_namespace n WHERE n.nspname = 'search_index'
), t AS (
  SELECT c.* FROM pg_class c JOIN s ON s.oid = c.relnamespace WHERE c.relname = 'transcript_events'
), step_function AS (
  SELECT p.oid, p.oid::regprocedure::text AS signature FROM pg_proc p JOIN s ON s.oid = p.pronamespace
   WHERE p.oid::regprocedure::text IN ('search_index.invalidate_transcript_search_folded_v1()',
     'search_index.transcript_search_vector_v1(text,text,text,text[],text[])')
), found(kind, name, def) AS (
  SELECT 'table', t.relname::text, concat_ws(', ', 'kind ' || t.relkind::text, 'persistence ' || t.relpersistence::text,
      'row security ' || t.relrowsecurity::text, 'forced ' || t.relforcerowsecurity::text,
      'partition ' || t.relispartition::text,
      'inheritance ' || (SELECT count(*) FROM pg_inherits h WHERE h.inhrelid = t.oid OR h.inhparent = t.oid)::text)
    FROM t
  UNION ALL
  SELECT 'column', a.attname::text, concat_ws(' ', format_type(a.atttypid, a.atttypmod),
      CASE WHEN a.attcollation <> 0 THEN 'COLLATE ' || a.attcollation::regcollation::text END,
      CASE WHEN a.attnotnull THEN 'NOT NULL' END,
      CASE WHEN a.attidentity <> '' THEN 'IDENTITY ' || a.attidentity::text END,
      CASE WHEN a.attgenerated <> '' THEN 'GENERATED ' || a.attgenerated::text || ' AS ' || pg_get_expr(d.adbin, d.adrelid)
           WHEN d.oid IS NOT NULL THEN 'DEFAULT ' || pg_get_expr(d.adbin, d.adrelid) END,
      CASE WHEN a.attgenerated <> '' THEN '[uses ' || coalesce((
          SELECT string_agg(coalesce(f.signature, 'another function'), ', ' ORDER BY f.signature)
            FROM pg_depend u LEFT JOIN step_function f ON f.oid = u.refobjid
           WHERE u.classid = 'pg_attrdef'::regclass AND u.objid = d.oid AND u.refclassid = 'pg_proc'::regclass), 'no function') || ']' END)
    FROM t JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
  UNION ALL
  -- NOT NULL is compared on the column (PostgreSQL 18 also lists it here); a constraint trigger as a trigger.
  SELECT 'constraint', k.conname::text, pg_get_constraintdef(k.oid) || CASE WHEN k.convalidated THEN '' ELSE ' [not validated]' END
    FROM t JOIN pg_constraint k ON k.conrelid = t.oid AND k.contype NOT IN ('n', 't')
  UNION ALL
  SELECT 'index', c.relname::text, concat_ws(' ',
      regexp_replace(pg_get_indexdef(i.indexrelid), '("[^"]+"|[a-z_][a-z0-9_$]*)\\.gin_trgm_ops', 'gin_trgm_ops', 'g'),
      CASE WHEN EXISTS (SELECT 1 FROM pg_opclass op
          JOIN pg_depend dep ON dep.classid = 'pg_opclass'::regclass AND dep.objid = op.oid AND dep.objsubid = 0
          JOIN pg_extension ext ON dep.refclassid = 'pg_extension'::regclass AND dep.refobjid = ext.oid AND dep.refobjsubid = 0
          WHERE op.oid = i.indclass[0] AND ext.extname = 'pg_trgm' AND dep.deptype = 'e') THEN '[operator class of pg_trgm]' END,
      CASE WHEN i.indisprimary THEN '[primary key]' END,
      CASE WHEN NOT (i.indisvalid AND i.indisready AND i.indislive) THEN '[not usable]' END)
    FROM t JOIN pg_index i ON i.indrelid = t.oid JOIN pg_class c ON c.oid = i.indexrelid
  UNION ALL
  SELECT 'trigger', g.tgname::text, pg_get_triggerdef(g.oid) || ' [enabled ' || g.tgenabled::text || '] [calls '
      || coalesce(f.signature, 'another function') || ']'
    FROM t JOIN pg_trigger g ON g.tgrelid = t.oid AND NOT g.tgisinternal LEFT JOIN step_function f ON f.oid = g.tgfoid
  UNION ALL
  SELECT 'policy', p.polname::text, concat_ws(' ', CASE WHEN p.polpermissive THEN 'permissive' ELSE 'restrictive' END,
      'command ' || p.polcmd::text,
      'roles ' || (SELECT string_agg(CASE WHEN r = 0 THEN 'PUBLIC' ELSE r::regrole::text END, ',' ORDER BY r) FROM unnest(p.polroles) r),
      'USING ' || pg_get_expr(p.polqual, p.polrelid), 'WITH CHECK ' || pg_get_expr(p.polwithcheck, p.polrelid))
    FROM t JOIN pg_policy p ON p.polrelid = t.oid
  UNION ALL
  SELECT 'rule', r.rulename::text, pg_get_ruledef(r.oid) || ' [enabled ' || r.ev_enabled::text || ']'
    FROM t JOIN pg_rewrite r ON r.ev_class = t.oid
  UNION ALL
  SELECT 'function', p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')', concat_ws(', ',
      'returns ' || pg_get_function_result(p.oid), 'language ' || l.lanname, 'kind ' || p.prokind::text,
      'volatile ' || p.provolatile::text, 'parallel ' || p.proparallel::text, 'strict ' || p.proisstrict::text,
      'security definer ' || p.prosecdef::text, 'settings ' || coalesce(p.proconfig::text, 'none'),
      'body ' || encode(sha256(convert_to(p.prosrc, 'UTF8')), 'hex'),
      'comment ' || CASE WHEN obj_description(p.oid, 'pg_proc') IS NULL THEN 'none' ELSE 'present' END,
      'owner ' || CASE WHEN p.proowner = (SELECT t.relowner FROM t) THEN 'of the table' ELSE 'another role' END,
      'execute ' || CASE WHEN EXISTS (
          SELECT 1 FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
           WHERE a.grantee <> p.proowner AND (a.grantee = 0 OR a.is_grantable OR p.proname <> 'transcript_search_vector_v1'
              OR a.grantee IS DISTINCT FROM to_regrole('search_consumer_runtime')::oid))
        THEN 'wider' ELSE 'as the bootstrap grants it' END)
    FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang JOIN s ON s.oid = p.pronamespace
   WHERE p.proname IN ('transcript_search_vector_v1', 'invalidate_transcript_search_folded_v1')
), actual AS (SELECT (${OWN}) AS own, kind, name, def FROM found)`;

/** The table as it is now, in the form of the expected rows. */
export const TRANSCRIPT_RELEVANCE_ACTUAL_SQL =
  `WITH ${ACTUAL}\nSELECT own, kind, name, def FROM actual ORDER BY own DESC, kind COLLATE "C", name COLLATE "C"`;

const literal = (value: string) => `'${value.replaceAll("'", "''")}'`;

/** One row per difference, or a single row without one. */
export const TRANSCRIPT_RELEVANCE_DIFF_SQL = `WITH expected(own, kind, name, def) AS (VALUES
${TRANSCRIPT_RELEVANCE_EXPECTED.map((r) => `  (${r.own}, ${literal(r.kind)}, ${literal(r.name)}, ${literal(r.def)})`).join(",\n")}
), ${ACTUAL}, difference AS (
  SELECT coalesce(e.own, a.own) AS own, coalesce(e.kind, a.kind) AS kind, coalesce(e.name, a.name) AS name,
         CASE WHEN a.kind IS NULL THEN 'missing' WHEN e.kind IS NULL THEN 'unexpected' ELSE 'changed' END AS what,
         e.def AS expected, a.def AS actual
    FROM expected e FULL JOIN actual a ON a.kind = e.kind AND a.name = e.name
   WHERE e.def IS DISTINCT FROM a.def
)
SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM actual WHERE own) THEN 'absent'
            WHEN NOT EXISTS (SELECT 1 FROM difference) THEN 'exact' ELSE 'different' END AS verdict,
       coalesce((SELECT t.relowner = current_user::regrole FROM t), false) AS table_owned_by_current_role,
       coalesce((SELECT s.nspowner = current_user::regrole FROM s), false) AS schema_owned_by_current_role,
       d.what, d.kind, d.name, d.expected, d.actual
  FROM (SELECT 1) AS one LEFT JOIN difference d ON true
 ORDER BY d.own DESC, d.kind COLLATE "C", d.name COLLATE "C"`;

export const TRANSCRIPT_RELEVANCE_CHECK_FILE = `-- Generated by scripts/transcript-relevance-catalog.ts. Do not edit.
-- Read-only: would migration 20261204201052 adopt what the consumer bootstrap left on
-- search_index.transcript_events? Run it on the target database BEFORE the migration step, while the
-- ledger has no row for that migration. It reads catalogs only, no table rows, and needs no
-- privileges beyond connecting.
--   verdict exact      the migration adopts the objects and records itself
--   verdict absent     none of its objects exist: the migration runs normally
--   verdict different  the migration refuses; every row is one difference
-- Both owned_by_current_role columns must be true for the role that runs the migration, or it refuses;
-- any other role sees false.
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog;
${TRANSCRIPT_RELEVANCE_DIFF_SQL};
COMMIT;
`;

interface Client { query<R>(text: string, params?: unknown[]): Promise<{ rows: R[] }> }

/** Runs `sql` with search_path = pg_catalog and restores the session's own setting. */
export async function readCatalog<R>(client: Client, sql: string): Promise<R[]> {
  const before = (await client.query<{ path: string }>("SELECT current_setting('search_path') AS path")).rows[0]!.path;
  await client.query("SELECT set_config('search_path', 'pg_catalog', false)");
  try {
    return (await client.query<R>(sql)).rows;
  } finally {
    await client.query("SELECT set_config('search_path', $1, false)", [before]);
  }
}

/** The preflight's question. Throws if the catalog cannot be read. */
export async function transcriptRelevance(client: Client): Promise<{ verdict: RelevanceVerdict; differences: RelevanceDifference[] }> {
  const rows = await readCatalog<{ verdict: RelevanceVerdict; table_owned_by_current_role: boolean; schema_owned_by_current_role: boolean } & { [K in keyof RelevanceDifference]: RelevanceDifference[K] | null }>(
    client, TRANSCRIPT_RELEVANCE_DIFF_SQL,
  );
  const verdict = rows[0]?.verdict;
  if (verdict === "absent") return { verdict, differences: [] };
  if (verdict !== "exact" && verdict !== "different") throw new Error("transcript relevance: no verdict");
  const differences = rows.flatMap(({ what, kind, name }) => (what && kind && name ? [{ what, kind, name }] : []));
  if (!rows[0]!.table_owned_by_current_role) differences.unshift({ what: "changed", kind: "table owner", name: "transcript_events" });
  if (!rows[0]!.schema_owned_by_current_role) differences.unshift({ what: "changed", kind: "schema owner", name: "search_index" });
  return { verdict: differences.length ? "different" : verdict, differences };
}
