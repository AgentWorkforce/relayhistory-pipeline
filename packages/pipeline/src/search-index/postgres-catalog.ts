/**
 * Read-only catalog probes for the explicit owner bootstraps (the adapter's
 * `ensureSchema`, the projection state and the consumer service tables).
 *
 * Each bootstrap step reads the live catalog first and issues its DDL or grant
 * only when the object is missing or a security flag/grant is absent. An
 * object that is already exactly right is left alone: no `IF NOT EXISTS`
 * statement, no `CREATE OR REPLACE`, no `ALTER TABLE` and no `GRANT` runs, so a
 * rerun takes none of the table locks those statements take (ADD COLUMN and
 * RLS flag changes take ACCESS EXCLUSIVE, CREATE INDEX takes SHARE, CREATE
 * TRIGGER takes SHARE ROW EXCLUSIVE even when nothing changes). An object that
 * exists with a different, incompatible shape is refused rather than replaced,
 * so a newer release's definitions are never downgraded and hand drift is
 * surfaced to the operator.
 *
 * Every probe here is a plain catalog SELECT: none takes a lock on the
 * inspected relation (to_regclass/to_regprocedure resolve names without one).
 */

export interface CatalogClient {
  query<T = Record<string, unknown>>(text: string, params?: unknown[]): Promise<{ rows: T[] }>;
}

/** One column a bootstrap requires, as `format_type` and the collation name report it. */
export interface ColumnSpec {
  readonly name: string;
  /** format_type(atttypid, atttypmod), e.g. `text`, `text[]`, `timestamp with time zone`. */
  readonly type: string;
  /** The explicit column collation (`C`), or undefined for the type default. */
  readonly collation?: string;
  readonly notNull: boolean;
}

export interface CatalogColumn {
  name: string;
  type: string;
  /** Null when the column uses its type's default collation. */
  collation: string | null;
  notNull: boolean;
  /** pg_attribute.attgenerated: '' or 's'. */
  generated: string;
  /** The generation expression of a generated column, else null. */
  expr: string | null;
  /** pg_attrdef oid of the column's default or generation expression, else null. */
  defOid: string | null;
}

/**
 * True when the current role owns `qualified` (directly or through membership
 * in the owning role), the same authority the ALTER TABLE / CREATE OR REPLACE
 * statements a skipped step would have issued require. A step that leaves a
 * present object alone checks this instead, so an object pre-created by
 * another role is still refused rather than silently adopted.
 */
export async function relationOwnedByCaller(db: CatalogClient, qualified: string): Promise<boolean> {
  const { rows } = await db.query<{ owned: boolean }>(
    `SELECT pg_catalog.pg_has_role(current_user, c.relowner, 'MEMBER') AS owned
       FROM pg_catalog.pg_class c WHERE c.oid = pg_catalog.to_regclass($1)`,
    [qualified],
  );
  return rows[0]?.owned === true;
}

/** pg_class.relkind of `qualified`, or null when no such relation exists. */
export async function relationKind(db: CatalogClient, qualified: string): Promise<string | null> {
  const { rows } = await db.query<{ kind: string }>(
    `SELECT c.relkind::text AS kind FROM pg_catalog.pg_class c WHERE c.oid = pg_catalog.to_regclass($1)`,
    [qualified],
  );
  return rows[0]?.kind ?? null;
}

export async function namespaceExists(db: CatalogClient, name: string): Promise<boolean> {
  const { rows } = await db.query<{ present: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1) AS present`,
    [name],
  );
  return rows[0]?.present === true;
}

/** Every live column of `qualified`, by name. Empty when the relation is absent. */
export async function readColumns(db: CatalogClient, qualified: string): Promise<Map<string, CatalogColumn>> {
  const { rows } = await db.query<CatalogColumn>(
    `SELECT a.attname::text AS name,
            pg_catalog.format_type(a.atttypid, a.atttypmod) AS type,
            CASE WHEN a.attcollation = 0 OR a.attcollation = t.typcollation THEN NULL ELSE co.collname::text END AS collation,
            a.attnotnull AS "notNull",
            a.attgenerated::text AS generated,
            CASE WHEN a.attgenerated <> '' THEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) END AS expr,
            d.oid::text AS "defOid"
       FROM pg_catalog.pg_attribute a
       JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
       LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
       LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
      WHERE a.attrelid = pg_catalog.to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped`,
    [qualified],
  );
  return new Map(rows.map((r) => [r.name, r]));
}

/** True when `actual` carries `spec` exactly (type, collation, nullability, not generated). */
export function columnMatches(actual: CatalogColumn | undefined, spec: ColumnSpec): boolean {
  return (
    actual !== undefined &&
    actual.type === spec.type &&
    (actual.collation ?? undefined) === spec.collation &&
    actual.notNull === spec.notNull &&
    actual.generated === ""
  );
}

/**
 * The required columns `actual` lacks or carries with another shape. Columns
 * not named in `specs` are ignored: a newer release may add its own.
 */
export function columnMismatches(actual: Map<string, CatalogColumn>, specs: readonly ColumnSpec[]): string[] {
  return specs.filter((spec) => !columnMatches(actual.get(spec.name), spec)).map((spec) => spec.name);
}

/** The primary key's column names in key order, or null when there is none. */
export async function primaryKeyColumns(db: CatalogClient, qualified: string): Promise<string[] | null> {
  const { rows } = await db.query<{ name: string }>(
    `SELECT a.attname::text AS name
       FROM pg_catalog.pg_index i
       CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
       JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
      WHERE i.indrelid = pg_catalog.to_regclass($1) AND i.indisprimary
      ORDER BY k.ord`,
    [qualified],
  );
  return rows.length ? rows.map((r) => r.name) : null;
}

/**
 * Canonical token form of SQL text, for comparing a catalog definition
 * (pg_get_indexdef, pg_get_triggerdef, a generation expression, a function
 * body) with the definition a bootstrap expects. Lexical only, and
 * deliberately conservative: two texts compare equal only when they are the
 * same token sequence, so a real difference is never normalized away.
 *   - single-quoted and dollar-quoted literals are kept byte for byte
 *     (case, inner whitespace and escapes all count);
 *   - a double-quoted identifier is kept verbatim, except one that is
 *     already a plain lowercase identifier (deparse quotes such names when
 *     they collide with keywords, e.g. "left"), which equals its bare form;
 *   - unquoted words are lowercased (SQL folds them); whitespace and `--`
 *     comments between tokens are dropped;
 *   - parentheses, casts and every operator are kept, so grouping and
 *     implicit casts must match exactly: expected definitions are written
 *     in PostgreSQL's own deparsed (fully parenthesized) form;
 *   - `qualifier.` is removed where a bare word token names one of
 *     `qualifiers` (deparse qualifies a name only when it is off the
 *     caller's search_path).
 */
export function canonicalSql(text: string, qualifiers: readonly string[] = []): string {
  const tokens: { kind: "word" | "other"; text: string }[] = [];
  const n = text.length;
  let i = 0;
  while (i < n) {
    const c = text[i]!;
    if (/\s/.test(c)) { i += 1; continue; }
    if (c === "-" && text[i + 1] === "-") { while (i < n && text[i] !== "\n") i += 1; continue; }
    if (c === "'") {
      let j = i + 1;
      while (j < n && !(text[j] === "'" && text[j + 1] !== "'")) j += text[j] === "'" ? 2 : 1;
      tokens.push({ kind: "other", text: text.slice(i, j + 1) });
      i = j + 1;
      continue;
    }
    const dollar = /^\$([A-Za-z_][A-Za-z0-9_]*)?\$/.exec(text.slice(i));
    if (dollar) {
      const close = text.indexOf(dollar[0], i + dollar[0].length);
      const end = close < 0 ? n : close + dollar[0].length;
      tokens.push({ kind: "other", text: text.slice(i, end) });
      i = end;
      continue;
    }
    if (c === '"') {
      let j = i + 1;
      while (j < n && !(text[j] === '"' && text[j + 1] !== '"')) j += text[j] === '"' ? 2 : 1;
      const raw = text.slice(i, j + 1);
      const inner = raw.slice(1, -1).replace(/""/g, '"');
      tokens.push(/^[a-z_][a-z0-9_$]*$/.test(inner) ? { kind: "word", text: inner } : { kind: "other", text: raw });
      i = j + 1;
      continue;
    }
    const word = /^[A-Za-z_][A-Za-z0-9_$]*/.exec(text.slice(i));
    if (word) { tokens.push({ kind: "word", text: word[0].toLowerCase() }); i += word[0].length; continue; }
    const number = /^[0-9]+(\.[0-9]+)?/.exec(text.slice(i));
    if (number) { tokens.push({ kind: "other", text: number[0] }); i += number[0].length; continue; }
    const operator = /^[+\-*/<>=~!@#%^&|`?:]+/.exec(text.slice(i));
    if (operator) { tokens.push({ kind: "other", text: operator[0] }); i += operator[0].length; continue; }
    tokens.push({ kind: "other", text: c });
    i += 1;
  }
  const strip = new Set(qualifiers.map((q) => q.toLowerCase()));
  const out: string[] = [];
  for (let k = 0; k < tokens.length; k += 1) {
    const t = tokens[k]!;
    if (t.kind === "word" && strip.has(t.text) && tokens[k + 1]?.text === "." && tokens[k + 2]?.kind === "word") { k += 1; continue; }
    out.push(t.text);
  }
  return out.join(" ");
}

export type IndexProbe =
  | { state: "absent" }
  | { state: "other" }
  | { state: "index"; oid: string; onTable: boolean; def: string; valid: boolean; ready: boolean };

/** What `qualifiedIndex` names: nothing, a non-index relation, or an index (on `table`?). */
export async function readIndex(db: CatalogClient, qualifiedIndex: string, table: string): Promise<IndexProbe> {
  const { rows } = await db.query<{ oid: string; kind: string; onTable: boolean | null; def: string | null; valid: boolean | null; ready: boolean | null }>(
    `SELECT c.oid::text AS oid, c.relkind::text AS kind, i.indrelid = pg_catalog.to_regclass($2) AS "onTable",
            CASE WHEN c.relkind = 'i' THEN pg_catalog.pg_get_indexdef(c.oid) END AS def,
            i.indisvalid AS valid, i.indisready AS ready
       FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
      WHERE c.oid = pg_catalog.to_regclass($1)`,
    [qualifiedIndex, table],
  );
  const row = rows[0];
  if (!row) return { state: "absent" };
  if (row.kind !== "i" || row.def === null) return { state: "other" };
  return { state: "index", oid: row.oid, onTable: row.onTable === true, def: row.def, valid: row.valid === true, ready: row.ready === true };
}

export interface FunctionShape {
  src: string;
  language: string;
  volatility: string;
  strict: boolean;
  parallel: string;
  securityDefiner: boolean;
  returnsSet: boolean;
  returns: string;
  config: string[] | null;
  publicExecute: boolean;
  /** The current role owns the function (directly or through membership), as CREATE OR REPLACE requires. */
  owned: boolean;
}

/** The catalog shape of `signature` (e.g. `s.f(text,text[])`), or null when it does not exist. */
export async function readFunction(db: CatalogClient, signature: string): Promise<FunctionShape | null> {
  const { rows } = await db.query<FunctionShape>(
    `SELECT p.prosrc AS src, l.lanname::text AS language, p.provolatile::text AS volatility,
            p.proisstrict AS strict, p.proparallel::text AS parallel, p.prosecdef AS "securityDefiner",
            p.proretset AS "returnsSet", pg_catalog.format_type(p.prorettype, NULL) AS returns,
            p.proconfig AS config,
            EXISTS (SELECT 1 FROM pg_catalog.aclexplode(coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a
                     WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE') AS "publicExecute",
            pg_catalog.pg_has_role(current_user, p.proowner, 'MEMBER') AS owned
       FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_language l ON l.oid = p.prolang
      WHERE p.oid = pg_catalog.to_regprocedure($1)`,
    [signature],
  );
  return rows[0] ?? null;
}

export interface TriggerShape {
  oid: string;
  /** pg_trigger.tgfoid: the function the trigger executes. */
  fn: string;
  def: string;
  enabled: string;
}

/** A user trigger `name` on `table`, or null. */
export async function readTrigger(db: CatalogClient, table: string, name: string): Promise<TriggerShape | null> {
  const { rows } = await db.query<TriggerShape>(
    `SELECT t.oid::text AS oid, t.tgfoid::text AS fn, pg_catalog.pg_get_triggerdef(t.oid) AS def, t.tgenabled::text AS enabled
       FROM pg_catalog.pg_trigger t
      WHERE t.tgrelid = pg_catalog.to_regclass($1) AND t.tgname = $2 AND NOT t.tgisinternal`,
    [table, name],
  );
  return rows[0] ?? null;
}

/**
 * Object identity for a deparsed definition. canonicalSql compares shape
 * with schema qualifiers removed, so two same-named objects in different
 * schemas would read alike; identity is therefore checked here, by catalog
 * and OID. Returns the sorted `catalog:oid` pairs of every function,
 * operator, operator class/family, type and collation outside pg_catalog
 * that the object (a pg_class index, a pg_trigger row or a pg_attrdef
 * expression) depends on. References to its own table's columns
 * (pg_class) are excluded; pinned pg_catalog objects have no rows. Callers
 * require this to equal the expected set exactly, so an unexpected object
 * and a missing expected one (e.g. replaced by a same-named pg_catalog
 * function) both fail.
 */
export async function externalDependencies(
  db: CatalogClient,
  catalog: "pg_class" | "pg_trigger" | "pg_attrdef",
  objid: string,
): Promise<string[]> {
  const { rows } = await db.query<{ ref: string }>(
    `SELECT DISTINCT d.refclassid::regclass::text || ':' || d.refobjid::text AS ref
       FROM pg_catalog.pg_depend d
      WHERE d.classid = $1::regclass AND d.objid = $2::oid AND d.refclassid <> 'pg_catalog.pg_class'::regclass
        AND (pg_catalog.pg_identify_object(d.refclassid, d.refobjid, 0)).schema IS DISTINCT FROM 'pg_catalog'`,
    [`pg_catalog.${catalog}`, objid],
  );
  return rows.map((r) => r.ref).sort();
}

/** `pg_proc:<oid>` of `signature`, or null when it does not exist. */
export async function functionRef(db: CatalogClient, signature: string): Promise<string | null> {
  const { rows } = await db.query<{ oid: string | null }>(`SELECT pg_catalog.to_regprocedure($1)::oid::text AS oid`, [signature]);
  return rows[0]?.oid ? `pg_proc:${rows[0].oid}` : null;
}

/** `pg_opclass:<oid>` of operator class `name` for access method `am` in schema `schema`, or null. */
export async function opclassRef(db: CatalogClient, schema: string, name: string, am: string): Promise<string | null> {
  const { rows } = await db.query<{ oid: string }>(
    `SELECT c.oid::text AS oid FROM pg_catalog.pg_opclass c
       JOIN pg_catalog.pg_am a ON a.oid = c.opcmethod JOIN pg_catalog.pg_namespace n ON n.oid = c.opcnamespace
      WHERE n.nspname = $1 AND c.opcname = $2 AND a.amname = $3`,
    [schema, name, am],
  );
  return rows[0] ? `pg_opclass:${rows[0].oid}` : null;
}

export async function rowSecurity(db: CatalogClient, table: string): Promise<{ enabled: boolean; forced: boolean } | null> {
  const { rows } = await db.query<{ enabled: boolean; forced: boolean }>(
    `SELECT relrowsecurity AS enabled, relforcerowsecurity AS forced
       FROM pg_catalog.pg_class WHERE oid = pg_catalog.to_regclass($1)`,
    [table],
  );
  return rows[0] ?? null;
}

export async function policyExists(db: CatalogClient, table: string, name: string): Promise<boolean> {
  const { rows } = await db.query<{ present: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_policy WHERE polrelid = pg_catalog.to_regclass($1) AND polname = $2) AS present`,
    [table, name],
  );
  return rows[0]?.present === true;
}

/** `role` holds `privilege` on schema `name` through a direct ACL entry (not PUBLIC, not membership). */
export async function schemaGrantHeld(db: CatalogClient, name: string, role: string, privilege: string): Promise<boolean> {
  const { rows } = await db.query<{ held: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace n CROSS JOIN pg_catalog.aclexplode(n.nspacl) a
                     WHERE n.nspname = $1 AND a.grantee = pg_catalog.to_regrole($2) AND a.privilege_type = $3) AS held`,
    [name, role, privilege],
  );
  return rows[0]?.held === true;
}

/** `role` holds `privilege` on table `qualified` through a direct table-level ACL entry. */
export async function tableGrantHeld(db: CatalogClient, qualified: string, role: string, privilege: string): Promise<boolean> {
  const { rows } = await db.query<{ held: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c CROSS JOIN pg_catalog.aclexplode(c.relacl) a
                     WHERE c.oid = pg_catalog.to_regclass($1) AND a.grantee = pg_catalog.to_regrole($2) AND a.privilege_type = $3) AS held`,
    [qualified, role, privilege],
  );
  return rows[0]?.held === true;
}

/** Of `columns`, those `role` cannot `privilege` through a direct column- or table-level ACL entry. */
export async function columnGrantsMissing(
  db: CatalogClient,
  qualified: string,
  columns: readonly string[],
  role: string,
  privilege: string,
): Promise<string[]> {
  const { rows } = await db.query<{ name: string }>(
    `SELECT c.name FROM unnest($2::text[]) AS c(name)
      WHERE NOT EXISTS (
              SELECT 1 FROM pg_catalog.pg_attribute a CROSS JOIN pg_catalog.aclexplode(a.attacl) x
               WHERE a.attrelid = pg_catalog.to_regclass($1) AND a.attname = c.name AND NOT a.attisdropped
                 AND x.grantee = pg_catalog.to_regrole($3) AND x.privilege_type = $4)
        AND NOT EXISTS (
              SELECT 1 FROM pg_catalog.pg_class r CROSS JOIN pg_catalog.aclexplode(r.relacl) x
               WHERE r.oid = pg_catalog.to_regclass($1) AND x.grantee = pg_catalog.to_regrole($3) AND x.privilege_type = $4)`,
    [qualified, [...columns], role, privilege],
  );
  return rows.map((r) => r.name);
}
