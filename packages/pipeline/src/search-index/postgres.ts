/**
 * Default SearchIndexAdapter: PostgreSQL + pg_trgm.
 *
 * The self-hosted default transcript search profile (helm-charts
 * docs/self-hosted-reference-architecture.md, "Standard (default)"): the
 * Postgres already in the stack, with `pg_trgm` GIN indexes over normalized
 * content and titles. Text and queries use the contract's JavaScript
 * lowercase operation before literal LIKE matching under COLLATE "C";
 * database-locale ILIKE can disagree with that operation for Unicode text.
 * q is escaped, so `%` and `_` are literal.
 *
 * The table is a derived, rebuildable index in its own schema
 * (`search_index` by default). It is NOT `sessions.session_directory`:
 * decision 0002 keeps transcript text out of the metadata directory. Nothing
 * here runs DDL except `ensureSchema`, an explicit operator step, and it
 * never creates the extension (the HoopDb bootstrap does).
 *
 * Tenancy is enforced twice: every statement filters on org_id/workspace_id,
 * and the table has forced row-level security with the same `tenant_only`
 * policy as `projection_state` (session-pipeline/postgres-search-state.ts):
 * rows are visible and writable only where org_id/workspace_id equal the
 * transaction's `bulls96_read.org_id`/`bulls96_read.workspace_id` settings.
 * Each tenant-scoped statement runs with those settings bound to its own
 * tenant (see `tenantRunner`). With none bound the policy would show no rows,
 * refuse every write and let a delete match nothing, so an unbound call
 * throws `unavailable (tenant_unbound)` instead of quietly succeeding.
 * A superuser or BYPASSRLS role skips the policy, so the read service refuses
 * such a login at startup (session-read-api/lambda.ts).
 *
 * Under RLS the trigram GIN indexes are not used for `q`: LIKE (`textlike`)
 * is not leakproof, so PostgreSQL will not apply it before the policy, and a
 * search scans the tenant's rows through the scope index instead. Cost is
 * linear in one tenant's size; accepted at self-host scale for now.
 *
 * The client is anything with `query(text, params) -> { rows }`: a `pg` Pool
 * or PGlite. Ordering uses COLLATE "C" so the cursor order is code-point
 * order, identical to the other adapters.
 */
import {
  LEGACY_CONTENT_PREFIX_CHARS,
  SEARCH_CONTENT_CHARS,
  MAX_UPSERT_BATCH,
  SearchIndexError,
  assertDocument,
  assertPosition,
  assertQuery,
  assertScanPage,
  assertScope,
  assertTenant,
  positionOf,
  searchCursorOf,
  truncateContent,
  validSearchScore,
  type SearchCallContext,
  type SearchEventDocument,
  type SearchFingerprint,
  type SearchHit,
  type SearchIndexAdapter,
  type SearchIndexCapabilities,
  type SearchIndexHealth,
  type SearchPage,
  type SearchQuery,
  type SearchSchemaStep,
  type SearchScope,
  type SearchTenant,
} from "./contracts.js";
import {
  columnMatches,
  columnMismatches,
  namespaceExists,
  canonicalSql,
  externalDependencies,
  functionRef,
  opclassRef,
  policyExists,
  primaryKeyColumns,
  readColumns,
  readFunction,
  readIndex,
  readTrigger,
  relationKind,
  relationOwnedByCaller,
  rowSecurity,
  type CatalogClient,
  type ColumnSpec,
} from "./postgres-catalog.js";

export interface SqlClient {
  query<T = Record<string, unknown>>(text: string, params?: unknown[]): Promise<{ rows: T[] }>;
}

/** Runs `work` in one transaction with the tenant settings bound to exactly
 * this tenant (structurally session-read-api/liveness.ts TenantRunner). */
export type TenantSqlRunner = <T>(orgId: string, workspaceId: string, work: (client: SqlClient) => Promise<T>) => Promise<T>;

/** The same settings, transaction-local, that the `tenant_only` policy reads. */
export const TENANT_SETTINGS_SQL =
  "SELECT set_config('bulls96_read.org_id', $1, true), set_config('bulls96_read.workspace_id', $2, true)";

export interface PostgresSearchIndexConfig {
  readonly id?: string;
  readonly client: SqlClient;
  /**
   * Runs each tenant-scoped call (query, scan, upsert, delete, erase) in its
   * own tenant transaction, e.g. the read service's pool runner. Without one,
   * each call first runs TENANT_SETTINGS_SQL on `client` for its tenant, then
   * checks on `client` that the settings hold. That holds only when `client`
   * is one open transaction (the writer's scope pass via writerTransactionSql).
   * On a bare pool or outside a transaction the transaction-local settings
   * lapse, and every call throws `unavailable (tenant_unbound)` rather than
   * reading nothing or deleting nothing. Deletes also check, in the deleting
   * statement itself, that the settings are bound and that they removed every
   * matching row they could see; erase then verifies no scope row remains.
   */
  readonly tenantRunner?: TenantSqlRunner;
  /** Schema of the derived index. Default `search_index`. */
  readonly schema?: string;
  readonly table?: string;
}

const IDENT = /^[a-z_][a-z0-9_]{0,62}$/;

const COLUMNS = [
  "org_id",
  "workspace_id",
  "ts_ms",
  "session_id",
  "source",
  "machine_id",
  "kind",
  "event_id",
  "type",
  "user_id",
  "actor_name",
  "actor_role",
  "subagent_id",
  "project_id",
  "task_title",
  "task_ref",
  "task_ref_id",
  "tags",
  "files_touched",
  "tool_name",
  "tool_status",
  "delivery_record_id",
] as const;

const KEY = "ts_ms, session_id, source, machine_id, kind, event_id";

/**
 * The columns `ensureSchema`'s CREATE TABLE declares, as the catalog reports
 * them, plus the later ADD COLUMN `content_search_folded` (nullable). The
 * generated `content_search_vector` is checked separately. A present table is
 * accepted only when it carries each of these exactly; extra columns (a newer
 * release's) are left alone.
 */
const C_TEXT_KEY = { type: "text", collation: "C", notNull: true } as const;
const TEXT = { type: "text", notNull: true } as const;
const TABLE_COLUMNS: readonly ColumnSpec[] = [
  { name: "org_id", ...C_TEXT_KEY }, { name: "workspace_id", ...C_TEXT_KEY },
  { name: "ts_ms", type: "bigint", notNull: true },
  { name: "session_id", ...C_TEXT_KEY }, { name: "source", ...C_TEXT_KEY }, { name: "machine_id", ...C_TEXT_KEY },
  { name: "kind", ...C_TEXT_KEY }, { name: "event_id", ...C_TEXT_KEY },
  ...["type", "user_id", "actor_name", "actor_role", "subagent_id", "project_id", "task_title", "task_ref", "task_ref_id"]
    .map((name) => ({ name, ...TEXT })),
  { name: "tags", type: "text[]", notNull: true }, { name: "files_touched", type: "text[]", notNull: true },
  ...["tool_name", "tool_status", "delivery_record_id", "content"].map((name) => ({ name, ...TEXT })),
  { name: "content_bytes", type: "integer", notNull: true },
  { name: "content_prefix_folded", ...C_TEXT_KEY }, { name: "task_title_folded", ...C_TEXT_KEY },
  { name: "fingerprint", ...TEXT }, { name: "version", type: "bigint", notNull: true },
  { name: "indexed_at", type: "timestamp with time zone", notNull: true },
];
const FOLDED_COLUMN: ColumnSpec = { name: "content_search_folded", type: "text", collation: "C", notNull: false };
const PRIMARY_KEY = ["org_id", "workspace_id", ...KEY.split(", ")];

interface Row {
  org_id: string;
  workspace_id: string;
  ts_ms: string | number;
  session_id: string;
  source: string;
  machine_id: string;
  kind: string;
  event_id: string;
  type: string;
  user_id: string;
  actor_name: string;
  actor_role: string;
  subagent_id: string;
  project_id: string;
  task_title: string;
  task_ref: string;
  task_ref_id: string;
  tags: string[];
  files_touched: string[];
  tool_name: string;
  tool_status: string;
  delivery_record_id: string;
  content: string;
}

function toRecord(d: SearchEventDocument) {
  return {
    org_id: d.orgId,
    workspace_id: d.workspaceId,
    ts_ms: d.tsMs,
    session_id: d.sessionId,
    source: d.source,
    machine_id: d.machineId,
    kind: d.kind,
    event_id: d.eventId,
    type: d.type,
    user_id: d.userId,
    actor_name: d.actorName,
    actor_role: d.actorRole,
    subagent_id: d.subagentId,
    project_id: d.projectId,
    task_title: d.taskTitle,
    task_ref: d.taskRef,
    task_ref_id: d.taskRefId,
    tags: d.tags,
    files_touched: d.filesTouched,
    tool_name: d.toolName,
    tool_status: d.toolStatus,
    delivery_record_id: d.deliveryRecordId,
    content: d.content,
    content_bytes: new TextEncoder().encode(d.content).length,
    content_prefix_folded: truncateContent(d.content, LEGACY_CONTENT_PREFIX_CHARS).toLowerCase(),
    content_search_folded: d.content.length > LEGACY_CONTENT_PREFIX_CHARS
      ? truncateContent(d.content, SEARCH_CONTENT_CHARS).toLowerCase()
      : null,
    task_title_folded: d.taskTitle.toLowerCase(),
    fingerprint: d.fingerprint,
    version: d.version,
  };
}

function toHit(r: Row): SearchHit {
  return {
    orgId: r.org_id,
    workspaceId: r.workspace_id,
    tsMs: Number(r.ts_ms),
    sessionId: r.session_id,
    source: r.source,
    machineId: r.machine_id,
    kind: r.kind,
    eventId: r.event_id,
    type: r.type,
    userId: r.user_id,
    actorName: r.actor_name,
    actorRole: r.actor_role,
    subagentId: r.subagent_id,
    projectId: r.project_id,
    taskTitle: r.task_title,
    taskRef: r.task_ref,
    tags: r.tags,
    filesTouched: r.files_touched,
    toolName: r.tool_name,
    toolStatus: r.tool_status,
    content: r.content,
  };
}

/** Escape a literal for LIKE ... ESCAPE '\'. */
export function likeLiteral(q: string): string {
  return `%${q.replace(/[\\%_]/g, (c) => `\\${c}`)}%`;
}

/** True only when this statement's tenant settings equal the given params. */
const BOUND = (org: string, workspace: string) =>
  `(current_setting('bulls96_read.org_id', true) IS NOT DISTINCT FROM ${org} AND current_setting('bulls96_read.workspace_id', true) IS NOT DISTINCT FROM ${workspace})`;

/** A delete's own statement reports whether its settings were bound and how
 * many matching rows it saw against how many it removed. Under forced RLS an
 * unbound delete matches nothing and would otherwise succeed silently. */
function checkDeleted(row: { bound?: unknown; present?: unknown; deleted?: unknown } | undefined): number {
  if (row?.bound !== true) throw new SearchIndexError("unavailable", false, "tenant_unbound");
  const present = Number(row.present), deleted = Number(row.deleted);
  if (!Number.isSafeInteger(deleted) || deleted !== present) throw new SearchIndexError("unavailable", true, "delete_incomplete");
  return deleted;
}

function checkSignal(context?: SearchCallContext): void {
  if (context?.signal?.aborted) throw new SearchIndexError("aborted");
}

export interface PostgresSearchIndexAdapter extends SearchIndexAdapter {
  /** Upgrade one transaction of existing rows without recreating erased events. */
  backfillFoldedContent(tenant: SearchTenant, context?: SearchCallContext): Promise<number>;
}

export function createPostgresSearchIndex(config: PostgresSearchIndexConfig): PostgresSearchIndexAdapter {
  const schema = config.schema ?? "search_index";
  const tableName = config.table ?? "transcript_events";
  if (!IDENT.test(schema) || !IDENT.test(tableName)) throw new SearchIndexError("invalid_argument");
  const table = `"${schema}"."${tableName}"`;
  const db = config.client;
  const vectorFunction = `"${schema}".transcript_search_vector_v1`;
  const vector = "content_search_vector";
  const invalidateFunction = `"${schema}".invalidate_transcript_search_folded_v1`;
  const folded = "coalesce(content_search_folded, content_prefix_folded)";
  const legacy = `content_search_folded IS NULL AND char_length(content) > ${LEGACY_CONTENT_PREFIX_CHARS}`;

  function backendError(error: unknown): SearchIndexError {
    if (error instanceof SearchIndexError) return error;
    const code = (error as { code?: unknown })?.code;
    if (code === "42P01" || code === "3F000") return new SearchIndexError("schema_missing");
    // Backend text can quote row content: only the SQLSTATE class leaves.
    return new SearchIndexError("unavailable", true, typeof code === "string" ? `sqlstate_${code.slice(0, 2)}` : undefined);
  }

  /** Runs `work` with `tenant`'s settings bound: config.tenantRunner, else
   * TENANT_SETTINGS_SQL then a check that they held, both on `client`. */
  async function asTenant<T>(tenant: SearchTenant, context: SearchCallContext | undefined, work: (client: SqlClient) => Promise<T>): Promise<T> {
    checkSignal(context);
    try {
      if (config.tenantRunner) return await config.tenantRunner(tenant.orgId, tenant.workspaceId, work);
      await db.query(TENANT_SETTINGS_SQL, [tenant.orgId, tenant.workspaceId]);
      const held = await db.query<{ bound: boolean }>(`SELECT ${BOUND("$1", "$2")} AS bound`, [tenant.orgId, tenant.workspaceId]);
      if (held.rows[0]?.bound !== true) throw new SearchIndexError("unavailable", false, "tenant_unbound");
      return await work(db);
    } catch (error) { throw backendError(error); }
  }

  /** `tenant` set: the statement runs with that tenant's settings bound (asTenant). */
  async function run<T>(text: string, params: unknown[], context?: SearchCallContext, tenant?: SearchTenant): Promise<T[]> {
    if (tenant) return asTenant(tenant, context, async (client) => (await client.query<T>(text, params)).rows);
    checkSignal(context);
    try {
      return (await db.query<T>(text, params)).rows;
    } catch (error) { throw backendError(error); }
  }

  const capabilities: SearchIndexCapabilities = Object.freeze({
    backend: "postgres",
    relevance: true,
    filters: Object.freeze(["session", "source", "kind", "project", "since", "until", "exclude_session", "actor"] as const),
    minIndexedQueryChars: 3,
    readAfterWrite: "immediate",
    synchronousErasure: true,
    versionedUpserts: true,
  });

  return {
    id: config.id ?? "postgres",
    backend: "postgres",
    capabilities: () => capabilities,

    async ensureSchema(context) {
      const ext = await run<{ nspname: string }>(
        `SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'pg_trgm'`,
        [],
        context,
      );
      const trgmSchema = ext[0]?.nspname;
      if (!trgmSchema || !IDENT.test(trgmSchema)) throw new SearchIndexError("schema_missing", false, "pg_trgm");
      const ops = `"${trgmSchema}".gin_trgm_ops`;
      const text = `text COLLATE "C" NOT NULL`;
      // Every step reads the live catalog first (postgres-catalog.ts) and runs
      // its DDL only when the object is absent, or a security flag is off. An
      // object already exactly right is left alone, so a rerun issues no DDL
      // and takes none of the table locks CREATE INDEX / ADD COLUMN / CREATE
      // TRIGGER / ALTER TABLE take even as no-ops (an upgrade's bootstrap
      // otherwise deadlocks with the previous release's live writers). A
      // present object with another shape is refused, never replaced: a newer
      // release's definition is not downgraded and hand drift is surfaced.
      const catalog: CatalogClient = {
        query: async <T>(sql: string, params?: unknown[]) => ({ rows: await run<T>(sql, params ?? [], context) }),
      };
      const exec = async (statement: string) => { await run(statement, [], context); };
      const step = (object: string, action: SearchSchemaStep["action"]) => context?.onSchemaStep?.({ object, action });
      const drift = (detail: string) => new SearchIndexError("schema_missing", false, detail);
      // Deparse qualifies names only when they are off the caller's search_path.
      const qualifiers = [schema, trgmSchema, "pg_catalog"];
      const same = (actual: string, expected: string) =>
        canonicalSql(actual, qualifiers) === canonicalSql(expected, qualifiers);
      const label = `${schema}.${tableName}`;

      if (await namespaceExists(catalog, schema)) step(`schema ${schema}`, "present");
      else {
        await exec(`CREATE SCHEMA IF NOT EXISTS "${schema}"`);
        step(`schema ${schema}`, "created");
      }

      const kind = await relationKind(catalog, table);
      const tableCreated = kind === null;
      if (tableCreated) {
        await exec(`CREATE TABLE IF NOT EXISTS ${table} (
          org_id ${text}, workspace_id ${text}, ts_ms bigint NOT NULL,
          session_id ${text}, source ${text}, machine_id ${text}, kind ${text}, event_id ${text},
          type text NOT NULL, user_id text NOT NULL, actor_name text NOT NULL, actor_role text NOT NULL,
          subagent_id text NOT NULL, project_id text NOT NULL, task_title text NOT NULL,
          task_ref text NOT NULL, task_ref_id text NOT NULL,
          tags text[] NOT NULL, files_touched text[] NOT NULL,
          tool_name text NOT NULL, tool_status text NOT NULL, delivery_record_id text NOT NULL,
          content text NOT NULL, content_bytes integer NOT NULL,
          content_prefix_folded ${text}, task_title_folded ${text},
          fingerprint text NOT NULL, version bigint NOT NULL,
          indexed_at timestamptz NOT NULL DEFAULT now(),
          PRIMARY KEY (org_id, workspace_id, ${KEY})
        )`);
        step(`table ${label}`, "created");
      } else {
        if (kind !== "r" && kind !== "p") throw drift("table_shape_mismatch");
        if (!(await relationOwnedByCaller(catalog, table))) throw drift("owner_mismatch");
        const columns = await readColumns(catalog, table);
        const key = await primaryKeyColumns(catalog, table);
        if (columnMismatches(columns, TABLE_COLUMNS).length > 0 || JSON.stringify(key) !== JSON.stringify(PRIMARY_KEY))
          throw drift("table_shape_mismatch");
        step(`table ${label}`, "present");
      }

      const foldedColumn = (await readColumns(catalog, table)).get(FOLDED_COLUMN.name);
      if (foldedColumn === undefined) {
        await exec(`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS content_search_folded text COLLATE "C"`);
        step(`column ${label}.content_search_folded`, "created");
      } else if (!columnMatches(foldedColumn, FOLDED_COLUMN)) throw drift("column_shape_mismatch");
      else step(`column ${label}.content_search_folded`, "present");

      /** Created (and PUBLIC EXECUTE revoked) when absent; refused when present with another definition. */
      const ensureFunction = async (
        signature: string,
        create: string,
        want: { src: string; language: string; volatility: string; strict: boolean; parallel: string; returns: string },
      ) => {
        const found = await readFunction(catalog, signature);
        const revoke = `REVOKE EXECUTE ON FUNCTION ${signature} FROM PUBLIC`;
        if (found === null) {
          await exec(create);
          await exec(revoke);
          step(`function ${signature}`, "created");
          return;
        }
        if (!found.owned) throw drift("owner_mismatch");
        if (canonicalSql(found.src) !== canonicalSql(want.src) || found.language !== want.language ||
            found.volatility !== want.volatility || found.strict !== want.strict || found.parallel !== want.parallel ||
            found.returns !== want.returns || found.securityDefiner || found.returnsSet ||
            JSON.stringify(found.config) !== JSON.stringify(["search_path=pg_catalog"]))
          throw drift("function_definition_mismatch");
        if (found.publicExecute) {
          await exec(revoke);
          step(`function ${signature}`, "repaired");
        } else step(`function ${signature}`, "present");
      };

      const vectorBody = `
           SELECT setweight(to_tsvector('pg_catalog.simple', left(title, ${SEARCH_CONTENT_CHARS})), 'A')
               || setweight(to_tsvector('pg_catalog.simple', left(body, ${SEARCH_CONTENT_CHARS})), 'B')
               || setweight(to_tsvector('pg_catalog.simple', left(regexp_replace(
                    tool || ' ' || array_to_string(files, ' ') || ' ' || array_to_string(labels, ' '),
                    '[^[:alnum:]]+', ' ', 'g'), ${SEARCH_CONTENT_CHARS})), 'C')
           `;
      await ensureFunction(
        `${vectorFunction}(text,text,text,text[],text[])`,
        `CREATE OR REPLACE FUNCTION ${vectorFunction}(body text, title text, tool text, files text[], labels text[])
           RETURNS tsvector LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $vector$${vectorBody}$vector$`,
        { src: vectorBody, language: "sql", volatility: "i", strict: true, parallel: "s", returns: "tsvector" },
      );

      // Identity, not just shape: each deparsed definition below must also
      // depend on exactly the expected non-pg_catalog objects (catalog, OID).
      const vectorRef = await functionRef(catalog, `${vectorFunction}(text,text,text,text[],text[])`);
      const sameRefs = async (kind: "pg_class" | "pg_trigger" | "pg_attrdef", oid: string | null, want: readonly (string | null)[]) =>
        oid !== null && !want.includes(null) &&
        JSON.stringify(await externalDependencies(catalog, kind, oid)) === JSON.stringify([...want].sort());
      const vectorExpr = `${vectorFunction}(content, task_title, tool_name, files_touched, tags)`;
      const vectorColumn = (await readColumns(catalog, table)).get(vector);
      if (vectorColumn === undefined) {
        await exec(`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${vector} tsvector GENERATED ALWAYS AS
           (${vectorExpr}) STORED`);
        step(`column ${label}.${vector}`, "created");
      } else if (vectorColumn.type !== "tsvector" || vectorColumn.generated !== "s" || !same(vectorColumn.expr ?? "", vectorExpr) ||
                 !(await sameRefs("pg_attrdef", vectorColumn.defOid, [vectorRef])))
        throw drift("column_shape_mismatch");
      else step(`column ${label}.${vector}`, "present");

      const invalidateBody = `
           BEGIN
             NEW.content_search_folded := NULL;
             RETURN NEW;
           END;
           `;
      await ensureFunction(
        `${invalidateFunction}()`,
        `CREATE OR REPLACE FUNCTION ${invalidateFunction}()
           RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $invalidate$${invalidateBody}$invalidate$`,
        { src: invalidateBody, language: "plpgsql", volatility: "v", strict: false, parallel: "u", returns: "trigger" },
      );

      // Written exactly as pg_get_triggerdef prints it (fully parenthesized,
      // implicit ::text casts, `x IS NOT DISTINCT FROM y` as
      // NOT (x IS DISTINCT FROM y)), so the one text both creates the trigger
      // and is compared token for token with its deparse, grouping and
      // literals included. The migration's spelling stores the same expression.
      const triggerDef = `CREATE TRIGGER invalidate_transcript_search_folded
           BEFORE UPDATE OF content ON ${table} FOR EACH ROW
           WHEN (((old.content_search_folded IS NOT NULL)
                 AND (NOT (old.content_search_folded IS DISTINCT FROM new.content_search_folded))
                 AND ("left"(old.content, ${SEARCH_CONTENT_CHARS}) IS DISTINCT FROM "left"(new.content, ${SEARCH_CONTENT_CHARS}))
                 AND (current_setting('bulls96_write.search_folded'::text, true) IS DISTINCT FROM 'on'::text)))
           EXECUTE FUNCTION ${invalidateFunction}()`;
      const invalidateRef = await functionRef(catalog, `${invalidateFunction}()`);
      const trigger = await readTrigger(catalog, table, "invalidate_transcript_search_folded");
      if (trigger === null) {
        await exec(triggerDef.replace(/^CREATE TRIGGER /, "CREATE OR REPLACE TRIGGER "));
        step(`trigger ${label}.invalidate_transcript_search_folded`, "created");
      } else if (trigger.enabled !== "O" || !same(trigger.def, triggerDef) || `pg_proc:${trigger.fn}` !== invalidateRef ||
                 !(await sameRefs("pg_trigger", trigger.oid, [invalidateRef])))
        throw drift("trigger_definition_mismatch");
      else step(`trigger ${label}.invalidate_transcript_search_folded`, "present");

      // [name, creating body, the body as pg_get_indexdef prints it]: the
      // deparsed form keeps its grouping and casts, and is compared token for
      // token (canonicalSql), so a changed predicate or expression is drift.
      const indexes: readonly (readonly [string, string, string])[] = [
        [`${tableName}_search_folded_trgm`, `USING gin ((${folded}) ${ops})`,
          `USING gin (COALESCE(content_search_folded, content_prefix_folded) ${ops})`],
        [`${tableName}_search_fold_pending`, `USING btree (org_id, workspace_id, ${KEY}) WHERE ${legacy}`,
          `USING btree (org_id, workspace_id, ${KEY}) WHERE ((content_search_folded IS NULL) AND (char_length(content) > ${LEGACY_CONTENT_PREFIX_CHARS}))`],
        [`${tableName}_search_vector_gin`, `USING gin (${vector})`, `USING gin (${vector})`],
        [`${tableName}_session_idx`, `USING btree (org_id, workspace_id, session_id, ${KEY})`,
          `USING btree (org_id, workspace_id, session_id, ${KEY})`],
        [`${tableName}_scope_idx`, `USING btree (org_id, workspace_id, source, session_id)`,
          `USING btree (org_id, workspace_id, source, session_id)`],
        [`${tableName}_content_trgm`, `USING gin (content_prefix_folded ${ops})`, `USING gin (content_prefix_folded ${ops})`],
        [`${tableName}_title_trgm`, `USING gin (task_title_folded ${ops})`, `USING gin (task_title_folded ${ops})`],
      ];
      const trgmRef = await opclassRef(catalog, trgmSchema, "gin_trgm_ops", "gin");
      for (const [name, body, deparsed] of indexes) {
        const def = `CREATE INDEX "${name}" ON ${table} ${deparsed}`;
        const wantRefs = deparsed.includes(ops) ? [trgmRef] : [];
        const probe = await readIndex(catalog, `"${schema}"."${name}"`, table);
        if (probe.state === "absent") {
          await exec(`CREATE INDEX IF NOT EXISTS "${name}" ON ${table} ${body}`);
          step(`index ${schema}.${name}`, "created");
        } else if (probe.state !== "index" || !probe.onTable || !same(probe.def, def) ||
                   !(await sameRefs("pg_class", probe.oid, wantRefs))) throw drift("index_definition_mismatch");
        else if (!probe.valid || !probe.ready) throw drift("index_invalid");
        else step(`index ${schema}.${name}`, "present");
      }

      // Forced RLS binds the owner too; the policy is created once and then
      // verified exactly, so a tampered or added policy refuses the bootstrap.
      // Each flag is set only while it is off (ALTER TABLE takes ACCESS
      // EXCLUSIVE even when the flag already holds).
      const tenantExpr = `org_id=current_setting('bulls96_read.org_id',true) AND workspace_id=current_setting('bulls96_read.workspace_id',true)`;
      const fixed = tableCreated ? "created" : "repaired";
      const security = await rowSecurity(catalog, table);
      if (security?.enabled === true) step(`row security ${label}`, "present");
      else {
        await exec(`ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY`);
        step(`row security ${label}`, fixed);
      }
      if (security?.forced === true) step(`forced row security ${label}`, "present");
      else {
        await exec(`ALTER TABLE ${table} FORCE ROW LEVEL SECURITY`);
        step(`forced row security ${label}`, fixed);
      }
      if (await policyExists(catalog, table, "tenant_only")) step(`policy ${label}.tenant_only`, "present");
      else {
        await exec(`DO $policy$ BEGIN
          IF NOT EXISTS(SELECT 1 FROM pg_policies WHERE schemaname='${schema}' AND tablename='${tableName}' AND policyname='tenant_only') THEN
            CREATE POLICY tenant_only ON ${table} USING(${tenantExpr}) WITH CHECK(${tenantExpr});
          END IF;
        END $policy$`);
        step(`policy ${label}.tenant_only`, fixed);
      }
      const flags = await run<{ enabled: boolean; forced: boolean }>(
        `SELECT relrowsecurity AS enabled, relforcerowsecurity AS forced FROM pg_class WHERE oid=$1::regclass`,
        [table],
        context,
      );
      const policies = await run<{ name: string; command: string; roles: string; permissive: boolean; qual: string | null; check: string | null }>(
        `SELECT polname AS name, polcmd::text AS command, polroles::text AS roles, polpermissive AS permissive,
                pg_get_expr(polqual, polrelid) AS qual, pg_get_expr(polwithcheck, polrelid) AS check
           FROM pg_policy WHERE polrelid=$1::regclass`,
        [table],
        context,
      );
      const normalize = (value: string) => value.replace(/\s+|::text|\(|\)/g, "");
      const expected = normalize(tenantExpr);
      const [policy] = policies;
      if (!flags[0]?.enabled || !flags[0].forced || policies.length !== 1 || policy!.name !== "tenant_only" ||
          policy!.command !== "*" || policy!.roles !== "{0}" || !policy!.permissive ||
          normalize(policy!.qual ?? "") !== expected || normalize(policy!.check ?? "") !== expected)
        throw new SearchIndexError("schema_missing", false, "tenant_policy_mismatch");
    },

    async upsert(docs, context) {
      if (docs.length > MAX_UPSERT_BATCH) throw new SearchIndexError("invalid_argument");
      if (docs.length === 0) return { written: 0 };
      for (const doc of docs) assertDocument(doc);
      // One row per key (the newest version) so ON CONFLICT touches a row once.
      const newest = new Map<string, SearchEventDocument>();
      for (const doc of docs) {
        const key = JSON.stringify([doc.orgId, doc.workspaceId, doc.tsMs, doc.sessionId, doc.source, doc.machineId, doc.kind, doc.eventId]);
        const held = newest.get(key);
        if (!held || held.version <= doc.version) newest.set(key, doc);
      }
      // The policy admits one tenant per statement: one statement per tenant.
      const byTenant = new Map<string, { tenant: SearchTenant; records: ReturnType<typeof toRecord>[] }>();
      for (const doc of newest.values()) {
        const key = JSON.stringify([doc.orgId, doc.workspaceId]);
        const group = byTenant.get(key) ?? { tenant: { orgId: doc.orgId, workspaceId: doc.workspaceId }, records: [] };
        group.records.push(toRecord(doc));
        byTenant.set(key, group);
      }
      const assign = [...COLUMNS.slice(8), "content", "content_bytes", "content_prefix_folded", "content_search_folded", "task_title_folded", "fingerprint", "version"]
        .map((c) => `${c} = excluded.${c}`)
        .join(", ");
      let written = 0;
      for (const { tenant, records } of byTenant.values()) {
        const rows = await run<{ n: string | number }>(
          `WITH producer AS MATERIALIZED (
             SELECT set_config('bulls96_write.search_folded', 'on', true)
           ), input AS (
             SELECT x.* FROM producer CROSS JOIN jsonb_to_recordset($1::jsonb) AS x(
               org_id text, workspace_id text, ts_ms bigint, session_id text, source text, machine_id text,
               kind text, event_id text, type text, user_id text, actor_name text, actor_role text,
               subagent_id text, project_id text, task_title text, task_ref text, task_ref_id text,
               tags jsonb, files_touched jsonb, tool_name text, tool_status text, delivery_record_id text,
               content text, content_bytes integer, content_prefix_folded text, content_search_folded text, task_title_folded text,
               fingerprint text, version bigint)
           ), written AS (
             INSERT INTO ${table} (${COLUMNS.join(", ")}, content, content_bytes, content_prefix_folded, content_search_folded, task_title_folded, fingerprint, version, indexed_at)
             SELECT ${COLUMNS.map((c) => (c === "tags" || c === "files_touched" ? `ARRAY(SELECT jsonb_array_elements_text(${c}))` : c)).join(", ")},
                    content, content_bytes, content_prefix_folded, content_search_folded, task_title_folded, fingerprint, version, now()
               FROM input
             ON CONFLICT (org_id, workspace_id, ${KEY}) DO UPDATE SET ${assign}, indexed_at = now()
               WHERE ${table}.version <= excluded.version
             RETURNING 1
           )
           SELECT count(*) AS n FROM written`,
          [JSON.stringify(records)],
          context,
          tenant,
        );
        written += Number(rows[0]?.n ?? 0);
      }
      return { written };
    },

    async deleteEvents(tenant, positions, context) {
      assertTenant(tenant);
      if (positions.length > MAX_UPSERT_BATCH) throw new SearchIndexError("invalid_argument");
      if (positions.length === 0) return { deleted: 0 };
      for (const p of positions) assertPosition(p);
      const match = `t.org_id = $1 AND t.workspace_id = $2 AND t.ts_ms = x.ts_ms AND t.session_id = x.session_id
             AND t.source = x.source AND t.machine_id = x.machine_id AND t.kind = x.kind AND t.event_id = x.event_id`;
      const positionsOf = `jsonb_to_recordset($3::jsonb) AS x(
             ts_ms bigint, session_id text, source text, machine_id text, kind text, event_id text)`;
      const rows = await run<{ bound: boolean; present: string | number; deleted: string | number }>(
        `WITH present AS (
           SELECT count(*) AS n FROM ${table} t WHERE EXISTS (SELECT 1 FROM ${positionsOf} WHERE ${match})
         ), gone AS (
           DELETE FROM ${table} t USING ${positionsOf} WHERE ${match}
           RETURNING 1)
         SELECT ${BOUND("$1", "$2")} AS bound, (SELECT n FROM present) AS present, (SELECT count(*) FROM gone) AS deleted`,
        [
          tenant.orgId,
          tenant.workspaceId,
          JSON.stringify(
            positions.map((p) => ({
              ts_ms: p.tsMs,
              session_id: p.sessionId,
              source: p.source,
              machine_id: p.machineId,
              kind: p.kind,
              event_id: p.eventId,
            })),
          ),
        ],
        context,
        tenant,
      );
      return { deleted: checkDeleted(rows[0]) };
    },

    async eraseScope(scope, context) {
      assertScope(scope);
      // Erasure must never report success while scope rows remain: the delete
      // checks its own binding and count, then the same tenant context
      // confirms that no row of the scope is left (a concurrent writer's row
      // fails it, retryably, for the caller to erase again).
      const where = `org_id = $1 AND workspace_id = $2 AND source = $3 AND session_id = ANY($4::text[])`;
      const params = [scope.orgId, scope.workspaceId, scope.source, [...scope.sessionIds]];
      await asTenant(scope, context, async (client) => {
        const { rows } = await client.query<{ bound: boolean; present: string | number; deleted: string | number }>(
          `WITH present AS (SELECT count(*) AS n FROM ${table} WHERE ${where}),
                gone AS (DELETE FROM ${table} WHERE ${where} RETURNING 1)
           SELECT ${BOUND("$1", "$2")} AS bound, (SELECT n FROM present) AS present, (SELECT count(*) FROM gone) AS deleted`,
          params,
        );
        checkDeleted(rows[0]);
        const left = await client.query<{ bound: boolean; n: string | number }>(
          `SELECT ${BOUND("$1", "$2")} AS bound, count(*) AS n FROM ${table} WHERE ${where}`,
          params,
        );
        if (left.rows[0]?.bound !== true) throw new SearchIndexError("unavailable", false, "tenant_unbound");
        if (Number(left.rows[0].n) !== 0) throw new SearchIndexError("unavailable", true, "delete_incomplete");
      });
    },

    async scanFingerprints(scope: SearchScope, options, context) {
      assertScope(scope);
      if (!Number.isSafeInteger(options.fromMs) || !Number.isInteger(options.limit) || options.limit < 1) {
        throw new SearchIndexError("invalid_argument");
      }
      const rows = await run<Row & { fingerprint: string }>(
        `SELECT workspace_id, ${KEY}, fingerprint FROM ${table}
          WHERE org_id = $1 AND workspace_id = $2 AND source = $3 AND session_id = ANY($4::text[]) AND ts_ms >= $5
          ORDER BY ${KEY} LIMIT $6`,
        [scope.orgId, scope.workspaceId, scope.source, [...scope.sessionIds], options.fromMs, options.limit + 1],
        context,
        scope,
      );
      const truncated = rows.length > options.limit;
      return {
        truncated,
        rows: rows.slice(0, options.limit).map(
          (r): SearchFingerprint => ({
            tsMs: Number(r.ts_ms),
            sessionId: r.session_id,
            source: r.source,
            machineId: r.machine_id,
            kind: r.kind,
            eventId: r.event_id,
            workspaceId: r.workspace_id,
            fingerprint: r.fingerprint,
          }),
        ),
      };
    },

    async scanFingerprintsPage(scope: SearchScope, options, context) {
      assertScope(scope);
      assertScanPage(options);
      // scanFingerprints' predicate and order, one keyset page: (KEY) > (after) on the
      // primary key's order, limit + 1 rows to tell whether another page exists.
      const after = options.after;
      const rows = await run<Row & { fingerprint: string }>(
        `SELECT workspace_id, ${KEY}, fingerprint FROM ${table}
          WHERE org_id = $1 AND workspace_id = $2 AND source = $3 AND session_id = ANY($4::text[]) AND ts_ms >= $5${
            after ? ` AND (${KEY}) > ($7, $8, $9, $10, $11, $12)` : ""}
          ORDER BY ${KEY} LIMIT $6`,
        [
          scope.orgId, scope.workspaceId, scope.source, [...scope.sessionIds], options.fromMs, options.limit + 1,
          ...(after ? [after.tsMs, after.sessionId, after.source, after.machineId, after.kind, after.eventId] : []),
        ],
        context,
        scope,
      );
      const page = rows.slice(0, options.limit).map(
        (r): SearchFingerprint => ({
          tsMs: Number(r.ts_ms),
          sessionId: r.session_id,
          source: r.source,
          machineId: r.machine_id,
          kind: r.kind,
          eventId: r.event_id,
          workspaceId: r.workspace_id,
          fingerprint: r.fingerprint,
        }),
      );
      return rows.length > options.limit ? { rows: page, next: positionOf(page[page.length - 1]!) } : { rows: page };
    },

    async backfillFoldedContent(tenant, context) {
      assertTenant(tenant);
      return asTenant(tenant, context, async (client) => {
        // Select and update in the same transaction, holding the row lock.
        // A concurrent delete either wins first or removes the updated row.
        const { rows } = await client.query<Pick<Row, "ts_ms" | "session_id" | "source" | "machine_id" | "kind" | "event_id" | "content">>(
          `SELECT ${KEY}, left(content, ${SEARCH_CONTENT_CHARS}) AS content FROM ${table}
            WHERE org_id = $1 AND workspace_id = $2 AND ${legacy}
            ORDER BY ${KEY} LIMIT 32 FOR UPDATE`, [tenant.orgId, tenant.workspaceId],
        );
        if (rows.length === 0) return 0;
        const foldedRows = rows.map(row => ({ ...row, content: row.content.toLowerCase() }));
        await client.query(
          `UPDATE ${table} t SET content_search_folded = x.content
             FROM jsonb_to_recordset($3::jsonb) AS x(ts_ms bigint, session_id text, source text,
               machine_id text, kind text, event_id text, content text)
            WHERE t.org_id = $1 AND t.workspace_id = $2
              AND (t.ts_ms, t.session_id, t.source, t.machine_id, t.kind, t.event_id)
                = (x.ts_ms, x.session_id, x.source, x.machine_id, x.kind, x.event_id)`,
          [tenant.orgId, tenant.workspaceId, JSON.stringify(foldedRows)],
        );
        return rows.length;
      });
    },

    async query(query: SearchQuery, context): Promise<SearchPage> {
      assertQuery(query);
      const params: unknown[] = [query.tenant.orgId, query.tenant.workspaceId];
      const bind = (v: unknown) => {
        params.push(v);
        return `$${params.length}`;
      };
      const where = ["org_id = $1", "workspace_id = $2"];
      if (query.sessionId !== undefined) where.push(`session_id = ${bind(query.sessionId)}`);
      // One bound text[] (never interpolated); composes with session_id above, so an
      // excluded sessionId answers no rows.
      if (query.excludeSessionIds !== undefined && query.excludeSessionIds.length > 0)
        where.push(`session_id <> ALL(${bind([...query.excludeSessionIds])}::text[])`);
      if (query.source !== undefined) where.push(`source = ${bind(query.source)}`);
      if (query.kind !== undefined) where.push(`kind = ${bind(query.kind)}`);
      if (query.projectId !== undefined) where.push(`project_id = ${bind(query.projectId)}`);
      if (query.actorName !== undefined) where.push(`actor_name = ${bind(query.actorName)}`);
      if (query.sinceMs !== undefined) where.push(`ts_ms >= ${bind(query.sinceMs)}`);
      if (query.untilMs !== undefined) where.push(`ts_ms <= ${bind(query.untilMs)}`);
      const eligible = where.join(" AND ");
      const ranked = query.mode === "relevance";
      const exact = !ranked && query.q !== undefined;
      let score = "NULL::real";
      if (ranked) {
        const terms = `websearch_to_tsquery('pg_catalog.simple', ${bind(query.q)})`;
        where.push(`${vector} @@ ${terms}`);
        score = `ts_rank_cd(${vector}, ${terms})`;
      } else if (exact) {
        const needle = bind(likeLiteral(query.q!.toLowerCase()));
        where.push(`(${folded} LIKE ${needle} ESCAPE '\\' OR task_title_folded LIKE ${needle} ESCAPE '\\')`);
      }
      const dir = query.order === "asc" ? "ASC" : "DESC";
      const order = KEY.split(", ").map((c) => `${c} ${dir}`).join(", ");
      const content =
        query.maxContentChars === undefined ? "content" : `left(content, ${bind(query.maxContentChars)}::integer)`;
      const limit = bind(query.limit + 1);
      let keyset = "";
      if (query.cursor) {
        const after = query.cursor;
        const tuple = [after.tsMs, after.sessionId, after.source, after.machineId, after.kind, after.eventId].map(bind).join(", ");
        const timeKey = `(${KEY}) ${query.order === "asc" ? ">" : "<"} (${tuple})`;
        if (ranked) {
          const previousScore = `${bind(after.score)}::real`;
          keyset = `WHERE score < ${previousScore} OR (score = ${previousScore} AND ${timeKey})`;
        } else keyset = `WHERE ${timeKey}`;
      }
      const ordered = `${ranked ? "score DESC, " : ""}${order}`;
      const select = `SELECT * FROM (
         SELECT ${COLUMNS.join(", ")}, ${content} AS content, ${score} AS score
           FROM ${table} WHERE ${where.join(" AND ")}
       ) matched ${keyset}`;
      // Check the indexed backfill marker in the same snapshot as the page.
      // A synthetic null row distinguishes an empty page from an unready tenant.
      const sql = exact ? `WITH pending AS MATERIALIZED (
        SELECT EXISTS(SELECT 1 FROM ${table} WHERE ${eligible} AND ${legacy}) AS needs_backfill
      )
      SELECT page.*, pending.needs_backfill FROM pending LEFT JOIN LATERAL (
        ${select}${keyset ? " AND " : " WHERE "}NOT pending.needs_backfill ORDER BY ${ordered} LIMIT ${limit}
      ) page ON true ORDER BY ${ordered}` : `${select} ORDER BY ${ordered} LIMIT ${limit}`;
      const rows = await run<Row & { score: number | null; needs_backfill?: boolean }>(sql, params, context, query.tenant);
      if (rows[0]?.needs_backfill === true) throw new SearchIndexError("unavailable", true, "folded_content_backfill_required");
      const hits = rows.filter(row => row.org_id !== null).map((row): SearchHit => {
        const hit = toHit(row);
        if (!ranked) return hit;
        if (!validSearchScore(row.score)) throw new SearchIndexError("unavailable", false, "bad_score");
        return { ...hit, score: row.score };
      });
      if (hits.length <= query.limit) return { hits };
      hits.pop();
      return { hits, next: searchCursorOf(hits[hits.length - 1]!) };
    },

    async health(context): Promise<SearchIndexHealth> {
      try {
        const rows = await run<{ present: boolean }>(
          `SELECT to_regclass($1) IS NOT NULL AS present`,
          [`${schema}.${tableName}`],
          context,
        );
        return rows[0]?.present ? { ok: true, code: "ok" } : { ok: false, code: "schema_missing" };
      } catch {
        return { ok: false, code: "unreachable" };
      }
    },
  };
}

