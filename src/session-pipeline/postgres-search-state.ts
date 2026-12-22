/** Content-free portable index completeness. Explicit owner bootstrap only;
 * never initialized by a service implicitly. ensureSchema's only GRANTs are the
 * read API role's read-only access (schema USAGE, the nine projection_state
 * columns partials reads, and SELECT on transcript_events), issued when that role exists.
 * Readers compare the recorded metadata epoch with current pointer-derived
 * directory readiness, so a failed first pass or newer pointer cannot look
 * complete merely because an older pass once succeeded. */
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { TenantRunner } from "../session-read-api/liveness.ts";
import type { SearchProjectionState } from "./search-adapter.ts";

/** A pg_policy-shaped row, as read from pg_policy or pg_policies. */
export interface TenantPolicyRow {
  name: string;
  command: string;
  /** "{0}" for TO PUBLIC, else the comma-joined grantee list. */
  roles: string;
  permissive: boolean;
  qual: string | null;
  check: string | null;
}

const normalizePolicyExpr = (value: string): string => value.replace(/\s+|::text|\(|\)/g, "");

/** The exact tenant gate: one permissive FOR ALL TO PUBLIC tenant_only policy binding both GUCs. */
export function isTenantOnlyPolicy(row: TenantPolicyRow): boolean {
  const expected = normalizePolicyExpr("org_id=current_setting('bulls96_read.org_id',true) AND workspace_id=current_setting('bulls96_read.workspace_id',true)");
  return (
    row.name === "tenant_only" &&
    row.command === "*" &&
    row.roles === "{0}" &&
    row.permissive &&
    normalizePolicyExpr(row.qual ?? "") === expected &&
    normalizePolicyExpr(row.check ?? "") === expected
  );
}

/**
 * The lag-safe columns (SEARCH_INDEX_LAG_CERTIFY, lag-certify.ts). ensureSchema adds them (owner bootstrap); the
 * writer reads and writes them only with `lagCertify`, which refuses to start without them (assertLagCertifySchema).
 *   last_complete_epoch / last_complete_at / last_complete_sources: the newest COMPLETE pass, kept when a later pass
 *     records the scope incomplete: its directory epoch, its time, and {v: 2, canonical, sources: {manifest_key:
 *     [manifest key, content_sha256 hex]}} of the live pointers it covered (LAG_SOURCES_FORMAT). A complete record
 *     replaces them.
 *   lag_safe_epoch / lag_safe_at: the directory epoch the certifier proved to differ from last_complete_epoch only by
 *     plain appends, and when. Cleared by every complete record.
 */
export const LAG_CERTIFY_COLUMNS = ["last_complete_epoch", "last_complete_at", "last_complete_sources", "lag_safe_epoch", "lag_safe_at"] as const;
/**
 * The format of last_complete_sources. Version 2 keys the pointers by manifest key (pointer identity): one canonical
 * session can have several live pointers on one machine, which the first, machine-keyed format collapsed. A stored
 * value of any other format (the machine-keyed one has no `v`) is never read as a complete pass (lastComplete: null),
 * never certified against (certify), and an incomplete record clears any lag-safe certificate it carries: such a
 * scope is re-certified only after a new complete pass, never trusted.
 */
export const LAG_SOURCES_FORMAT = 2;

/**
 * SQL: the live pointers of canonical session `canonical` (a SQL expression; $2..$4 are org, workspace, harness) as
 * {manifest_key: [manifest_key, content_sha256 hex]}, or NULL when two live pointers share a manifest key or one has
 * no key (the map would not stand for every pointer: fails closed, as NULL never equals a map).
 */
const livePointerSources = (canonical: string) => `(SELECT CASE WHEN count(*) = count(DISTINCT p.manifest_key)
    THEN coalesce(jsonb_object_agg(p.manifest_key, jsonb_build_array(p.manifest_key, encode(p.content_sha256,'hex'))) FILTER (WHERE p.manifest_key IS NOT NULL),'{}'::jsonb) END
    FROM sessions.session_index p
   WHERE p.org_id=$2 AND p.workspace_id=$3 AND p.harness=$4 AND p.deleted_at IS NULL
     AND coalesce(p.canonical_session_id,p.session_id)=${canonical})`;

/** What the read API may read of them (never the sources). */
export const LAG_CERTIFY_READ_COLUMNS = ["updated_at", "last_complete_epoch", "last_complete_at", "lag_safe_epoch", "lag_safe_at"] as const;

/** The newest complete pass of a scope (LAG_CERTIFY_COLUMNS). */
export interface LastComplete {
  epoch: string;
  at: Date;
  canonicalId: string;
  /** manifest_key -> [manifest key, content_sha256 hex] (lag-certify.ts PointerSources). */
  sources: Record<string, [string, string]>;
  /** The directory epoch this pass is already certified lag-safe for (lag_safe_epoch), if any. */
  lagSafeEpoch?: string | null;
}

export function postgresSearchState(options: { reader?: TenantRunner; backendId: string; fromMs: number; schema?: string; lagCertify?: boolean }): SearchProjectionState & {
  ensureSchema(owner: SqlExecutor): Promise<void>;
  /** lagCertify only: the newest complete pass of the scope, or null. Run in a tenant transaction. */
  lastComplete?(tx: SqlExecutor, scope: { orgId: string; workspaceId: string; harness: string; sessionId: string }): Promise<LastComplete | null>;
  /**
   * lagCertify only: record `epoch` lag-safe when the scope's newest complete pass is still `lastEpoch`, the
   * directory epoch is still `epoch`, and the live pointers are still exactly `sources` (key -> key, digest): the
   * epoch moves on any revision, key, tombstone or canonical change, and the digest check covers the rest. True when
   * written.
   */
  certify?(tx: SqlExecutor, scope: { orgId: string; workspaceId: string; harness: string; sessionId: string }, lastEpoch: string, epoch: string, sources: Record<string, [string, string]>): Promise<boolean>;
  /**
   * lagCertify only (D2, lag-certify.ts): a pass that completed for the pointers it READ (`read`: their directory epoch
   * and digests), whose pointers have since only appended plain inserts (`now`, proved by the caller), is recorded
   * complete at the read epoch with the read digests, and certified lag-safe for `now` in the same statement. Written
   * only while the directory epoch and the live pointers are still exactly `now`. True when written; false leaves
   * the row as it was (the caller records the pass incomplete as before).
   */
  recordLagged?(tx: SqlExecutor, scope: { orgId: string; workspaceId: string; harness: string; sessionId: string },
    value: { revision: number; rows: number; at: Date; canonicalSessionId: string },
    read: { epoch: string; sources: Record<string, [string, string]> }, now: { epoch: string; sources: Record<string, [string, string]> }): Promise<boolean>;
} {
  const schema = options.schema ?? "search_index";
  const { backendId, fromMs, reader } = options;
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema) || !/^[a-zA-Z0-9._-]{1,128}$/.test(options.backendId) || !Number.isSafeInteger(options.fromMs) || options.fromMs < 0) throw new Error("search state configuration invalid");
  const table = `"${schema}".projection_state`;
  return {
    async ensureSchema(owner) {
      await owner.query(`CREATE SCHEMA IF NOT EXISTS "${schema}"`);
      await owner.query(`CREATE TABLE IF NOT EXISTS ${table} (
        backend_id text NOT NULL, org_id text NOT NULL, workspace_id text NOT NULL,
        source text NOT NULL, session_id text NOT NULL, canonical_session_id text NOT NULL,
        source_epoch bigint NOT NULL, coverage_from_ms bigint NOT NULL,
        revision bigint NOT NULL CHECK(revision>=0), row_count bigint NOT NULL CHECK(row_count>=0),
        complete boolean NOT NULL, updated_at timestamptz NOT NULL,
        PRIMARY KEY(backend_id,org_id,workspace_id,source,session_id)
      )`);
      // SEARCH_INDEX_LAG_CERTIFY (LAG_CERTIFY_COLUMNS): nullable, so every existing writer and reader is unaffected.
      await owner.query(`ALTER TABLE ${table}
        ADD COLUMN IF NOT EXISTS last_complete_epoch bigint, ADD COLUMN IF NOT EXISTS last_complete_at timestamptz,
        ADD COLUMN IF NOT EXISTS last_complete_sources jsonb, ADD COLUMN IF NOT EXISTS lag_safe_epoch bigint,
        ADD COLUMN IF NOT EXISTS lag_safe_at timestamptz`);
      await owner.query(`ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY`);
      await owner.query(`ALTER TABLE ${table} FORCE ROW LEVEL SECURITY`);
      await owner.query(`DO $policy$ BEGIN
        IF NOT EXISTS(SELECT 1 FROM pg_policies WHERE schemaname='${schema}' AND tablename='projection_state' AND policyname='tenant_only') THEN
          CREATE POLICY tenant_only ON ${table}
            USING(org_id=current_setting('bulls96_read.org_id',true) AND workspace_id=current_setting('bulls96_read.workspace_id',true))
            WITH CHECK(org_id=current_setting('bulls96_read.org_id',true) AND workspace_id=current_setting('bulls96_read.workspace_id',true));
        END IF;
      END $policy$`);
      const { rows } = await owner.query<{ name: string; command: string; roles: string; permissive: boolean; qual: string | null; check: string | null }>(
        `SELECT polname AS name,polcmd::text AS command,
          CASE WHEN polroles = '{0}' THEN '{0}'
               ELSE (SELECT string_agg(r.rolname, ',' ORDER BY r.rolname) FROM pg_roles r WHERE r.oid = ANY(polroles)) END AS roles,
          polpermissive AS permissive,
          pg_get_expr(polqual,polrelid) AS qual,pg_get_expr(polwithcheck,polrelid) AS check
         FROM pg_policy WHERE polrelid=$1::regclass`, [table]);
      const tenant = rows.find((r) => r.name === "tenant_only");
      if (!tenant || !isTenantOnlyPolicy(tenant)) throw new Error("search state tenant policy mismatch");
      // Exactly one policy may exist: a writer-targeted extra (the removed
      // search_consumer_trusted policy, or any other) would both collide
      // with #330's exact-one-policy check and widen the tenant gate, so it
      // fails closed here. The writer binds the tenant GUCs per scope
      // instead (every search write runs inside a tenant transaction).
      if (rows.length !== 1) throw new Error("search state tenant policy mismatch");
      const readRole = await owner.query<{ present: boolean }>(
        "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='bulls96_read_api') AS present",
      );
      if (readRole.rows[0]?.present) {
        const eventTable = `"${schema}".transcript_events`;
        const eventRelation = await owner.query<{ present: boolean; enabled: boolean | null; forced: boolean | null }>(
          `SELECT to_regclass($1) IS NOT NULL AS present,
                  c.relrowsecurity AS enabled,c.relforcerowsecurity AS forced
             FROM (SELECT to_regclass($1) AS oid) r
             LEFT JOIN pg_class c ON c.oid=r.oid`,
          [eventTable],
        );
        if (eventRelation.rows[0]?.present) {
          const eventPolicies = await owner.query<TenantPolicyRow>(
            `SELECT polname AS name,polcmd::text AS command,
              CASE WHEN polroles = '{0}' THEN '{0}'
                   ELSE (SELECT string_agg(r.rolname, ',' ORDER BY r.rolname) FROM pg_roles r WHERE r.oid = ANY(polroles)) END AS roles,
              polpermissive AS permissive,
              pg_get_expr(polqual,polrelid) AS qual,pg_get_expr(polwithcheck,polrelid) AS check
             FROM pg_policy WHERE polrelid=$1::regclass`,
            [eventTable],
          );
          if (eventRelation.rows[0]?.enabled !== true || eventRelation.rows[0]?.forced !== true ||
              eventPolicies.rows.length !== 1 || !isTenantOnlyPolicy(eventPolicies.rows[0]!))
            throw new Error("search state event tenant policy mismatch");
        }
        // The read API's completeness check (partials) reads this table as bulls96_read_api, under the
        // tenant_only policy above. This schema is created here at consumer start, after the role
        // bootstrap has run, so the grant lives here. Without it every /events read is a 503
        // ("permission denied for schema"). Only the columns partials reads; no writes. If the events
        // table exists, its SELECT grant is issued only after its forced tenant_only policy verifies.
        await owner.query(`GRANT USAGE ON SCHEMA "${schema}" TO bulls96_read_api`);
        await owner.query(`GRANT SELECT (backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,complete,
          ${LAG_CERTIFY_READ_COLUMNS.join(",")})
          ON ${table} TO bulls96_read_api`);
        if (eventRelation.rows[0]?.present)
          await owner.query(`GRANT SELECT ON ${eventTable} TO bulls96_read_api`);
      }
    },
    async fromMs() { return fromMs; },
    async record(tx, scope, value) {
      if (![value.revision, value.rows, value.at.getTime()].every(n => Number.isSafeInteger(n) && n >= 0)) throw new Error("search state record invalid");
      await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [scope.orgId, scope.workspaceId]);
      if (options.lagCertify) {
        // A complete record supersedes the certificate. An incomplete one keeps it only while the stored pass is of the
        // current format (LAG_SOURCES_FORMAT) and of the canonical id this pass records under: after a canonical change
        // the certificate was proved for another directory row, whose epoch counter the new one can equal.
        const lagSafeVoid = `excluded.complete OR ${table}.last_complete_sources->>'v' IS DISTINCT FROM '${LAG_SOURCES_FORMAT}'
            OR ${table}.last_complete_sources->>'canonical' IS DISTINCT FROM excluded.canonical_session_id`;
        // The epoch and the live pointers come from the same snapshot the pass recorded under: any pointer change
        // since the pass read its manifests moved the epoch, and the pass would not be recording complete.
        await tx.query(`INSERT INTO ${table}(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at,
            last_complete_epoch,last_complete_at,last_complete_sources)
          SELECT $1,$2,$3,$4,$5,$6,e.epoch,$7,$8,$9,$10,$11,
            CASE WHEN $10 THEN e.epoch END, CASE WHEN $10 THEN $11::timestamptz END,
            CASE WHEN $10 THEN jsonb_build_object('v',${LAG_SOURCES_FORMAT},'canonical',$6::text,'sources',${livePointerSources("$6")}) END
          FROM (SELECT coalesce((SELECT event_projection_epoch FROM sessions.session_directory
                 WHERE org_id=$2 AND workspace_id=$3 AND harness=$4 AND session_id=$6),-1) AS epoch) e
          ON CONFLICT(backend_id,org_id,workspace_id,source,session_id) DO UPDATE SET
            canonical_session_id=excluded.canonical_session_id,source_epoch=excluded.source_epoch,
            coverage_from_ms=excluded.coverage_from_ms,revision=excluded.revision,row_count=excluded.row_count,
            complete=excluded.complete,updated_at=excluded.updated_at,
            last_complete_epoch=CASE WHEN excluded.complete THEN excluded.last_complete_epoch ELSE ${table}.last_complete_epoch END,
            last_complete_at=CASE WHEN excluded.complete THEN excluded.last_complete_at ELSE ${table}.last_complete_at END,
            last_complete_sources=CASE WHEN excluded.complete THEN excluded.last_complete_sources ELSE ${table}.last_complete_sources END,
            lag_safe_epoch=CASE WHEN ${lagSafeVoid} THEN NULL ELSE ${table}.lag_safe_epoch END,
            lag_safe_at=CASE WHEN ${lagSafeVoid} THEN NULL ELSE ${table}.lag_safe_at END`,
          [backendId, scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, value.canonicalSessionId, fromMs, value.revision, value.rows, value.complete, value.at.toISOString()]);
        return;
      }
      await tx.query(`INSERT INTO ${table}(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at)
        VALUES($1,$2,$3,$4,$5,$6,coalesce((SELECT event_projection_epoch FROM sessions.session_directory
          WHERE org_id=$2 AND workspace_id=$3 AND harness=$4 AND session_id=$6),-1),$7,$8,$9,$10,$11)
        ON CONFLICT(backend_id,org_id,workspace_id,source,session_id) DO UPDATE SET
          canonical_session_id=excluded.canonical_session_id,source_epoch=excluded.source_epoch,
          coverage_from_ms=excluded.coverage_from_ms,revision=excluded.revision,row_count=excluded.row_count,
          complete=excluded.complete,updated_at=excluded.updated_at`,
        [backendId, scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, value.canonicalSessionId, fromMs, value.revision, value.rows, value.complete, value.at.toISOString()]);
    },
    ...(options.lagCertify ? {
      async lastComplete(tx: SqlExecutor, scope: { orgId: string; workspaceId: string; harness: string; sessionId: string }): Promise<LastComplete | null> {
        await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [scope.orgId, scope.workspaceId]);
        const { rows } = await tx.query<{ epoch: string; at: Date | string; sources: { v?: unknown; canonical?: unknown; sources?: unknown } | null; lag_safe: string | null }>(
          `SELECT last_complete_epoch::text AS epoch, last_complete_at AS at, last_complete_sources AS sources, lag_safe_epoch::text AS lag_safe FROM ${table}
            WHERE backend_id=$1 AND org_id=$2 AND workspace_id=$3 AND source=$4 AND session_id=$5 AND last_complete_epoch IS NOT NULL
              AND coverage_from_ms=$6`,
          [backendId, scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, fromMs]);
        const row = rows[0];
        const canonical = row?.sources?.canonical, sources = row?.sources?.sources;
        // Another format (the machine-keyed first one has no `v`) is no complete pass to prove against.
        if (!row || row.sources?.v !== LAG_SOURCES_FORMAT || typeof canonical !== "string" || !sources || typeof sources !== "object" || Array.isArray(sources)) return null;
        const out: Record<string, [string, string]> = {};
        for (const [key, pair] of Object.entries(sources as Record<string, unknown>)) {
          if (!Array.isArray(pair) || pair.length !== 2 || pair[0] !== key || typeof pair[1] !== "string") return null;
          out[key] = [pair[0], pair[1]];
        }
        return { epoch: row.epoch, at: new Date(row.at), canonicalId: canonical, sources: out, lagSafeEpoch: row.lag_safe ?? null };
      },
      async certify(tx: SqlExecutor, scope: { orgId: string; workspaceId: string; harness: string; sessionId: string }, lastEpoch: string, epoch: string, sources: Record<string, [string, string]>): Promise<boolean> {
        await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [scope.orgId, scope.workspaceId]);
        const { rows } = await tx.query<{ ok: boolean }>(
          `UPDATE ${table} s SET lag_safe_epoch=$7::bigint, lag_safe_at=clock_timestamp()
            WHERE s.backend_id=$1 AND s.org_id=$2 AND s.workspace_id=$3 AND s.source=$4 AND s.session_id=$5
              AND s.last_complete_epoch=$6::bigint AND $7::bigint > $6::bigint
              AND s.last_complete_sources->>'v' = '${LAG_SOURCES_FORMAT}'
              AND s.canonical_session_id = s.last_complete_sources->>'canonical'
              AND EXISTS(SELECT 1 FROM sessions.session_directory d WHERE d.org_id=$2 AND d.workspace_id=$3 AND d.harness=$4
                AND d.session_id=s.last_complete_sources->>'canonical' AND d.event_projection_epoch=$7::bigint AND d.deleted_at IS NULL)
              AND ${livePointerSources("s.last_complete_sources->>'canonical'")} = $8::jsonb
            RETURNING true AS ok`,
          [backendId, scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, lastEpoch, epoch, JSON.stringify(sources)]);
        return rows[0]?.ok === true;
      },
      async recordLagged(tx: SqlExecutor, scope: { orgId: string; workspaceId: string; harness: string; sessionId: string },
        value: { revision: number; rows: number; at: Date; canonicalSessionId: string },
        read: { epoch: string; sources: Record<string, [string, string]> }, now: { epoch: string; sources: Record<string, [string, string]> }): Promise<boolean> {
        if (![value.revision, value.rows, value.at.getTime()].every(n => Number.isSafeInteger(n) && n >= 0) || !(BigInt(now.epoch) > BigInt(read.epoch)))
          throw new Error("search state record invalid");
        await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [scope.orgId, scope.workspaceId]);
        const { rows } = await tx.query<{ ok: boolean }>(
          `INSERT INTO ${table}(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at,
              last_complete_epoch,last_complete_at,last_complete_sources,lag_safe_epoch,lag_safe_at)
            SELECT $1,$2,$3,$4,$5,$6,$12::bigint,$7,$8,$9,true,$10::timestamptz,$12::bigint,$10::timestamptz,
                   jsonb_build_object('v',${LAG_SOURCES_FORMAT},'canonical',$6::text,'sources',$13::jsonb),$14::bigint,clock_timestamp()
             WHERE EXISTS(SELECT 1 FROM sessions.session_directory d WHERE d.org_id=$2 AND d.workspace_id=$3 AND d.harness=$4
                     AND d.session_id=$6 AND d.event_projection_epoch=$14::bigint AND d.deleted_at IS NULL)
               AND ${livePointerSources("$6")} = $11::jsonb
            ON CONFLICT(backend_id,org_id,workspace_id,source,session_id) DO UPDATE SET
              canonical_session_id=excluded.canonical_session_id,source_epoch=excluded.source_epoch,
              coverage_from_ms=excluded.coverage_from_ms,revision=excluded.revision,row_count=excluded.row_count,
              complete=true,updated_at=excluded.updated_at,
              last_complete_epoch=excluded.last_complete_epoch,last_complete_at=excluded.last_complete_at,
              last_complete_sources=excluded.last_complete_sources,lag_safe_epoch=excluded.lag_safe_epoch,lag_safe_at=excluded.lag_safe_at
            RETURNING true AS ok`,
          [backendId, scope.orgId, scope.workspaceId, scope.harness, scope.sessionId, value.canonicalSessionId, fromMs, value.revision, value.rows,
            value.at.toISOString(), JSON.stringify(now.sources), read.epoch, JSON.stringify(read.sources), now.epoch]);
        return rows[0]?.ok === true;
      },
    } : {}),
    async partials(tenant, input) {
      if (!reader) throw new Error("search state tenant reader missing");
      if (!tenant.orgId || !tenant.workspaceId || !Number.isInteger(input.limit) || input.limit < 1 || input.limit > 1000) throw new Error("search state query invalid");
      if (input.after !== undefined && (typeof input.after !== "string" || input.after.length === 0)) throw new Error("search state query invalid");
      if (input.lagging !== undefined) {
        const maxAgeMs = input.lagging.maxAgeMs;
        if (!Number.isSafeInteger(maxAgeMs) || maxAgeMs < 1) throw new Error("search state query invalid");
        // READ_API_LAGGING_AS_COMPLETE. Per live pointer row: `stale` is the partial predicate below, unchanged;
        // `lag_ok` holds only while the newest complete pass (same coverage floor) is at most maxAgeMs old and is
        // certified lag-safe for exactly the current directory epoch, under the canonical id it was recorded for. Any later
        // revision, move or tombstone moves that epoch past the certificate. A canonical change does not: the directory
        // row `d` is then the NEW canonical's, whose epoch counter (from 0, +1 per change) can equal the certified one,
        // so the state row's canonical id must be the pointer's current one (an incomplete record under another canonical
        // also clears the certificate, record()). Otherwise the session is partial again until certified or indexed.
        // A session is lagging only when every stale row of it is lag_ok.
        const { rows } = await reader(tenant.orgId, tenant.workspaceId, tx => tx.query<{ session_id: string; lagging: boolean }>(
          `SELECT session_id, bool_and(lag_ok) AS lagging FROM (
             SELECT coalesce(p.canonical_session_id,p.session_id) AS session_id,
                    (s.last_complete_epoch IS NOT NULL AND s.coverage_from_ms = $5::bigint
                      AND s.canonical_session_id = coalesce(p.canonical_session_id,p.session_id)
                      AND s.lag_safe_epoch IS NOT DISTINCT FROM d.event_projection_epoch AND s.lag_safe_epoch IS NOT NULL
                      AND s.last_complete_at >= clock_timestamp() - make_interval(secs => $8::double precision / 1000)) AS lag_ok
             FROM sessions.session_index p
             LEFT JOIN ${table} s ON s.backend_id=$3 AND s.org_id=p.org_id AND s.workspace_id=p.workspace_id AND s.source=p.harness AND s.session_id=p.session_id
             LEFT JOIN sessions.session_directory d ON d.org_id=p.org_id AND d.workspace_id=p.workspace_id AND d.harness=p.harness AND d.session_id=coalesce(p.canonical_session_id,p.session_id)
             WHERE p.org_id=$1 AND p.workspace_id=$2 AND p.deleted_at IS NULL
               AND ($4::text IS NULL OR p.session_id=$4 OR coalesce(p.canonical_session_id,p.session_id)=$4)
               AND ($7::text IS NULL OR coalesce(p.canonical_session_id,p.session_id) > $7)
               AND (s.complete IS DISTINCT FROM true OR d.event_projection_ready IS DISTINCT FROM true
                 OR s.canonical_session_id IS DISTINCT FROM coalesce(p.canonical_session_id,p.session_id)
                 OR s.source_epoch IS DISTINCT FROM d.event_projection_epoch OR s.coverage_from_ms IS DISTINCT FROM $5::bigint)
           ) stale GROUP BY session_id ORDER BY session_id LIMIT $6`,
          [tenant.orgId, tenant.workspaceId, backendId, input.sessionId ?? null, fromMs, input.limit + 1, input.after ?? null, maxAgeMs]));
        const page = rows.slice(0, input.limit);
        return {
          sessions: page.filter(r => r.lagging !== true).map(r => r.session_id),
          lagging: page.filter(r => r.lagging === true).map(r => r.session_id),
          overflow: rows.length > input.limit,
        };
      }
      const { rows } = await reader(tenant.orgId, tenant.workspaceId, tx => tx.query<{ session_id: string }>(
        `SELECT DISTINCT coalesce(p.canonical_session_id,p.session_id) AS session_id
         FROM sessions.session_index p
         LEFT JOIN ${table} s ON s.backend_id=$3 AND s.org_id=p.org_id AND s.workspace_id=p.workspace_id AND s.source=p.harness AND s.session_id=p.session_id
         LEFT JOIN sessions.session_directory d ON d.org_id=p.org_id AND d.workspace_id=p.workspace_id AND d.harness=p.harness AND d.session_id=coalesce(p.canonical_session_id,p.session_id)
         WHERE p.org_id=$1 AND p.workspace_id=$2 AND p.deleted_at IS NULL
           AND ($4::text IS NULL OR p.session_id=$4 OR coalesce(p.canonical_session_id,p.session_id)=$4)
           AND ($7::text IS NULL OR coalesce(p.canonical_session_id,p.session_id) > $7)
           AND (s.complete IS DISTINCT FROM true OR d.event_projection_ready IS DISTINCT FROM true
             OR s.canonical_session_id IS DISTINCT FROM coalesce(p.canonical_session_id,p.session_id)
             OR s.source_epoch IS DISTINCT FROM d.event_projection_epoch OR s.coverage_from_ms IS DISTINCT FROM $5::bigint)
         ORDER BY session_id LIMIT $6`,
        [tenant.orgId, tenant.workspaceId, backendId, input.sessionId ?? null, fromMs, input.limit + 1, input.after ?? null]));
      return { sessions: rows.slice(0, input.limit).map(r => r.session_id), overflow: rows.length > input.limit };
    },
  };
}

/**
 * SEARCH_INDEX_LAG_CERTIFY refuses to start unless the owner bootstrap added the lag-safe columns: otherwise every
 * search pass's state write would fail. Names the missing column only.
 */
export async function assertLagCertifySchema(db: Pick<SqlExecutor, "query">, schema = "search_index"): Promise<void> {
  const { rows } = await db.query<{ column_name: string }>(
    "SELECT column_name FROM information_schema.columns WHERE table_schema=$1 AND table_name='projection_state'", [schema]);
  const present = new Set(rows.map((r) => r.column_name));
  for (const column of LAG_CERTIFY_COLUMNS)
    if (!present.has(column)) throw new Error(`pipeline consumer: SEARCH_INDEX_LAG_CERTIFY needs search state column ${column}; run the consumer bootstrap first`);
}
