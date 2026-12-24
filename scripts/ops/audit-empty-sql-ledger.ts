/**
 * Preliminary SQL eligibility screen. Run from the sessions-pipeline
 * checkout with Bun and two private input files, the agreed candidate
 * inventory and the current pending-admission exclusion list. Each file
 * uses one lowercase org UUID per line. Supply their approved SHA-256
 * digests, the approved SQL role and its independently authorized
 * read-only connection. The guarded marker workflow repeats its proof
 * after admission stops.
 */
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const root = process.cwd();
const require = createRequire(resolve(root, "package.json"));
const load = (name: string) => import(pathToFileURL(resolve(root, name)).href);
const { MARKER_EMPTY_ORGS_SQL } = await load("src/session-ingest/fence-authority-marker.ts");
const { inBackfillReadSnapshot } = await load("src/session-ingest/upload-fence-backfill.ts");
const { ownerClientConfig } = await load("src/shared/owner-pg-config.ts");

const relations = [
  "sessions.ingest_batches", "sessions.ingest_stage_intents", "sessions.ingest_lazy_native_slots",
  "sessions.ingest_record_revisions", "sessions.ingest_session_ownership",
  "sessions.upload_deletions", "sessions.upload_resets",
] as const;

const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/u;
const digest = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
type Sql = { query(text: string, params?: unknown[]): Promise<{ rows: Record<string, unknown>[] }> };

function readOrgList(bytes: Uint8Array): string[] {
  const orgs = new TextDecoder("utf-8", { fatal: true }).decode(bytes).trimEnd().split(/\r?\n/);
  if (orgs.some((org) => !uuid.test(org)) || orgs.length !== new Set(orgs).size) {
    throw new Error("invalid_org_list");
  }
  return orgs;
}

export function approvedScope(
  inventory: Uint8Array, pending: Uint8Array, inventoryHash: string | undefined, pendingHash: string | undefined,
): string[] {
  if (digest(inventory) !== inventoryHash) throw new Error("inventory_hash_mismatch");
  if (digest(pending) !== pendingHash) throw new Error("pending_hash_mismatch");
  const orgs = readOrgList(inventory);
  const excluded = new Set(readOrgList(pending));
  if (orgs.some((org) => excluded.has(org))) throw new Error("pending_org_in_scope");
  return orgs;
}

export async function auditEmptySqlLedger(sql: Sql, orgs: readonly string[], approvedRole: string) {
  return inBackfillReadSnapshot(sql, async () => {
    const { rows: [identity] } = await sql.query(
      "SELECT current_database() AS db, session_user AS login, current_user AS role",
    );
    if (identity?.db !== "postgres" || identity.login !== approvedRole || identity.role !== approvedRole) {
      throw new Error("sql_identity_unproven");
    }

    const visibility = await sql.query(
      "SELECT pg_catalog.row_security_active(relation::regclass) AS filtered FROM unnest($1::text[]) AS relation",
      [relations],
    );
    if (visibility.rows.length !== relations.length || visibility.rows.some((row) => row.filtered !== false)) {
      throw new Error("sql_visibility_unproven");
    }

    const { rows } = await sql.query(MARKER_EMPTY_ORGS_SQL, [orgs]);
    if (rows.length !== orgs.length || rows.some((row) => typeof row.empty !== "boolean")) {
      throw new Error("invalid_eligibility_result");
    }

    const sqlEmpty = rows.filter((row) => row.empty === true).length;
    return { checked: rows.length, sqlEmpty, sqlNonempty: rows.length - sqlEmpty };
  }, 60_000);
}

if (import.meta.main) {
  const [inventoryPath, pendingPath, ...extra] = process.argv.slice(2);
  const dbUrl = process.env.DIRECT_S3_LEDGER_AUDIT_DATABASE_URL;
  const role = process.env.DIRECT_S3_LEDGER_AUDIT_DB_ROLE;
  if (!inventoryPath || !pendingPath || extra.length || !dbUrl || !role) {
    console.error("The two private scope files and an authorized read-only SQL connection and role are required.");
    process.exit(2);
  }

  const { Client } = require("pg");
  let client: InstanceType<typeof Client> | undefined;
  try {
    const [inventory, pending] = await Promise.all([
      Bun.file(inventoryPath).bytes(),
      Bun.file(pendingPath).bytes(),
    ]);
    const orgs = approvedScope(
      inventory, pending, process.env.DIRECT_S3_AUDIT_SCOPE_SHA256, process.env.DIRECT_S3_AUDIT_PENDING_SHA256,
    );
    const base = ownerClientConfig(dbUrl, "direct-s3-empty-ledger-audit");
    if (base.database !== "postgres") throw new Error("sql_identity_unproven");
    const pg = new Client({
      ...base, connectionTimeoutMillis: 10_000,
      options: (base.options ?? "") + " -c default_transaction_read_only=on",
    });
    client = pg;
    pg.on("error", () => {});
    await pg.connect();
    console.log(JSON.stringify(await auditEmptySqlLedger({
      query: (text, params) => pg.query(text, params),
    }, orgs, role)));
  } catch (error) {
    const code = error instanceof Error ? error.message : "";
    console.error([
      "invalid_org_list", "inventory_hash_mismatch", "pending_hash_mismatch", "pending_org_in_scope",
      "sql_identity_unproven", "sql_visibility_unproven", "invalid_eligibility_result",
    ].includes(code) ? code : "SQL eligibility audit refused.");
    process.exitCode = 1;
  } finally {
    await client?.end().catch(() => {});
  }
}
