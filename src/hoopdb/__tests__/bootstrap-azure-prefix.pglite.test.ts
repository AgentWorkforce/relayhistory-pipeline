/** Bootstrap ACL verification across the actual Azure migration prefixes and unused-only downs. */
import { test, expect, setDefaultTimeout } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { applySupabaseSchema, REPO_ROOT } from "../../session-ingest/__tests__/pglite-schema.ts";

setDefaultTimeout(300_000);
const read = (path: string) => readFileSync(join(REPO_ROOT, path), "utf8");
const sql = (path: string) => read(path).split("\n").filter(line => !line.startsWith("\\")).join("\n");
const names = {
  provider: "20261205174326_ingest_publication_azure_provider.sql",
  operator: "20261205174327_operator_azure_namespace.sql",
  publication: "20261205174328_publication_azure_namespace.sql",
  origin: "20261205174329_publication_gc_origin.sql",
};
const ingestVerify = sql("supabase/bootstrap/session_ingest_verify.sql");
const readVerify = sql("supabase/bootstrap/session_read_api_role_verify.sql");
const azureRuntime = [
  "ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text)",
  "ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)",
  "ingest_operator_runtime_next_azure(uuid,text,text,text,text)",
  "ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text)",
  "ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text)",
  "ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text)",
];

test("exact Azure prefix/down boundaries accept valid ACLs and still reject missing or excess privileges", async () => {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  const applied = async (name: string) => {
    const body = read(`supabase/migrations/${name}`);
    await db.exec(body);
    await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)",
      [`upstream:${name}`, createHash("sha256").update(body).digest("hex")]);
  };
  const verify = async () => {
    await db.exec(ingestVerify);
    await db.exec(readVerify);
  };
  const refused = async (change: string, verifier: string, code: string) => {
    await db.exec("BEGIN");
    try {
      await db.exec(change);
      await expect(db.exec(verifier)).rejects.toMatchObject({ code });
    } finally { await db.exec("ROLLBACK"); }
  };
  try {
    await applySupabaseSchema(db, { until: names.provider });
    await db.exec("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC");
    await db.exec(sql("supabase/bootstrap/session_ingest_role.sql"));
    await db.exec(sql("supabase/bootstrap/session_read_api_role.sql"));
    await db.exec(`CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL);
      CREATE TABLE sessions.__96bulls_role_validation(name text PRIMARY KEY,status text NOT NULL,updated_at timestamptz NOT NULL DEFAULT now())`);
    // This is an applied-source checksum ledger for the rollback guard, never a fabricated role proof.
    await db.query("INSERT INTO sessions.__96bulls_migrations VALUES($1,$2)",
      [`upstream:${names.provider}`, createHash("sha256").update(read(`supabase/migrations/${names.provider}`)).digest("hex")]);
    expect((await db.query("SELECT to_regclass('sessions.session_erasure_writes') IS NOT NULL AS old_runtime")) .rows[0])
      .toEqual({ old_runtime: true });
    await verify(); // 174326: generic runtime exists, Azure RPCs do not.
    await refused("REVOKE EXECUTE ON FUNCTION sessions.ingest_operator_runtime_next(uuid) FROM bulls96_session_ingest", ingestVerify, "55000");
    await refused(`CREATE FUNCTION sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text) RETURNS void
      LANGUAGE sql AS 'SELECT'; GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text) TO bulls96_session_ingest`, ingestVerify, "55000");

    await applied(names.operator);
    await verify(); // 174327: namespace stamp exists, read API is not granted it yet.
    await refused("GRANT SELECT(storage_namespace_sha256) ON sessions.session_index TO bulls96_read_api", readVerify, "P0001");
    for (const fn of azureRuntime) {
      await refused(`REVOKE EXECUTE ON FUNCTION sessions.${fn} FROM bulls96_session_ingest`, ingestVerify, "55000");
    }
    await refused(`DROP FUNCTION sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text)`, ingestVerify, "55000");

    await applied(names.publication);
    await verify(); // 174328: the namespace column read is required, not optional.
    await applied(names.origin);
    await verify(); // Full current schema also requires the origin-qualified ingest RPC grants.
    await refused("REVOKE SELECT(storage_namespace_sha256) ON sessions.session_index FROM bulls96_read_api", readVerify, "P0001");
    await refused("GRANT SELECT(title) ON sessions.session_index TO bulls96_read_api", readVerify, "P0001");
    await refused("GRANT SELECT ON sessions.session_index TO bulls96_read_api", readVerify, "P0001");
    await refused("GRANT SELECT ON sessions.session_index TO bulls96_session_ingest", ingestVerify, "55000");
    for (const fn of azureRuntime) {
      await refused(`REVOKE EXECUTE ON FUNCTION sessions.${fn} FROM bulls96_session_ingest`, ingestVerify, "55000");
    }

    { if ((await db.query("SELECT 1 FROM sessions.__96bulls_migrations WHERE name='upstream:20261205174330_publication_azure_gc.sql'")).rows.length) await db.exec(read("supabase/rollbacks/20261205174330_publication_azure_gc.down.sql")); await db.exec(read("supabase/rollbacks/20261205174329_publication_gc_origin.down.sql")); }
    await verify(); // Empty-fixture rollback restores the 174328 role boundary.
    await db.exec(read("supabase/rollbacks/20261205174328_publication_azure_namespace.down.sql"));
    await verify(); // Back to 174327 with stamp but no read grant.
    await refused("GRANT SELECT(storage_namespace_sha256) ON sessions.session_index TO bulls96_read_api", readVerify, "P0001");
    await refused("REVOKE EXECUTE ON FUNCTION sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text) FROM bulls96_session_ingest", ingestVerify, "55000");
    await db.exec(read("supabase/rollbacks/20261205174327_operator_azure_namespace.down.sql"));
    await verify(); // Back to 174326, generic runtime still required and Azure functions removed.
    await refused("REVOKE EXECUTE ON FUNCTION sessions.ingest_operator_runtime_next(uuid) FROM bulls96_session_ingest", ingestVerify, "55000");
  } finally { await db.close(); }
});
