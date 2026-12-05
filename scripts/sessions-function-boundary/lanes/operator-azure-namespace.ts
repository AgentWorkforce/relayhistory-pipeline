/** Slot174327: PRIVATE process-trusted namespace RPCs; never public attestation. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";
const MIGRATION = "supabase/migrations/20261205174327_operator_azure_namespace.sql";
const NAME = "upstream:20261205174327_operator_azure_namespace.sql";
const BASE = "supabase/migrations/20261105050020_operator_session_erase_runtime.sql";
const BEGIN = "supabase/migrations/20261105062320_ingest_org_admission_fences.sql";
const BATCH = "supabase/migrations/20261025000000_sessions_index.sql";
const UPSERT = "supabase/migrations/20261025000300_upsert_keep_on_null.sql";
const INGEST = { secdef: true, grants: ["bulls96_session_ingest"] } as const;

export function originalNamespaceBody(source: string, name: string): string {
  const start = new RegExp(`^CREATE(?: OR REPLACE)? FUNCTION sessions\\.${name}\\(`, "m").exec(source);
  if (!start) throw Error("namespace rollback: original definition absent");
  const rest = source.slice(start.index);
  const opening = /AS (\$[A-Za-z_]*\$)/.exec(rest);
  if (!opening) throw Error("namespace rollback: original body tag absent");
  const end = rest.indexOf(opening[1] + ";", opening.index + opening[0].length);
  if (end < 0) throw Error("namespace rollback: original closing tag absent");
  return rest.slice(0, end + opening[1].length + 1).replace(/^CREATE FUNCTION/, "CREATE OR REPLACE FUNCTION");
}

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const baseline = await ctx.read(BASE);
  const originals = [
    originalNamespaceBody(await ctx.read(BATCH), "session_index_batch"),
    originalNamespaceBody(await ctx.read(UPSERT), "upsert_session_index"),
    originalNamespaceBody(await ctx.read(BEGIN), "ingest_operator_runtime_begin"),
    ...["next", "authorize", "release"].map(s => originalNamespaceBody(baseline, "ingest_operator_runtime_" + s)),
  ];
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261205174327_operator_azure_namespace.down.sql": [
    "-- Generated174327 rollback, source only; a real database apply requires separate authorization.",
    "-- UNUSED-ONLY: refuse while any stamped pointer or run exists, including completed history.",
    "-- Never discard provenance to allow an old binary to claim or resume an Azure run.",
    "-- Disable admission/drain binaries first. Refusal requires a separately reviewed recovery, not clearing stamps.",
    "BEGIN;",
    "SET LOCAL lock_timeout='5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "SELECT pg_advisory_xact_lock(961996,50000);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations')IS NULL OR to_regclass('sessions.__96bulls_role_validation')IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: ledger and marker required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: own applied checksum required';END IF;",
    " IF EXISTS(SELECT 1 FROM sessions.session_index WHERE storage_namespace_sha256 IS NOT NULL) OR EXISTS(SELECT 1 FROM sessions.session_erasure_runs WHERE storage_namespace_sha256 IS NOT NULL) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: used provenance or work exists';END IF;",
    " UPDATE sessions.__96bulls_role_validation SET status='pending',updated_at=clock_timestamp();",
    "END $guard$;",
    ...originals,
    "DROP TRIGGER session_index_namespace_changed ON sessions.session_index;",
    "DROP FUNCTION " + Object.keys(ctx.lane.functions).reverse().join(",\n ") + ";",
    "ALTER TABLE sessions.session_index DROP COLUMN storage_namespace_sha256;",
    "ALTER TABLE sessions.session_erasure_runs DROP COLUMN storage_namespace_sha256;",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const operatorAzureNamespace: LaneManifest = {
  lane: "operator-azure-namespace", owner: "review/codex-azure-operator-namespace (slot174327)", migration: MIGRATION,
  prefixes: ["sessions.session_index_namespace_changed(", "sessions.upsert_session_index_azure(", "sessions.ingest_operator_runtime_upsert_azure(", "sessions.ingest_operator_runtime_begin_azure(", "sessions.ingest_operator_runtime_next_azure(", "sessions.ingest_operator_runtime_authorize_azure(", "sessions.ingest_operator_runtime_release_azure(", "sessions.ingest_operator_runtime_step_azure(", "sessions.ingest_operator_runtime_purge_azure(", "sessions.relayfacts_evidence_erase_session_azure_v1("], grantSources: [{ path: MIGRATION, roles: ["service_role", "search_consumer_runtime", "bulls96_session_ingest"] }],
  functions: {
    "sessions.session_index_namespace_changed()": { secdef: true, grants: [] },
    "sessions.upsert_session_index_azure(jsonb,text)": { secdef: false, grants: ["service_role", "search_consumer_runtime"], operatorOnly: true },
    "sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text)": { secdef: true, grants: ["search_consumer_runtime"] },
    "sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)": INGEST,
    "sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text)": INGEST,
    "sessions.ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text)": INGEST,
    "sessions.ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text)": INGEST,
    "sessions.ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text)": INGEST,
    "sessions.ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text)": INGEST,
    "sessions.relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text)": INGEST,
  },
  replaces: {
    "sessions.session_index_batch(jsonb)": { secdef: false, original: BATCH },
    "sessions.upsert_session_index(jsonb)": { secdef: false, original: UPSERT },
    "sessions.ingest_operator_runtime_begin(text,text,text,text,text,text,text,text,text,text)": { secdef: true, original: BEGIN },
    "sessions.ingest_operator_runtime_next(uuid)": { secdef: true, original: BASE },
    "sessions.ingest_operator_runtime_authorize(text,text,text,text,uuid)": { secdef: true, original: BASE },
    "sessions.ingest_operator_runtime_release(text,text,text,text,uuid)": { secdef: true, original: BASE },
  }, extraOutputs: rollback,
};
