/** 174329: physical origin is recorded only at generation birth; unknown generations are GC quarantined. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";
const MIGRATION = "supabase/migrations/20261205174329_publication_gc_origin.sql";
const NAME = "upstream:20261205174329_publication_gc_origin.sql";
const ORIGINAL = "supabase/migrations/20261104060000_ingest_canonical_publication.sql";
const CLAIM = "supabase/migrations/20261105062320_ingest_org_admission_fences.sql";
const PREPARE = "supabase/migrations/20261205174328_publication_azure_namespace.sql";
function body(sql: string, name: string, tag: string): string {
  const found = sql.match(new RegExp(`CREATE(?: OR REPLACE)? FUNCTION sessions\\.${name}\\([\\s\\S]*?END \\$${tag}\\$;`, "g"));
  if (found?.length !== 1) throw Error("publication GC origin rollback: exact prior body missing: " + name);
  return found[0]!.replace(/^CREATE(?: OR REPLACE)? FUNCTION/, "CREATE OR REPLACE FUNCTION");
}
async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const original = await ctx.read(ORIGINAL), claim = await ctx.read(CLAIM), prepare = await ctx.read(PREPARE);
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261205174329_publication_gc_origin.down.sql": [
    "-- Generated UNUSED-ONLY rollback. Never restore origin-blind GC while any generation survives,",
    "-- including unknown legacy/Azure and imageless generations. No qualification/backfill or cleanup occurs.",
    "BEGIN;",
    "DO $writer_isolation$ BEGIN",
    " IF current_setting('transaction_isolation') IS DISTINCT FROM 'read committed' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication GC origin: rollback requires read committed';END IF;",
    "END $writer_isolation$;",
    "-- Wait for in-flight writers and block new ones through the emptiness check and COMMIT.",
    "-- A lock error/deadlock is terminal; this rollback has no automatic retry.",
    "LOCK TABLE sessions.ingest_publication_heads,sessions.ingest_publication_generations,sessions.ingest_publication_generation_origins,sessions.ingest_publication_objects,sessions.ingest_publication_attempts IN ACCESS EXCLUSIVE MODE;",
    "DO $rollback_guard$ DECLARE v_sha text; BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication GC origin: migration ledger required';END IF;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication GC origin: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication GC origin: own checksum required';END IF;",
    " IF EXISTS(SELECT 1 FROM sessions.ingest_publication_generations) OR EXISTS(SELECT 1 FROM sessions.ingest_publication_objects) OR EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins)",
    " THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication GC origin: retained generation forbids unsafe rollback';END IF;",
    "END $rollback_guard$;",
    body(claim,"ingest_publication_claim","claim"),
    body(prepare,"ingest_publication_prepare","prepare"),
    body(prepare,"ingest_publication_prepare_azure","prepare"),
    body(original,"ingest_publication_register_objects","objects"),
    body(original,"session_publication_register_object","derived"),
    body(original,"ingest_publication_gc_claim","gc_claim"),
    body(original,"ingest_publication_gc_finish","gc_finish"),
    "DROP TRIGGER ingest_publication_origin_immutable ON sessions.ingest_publication_generation_origins;",
    "DROP FUNCTION " + Object.keys(ctx.lane.functions).reverse().join(",\n ") + ";",
    "DROP TABLE sessions.ingest_publication_generation_origins;",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}
const owner = {secdef:true,grants:[]} as const;
const ingest = {secdef:true,grants:["bulls96_session_ingest"]} as const;
export const publicationGcOrigin: LaneManifest = {
 lane:"publication-gc-origin", owner:"review/codex-gc-origin-binding (slot174329)", migration:MIGRATION,
 prefixes:["sessions.ingest_publication_origin_","sessions.ingest_publication_claim_origin(","sessions.ingest_publication_prepare_origin(","sessions.ingest_publication_register_objects_origin(","sessions.ingest_publication_gc_claim_origin(","sessions.ingest_publication_gc_finish_origin(","sessions.session_publication_register_object_origin(","sessions.ingest_publication_register_objects_unbound_062590(","sessions.session_publication_register_object_unbound_062590("],
 grantSources:[{path:MIGRATION,roles:["bulls96_session_ingest","service_role"]}],
 functions:{
  "sessions.ingest_publication_origin_immutable()":owner,
  "sessions.ingest_publication_origin_validate(text,text)":{secdef:false,grants:[]},
  "sessions.ingest_publication_origin_check(uuid,text,text)":owner,
  "sessions.ingest_publication_origin_attempt(jsonb,text,text,boolean)":owner,
  "sessions.ingest_publication_origin_derived(jsonb,text,text,boolean)":owner,
  "sessions.ingest_publication_claim_origin(jsonb,text,text)":ingest,
  "sessions.ingest_publication_prepare_origin(jsonb,text,text)":ingest,
  "sessions.ingest_publication_register_objects_origin(jsonb,text,text)":ingest,
  "sessions.ingest_publication_gc_claim_origin(jsonb,text,text)":ingest,
  "sessions.ingest_publication_gc_finish_origin(jsonb,text,text)":ingest,
  "sessions.session_publication_register_object_origin(jsonb,text,text)":{secdef:true,grants:["service_role"]},
  "sessions.ingest_publication_register_objects_unbound_062590(jsonb)":owner,
  "sessions.session_publication_register_object_unbound_062590(jsonb)":owner,
 },
 replaces:{
  "sessions.ingest_publication_claim(jsonb)":{secdef:true,original:CLAIM},
  "sessions.ingest_publication_prepare(jsonb)":{secdef:true,original:PREPARE},
  "sessions.ingest_publication_prepare_azure(jsonb,text)":{secdef:true,original:PREPARE},
  "sessions.ingest_publication_register_objects(jsonb)":{secdef:true,original:ORIGINAL},
  "sessions.session_publication_register_object(jsonb)":{secdef:true,original:ORIGINAL},
  "sessions.ingest_publication_gc_claim(jsonb)":{secdef:true,original:ORIGINAL},
  "sessions.ingest_publication_gc_finish(jsonb)":{secdef:true,original:ORIGINAL},
 },extraOutputs:rollback,
};
