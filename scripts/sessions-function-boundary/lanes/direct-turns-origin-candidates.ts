import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const FILE = "20261207054021_direct_turns_origin_candidates.sql";
const MIGRATION = `supabase/migrations/${FILE}`;
const PREVIOUS_GC = "supabase/migrations/20261205174330_publication_azure_gc.sql";
const ANALYSIS = "supabase/migrations/20261105046000_analysis_jobs.sql";
const NAME = `upstream:${FILE}`;

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const previous = await ctx.read(PREVIOUS_GC);
  const bodies = previous.slice(previous.indexOf("CREATE OR REPLACE FUNCTION sessions.ingest_publication_gc_claim_origin"));
  const analysis = await ctx.read(ANALYSIS);
  const neonFree = analysis.slice(
    analysis.indexOf("CREATE FUNCTION sessions.session_analysis_neon_free("),
    analysis.indexOf("\n$neon_free$;") + "\n$neon_free$;".length,
  ).replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION");
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261207054021_direct_turns_origin_candidates.down.sql": [
    "-- Generated rollback. Retained candidates keep their cleanup authority until they have been drained.",
    "BEGIN;",
    "SET LOCAL lock_timeout='5s';",
    "DO $rollback_isolation$ BEGIN",
    " IF current_setting('transaction_isolation') IS DISTINCT FROM 'read committed'",
    " THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: rollback requires read committed';END IF;",
    "END $rollback_isolation$;",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $rollback_guard$ DECLARE v_sha text; BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: own checksum required';END IF;",
    " LOCK TABLE sessions.ingest_direct_turn_candidates IN ACCESS EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.ingest_direct_turn_candidates) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: candidate cleanup authority must be preserved';END IF;",
    " LOCK TABLE sessions.ingest_direct_turn_fanout,sessions.turn_writers IN ACCESS EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.ingest_direct_turn_fanout) OR EXISTS(SELECT 1 FROM sessions.turn_writers WHERE direct_s3_origin_sha256 IS NOT NULL) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: fence handoff authority must be preserved';END IF;",
    "END $rollback_guard$;",
    bodies.trimEnd(),
    "DROP FUNCTION sessions.ingest_direct_turn_publish_origin(jsonb,text,text);",
    "DROP FUNCTION sessions.ingest_direct_turn_register_objects_origin(jsonb,text,text);",
    "DROP FUNCTION sessions.ingest_direct_turn_base_origin(jsonb,text,text);",
    "DROP FUNCTION sessions.ingest_direct_turn_snapshot(jsonb);",
    neonFree,
    "DROP FUNCTION sessions.ingest_direct_turn_stage_state(jsonb);",
    "DROP FUNCTION sessions.ingest_direct_turn_check_scope(jsonb);",
    "DROP FUNCTION sessions.ingest_direct_turn_capability(jsonb);",
    "DROP TRIGGER ingest_direct_turn_fanout_capture ON sessions.upload_deletions;",
    "DROP FUNCTION sessions.ingest_direct_turn_arm_scope(jsonb);",
    "DROP FUNCTION sessions.ingest_direct_turn_fanout_claim(jsonb);",
    "DROP FUNCTION sessions.ingest_direct_turn_fanout_finish(jsonb);",
    "DROP FUNCTION sessions.ingest_direct_turn_fanout_capture();",
    "DROP FUNCTION sessions.ingest_direct_turn_fanout_checkpoint(jsonb);",
    "DROP FUNCTION sessions.ingest_direct_turn_cleanup_age(jsonb);",
    "DROP TABLE sessions.ingest_direct_turn_fanout_checkpoint,sessions.ingest_direct_turn_fanout;",
    "ALTER TABLE sessions.turn_writers DROP COLUMN direct_s3_origin_sha256;",
    "DROP TABLE sessions.ingest_direct_turn_candidates;",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const directTurnsOriginCandidates: LaneManifest = {
  lane: "direct-turns-origin-candidates",
  owner: "G6 direct publication candidate registration",
  migration: MIGRATION,
  prefixes: ["sessions.ingest_direct_turn_stage_state(", "sessions.ingest_direct_turn_fanout_checkpoint(", "sessions.ingest_direct_turn_fanout_capture(", "sessions.ingest_direct_turn_fanout_finish(", "sessions.ingest_direct_turn_fanout_claim(", "sessions.ingest_direct_turn_cleanup_age(", "sessions.ingest_direct_turn_arm_scope(", "sessions.ingest_direct_turn_capability(", "sessions.ingest_direct_turn_check_scope(", "sessions.ingest_direct_turn_snapshot(", "sessions.ingest_direct_turn_base_origin(", "sessions.ingest_direct_turn_register_objects_origin(", "sessions.ingest_direct_turn_publish_origin("],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_session_ingest"] }],
  functions: {
    "sessions.ingest_direct_turn_cleanup_age(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_stage_state(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_fanout_checkpoint(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_fanout_capture()": { secdef: true, grants: [] },
    "sessions.ingest_direct_turn_fanout_finish(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_fanout_claim(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_arm_scope(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_capability(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_check_scope(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_snapshot(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_base_origin(jsonb,text,text)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_register_objects_origin(jsonb,text,text)": { secdef: true, grants: ["bulls96_session_ingest"] },
    "sessions.ingest_direct_turn_publish_origin(jsonb,text,text)": { secdef: true, grants: ["bulls96_session_ingest"] },
  },
  replaces: {
    "sessions.session_analysis_neon_free(text,text,text)": { secdef: true, original: ANALYSIS },
    "sessions.ingest_publication_gc_claim_origin(jsonb,text,text)": { secdef: true, original: PREVIOUS_GC },
    "sessions.ingest_publication_gc_finish_origin(jsonb,text,text)": { secdef: true, original: PREVIOUS_GC },
  },
  extraOutputs: rollback,
};
