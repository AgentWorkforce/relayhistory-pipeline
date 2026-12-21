/** Relay references for the work-group reference tier (slot 20261221150000): replaces the guard and the reader. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261221150000_work_group_relay_refs.sql";
const ORIGINAL = "supabase/migrations/20261221140000_work_group_refs.sql";
const NAME = "upstream:20261221150000_work_group_relay_refs.sql";

/** One `CREATE FUNCTION ... $tag$;` statement of the original migration, as CREATE OR REPLACE. */
function body(sql: string, start: string, tag: string): string {
  const from = sql.indexOf(start);
  const end = sql.indexOf(`${tag};`, from);
  if (from < 0 || end < 0) throw new Error(`work-group-relay-refs lane: ${start} not found in ${ORIGINAL}`);
  return sql.slice(from, end + tag.length + 1).replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION");
}

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  const original = await ctx.read(ORIGINAL);
  return { "supabase/rollbacks/20261221150000_work_group_relay_refs.down.sql": [
    "-- Generated work-group relay references rollback. Drops the relay kinds from stored references, then restores the",
    "-- guard and reader of 20261221140000 exactly. Turn WORK_GROUP_REFS_ENABLED off first, or a flagged pass can store",
    "-- relay kinds again before the old guard is back (it would then clear that session's references on its next write).",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group relay refs: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group relay refs: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group relay refs: own applied checksum required';END IF;",
    "END $guard$;",
    "UPDATE sessions.session_directory AS d SET work_group_refs=(",
    "  SELECT jsonb_agg(x.value ORDER BY x.ordinality) FROM jsonb_array_elements(d.work_group_refs) WITH ORDINALITY AS x(value,ordinality)",
    "   WHERE x.value->>'kind' IN ('task','pr'))",
    " WHERE d.work_group_refs IS NOT NULL",
    "   AND EXISTS(SELECT 1 FROM jsonb_array_elements(d.work_group_refs) AS y(value) WHERE y.value->>'kind' NOT IN ('task','pr'));",
    body(original, "CREATE FUNCTION sessions.session_directory_work_group_refs_guard()", "$guard$"),
    body(original, "CREATE FUNCTION sessions.work_groups_ref_rows_v1(", "$ref_rows$"),
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const workGroupRelayRefs: LaneManifest = {
  lane: "work-group-relay-refs",
  owner: "work-group relay references, approach A (slot 20261221150000)",
  migration: MIGRATION,
  prefixes: [],
  // CREATE OR REPLACE keeps both ACLs; the work-group-refs lane keeps the grant contract.
  grantSources: [],
  functions: {},
  replaces: {
    "sessions.session_directory_work_group_refs_guard()": { secdef: true, original: ORIGINAL },
    "sessions.work_groups_ref_rows_v1(text,text,integer)": { secdef: true, original: ORIGINAL },
  },
  extraOutputs: rollback,
};
