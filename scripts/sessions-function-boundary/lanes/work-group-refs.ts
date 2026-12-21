/** Work-group references (slot 20261221010000): the directory guard and the producer's reference reader. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261221010000_work_group_refs.sql";
const NAME = "upstream:20261221010000_work_group_refs.sql";

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261221010000_work_group_refs.down.sql": [
    "-- Generated work-group references rollback. Drops the reference reader, the guard and the column; the column holds",
    "-- only identifiers and event locators, rebuilt by the next flagged directory pass. Turn",
    "-- WORK_GROUPS_REF_TIERS_ENABLED off first: with it on and the reader gone, each producer tick fails its workspaces.",
    "-- Turn WORK_GROUP_REFS_ENABLED off too: a flagged writer probes for the column before it writes, so a pass that",
    "-- probed just before this commits fails once and is retried, and later passes skip the column.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group refs: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group refs: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group refs: own applied checksum required';END IF;",
    "END $guard$;",
    "DROP FUNCTION sessions.work_groups_ref_rows_v1(text,text,integer);",
    "DROP TRIGGER session_directory_work_group_refs_guard ON sessions.session_directory;",
    "DROP FUNCTION sessions.session_directory_work_group_refs_guard();",
    "ALTER TABLE sessions.session_directory DROP CONSTRAINT session_directory_work_group_refs_bounds;",
    "ALTER TABLE sessions.session_directory DROP COLUMN work_group_refs;",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const workGroupRefs: LaneManifest = {
  lane: "work-group-refs",
  owner: "work-group references for coordinator workstreams (slot 20261221010000)",
  migration: MIGRATION,
  prefixes: ["sessions.session_directory_work_group_refs_guard(", "sessions.work_groups_ref_rows_v1("],
  grantSources: [{ path: MIGRATION, roles: ["service_role"] }],
  functions: {
    "sessions.session_directory_work_group_refs_guard()": { secdef: true, grants: [] },
    "sessions.work_groups_ref_rows_v1(text,text,integer)": { secdef: true, grants: ["service_role"] },
  },
  replaces: {},
  extraOutputs: rollback,
};
