/** The read API's share check (slot 20261216060000): one read-only function; no table, and it replaces nothing. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261216060000_session_share_check.sql";
const NAME = "upstream:20261216060000_session_share_check.sql";

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261216060000_session_share_check.down.sql": [
    "-- Generated share check rollback. Drops one read-only function; no data. Turn",
    "-- READ_API_SESSION_SHARE_CHECK_ENABLED and READ_API_SESSION_SHARE_TRANSCRIPT_ENABLED off first: with either on and the",
    "-- function gone its route answers 503.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='share check: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='share check: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='share check: own applied checksum required';END IF;",
    "END $guard$;",
    "DROP FUNCTION " + ctx.defined.join(",\n ") + ";",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const sessionShareCheck: LaneManifest = {
  lane: "session-share-check",
  owner: "feat/session-share-check (slot 20261216060000)",
  migration: MIGRATION,
  prefixes: ["sessions.session_share_check_for("],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_read_api"] }],
  functions: { "sessions.session_share_check_for(text,text,text,timestamp with time zone)": { secdef: true, grants: ["bulls96_read_api"] } },
  replaces: {},
  extraOutputs: rollback,
};
