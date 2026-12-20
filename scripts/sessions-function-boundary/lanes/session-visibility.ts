/** Batched caller-scoped session visibility (slot 20261220150000). */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261220150000_session_visibility.sql";
const NAME = "upstream:20261220150000_session_visibility.sql";

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261220150000_session_visibility.down.sql": [
    "-- Generated session visibility rollback. Drops one read-only function and no data.",
    "-- Turn READ_API_SESSION_VISIBILITY_ENABLED off first.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session visibility: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session visibility: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session visibility: own applied checksum required';END IF;",
    "END $guard$;",
    "DROP FUNCTION " + ctx.defined.join(",\n ") + ";",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const sessionVisibility: LaneManifest = {
  lane: "session-visibility",
  owner: "relay_tasks session visibility (slot 20261220150000)",
  migration: MIGRATION,
  prefixes: ["sessions.session_visibility_v1("],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_read_api"] }],
  functions: {
    "sessions.session_visibility_v1(text,text,text,jsonb)": { secdef: true, grants: ["bulls96_read_api"] },
  },
  replaces: {},
  extraOutputs: rollback,
};
