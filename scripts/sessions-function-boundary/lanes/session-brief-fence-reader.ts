/** The session-brief worker's erase fence reader (slot 20261217010000): one read-only, runtime-only function. Not the
 * summary erase cutover (96bulls 0007, sessions.summary_write_fenced_v1), which has its own name and lane. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261217010000_session_brief_fence_reader.sql";
const NAME = "upstream:20261217010000_session_brief_fence_reader.sql";

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261217010000_session_brief_fence_reader.down.sql": [
    "-- Generated brief fence reader rollback. Drops one read-only function; no data. Stop the session-brief worker or turn",
    "-- its SESSION_ERASE_FENCE_ENFORCED off first: with it on and the function gone, /readyz is 503 and nothing is claimed.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: own applied checksum required';END IF;",
    "END $guard$;",
    "DROP FUNCTION " + ctx.defined.join(",\n ") + ";",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const sessionBriefFenceReader: LaneManifest = {
  lane: "session-brief-fence-reader",
  owner: "session briefs beside the operator erase (slot 20261217010000)",
  migration: MIGRATION,
  prefixes: ["sessions.session_brief_write_fenced_v1("],
  grantSources: [],
  functions: { "sessions.session_brief_write_fenced_v1(text,text,text,text[])": { secdef: true, grants: [], runtimeOnly: true } },
  replaces: {},
  extraOutputs: rollback,
};
