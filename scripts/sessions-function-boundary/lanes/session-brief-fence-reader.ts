/** The session-brief worker's erase fence reader (slot 20261217010000): one read-only, runtime-only function. Not the
 * summary erase cutover (96bulls 0007, sessions.summary_write_fenced_v1), which has its own name and lane. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261217010000_session_brief_fence_reader.sql";
const NAME = "upstream:20261217010000_session_brief_fence_reader.sql";

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261217010000_session_brief_fence_reader.down.sql": [
    "-- Generated brief fence reader rollback. Drops one read-only function; no data.",
    "-- FIRST stop every session-brief worker on this database (replicas 0) and wait until none is left running or draining.",
    "-- Keep the operator erase on. NEVER turn SESSION_ERASE_FENCE_ENFORCED off on a worker instead: it would write briefs",
    "-- for erased sessions. Keep the workers stopped until this function is back and a fenced worker passes /readyz.",
    "-- This refuses while a brief claim is still held. It cannot see an idle worker: check that none runs.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: own applied checksum required';END IF;",
    " IF to_regclass('sessions.session_brief_wakeups') IS NOT NULL THEN",
    "  LOCK TABLE sessions.session_brief_wakeups IN SHARE ROW EXCLUSIVE MODE;",
    "  IF EXISTS(SELECT 1 FROM sessions.session_brief_wakeups WHERE lease_expires_at>=clock_timestamp()) THEN RAISE EXCEPTION USING ERRCODE='55006',MESSAGE='brief fence: a brief claim is still held; stop every session-brief worker and wait for its claims to finish or expire';END IF;",
    " END IF;",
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
