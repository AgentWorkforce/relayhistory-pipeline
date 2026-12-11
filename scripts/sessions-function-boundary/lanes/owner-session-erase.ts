/** Owner-only per-session erase (slot 20261211001000): new functions and one table; it replaces nothing. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261211001000_owner_session_erase.sql";
const NAME = "upstream:20261211001000_owner_session_erase.sql";
const GRANTED = { secdef: true, grants: ["bulls96_session_ingest"] } as const;

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261211001000_owner_session_erase.down.sql": [
    "-- Generated owner erase rollback. Never removes a recorded owner authorization: a binding is the only owner",
    "-- proof left once its erase has run, so the rollback refuses while any exists.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='owner erase: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='owner erase: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='owner erase: own applied checksum required';END IF;",
    " -- The erase gate, as every owner erase takes it: none is in flight while the table is checked and dropped.",
    " PERFORM pg_advisory_xact_lock(961996,50000);",
    " IF EXISTS(SELECT 1 FROM sessions.session_erasure_owner_bindings) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='owner erase: recorded owner authorizations exist';END IF;",
    "END $guard$;",
    "DROP FUNCTION " + [...ctx.defined].reverse().join(",\n ") + ";",
    "DROP TABLE sessions.session_erasure_owner_bindings;",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const ownerSessionErase: LaneManifest = {
  lane: "owner-session-erase",
  owner: "relayhistory-pipeline-4b (slot 20261211001000)",
  migration: MIGRATION,
  prefixes: ["sessions.ingest_owner_erase_"],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_session_ingest"] }],
  functions: {
    "sessions.ingest_owner_erase_proof(text,text,text,text[],text)": { secdef: false, grants: [] },
    "sessions.ingest_owner_erase_decide(text,text,text,text,text)": { secdef: false, grants: [] },
    "sessions.ingest_owner_erase_begin_any(text,text,text,text,text,text,text,text,text,text)": { secdef: false, grants: [] },
    "sessions.ingest_owner_erase_begin(text,text,text,text,text,text,text,text,text)": GRANTED,
    "sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text)": GRANTED,
    "sessions.ingest_owner_erase_receipt(text,text,text,text,text)": GRANTED,
    "sessions.ingest_owner_erase_capability(boolean)": GRANTED,
  },
  replaces: {},
  extraOutputs: rollback,
};
