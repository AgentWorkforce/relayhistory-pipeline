/** The ingest Worker's unknown-org admission check (slot 20261221010000): one read-only function; no table, and it replaces nothing. */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261221010000_ingest_org_ledger_state.sql";
const NAME = "upstream:20261221010000_ingest_org_ledger_state.sql";

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261221010000_ingest_org_ledger_state.down.sql": [
    "-- Generated org ledger state rollback. Drops one read-only function; no data. Turn",
    "-- INGEST_HTTP_ADMISSION_UNKNOWN_ORGS off first: with it on and the function gone, HTTP admission answers 503.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='org ledger state: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='org ledger state: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='org ledger state: own applied checksum required';END IF;",
    "END $guard$;",
    "DROP FUNCTION " + ctx.defined.join(",\n ") + ";",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const ingestOrgLedgerState: LaneManifest = {
  lane: "ingest-org-ledger-state",
  owner: "review/neon-exit-plan-unknown-org-admission (slot 20261221010000)",
  migration: MIGRATION,
  prefixes: ["sessions.ingest_org_has_ledger_state("],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_session_ingest"] }],
  functions: { "sessions.ingest_org_has_ledger_state(jsonb)": { secdef: true, grants: ["bulls96_session_ingest"] } },
  replaces: {},
  extraOutputs: rollback,
};
