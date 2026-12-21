/**
 * The session.created.v1 producer (slot 20261221120000; docs/session-created-v1-producer.md): three tables, three
 * statement triggers on sessions.ingest_record_revisions, one on sessions.ingest_session_ownership, one index on it
 * and the functions below. It replaces nothing. Only the
 * minting entry and the sender's claim and settle are granted, to bulls96_session_ingest; the cutover is owner-only.
 */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261221120000_session_created_v1.sql";
const NAME = "upstream:20261221120000_session_created_v1.sql";
const GRANTED = { secdef: true, grants: ["bulls96_session_ingest"] } as const;

async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261221120000_session_created_v1.down.sql": [
    "-- Generated session.created.v1 rollback. Turn SESSION_CREATED_V1_ENABLED off first: with it on and the minting",
    "-- entry gone every self-host commit answers 503. Refuses while any intent is still pending (reconcile it first).",
    "-- Once the cutover has run, the prior-seen fence is authoritative and history it covers may since have been",
    "-- deleted, so the down also refuses unless this session sets session_created_v1.drop_fences to exactly 'true'",
    "-- (SET session_created_v1.drop_fences = 'true'): dropping it means re-used ids could mint after a re-apply.",
    "BEGIN ISOLATION LEVEL READ COMMITTED;",
    "SET LOCAL lock_timeout = '5s';",
    "SELECT pg_advisory_xact_lock(961996,1);",
    "DO $guard$ DECLARE v_sha text;BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: migration ledger required';END IF;",
    " LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "' FOR UPDATE;",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: own applied checksum required';END IF;",
    " LOCK TABLE sessions.session_created_v1_intents IN EXCLUSIVE MODE;",
    " IF EXISTS(SELECT 1 FROM sessions.session_created_v1_intents WHERE state='pending') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: pending intents exist';END IF;",
    " IF EXISTS(SELECT 1 FROM sessions.session_created_v1_state WHERE history_complete_at IS NOT NULL)",
    "   AND current_setting('session_created_v1.drop_fences',true) IS DISTINCT FROM 'true' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: the prior-seen fence is kept (set session_created_v1.drop_fences to true to drop it)';END IF;",
    "END $guard$;",
    "DROP TRIGGER session_created_v1_seen_insert ON sessions.ingest_record_revisions;",
    "DROP TRIGGER session_created_v1_seen_update ON sessions.ingest_record_revisions;",
    "DROP TRIGGER session_created_v1_seen_delete ON sessions.ingest_record_revisions;",
    "DROP TRIGGER session_created_v1_claim_insert ON sessions.ingest_session_ownership;",
    "DROP TRIGGER session_created_v1_intent_guard ON sessions.session_created_v1_intents;",
    "DROP FUNCTION " + [...ctx.defined].reverse().join(",\n ") + ";",
    "DROP TABLE sessions.session_created_v1_intents, sessions.session_created_v1_seen, sessions.session_created_v1_state;",
    "DROP INDEX sessions.session_created_v1_ownership_session;",
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}

export const sessionCreatedV1: LaneManifest = {
  lane: "session-created-v1",
  owner: "feat/session-created-v1-producer (slot 20261221120000)",
  migration: MIGRATION,
  prefixes: ["sessions.session_created_v1_", "sessions.ingest_commit_batch_session_created_v1("],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_session_ingest"] }],
  functions: {
    "sessions.session_created_v1_intent_guard()": { secdef: false, grants: [] },
    "sessions.session_created_v1_id_digest(text)": { secdef: false, grants: [] },
    "sessions.session_created_v1_key_digest(text,text,text,text)": { secdef: false, grants: [] },
    "sessions.session_created_v1_user_digest(text,text,text)": { secdef: false, grants: [] },
    "sessions.session_created_v1_digests(jsonb)": { secdef: false, grants: [] },
    "sessions.session_created_v1_mark(jsonb)": { secdef: false, grants: [] },
    "sessions.session_created_v1_observe(jsonb,text)": { secdef: false, grants: [] },
    "sessions.session_created_v1_suppress(uuid,text)": { secdef: false, grants: [] },
    "sessions.session_created_v1_erased(text,text,text,text,text,timestamp with time zone)": { secdef: false, grants: [] },
    "sessions.session_created_v1_record_seen()": { secdef: true, grants: [] },
    "sessions.session_created_v1_record_deleted()": { secdef: true, grants: [] },
    "sessions.session_created_v1_record_claim()": { secdef: true, grants: [] },
    "sessions.ingest_commit_batch_session_created_v1(jsonb)": GRANTED,
    "sessions.session_created_v1_contested(text,text,text,text,text,text)": { secdef: false, grants: [] },
    "sessions.session_created_v1_witness(xid8)": { secdef: false, grants: [] },
    "sessions.session_created_v1_claim(jsonb)": GRANTED,
    "sessions.session_created_v1_settle(jsonb)": GRANTED,
    "sessions.session_created_v1_cutover()": { secdef: false, grants: [] },
  },
  replaces: {},
  extraOutputs: rollback,
};
