-- Generated session.created.v1 rollback. Turn SESSION_CREATED_V1_ENABLED off first: with it on and the minting
-- entry gone every self-host commit answers 503. Refuses while any intent is still pending (reconcile it first),
-- and drops the prior-seen fence with the rest: re-applying needs the cutover again before anything is minted.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261221120000_session_created_v1.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261221120000_session_created_v1.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM 'c0736a4d5ae086662fdba03765b3d5dd75265af630e7edb49781d09c7a1b2e5c' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: own applied checksum required';END IF;
 LOCK TABLE sessions.session_created_v1_intents IN EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.session_created_v1_intents WHERE state='pending') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: pending intents exist';END IF;
END $guard$;
DROP TRIGGER session_created_v1_seen_insert ON sessions.ingest_record_revisions;
DROP TRIGGER session_created_v1_seen_update ON sessions.ingest_record_revisions;
DROP TRIGGER session_created_v1_intent_guard ON sessions.session_created_v1_intents;
DROP FUNCTION sessions.session_created_v1_cutover(),
 sessions.session_created_v1_settle(jsonb),
 sessions.session_created_v1_claim(jsonb),
 sessions.session_created_v1_witness(xid8),
 sessions.ingest_commit_batch_session_created_v1(jsonb),
 sessions.session_created_v1_record_seen(),
 sessions.session_created_v1_erased(text,text,text,text,text),
 sessions.session_created_v1_suppress(uuid,text),
 sessions.session_created_v1_observe(jsonb,text),
 sessions.session_created_v1_key_digest(text,text,text,text),
 sessions.session_created_v1_id_digest(text),
 sessions.session_created_v1_intent_guard();
DROP TABLE sessions.session_created_v1_intents, sessions.session_created_v1_seen, sessions.session_created_v1_state;
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261221120000_session_created_v1.sql';
COMMIT;
