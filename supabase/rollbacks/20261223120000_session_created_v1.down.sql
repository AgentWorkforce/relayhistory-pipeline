-- Generated session.created.v1 rollback. Turn SESSION_CREATED_V1_ENABLED off first: with it on and the minting
-- entry gone every self-host commit answers 503. Refuses while any intent is still pending or prepared (reconcile it
-- first). Quarantined and exhausted intents kept for reconciliation go with the table: export them first.
-- Once the cutover has run, the prior-seen fence is authoritative and history it covers may since have been
-- deleted, so the down also refuses unless this session sets session_created_v1.drop_fences to exactly 'true'
-- (SET session_created_v1.drop_fences = 'true'): dropping it means re-used ids could mint after a re-apply.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261223120000_session_created_v1.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261223120000_session_created_v1.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM 'baf9725e7d23e09ab6b2816998ea265aceaed0c34bc3b8dfcc80434ed8f5492a' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: own applied checksum required';END IF;
 LOCK TABLE sessions.session_created_v1_intents IN EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.session_created_v1_intents WHERE state IN ('pending','prepared')) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: pending intents exist';END IF;
 IF EXISTS(SELECT 1 FROM sessions.session_created_v1_state WHERE history_complete_at IS NOT NULL)
   AND current_setting('session_created_v1.drop_fences',true) IS DISTINCT FROM 'true' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session.created.v1: the prior-seen fence is kept (set session_created_v1.drop_fences to true to drop it)';END IF;
END $guard$;
DROP TRIGGER session_created_v1_seen_insert ON sessions.ingest_record_revisions;
DROP TRIGGER session_created_v1_seen_update ON sessions.ingest_record_revisions;
DROP TRIGGER session_created_v1_seen_delete ON sessions.ingest_record_revisions;
DROP TRIGGER session_created_v1_claim_insert ON sessions.ingest_session_ownership;
DROP TRIGGER session_created_v1_intent_guard ON sessions.session_created_v1_intents;
DROP TRIGGER session_created_v1_erase_fence_insert ON sessions.session_erasure_fences;
DROP TRIGGER session_created_v1_erase_deletion_insert ON sessions.upload_deletions;
DROP TRIGGER session_created_v1_erase_deletion_update ON sessions.upload_deletions;
DROP TRIGGER session_created_v1_erase_user_insert ON sessions.operator_user_erasures;
DROP TRIGGER session_created_v1_erase_reset_insert ON sessions.upload_resets;
DROP TRIGGER session_created_v1_erase_reset_update ON sessions.upload_resets;
DROP FUNCTION sessions.session_created_v1_cutover(integer),
 sessions.session_created_v1_erase_reset(),
 sessions.session_created_v1_erase_user(),
 sessions.session_created_v1_erase_deselected(),
 sessions.session_created_v1_erase_fenced(),
 sessions.session_created_v1_erase_matching(text,text,text,text,text,timestamp with time zone),
 sessions.session_created_v1_s3_resolve(jsonb),
 sessions.session_created_v1_s3_pending(jsonb),
 sessions.session_created_v1_prepare(jsonb),
 sessions.session_created_v1_live_start(jsonb),
 sessions.session_created_v1_settle(jsonb),
 sessions.session_created_v1_claim(jsonb),
 sessions.session_created_v1_clear_erased(uuid,text),
 sessions.session_created_v1_witness(xid8),
 sessions.session_created_v1_contested(text,text,text,text,text,text),
 sessions.session_created_v1_aliased(text,text,text,text),
 sessions.session_created_v1_indexed(text),
 sessions.ingest_commit_batch_session_created_v1(jsonb),
 sessions.session_created_v1_public_reason(text,integer),
 sessions.session_created_v1_live(text,text),
 sessions.session_created_v1_batch_keys(text,text,text,jsonb,jsonb),
 sessions.session_created_v1_record_claim(),
 sessions.session_created_v1_record_deleted(),
 sessions.session_created_v1_record_seen(),
 sessions.session_created_v1_erased(text,text,text,text,text,timestamp with time zone),
 sessions.session_created_v1_suppress(uuid,text),
 sessions.session_created_v1_observe(jsonb,text),
 sessions.session_created_v1_mark(jsonb),
 sessions.session_created_v1_digests(jsonb),
 sessions.session_created_v1_origin_digest(text,text,text),
 sessions.session_created_v1_user_digest(text,text,text),
 sessions.session_created_v1_key_digest(text,text,text,text),
 sessions.session_created_v1_id_digest(text),
 sessions.session_created_v1_hmac(text),
 sessions.session_created_v1_intent_guard();
DROP TABLE sessions.session_created_v1_intents, sessions.session_created_v1_live_starts, sessions.session_created_v1_origin_users, sessions.session_created_v1_seen,
 sessions.session_created_v1_state, sessions.session_created_v1_key;
DROP INDEX sessions.session_created_v1_ownership_session, sessions.session_created_v1_index_session, sessions.session_created_v1_index_canonical;
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261223120000_session_created_v1.sql';
COMMIT;
