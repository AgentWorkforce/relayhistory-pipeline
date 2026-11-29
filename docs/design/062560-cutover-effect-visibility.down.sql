-- DESIGN FOR REVIEW: the down of slot 20261105062560 (docs/design/062560-cutover-effect-visibility.sql). Landing
-- moves it to supabase/rollbacks/20261105062560_cutover_effect_visibility.down.sql, with the migrator's ledger guard
-- (own checksum, no later upstream step) added the way every generated down has it. Code only: running it against
-- any real database needs Khaliq's explicit OK.
--
-- It restores 062340's EXACT retained shape (062340 owner review bee89c85eb5c, item 1): 062340's up refuses a reapply
-- over a history that is not its shape, and its down refuses a drifted one, so this slot owns the reversal of the
-- four objects it added to sessions.ingest_org_erasure_history: the NOT VALID check, the unique index, the default
-- and the row_id column. Dropping the column discards every id, so evidence recorded against them can never match
-- again: after a reapply every surviving row is unidentified (refused_unidentified) and new rows get new random ids.
-- The dropped column stays in pg_attribute as attisdropped, which 062340's shape predicate ignores.
--
-- Refused (55000) while any hold is not released: effect rows and their claims die with the tables, so a live hold
-- must not depend on them. Short lock_timeout: the ALTER TABLE briefly blocks every org's erasure recorders.
BEGIN;
SET LOCAL lock_timeout = '5s';
DO $down_guard$ BEGIN
  LOCK TABLE sessions.ingest_org_admission_holds IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_admission_holds WHERE state <> 'released') THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cutover effect visibility: a hold is not released; nothing changed';
  END IF;
END $down_guard$;
DROP FUNCTION IF EXISTS sessions.cutover_direct_activate(text, text, text, text, text, bigint, uuid, bigint, bigint, text, uuid, text, boolean);
DROP FUNCTION IF EXISTS sessions.cutover_direct_prepare(text, text, text, text, text, text, text, text, text, text, bigint, uuid, bigint, bigint, text, uuid, text, uuid[], pg_snapshot);
DO $scope_drop$ DECLARE t text; BEGIN
  FOREACH t IN ARRAY ARRAY['operator_user_erasures', 'session_erasure_fences', 'session_erasure_receipts', 'session_erasure_events',
    'session_erasure_runs', 'session_erasure_scopes', 'session_erasure_writes', 'upload_deletions', 'upload_resets', 'upload_erasure_rearm',
    'relayfacts_erasure_fences', 'session_analysis_purge_fences', 'session_analysis_purge_authority', 'ingest_frozen_source_deletions',
    'ingest_frozen_source_resets'] LOOP
    EXECUTE format('DROP TRIGGER IF EXISTS cutover_erasure_scope_record ON sessions.%I', t);
  END LOOP;
END $scope_drop$;
DROP FUNCTION IF EXISTS sessions.cutover_restore_watermark(text, text);
DROP FUNCTION IF EXISTS sessions.cutover_hold_key_holders(text);
DROP FUNCTION IF EXISTS sessions.cutover_scope_unbound(text);
DROP FUNCTION IF EXISTS sessions.cutover_effect_revoked(text, pg_snapshot, text, text, text, text, text);
DROP FUNCTION IF EXISTS sessions.cutover_scope_recording();
DROP FUNCTION IF EXISTS sessions.cutover_erasure_scope_record();
DROP FUNCTION IF EXISTS sessions.cutover_scope_of(text, jsonb);
DROP TABLE IF EXISTS sessions.cutover_erasure_scopes;
DROP TABLE IF EXISTS sessions.cutover_scope_apply;
DROP FUNCTION IF EXISTS sessions.cutover_scope_guard();
DROP FUNCTION IF EXISTS sessions.cutover_effect_adopt(text, text, uuid, text, text);
DROP FUNCTION IF EXISTS sessions.cutover_effect_verdict(text, text, text[]);
DROP FUNCTION IF EXISTS sessions.cutover_effect_commit(text, text, text, boolean, bigint, uuid);
DROP FUNCTION IF EXISTS sessions.cutover_effect_publish(text, text, text, text, text, text, text, text, text, text, pg_snapshot, bigint, uuid);
DROP FUNCTION IF EXISTS sessions.cutover_effect_generation(text, text, text, text, text, text);
DROP FUNCTION IF EXISTS sessions.cutover_attempt_register(text, text, bigint, uuid, uuid);
DROP FUNCTION IF EXISTS sessions.cutover_direct_hold(text, uuid, text);
DROP FUNCTION IF EXISTS sessions.cutover_latest_hold(text);
DROP FUNCTION IF EXISTS sessions.cutover_live_hold(text);
DROP TABLE IF EXISTS sessions.cutover_effect_adoptions;
DROP TABLE IF EXISTS sessions.cutover_effects;
DROP TABLE IF EXISTS sessions.cutover_batch_attempts;
DROP FUNCTION IF EXISTS sessions.cutover_drain_lease_register(text, bigint);
DROP TABLE IF EXISTS sessions.cutover_drain_leases;
ALTER TABLE sessions.ingest_org_erasure_history DROP CONSTRAINT IF EXISTS ingest_org_erasure_history_row_id_present;
DROP INDEX IF EXISTS sessions.ingest_org_erasure_history_row_id;
ALTER TABLE sessions.ingest_org_erasure_history ALTER COLUMN row_id DROP DEFAULT;
ALTER TABLE sessions.ingest_org_erasure_history DROP COLUMN IF EXISTS row_id;
COMMIT;
