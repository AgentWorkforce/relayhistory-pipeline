-- Reverse of 20261105062520: drops sessions.session_brief_wakeups.trailing_since (T144 trailing state), the arm
-- record (sessions.session_brief_arms, identity only: no content), its session_index trigger, its functions and the 'brief' control, and restores
-- the 20261102000000 session_briefs_forget body. Refused (55000) unless 062520 is applied with this exact checksum,
-- while a later migration is applied, and while any 'brief' control row exists (an operator removes it first: the
-- down never deletes operator rows). Guard, the
-- column drop and ledger removal are one transaction under the migrator lock; on an error the caller must ROLLBACK
-- (or disconnect). After it, finishWakeup must be the pre-062520 store.ts (it names the column).
-- Code only: hosted execution needs Khaliq's separate explicit approval.
BEGIN;
SET LOCAL lock_timeout='5s';
SELECT pg_advisory_xact_lock(961996,1); -- same namespace as the real migrator
DO $rollback_guard$ DECLARE v_sha text; BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session brief trailing: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261105062520_session_brief_trailing.sql')
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session brief trailing: a later migration is applied; roll it back first';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062520_session_brief_trailing.sql' FOR UPDATE;
 IF NOT FOUND OR v_sha<>'89585bd968abdb45a0d965645a093e9b7e42cbc019bf85fb05136af6868c12b6'
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session brief trailing: own applied checksum required';END IF;
 LOCK TABLE sessions.session_intel_controls IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.session_intel_controls WHERE feature='brief')
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session brief trailing: remove the brief control rows first';END IF;
END $rollback_guard$;
CREATE OR REPLACE FUNCTION sessions.session_briefs_forget()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $forget$
BEGIN
  DELETE FROM sessions.session_briefs AS b
   WHERE b.org_id = OLD.org_id AND b.workspace_id = OLD.workspace_id
     AND b.harness = OLD.harness AND b.session_id = OLD.session_id;
  DELETE FROM sessions.session_brief_wakeups AS w
   WHERE w.org_id = OLD.org_id AND w.workspace_id = OLD.workspace_id
     AND w.harness = OLD.harness AND w.session_id = OLD.session_id;
  RETURN NULL;
END
$forget$;
DROP TRIGGER session_brief_arm_on_index ON sessions.session_index;
DROP FUNCTION sessions.session_brief_arm_on_index();
DROP FUNCTION sessions.session_brief_arm_v1(text, text, text, text, text, bigint, text, bytea, text, boolean);
DROP FUNCTION sessions.session_brief_armed_v1(text, text, text, text, text, bigint);
DROP FUNCTION sessions.session_brief_arm_enabled(text, text);
DROP TABLE sessions.session_brief_arms;
ALTER TABLE sessions.session_intel_controls DROP CONSTRAINT session_intel_controls_feature_check;
ALTER TABLE sessions.session_intel_controls ADD CONSTRAINT session_intel_controls_feature_check
  CHECK (feature IN ('advisor', 'conflicts', 'dm', 'claims', 'regen'));
ALTER TABLE sessions.session_brief_wakeups DROP COLUMN trailing_since;
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062520_session_brief_trailing.sql' AND sha256='89585bd968abdb45a0d965645a093e9b7e42cbc019bf85fb05136af6868c12b6';
COMMIT;
