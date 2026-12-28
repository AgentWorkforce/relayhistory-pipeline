BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996, 1);
-- Refuse while external side effects or their verified receipts still depend on this ledger.
DO $guard$
BEGIN
  IF EXISTS (SELECT FROM sessions.linear_plugin_comments) OR EXISTS (SELECT FROM sessions.linear_plugin_erase_receipts) THEN
    RAISE EXCEPTION 'linear plugin rollback requires external comment and receipt retirement';
  END IF;
END
$guard$;
DROP TRIGGER linear_plugin_user_fence ON sessions.relayfacts_erasure_fences;
DROP TRIGGER linear_plugin_operator_fence ON sessions.session_erasure_fences;
DROP FUNCTION sessions.linear_plugin_fence_v1();
DROP FUNCTION sessions.linear_plugin_context_v1(text,text,text,text);
DROP FUNCTION sessions.linear_plugin_enqueue_v1(uuid,text[],text[]);
DROP FUNCTION sessions.linear_plugin_lock_v1(text,text);
DROP TABLE sessions.linear_plugin_budget, sessions.linear_plugin_erase_receipts,
  sessions.linear_plugin_contributions, sessions.linear_plugin_comments,
  sessions.linear_plugin_tickets, sessions.linear_plugin_outbox;
-- Retain the dedicated role. Login provisioning and rotation are operator-owned.

COMMIT;
