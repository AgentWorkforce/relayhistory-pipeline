-- Runtime proof for the explicit hosted work-group evidence bootstrap. The
-- application login can execute one wrapper: after the scheduled Lambda has
-- completed its ordinary drain without a failure or deadline exit, it runs the
-- bounded catch-up and records a content-free success heartbeat only after
-- that call returns. An idle successful drain and an all-skipped bounded
-- catch-up are healthy; a claim/settle failure, deadline exit, or RPC refusal
-- records nothing.
-- The operator bootstrap reads the owner-only singleton and refuses mutation
-- unless it is fresh. No queue, membership, directory, or health-table DML is
-- granted to the runtime role.

CREATE TABLE sessions.work_group_evidence_catch_up_health (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  last_success_at timestamptz NOT NULL,
  visited integer NOT NULL CHECK (visited BETWEEN 0 AND 500),
  enqueued integer NOT NULL CHECK (enqueued BETWEEN 0 AND visited),
  skipped integer NOT NULL CHECK (skipped BETWEEN 0 AND visited),
  CHECK (enqueued + skipped = visited)
);

ALTER TABLE sessions.work_group_evidence_catch_up_health ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.work_group_evidence_catch_up_health
  FROM PUBLIC, anon, authenticated, service_role,
       search_consumer_runtime, bulls96_read_api,
       bulls96_session_ingest, bulls96_session_ingest_seeder;
-- A schema-owner default ACL can name an unexpected custom role. Strip every
-- effective non-owner grantee, not only the known application roles above.
DO $health_acl$
DECLARE v_grantee text;
BEGIN
  FOR v_grantee IN
    SELECT DISTINCT r.rolname
      FROM pg_class AS c
      CROSS JOIN LATERAL
        aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) AS a
      JOIN pg_roles AS r ON r.oid=a.grantee
     WHERE c.oid='sessions.work_group_evidence_catch_up_health'::regclass
       AND a.grantee<>c.relowner
  LOOP
    EXECUTE format(
      'REVOKE ALL ON sessions.work_group_evidence_catch_up_health FROM %I',
      v_grantee
    );
  END LOOP;
END
$health_acl$;

CREATE FUNCTION sessions.work_group_evidence_catch_up_run_v1(p_limit integer)
RETURNS TABLE (visited integer, enqueued integer, skipped integer)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '250ms'
AS $catch_up_run$
DECLARE
  v_visited integer;
  v_enqueued integer;
  v_skipped integer;
BEGIN
  SELECT c.visited,c.enqueued,c.skipped
    INTO STRICT v_visited,v_enqueued,v_skipped
    FROM sessions.work_group_evidence_catch_up_v1(p_limit) AS c;

  INSERT INTO sessions.work_group_evidence_catch_up_health
    (singleton,last_success_at,visited,enqueued,skipped)
  VALUES (true,clock_timestamp(),v_visited,v_enqueued,v_skipped)
  ON CONFLICT (singleton) DO UPDATE
    SET last_success_at=EXCLUDED.last_success_at,
        visited=EXCLUDED.visited,
        enqueued=EXCLUDED.enqueued,
        skipped=EXCLUDED.skipped;

  RETURN QUERY SELECT v_visited,v_enqueued,v_skipped;
END
$catch_up_run$;

-- The migrator grants this wrapper to the configured application runtime role
-- from RUNTIME_APPLICATION_FUNCTIONS. The inner RPC stays independently
-- reviewed and the health table remains owner-only.
REVOKE ALL ON FUNCTION sessions.work_group_evidence_catch_up_run_v1(integer)
  FROM PUBLIC, anon, authenticated, service_role,
       search_consumer_runtime, bulls96_read_api,
       bulls96_session_ingest, bulls96_session_ingest_seeder;
DO $wrapper_acl$
DECLARE v_grantee text;
BEGIN
  FOR v_grantee IN
    SELECT DISTINCT r.rolname
      FROM pg_proc AS p
      CROSS JOIN LATERAL
        aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) AS a
      JOIN pg_roles AS r ON r.oid=a.grantee
     WHERE p.oid='sessions.work_group_evidence_catch_up_run_v1(integer)'::regprocedure
       AND a.grantee<>p.proowner
  LOOP
    EXECUTE format(
      'REVOKE ALL ON FUNCTION sessions.work_group_evidence_catch_up_run_v1(integer) FROM %I',
      v_grantee
    );
  END LOOP;
END
$wrapper_acl$;
