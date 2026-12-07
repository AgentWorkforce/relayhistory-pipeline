-- Hosted work-group evidence catch-up. This adds one narrow runtime boundary:
-- a bounded call may enqueue the existing, authority-checked search job for a
-- directory row that the explicit evidence bootstrap marked not ready. It
-- does not mark rows, clear membership, project evidence, or mutate any other
-- table. The Lambda mode and its schedule remain default-off in code.

CREATE FUNCTION sessions.work_group_evidence_catch_up_v1(p_limit integer)
RETURNS TABLE (visited integer, enqueued integer, skipped integer)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '250ms'
AS $catch_up$
DECLARE
  candidate record;
  v_visited integer := 0;
  v_enqueued integer := 0;
  v_skipped integer := 0;
BEGIN
  IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 500 THEN
    RAISE EXCEPTION USING ERRCODE='22023',
      MESSAGE='work group evidence catch-up: limit must be an integer from 1 to 500';
  END IF;

  FOR candidate IN
    WITH marked AS MATERIALIZED (
      SELECT DISTINCT ON (d.org_id,d.workspace_id,d.harness,d.session_id)
             d.org_id,d.workspace_id,d.harness,d.session_id,
             m.created_at,m.run_id,m.member_no
        FROM sessions.work_group_evidence_bootstrap_members AS m
        JOIN sessions.session_directory AS d
          ON (d.org_id,d.workspace_id,d.harness,d.session_id)=
             (m.org_id,m.workspace_id,m.harness,m.session_id)
       WHERE NOT m.erased
         AND d.deleted_at IS NULL
         AND d.event_projection_ready IS NOT TRUE
       ORDER BY d.org_id,d.workspace_id,d.harness,d.session_id,
                m.created_at,m.run_id,m.member_no
    )
    SELECT marked.org_id,marked.workspace_id,marked.harness,marked.session_id,
           head.physical_session,head.machine_id,head.current_key,
           head.pointer_revision,head.schema_generation,head.trace_id
      FROM marked
      CROSS JOIN LATERAL (
        SELECT h.physical_session,h.machine_id,h.current_key,h.pointer_revision,
               a.schema_generation,p.trace_id
          FROM sessions.ingest_publication_heads AS h
          JOIN sessions.session_index AS p
            ON (p.org_id,p.workspace_id,p.harness,p.session_id,p.machine_id,
                p.manifest_key,p.revision)=
               (h.org_id,h.workspace_id,h.physical_source,h.physical_session,
                h.machine_id,h.current_key,h.pointer_revision)
          JOIN sessions.ingest_publication_images AS i
            ON (i.manifest_key,i.generation,i.pointer_revision,i.raw_sha256)=
               (h.current_key,h.generation,h.pointer_revision,h.current_raw_sha256)
          JOIN sessions.ingest_publication_attempts AS a
            ON a.attempt_token=i.attempt_token
           AND a.state='published' AND a.published_at IS NOT NULL
           AND (a.org_id,a.workspace_id,a.user_id,a.origin_id)=
               (h.org_id,h.workspace_id,h.user_id,h.origin_id)
         WHERE h.state='live'
           AND (h.org_id,h.workspace_id,h.physical_source)=
               (marked.org_id,marked.workspace_id,marked.harness)
           AND p.deleted_at IS NULL AND p.scrubbed IS TRUE
           AND NOT p.scrub_quarantined
           AND coalesce(p.canonical_session_id,p.session_id)=marked.session_id
         ORDER BY h.current_key COLLATE "C"
         LIMIT 1
      ) AS head
     ORDER BY marked.created_at,marked.run_id,marked.member_no,
              marked.org_id,marked.workspace_id,marked.harness,marked.session_id
     LIMIT least(p_limit,500)
  LOOP
    v_visited := v_visited + 1;
    BEGIN
      PERFORM sessions.enqueue_managed_search_wake_v1(
        jsonb_build_object(
          'orgId',candidate.org_id,
          'workspaceId',candidate.workspace_id,
          'harness',candidate.harness,
          'sessionId',candidate.physical_session,
          'machineId',candidate.machine_id,
          'manifestKey',candidate.current_key,
          'revision',candidate.pointer_revision::text,
          'schemaGeneration',candidate.schema_generation
        ),
        candidate.trace_id
      );
      v_enqueued := v_enqueued + 1;
    EXCEPTION
      -- Publication currency can change between discovery and its existing
      -- authority lock. A busy or retired row is retried by a later tick; one
      -- row never aborts the rest of the bounded page.
      WHEN serialization_failure OR lock_not_available OR no_data_found OR raise_exception THEN
        v_skipped := v_skipped + 1;
    END;
  END LOOP;

  RETURN QUERY SELECT v_visited,v_enqueued,v_skipped;
END
$catch_up$;

-- The migrator grants this function to the configured application runtime
-- role from RUNTIME_APPLICATION_FUNCTIONS. No ambient or operator role gets a
-- direct grant; the owner retains its implicit privilege.
REVOKE ALL ON FUNCTION sessions.work_group_evidence_catch_up_v1(integer)
  FROM PUBLIC, anon, authenticated, service_role,
       search_consumer_runtime, bulls96_read_api,
       bulls96_session_ingest, bulls96_session_ingest_seeder;
