-- Hosted work-group evidence catch-up. This adds one narrow runtime boundary:
-- a bounded call may enqueue the existing, authority-checked search job for a
-- managed publication, or the ordinary pointer-clock search job for a trusted
-- import, when the explicit evidence bootstrap marked that directory row not
-- ready. It never reopens the same epoch after its dead-letter boundary. It
-- does not mark rows, clear membership, project evidence, or mutate any other
-- table. The Lambda mode and its schedule remain default-off in code.

CREATE FUNCTION sessions.work_group_evidence_catch_up_v1(p_limit integer)
RETURNS TABLE (visited integer, enqueued integer, skipped integer)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '250ms'
SET statement_timeout = '15s'
AS $catch_up$
DECLARE
  candidate record;
  v_message jsonb;
  v_rows integer;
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
    ), projected AS MATERIALIZED (
      SELECT marked.org_id,marked.workspace_id,marked.harness,marked.session_id,
             marked.created_at,marked.run_id,marked.member_no,
             d.event_projection_epoch AS epoch,
             concat_ws(chr(31),'search',marked.org_id,marked.workspace_id,
                       marked.harness,marked.session_id) AS work_key,
             live.managed,live.pointer_at,live.trace_id,live.revision,
             head.physical_session,head.machine_id,head.current_key,
             head.pointer_revision,head.schema_generation,head.managed_trace_id
        FROM marked
        JOIN sessions.session_directory AS d
          ON (d.org_id,d.workspace_id,d.harness,d.session_id)=
             (marked.org_id,marked.workspace_id,marked.harness,marked.session_id)
        CROSS JOIN LATERAL (
          SELECT bool_or(
                   p.manifest_key LIKE '%/upload-generations/%'
                   OR EXISTS (
                     SELECT 1 FROM sessions.ingest_publication_heads AS mh
                      WHERE mh.current_key=p.manifest_key
                   )) AS managed,
                 to_char(max(p.indexed_at) AT TIME ZONE 'UTC',
                         'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS pointer_at,
                 (array_agg(p.trace_id ORDER BY p.indexed_at DESC,
                                           p.manifest_key COLLATE "C"))[1] AS trace_id,
                 max(p.revision) AS revision
            FROM sessions.session_index AS p
           WHERE p.org_id=marked.org_id
             AND p.workspace_id=marked.workspace_id
             AND p.harness=marked.harness
             AND coalesce(p.canonical_session_id,p.session_id)=marked.session_id
             AND p.deleted_at IS NULL
          HAVING count(*) > 0
        ) AS live
        LEFT JOIN LATERAL (
          SELECT h.physical_session,h.machine_id,h.current_key,h.pointer_revision,
                 a.schema_generation,p.trace_id AS managed_trace_id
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
        ) AS head ON live.managed
    )
    SELECT projected.*
      FROM projected
     WHERE (NOT projected.managed OR projected.current_key IS NOT NULL)
       AND NOT EXISTS (
         SELECT 1 FROM sessions.pipeline_jobs AS j
          WHERE j.stage='search-index'
            AND j.work_key=projected.work_key
            AND (j.message->'payload'->>'epoch')::bigint >= projected.epoch
       )
       AND NOT EXISTS (
         SELECT 1 FROM sessions.pipeline_dead_letters AS l
          WHERE l.stage='search-index' AND l.state<>'resolved'
            AND l.message->>'workKey'=projected.work_key
            AND (l.message->'payload'->>'epoch')::bigint >= projected.epoch
       )
     ORDER BY projected.created_at,projected.run_id,projected.member_no,
              projected.org_id,projected.workspace_id,projected.harness,projected.session_id
     LIMIT least(p_limit,500)
  LOOP
    v_visited := v_visited + 1;
    IF candidate.epoch NOT BETWEEN 0 AND 9007199254740991
       OR position(chr(31) IN concat(candidate.org_id,candidate.workspace_id,
                                     candidate.harness,candidate.session_id)) > 0 THEN
      v_skipped := v_skipped + 1;
      CONTINUE;
    END IF;
    BEGIN
      IF candidate.managed THEN
        -- A statement snapshot sees either the queue row or the committed
        -- letter while a concurrent attempt parks, never a gap between them.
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
          candidate.managed_trace_id
        )
        WHERE NOT EXISTS (
                SELECT 1 FROM sessions.pipeline_jobs AS j
                 WHERE j.stage='search-index' AND j.work_key=candidate.work_key
                   AND (j.message->'payload'->>'epoch')::bigint >= candidate.epoch
              )
          AND NOT EXISTS (
                SELECT 1 FROM sessions.pipeline_dead_letters AS l
                 WHERE l.stage='search-index' AND l.state<>'resolved'
                   AND l.message->>'workKey'=candidate.work_key
                   AND (l.message->'payload'->>'epoch')::bigint >= candidate.epoch
              );
        GET DIAGNOSTICS v_rows = ROW_COUNT;
      ELSE
        v_message := jsonb_build_object(
          'v',1,'stage','search-index','workKey',candidate.work_key,
          'ctx',jsonb_build_object(
            'traceId',candidate.trace_id,
            'orgId',candidate.org_id,
            'workspaceId',candidate.workspace_id,
            'harness',candidate.harness,
            'sessionId',candidate.session_id
          ),
          'payload',jsonb_build_object(
            'epoch',candidate.epoch,
            'clock',jsonb_build_object('source','pointer','at',candidate.pointer_at)
          )
        ) || CASE WHEN candidate.revision BETWEEN 0 AND 9007199254740991
                  THEN jsonb_build_object('revision',candidate.revision)
                  ELSE '{}'::jsonb END;

        INSERT INTO sessions.pipeline_jobs AS jobs
          (stage,work_key,trace_id,org_id,workspace_id,session_id,message,visible_at)
        SELECT 'search-index',candidate.work_key,candidate.trace_id,
               candidate.org_id,candidate.workspace_id,candidate.session_id,
               v_message,now()
         WHERE NOT EXISTS (
                 SELECT 1 FROM sessions.pipeline_jobs AS j
                  WHERE j.stage='search-index' AND j.work_key=candidate.work_key
                    AND (j.message->'payload'->>'epoch')::bigint >= candidate.epoch
               )
           AND NOT EXISTS (
                 SELECT 1 FROM sessions.pipeline_dead_letters AS l
                  WHERE l.stage='search-index' AND l.state<>'resolved'
                    AND l.message->>'workKey'=candidate.work_key
                    AND (l.message->'payload'->>'epoch')::bigint >= candidate.epoch
               )
        ON CONFLICT (work_key) WHERE stage='search-index'
        DO UPDATE SET message=EXCLUDED.message,trace_id=EXCLUDED.trace_id,
          attempts=0,dlq=false,
          visible_at=CASE WHEN jobs.lease_id IS NULL
                          THEN least(jobs.visible_at,EXCLUDED.visible_at)
                          ELSE jobs.visible_at END
        WHERE (EXCLUDED.message->'payload'->>'epoch')::bigint >
              (jobs.message->'payload'->>'epoch')::bigint;
        GET DIAGNOSTICS v_rows = ROW_COUNT;
      END IF;
      IF v_rows = 1 THEN v_enqueued := v_enqueued + 1;
      ELSE v_skipped := v_skipped + 1;
      END IF;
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
