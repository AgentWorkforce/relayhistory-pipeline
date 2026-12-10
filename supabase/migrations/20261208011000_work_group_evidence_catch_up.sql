-- Hosted work-group evidence catch-up. This adds one narrow runtime boundary:
-- a bounded call may enqueue the existing, authority-checked search job for a
-- managed publication, or the ordinary pointer-clock search job for a trusted
-- import, when the explicit evidence bootstrap marked that directory row not
-- ready. It never reopens the same epoch after its dead-letter boundary. It
-- does not mark rows, clear membership, project evidence, or mutate any other
-- table other than its sealed, opaque keyset cursor. p_limit caps enqueues; a
-- fixed sixteen-candidate retry headroom bounds authority revalidation and the
-- total scan remains capped at 500. The cursor advances past every visited
-- window, so a refused prefix cannot strand healthy members, and stores no
-- tenant/session identifier. The Lambda mode and schedule remain default-off.

CREATE TABLE sessions.work_group_evidence_catch_up_cursor (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  created_at timestamptz,
  run_id uuid,
  member_no smallint,
  CHECK (
    (created_at IS NULL AND run_id IS NULL AND member_no IS NULL)
    OR
    (created_at IS NOT NULL AND run_id IS NOT NULL
      AND member_no BETWEEN 1 AND 500)
  )
);
INSERT INTO sessions.work_group_evidence_catch_up_cursor DEFAULT VALUES;
ALTER TABLE sessions.work_group_evidence_catch_up_cursor ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.work_group_evidence_catch_up_cursor
  FROM PUBLIC, anon, authenticated, service_role,
       search_consumer_runtime, bulls96_read_api,
       bulls96_session_ingest, bulls96_session_ingest_seeder;
-- A schema-owner default ACL can name an unexpected custom role. Strip every
-- effective non-owner grantee, not only the known application roles above.
DO $cursor_acl$
DECLARE v_grantee text;
BEGIN
  FOR v_grantee IN
    SELECT DISTINCT r.rolname
      FROM pg_class AS c
      CROSS JOIN LATERAL
        aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) AS a
      JOIN pg_roles AS r ON r.oid=a.grantee
     WHERE c.oid='sessions.work_group_evidence_catch_up_cursor'::regclass
       AND a.grantee<>c.relowner
  LOOP
    EXECUTE format(
      'REVOKE ALL ON sessions.work_group_evidence_catch_up_cursor FROM %I',
      v_grantee
    );
  END LOOP;
END
$cursor_acl$;

CREATE FUNCTION sessions.work_group_evidence_catch_up_v1(p_limit integer)
RETURNS TABLE (visited integer, enqueued integer, skipped integer)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET lock_timeout = '250ms'
SET statement_timeout = '15s'
AS $catch_up$
DECLARE
  candidate record;
  v_cursor sessions.work_group_evidence_catch_up_cursor%ROWTYPE;
  v_last_created_at timestamptz;
  v_last_run_id uuid;
  v_last_member_no smallint;
  v_scan_limit integer;
  v_authority jsonb;
  v_authority_schema_generation text;
  v_head sessions.ingest_publication_heads%ROWTYPE;
  v_epoch bigint;
  v_canonical_id text;
  v_provenance_schema_generation text;
  v_publication_time timestamptz;
  v_trace uuid;
  v_pointer_at text;
  v_pointer_revision bigint;
  v_pointer_managed boolean;
  v_work_key text;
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

  -- The sealed row serializes cursor movement across racing runtime calls.
  -- Its position is an opaque bootstrap ordinal, never a tenant/session key.
  SELECT * INTO STRICT v_cursor
    FROM sessions.work_group_evidence_catch_up_cursor
   WHERE singleton
   FOR UPDATE;
  v_scan_limit := least(500,p_limit+16);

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
             head.pointer_revision,head.generation,
             clocks.publication_time AS managed_publication_time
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
                 h.generation
            FROM sessions.ingest_publication_heads AS h
            JOIN sessions.ingest_publication_generations AS g
              ON g.generation=h.generation AND g.state='live'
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
        LEFT JOIN LATERAL (
          SELECT max(a.published_at) AS publication_time
            FROM sessions.ingest_publication_heads AS sibling
            JOIN sessions.session_index AS p
              ON (p.org_id,p.workspace_id,p.harness,p.session_id,p.machine_id,
                  p.manifest_key,p.revision)=
                 (sibling.org_id,sibling.workspace_id,sibling.physical_source,
                  sibling.physical_session,sibling.machine_id,
                  sibling.current_key,sibling.pointer_revision)
            LEFT JOIN sessions.ingest_publication_images AS i
              ON (i.manifest_key,i.generation,i.pointer_revision,i.raw_sha256)=
                 (sibling.current_key,sibling.generation,
                  sibling.pointer_revision,sibling.current_raw_sha256)
            LEFT JOIN sessions.ingest_publication_attempts AS a
              ON a.attempt_token=i.attempt_token AND a.state='published'
             AND (a.org_id,a.workspace_id,a.user_id,a.origin_id)=
                 (sibling.org_id,sibling.workspace_id,
                  sibling.user_id,sibling.origin_id)
           WHERE sibling.state='live'
             AND p.deleted_at IS NULL AND p.scrubbed IS TRUE
             AND NOT p.scrub_quarantined
             AND (p.org_id,p.workspace_id,p.harness,
                  coalesce(p.canonical_session_id,p.session_id))=
                 (marked.org_id,marked.workspace_id,
                  marked.harness,marked.session_id)
          HAVING count(*)>0 AND count(*)=count(a.published_at)
        ) AS clocks ON live.managed
    ), eligible AS MATERIALIZED (
      SELECT projected.*
        FROM projected
       WHERE projected.epoch BETWEEN 0 AND 9007199254740991
         AND position(chr(31) IN concat(projected.org_id,
                                         projected.workspace_id,
                                         projected.harness,
                                         projected.session_id))=0
         AND CASE WHEN projected.managed THEN
               projected.current_key IS NOT NULL
               AND projected.pointer_revision BETWEEN 1 AND 9007199254740991
               AND projected.managed_publication_time IS NOT NULL
             ELSE
               projected.pointer_at IS NOT NULL
               AND projected.trace_id IS NOT NULL
               AND projected.trace_id<>'00000000-0000-0000-0000-000000000000'::uuid
             END
         AND (
           v_cursor.created_at IS NULL
           OR (projected.created_at,projected.run_id,projected.member_no)>
              (v_cursor.created_at,v_cursor.run_id,v_cursor.member_no)
         )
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
    )
    SELECT eligible.*
      FROM eligible
     ORDER BY eligible.created_at,eligible.run_id,eligible.member_no,
              eligible.org_id,eligible.workspace_id,
              eligible.harness,eligible.session_id
     -- p_limit caps enqueues. Sixteen extra candidates are a fixed retry
     -- budget for authority races between discovery and the fresh lock; the
     -- opaque cursor is the only non-job DML and the absolute scan cap is 500.
     LIMIT v_scan_limit
  LOOP
    v_visited := v_visited + 1;
    v_last_created_at := candidate.created_at;
    v_last_run_id := candidate.run_id;
    v_last_member_no := candidate.member_no;
    IF candidate.epoch NOT BETWEEN 0 AND 9007199254740991
       OR position(chr(31) IN concat(candidate.org_id,candidate.workspace_id,
                                     candidate.harness,candidate.session_id)) > 0 THEN
      v_skipped := v_skipped + 1;
      CONTINUE;
    END IF;
    BEGIN
      IF candidate.managed THEN
        -- Authority is the currently admitted schema generation, while the
        -- publish provenance is the historical generation that produced the
        -- still-live image. A schema cutover must not rewrite that history or
        -- make a valid live head unwakeable.
        SELECT generation INTO STRICT v_authority_schema_generation
          FROM sessions.__96bulls_role_validation
         WHERE name='session_directory_search_worker' AND status='pass'
         FOR SHARE;
        v_authority := sessions.session_publication_lock(jsonb_build_object(
          'orgId',candidate.org_id,
          'workspaceId',candidate.workspace_id,
          'harness',candidate.harness,
          'sessionId',candidate.physical_session,
          'machineId',candidate.machine_id,
          'manifestKey',candidate.current_key,
          'revision',candidate.pointer_revision::text,
          'schemaGeneration',v_authority_schema_generation
        ));
        IF v_authority->'managed' IS DISTINCT FROM 'true'::jsonb
           OR v_authority->'current' IS DISTINCT FROM 'true'::jsonb
           OR (v_authority->>'generation')::uuid IS DISTINCT FROM candidate.generation
           OR (v_authority->>'revision')::bigint IS DISTINCT FROM candidate.pointer_revision THEN
          RAISE no_data_found;
        END IF;

        SELECT * INTO STRICT v_head
          FROM sessions.ingest_publication_heads
         WHERE generation=(v_authority->>'generation')::uuid
           AND current_key=candidate.current_key AND state='live';
        IF v_head.source='_none' AND v_head.session_id='_origin' THEN
          RAISE no_data_found;
        END IF;

        SELECT d.event_projection_epoch,d.session_id,p.trace_id
          INTO STRICT v_epoch,v_canonical_id,v_trace
          FROM sessions.session_index AS p
          JOIN sessions.session_directory AS d
            ON (d.org_id,d.workspace_id,d.harness,d.session_id)=
               (p.org_id,p.workspace_id,p.harness,
                coalesce(p.canonical_session_id,p.session_id))
         WHERE (p.org_id,p.workspace_id,p.harness,p.session_id,p.machine_id)=
               (v_head.org_id,v_head.workspace_id,v_head.physical_source,
                v_head.physical_session,v_head.machine_id)
           AND p.manifest_key=v_head.current_key
           AND p.revision=v_head.pointer_revision
           AND p.deleted_at IS NULL AND p.scrubbed IS TRUE
           AND NOT p.scrub_quarantined AND d.deleted_at IS NULL;

        -- Preserve the exact image/attempt generation that supplied the
        -- publish timestamp. The current PASS marker above only proves that
        -- this still-live head may act now.
        SELECT a.published_at,a.schema_generation
          INTO STRICT v_publication_time,v_provenance_schema_generation
          FROM sessions.ingest_publication_images AS i
          JOIN sessions.ingest_publication_attempts AS a
            ON a.attempt_token=i.attempt_token
          JOIN sessions.ingest_stage_intents AS s
            ON s.stage_token=a.stage_token
         WHERE i.manifest_key=v_head.current_key
           AND i.generation=v_head.generation
           AND i.pointer_revision=v_head.pointer_revision
           AND i.raw_sha256=v_head.current_raw_sha256
           AND (a.org_id,a.workspace_id,a.user_id,a.origin_id)=
               (v_head.org_id,v_head.workspace_id,v_head.user_id,v_head.origin_id)
           AND (s.org_id,s.workspace_id,s.user_id,s.origin_id,s.batch_id,s.digest)=
               (a.org_id,a.workspace_id,a.user_id,a.origin_id,a.batch_id,a.digest)
           AND a.state='published' AND a.published_at IS NOT NULL;

        -- Every live sibling of the canonical scope must still carry its own
        -- published attempt. MAX alone would silently accept a missing clock.
        SELECT max(a.published_at) INTO STRICT v_publication_time
          FROM sessions.ingest_publication_heads AS sibling
          JOIN sessions.session_index AS p
            ON (p.org_id,p.workspace_id,p.harness,p.session_id,p.machine_id,
                p.manifest_key,p.revision)=
               (sibling.org_id,sibling.workspace_id,sibling.physical_source,
                sibling.physical_session,sibling.machine_id,
                sibling.current_key,sibling.pointer_revision)
          LEFT JOIN sessions.ingest_publication_images AS i
            ON (i.manifest_key,i.generation,i.pointer_revision,i.raw_sha256)=
               (sibling.current_key,sibling.generation,
                sibling.pointer_revision,sibling.current_raw_sha256)
          LEFT JOIN sessions.ingest_publication_attempts AS a
            ON a.attempt_token=i.attempt_token AND a.state='published'
           AND (a.org_id,a.workspace_id,a.user_id,a.origin_id)=
               (sibling.org_id,sibling.workspace_id,
                sibling.user_id,sibling.origin_id)
         WHERE sibling.state='live'
           AND p.deleted_at IS NULL AND p.scrubbed IS TRUE
           AND NOT p.scrub_quarantined
           AND (p.org_id,p.workspace_id,p.harness,
                coalesce(p.canonical_session_id,p.session_id))=
               (v_head.org_id,v_head.workspace_id,
                v_head.physical_source,v_canonical_id)
        HAVING count(*)>0 AND count(*)=count(a.published_at);

        IF v_epoch NOT BETWEEN 0 AND 9007199254740991
           OR v_head.pointer_revision>9007199254740991
           OR v_canonical_id<>v_head.session_id
           OR v_trace IS NULL
           OR v_trace='00000000-0000-0000-0000-000000000000'::uuid
           OR position(chr(31) IN concat(v_head.org_id,v_head.workspace_id,
                                         v_head.physical_source,v_canonical_id))>0 THEN
          RAISE no_data_found;
        END IF;
        v_work_key := concat_ws(chr(31),'search',v_head.org_id,
                                v_head.workspace_id,v_head.physical_source,
                                v_canonical_id);
        v_message := jsonb_build_object(
          'v',1,'stage','search-index','workKey',v_work_key,
          'revision',v_head.pointer_revision,
          'ctx',jsonb_build_object(
            'traceId',v_trace,'orgId',v_head.org_id,
            'workspaceId',v_head.workspace_id,
            'harness',v_head.physical_source,'sessionId',v_canonical_id
          ),
          'payload',jsonb_build_object(
            'epoch',v_epoch,'generation',v_head.generation,
            'schema_generation',v_provenance_schema_generation,
            'clock',jsonb_build_object(
              'source','publish',
              'at',to_char(v_publication_time AT TIME ZONE 'UTC',
                           'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
            )
          )
        );

        -- One statement sees either a concurrent queue row or its committed
        -- letter while an attempt parks, never a gap between them.
        INSERT INTO sessions.pipeline_jobs AS jobs
          (stage,work_key,trace_id,org_id,workspace_id,session_id,message,visible_at)
        SELECT 'search-index',v_work_key,v_trace,v_head.org_id,
               v_head.workspace_id,v_canonical_id,v_message,now()
         WHERE NOT EXISTS (
                 SELECT 1 FROM sessions.pipeline_jobs AS j
                  WHERE j.stage='search-index' AND j.work_key=v_work_key
                    AND (j.message->'payload'->>'epoch')::bigint>=v_epoch
               )
           AND NOT EXISTS (
                 SELECT 1 FROM sessions.pipeline_dead_letters AS l
                  WHERE l.stage='search-index' AND l.state<>'resolved'
                    AND l.message->>'workKey'=v_work_key
                    AND (l.message->'payload'->>'epoch')::bigint>=v_epoch
               )
        ON CONFLICT (work_key) WHERE stage='search-index'
        DO UPDATE SET message=EXCLUDED.message,trace_id=EXCLUDED.trace_id,
          attempts=0,dlq=false,
          visible_at=CASE WHEN jobs.lease_id IS NULL
                          THEN least(jobs.visible_at,EXCLUDED.visible_at)
                          ELSE jobs.visible_at END
        WHERE (EXCLUDED.message->'payload'->>'epoch')::bigint>
              (jobs.message->'payload'->>'epoch')::bigint;
        GET DIAGNOSTICS v_rows = ROW_COUNT;
      ELSE
        -- Discovery is only a bounded candidate scan. Re-admit the trusted
        -- pointer immediately before enqueue, under the same pointer ->
        -- directory -> membership lock order used by erasure. The first
        -- pointer lock serializes with a tombstone already in flight. The
        -- directory lock then closes the gap for a pointer that committed
        -- after discovery; a second pointer lock includes that committed row.
        PERFORM 1
          FROM sessions.session_index AS p
         WHERE p.org_id=candidate.org_id
           AND p.workspace_id=candidate.workspace_id
           AND p.harness=candidate.harness
           AND coalesce(p.canonical_session_id,p.session_id)=candidate.session_id
           AND p.deleted_at IS NULL
         ORDER BY p.indexed_at DESC,p.manifest_key COLLATE "C"
         FOR SHARE;
        IF NOT FOUND THEN RAISE no_data_found; END IF;

        SELECT d.event_projection_epoch INTO STRICT v_epoch
          FROM sessions.session_directory AS d
         WHERE (d.org_id,d.workspace_id,d.harness,d.session_id)=
               (candidate.org_id,candidate.workspace_id,
                candidate.harness,candidate.session_id)
           AND d.deleted_at IS NULL
           AND d.event_projection_ready IS NOT TRUE
           AND d.event_projection_epoch=candidate.epoch
         FOR SHARE;

        PERFORM 1
          FROM sessions.session_index AS p
         WHERE p.org_id=candidate.org_id
           AND p.workspace_id=candidate.workspace_id
           AND p.harness=candidate.harness
           AND coalesce(p.canonical_session_id,p.session_id)=candidate.session_id
           AND p.deleted_at IS NULL
         ORDER BY p.indexed_at DESC,p.manifest_key COLLATE "C"
         FOR SHARE;
        IF NOT FOUND THEN RAISE no_data_found; END IF;

        SELECT to_char(max(p.indexed_at) AT TIME ZONE 'UTC',
                       'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
               (array_agg(p.trace_id ORDER BY p.indexed_at DESC,
                                             p.manifest_key COLLATE "C"))[1],
               max(p.revision),
               bool_or(
                 p.manifest_key LIKE '%/upload-generations/%'
                 OR EXISTS (
                   SELECT 1 FROM sessions.ingest_publication_heads AS h
                    WHERE h.current_key=p.manifest_key
                 ))
          INTO STRICT v_pointer_at,v_trace,v_pointer_revision,v_pointer_managed
          FROM sessions.session_index AS p
         WHERE p.org_id=candidate.org_id
           AND p.workspace_id=candidate.workspace_id
           AND p.harness=candidate.harness
           AND coalesce(p.canonical_session_id,p.session_id)=candidate.session_id
           AND p.deleted_at IS NULL
        HAVING count(*)>0;

        PERFORM 1
          FROM sessions.work_group_evidence_bootstrap_members AS m
         WHERE m.run_id=candidate.run_id
           AND m.member_no=candidate.member_no
           AND NOT m.erased
           AND (m.org_id,m.workspace_id,m.harness,m.session_id)=
               (candidate.org_id,candidate.workspace_id,
                candidate.harness,candidate.session_id)
         FOR SHARE;
        IF NOT FOUND
           OR v_epoch IS DISTINCT FROM candidate.epoch
           OR v_pointer_managed
           OR v_pointer_at IS NULL
           OR v_trace IS NULL
           OR v_trace='00000000-0000-0000-0000-000000000000'::uuid THEN
          RAISE no_data_found;
        END IF;

        v_work_key := concat_ws(chr(31),'search',candidate.org_id,
                                candidate.workspace_id,candidate.harness,
                                candidate.session_id);
        v_message := jsonb_build_object(
          'v',1,'stage','search-index','workKey',v_work_key,
          'ctx',jsonb_build_object(
            'traceId',v_trace,
            'orgId',candidate.org_id,
            'workspaceId',candidate.workspace_id,
            'harness',candidate.harness,
            'sessionId',candidate.session_id
          ),
          'payload',jsonb_build_object(
            'epoch',v_epoch,
            'clock',jsonb_build_object('source','pointer','at',v_pointer_at)
          )
        ) || CASE WHEN v_pointer_revision BETWEEN 0 AND 9007199254740991
                  THEN jsonb_build_object('revision',v_pointer_revision)
                  ELSE '{}'::jsonb END;

        INSERT INTO sessions.pipeline_jobs AS jobs
          (stage,work_key,trace_id,org_id,workspace_id,session_id,message,visible_at)
        SELECT 'search-index',v_work_key,v_trace,
               candidate.org_id,candidate.workspace_id,candidate.session_id,
               v_message,now()
         WHERE NOT EXISTS (
                 SELECT 1 FROM sessions.pipeline_jobs AS j
                  WHERE j.stage='search-index' AND j.work_key=v_work_key
                    AND (j.message->'payload'->>'epoch')::bigint >= v_epoch
               )
           AND NOT EXISTS (
                 SELECT 1 FROM sessions.pipeline_dead_letters AS l
                  WHERE l.stage='search-index' AND l.state<>'resolved'
                    AND l.message->>'workKey'=v_work_key
                    AND (l.message->'payload'->>'epoch')::bigint >= v_epoch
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
      WHEN serialization_failure OR lock_not_available OR no_data_found
           OR object_not_in_prerequisite_state OR raise_exception THEN
        v_skipped := v_skipped + 1;
    END;
    EXIT WHEN v_enqueued>=p_limit;
  END LOOP;

  -- Reaching the end without filling the enqueue cap wraps the next tick to
  -- the minimum. A full refused window advances to its last opaque member;
  -- the following tick therefore starts after it. Enqueues and cursor motion
  -- commit atomically in the caller's one transaction.
  IF v_visited=0 OR (v_enqueued<p_limit AND v_visited<v_scan_limit) THEN
    UPDATE sessions.work_group_evidence_catch_up_cursor
       SET created_at=NULL,run_id=NULL,member_no=NULL
     WHERE singleton;
  ELSE
    UPDATE sessions.work_group_evidence_catch_up_cursor
       SET created_at=v_last_created_at,run_id=v_last_run_id,
           member_no=v_last_member_no
     WHERE singleton;
  END IF;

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
