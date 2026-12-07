-- Prepared-only slot 20261206194817. Source-backed analysis coverage for the live conflict advisor.
-- Applying this to any real database needs Khaliq's separate, explicit OK.
--
-- covered_through is not an ingest watermark. It is accepted only as a triple with the source-owned
-- complete-prefix stamp and the fenced source revision of the successfully completed analysis. The advisor
-- compares that stored revision with the live pointer-set revision before using the cursor. Legacy and partial
-- evidence remains NULL and therefore conservatively caps a proposed single-holder HIGH to LOW.

-- Fail fast instead of queueing live evidence writers behind either metadata lock. The new columns are nullable and
-- every pre-existing row therefore satisfies the checks. NOT VALID avoids scanning either existing table while the
-- ACCESS EXCLUSIVE lock is held; it still enforces the triple on every new or updated row. Constraint validation is a
-- separate SHARE UPDATE EXCLUSIVE operator step and, like the migration itself, needs Khaliq's explicit OK.
SET LOCAL lock_timeout='5s';

ALTER TABLE sessions.relayfacts_evidence_v1
  ADD COLUMN covered_through timestamptz,
  ADD COLUMN coverage_source_stamp text,
  ADD COLUMN coverage_source_revision text,
  ADD CONSTRAINT relayfacts_evidence_v1_coverage_complete CHECK (
    (covered_through IS NULL AND coverage_source_stamp IS NULL AND coverage_source_revision IS NULL)
    OR (covered_through IS NOT NULL AND isfinite(covered_through)
        AND coverage_source_stamp IS NOT NULL AND coverage_source_revision IS NOT NULL
        AND char_length(coverage_source_stamp) BETWEEN 1 AND 2048 AND coverage_source_stamp !~ '[\r\n]'
        AND coverage_source_revision ~ '^[0-9a-f]{64}$')
  ) NOT VALID;

ALTER TABLE sessions.relayfacts_claim_evidence_v1
  ADD COLUMN covered_through timestamptz,
  ADD COLUMN coverage_source_stamp text,
  ADD COLUMN coverage_source_revision text,
  ADD CONSTRAINT relayfacts_claim_evidence_v1_coverage_complete CHECK (
    (covered_through IS NULL AND coverage_source_stamp IS NULL AND coverage_source_revision IS NULL)
    OR (covered_through IS NOT NULL AND isfinite(covered_through)
        AND coverage_source_stamp IS NOT NULL AND coverage_source_revision IS NOT NULL
        AND char_length(coverage_source_stamp) BETWEEN 1 AND 2048 AND coverage_source_stamp !~ '[\r\n]'
        AND coverage_source_revision ~ '^[0-9a-f]{64}$')
  ) NOT VALID;

-- Shared strict validation for the unchanged writer signatures. An absent triple is legacy/partial evidence;
-- otherwise every member is a bounded string and covered_through is a finite, zoned ISO timestamp. Owner-only:
-- callers enter through one of the two writers below. The extractor and advisor independently reject future
-- cursors; the database does not compare clocks from two hosts.
CREATE FUNCTION sessions.relayfacts_validate_coverage_v1(p_records jsonb)
RETURNS void
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $relayfacts_validate_coverage$
BEGIN
  IF EXISTS (
    SELECT 1
      FROM jsonb_array_elements(p_records) AS a(v)
      CROSS JOIN LATERAL jsonb_array_elements(a.v -> 'evidence') AS e(v)
     WHERE ((e.v ->> 'covered_through') IS NOT NULL
            OR (e.v ->> 'coverage_source_stamp') IS NOT NULL
            OR (e.v ->> 'coverage_source_revision') IS NOT NULL)
       AND (jsonb_typeof(e.v -> 'covered_through') IS DISTINCT FROM 'string'
            OR jsonb_typeof(e.v -> 'coverage_source_stamp') IS DISTINCT FROM 'string'
            OR jsonb_typeof(e.v -> 'coverage_source_revision') IS DISTINCT FROM 'string'
            OR (e.v ->> 'covered_through') !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$'
            OR CASE WHEN (e.v ->> 'covered_through') ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$'
                    THEN NOT isfinite((e.v ->> 'covered_through')::timestamptz)
                    ELSE true END
            OR char_length(e.v ->> 'coverage_source_stamp') NOT BETWEEN 1 AND 2048
            OR (e.v ->> 'coverage_source_stamp') ~ '[\r\n]'
            OR (e.v ->> 'coverage_source_revision') !~ '^[0-9a-f]{64}$')
  ) THEN
    RAISE EXCEPTION USING ERRCODE = '22023',
      MESSAGE = 'relayfacts coverage: expected a complete, finite covered-through/source-stamp/source-revision triple';
  END IF;
END
$relayfacts_validate_coverage$;

REVOKE ALL ON FUNCTION sessions.relayfacts_validate_coverage_v1(jsonb)
  FROM PUBLIC, anon, authenticated, service_role, search_consumer_runtime, bulls96_read_api,
       bulls96_session_ingest, bulls96_session_ingest_seeder;

-- Same contract and counts as 062080. Exact evidence ranges can refresh coverage without changing created_at or
-- evidence_added; a coverage-only refresh moves the parent updated_at so the bounded claims reader sees it.
CREATE OR REPLACE FUNCTION sessions.relayfacts_insert_v1(p_org_id text, p_workspace_id text, p_records jsonb)
RETURNS TABLE (inserted integer, merged integer, evidence_added integer)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $relayfacts_insert$
DECLARE r jsonb; v_id uuid; v_fresh boolean; v_have integer; v_add integer; v_cov integer;
        v_ins integer := 0; v_merged integer := 0; v_ev integer := 0;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'decision records: invalid workspace';
  END IF;
  IF p_records IS NULL OR jsonb_typeof(p_records) <> 'array' OR jsonb_array_length(p_records) > 100 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'decision records: records must be an array of at most 100';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_records) AS a(v)
              WHERE jsonb_typeof(a.v) <> 'object'
                 OR jsonb_typeof(a.v -> 'evidence') IS DISTINCT FROM 'array'
                 OR jsonb_array_length(a.v -> 'evidence') NOT BETWEEN 1 AND 10
                 OR coalesce(a.v ->> 'status', 'decided') NOT IN ('open','decided')
                 OR EXISTS (SELECT 1 FROM jsonb_array_elements(a.v -> 'evidence') AS e(v) WHERE jsonb_typeof(e.v) <> 'object')) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'decision records: each record needs status open or decided and 1 to 10 evidence objects';
  END IF;
  PERFORM sessions.relayfacts_validate_coverage_v1(p_records);
  FOR r IN SELECT a.v FROM jsonb_array_elements(p_records) AS a(v) LOOP
    INSERT INTO sessions.relayfacts_v1 AS t (org_id, workspace_id, topic, title, statement, status, decided_at)
    VALUES (p_org_id, p_workspace_id, r ->> 'topic', r ->> 'title', r ->> 'statement',
            coalesce(r ->> 'status', 'decided'), coalesce((r ->> 'decided_at')::timestamptz, now()))
    ON CONFLICT (org_id, workspace_id, topic, title_key) DO NOTHING
    RETURNING t.id INTO v_id;
    v_fresh := v_id IS NOT NULL;
    IF NOT v_fresh THEN
      SELECT t.id INTO v_id FROM sessions.relayfacts_v1 AS t
       WHERE t.org_id = p_org_id AND t.workspace_id = p_workspace_id AND t.topic = r ->> 'topic'
         AND t.title_key = regexp_replace(regexp_replace(lower(btrim(r ->> 'title')), '\s+', ' ', 'g'), '[[:punct:][:space:]]+$', '')
       FOR UPDATE;
      v_merged := v_merged + 1;
    ELSE
      v_ins := v_ins + 1;
    END IF;
    SELECT count(*)::integer INTO v_have FROM sessions.relayfacts_evidence_v1 AS e WHERE e.decision_id = v_id;
    WITH src AS (
      SELECT e.source, e.session_id, e.turn_start, e.turn_end, e.claim, e.ref,
             e.covered_through, e.coverage_source_stamp, e.coverage_source_revision, e.ord
        FROM ROWS FROM (jsonb_to_recordset(r -> 'evidence') AS
               (source text, session_id text, turn_start integer, turn_end integer, claim text, ref text,
                covered_through timestamptz, coverage_source_stamp text, coverage_source_revision text))
             WITH ORDINALITY AS e(source, session_id, turn_start, turn_end, claim, ref,
                                  covered_through, coverage_source_stamp, coverage_source_revision, ord)
       WHERE NOT EXISTS (SELECT 1 FROM sessions.relayfacts_evidence_v1 AS d
                          WHERE d.decision_id = v_id AND d.source = e.source AND d.session_id = e.session_id
                            AND d.turn_start = e.turn_start AND d.turn_end = e.turn_end)
       ORDER BY e.ord
       LIMIT greatest(0, 50 - v_have)
    ), ins AS (
      INSERT INTO sessions.relayfacts_evidence_v1
        (decision_id, source, session_id, turn_start, turn_end, claim, ref,
         covered_through, coverage_source_stamp, coverage_source_revision)
      SELECT v_id, s.source, s.session_id, s.turn_start, s.turn_end, s.claim, s.ref,
             s.covered_through, s.coverage_source_stamp, s.coverage_source_revision FROM src AS s
      ON CONFLICT (decision_id, source, session_id, turn_start, turn_end) DO NOTHING
      RETURNING 1
    )
    SELECT count(*)::integer INTO v_add FROM ins;
    WITH src AS (
      SELECT * FROM jsonb_to_recordset(r -> 'evidence') AS e(
        source text, session_id text, turn_start integer, turn_end integer,
        covered_through timestamptz, coverage_source_stamp text, coverage_source_revision text)
       WHERE e.covered_through IS NOT NULL
    ), upd AS (
      UPDATE sessions.relayfacts_evidence_v1 AS d
         SET covered_through = s.covered_through,
             coverage_source_stamp = s.coverage_source_stamp,
             coverage_source_revision = s.coverage_source_revision
        FROM src AS s
       WHERE d.decision_id = v_id AND d.source = s.source AND d.session_id = s.session_id
         AND d.turn_start = s.turn_start AND d.turn_end = s.turn_end
         AND (d.covered_through, d.coverage_source_stamp, d.coverage_source_revision)
             IS DISTINCT FROM (s.covered_through, s.coverage_source_stamp, s.coverage_source_revision)
       RETURNING 1
    ) SELECT count(*)::integer INTO v_cov FROM upd;
    v_ev := v_ev + v_add;
    IF NOT v_fresh AND (v_add > 0 OR v_cov > 0) THEN
      UPDATE sessions.relayfacts_v1 AS t SET updated_at = now() WHERE t.id = v_id;
    END IF;
  END LOOP;
  RETURN QUERY SELECT v_ins, v_merged, v_ev;
END
$relayfacts_insert$;

-- Same contract and counts as 062150. Coverage-only refreshes never widen scope or move observed_at.
CREATE OR REPLACE FUNCTION sessions.relayfacts_claims_insert_v1(p_org_id text, p_workspace_id text, p_records jsonb)
RETURNS TABLE (inserted integer, merged integer, evidence_added integer)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $relayfacts_claims_insert$
DECLARE r jsonb; v_id uuid; v_fresh boolean; v_have integer; v_add integer; v_cov integer;
        v_scope text; v_observed timestamptz; v_ins integer := 0; v_merged integer := 0; v_ev integer := 0;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'claim records: invalid workspace';
  END IF;
  IF p_records IS NULL OR jsonb_typeof(p_records) <> 'array' OR jsonb_array_length(p_records) > 100 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'claim records: records must be an array of at most 100';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_records) AS a(v)
              WHERE jsonb_typeof(a.v) <> 'object'
                 OR jsonb_typeof(a.v -> 'evidence') IS DISTINCT FROM 'array'
                 OR jsonb_array_length(a.v -> 'evidence') NOT BETWEEN 1 AND 10
                 OR coalesce(a.v ->> 'status', 'decided') NOT IN ('open','decided')
                 OR (a.v ->> 'kind') IS NULL OR (a.v ->> 'kind') NOT IN ('intent','constraint')
                 OR coalesce(a.v ->> 'scope', 'session') NOT IN ('session','project','repo')
                 OR coalesce(jsonb_typeof(a.v -> 'observed_at'), 'null') NOT IN ('string','null')
                 OR EXISTS (SELECT 1 FROM jsonb_array_elements(a.v -> 'evidence') AS e(v) WHERE jsonb_typeof(e.v) <> 'object')) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'claim records: each record needs kind intent or constraint, scope session, project or repo, status open or decided, observed_at a timestamp or null and 1 to 10 evidence objects';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_records) AS a(v)
              WHERE jsonb_typeof(a.v -> 'observed_at') = 'string'
                AND CASE WHEN (a.v ->> 'observed_at') ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$'
                         THEN NOT isfinite((a.v ->> 'observed_at')::timestamptz) ELSE true END) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'claim records: observed_at must be a finite ISO 8601 timestamp with a zone';
  END IF;
  PERFORM sessions.relayfacts_validate_coverage_v1(p_records);
  PERFORM pg_advisory_xact_lock_shared(hashtextextended('96bulls:relayfacts-user-erase-v1', 0));
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_records) AS a(v)
              CROSS JOIN LATERAL jsonb_to_recordset(a.v -> 'evidence') AS e(source text, session_id text)
              WHERE EXISTS (SELECT 1 FROM sessions.session_erasure_fences AS f
                             WHERE f.org_id = p_org_id AND f.workspace_id = p_workspace_id
                               AND f.source = e.source AND f.session_id = e.session_id)
                 OR EXISTS (SELECT 1 FROM sessions.relayfacts_erasure_fences AS f
                             WHERE f.org_id = p_org_id AND f.workspace_id = p_workspace_id
                               AND f.source = e.source AND f.session_id = e.session_id)) THEN
    RAISE EXCEPTION USING ERRCODE = 'RH016', MESSAGE = 'claim records: evidence session is erased';
  END IF;
  FOR r IN SELECT a.v FROM jsonb_array_elements(p_records) AS a(v) LOOP
    v_scope := coalesce(r ->> 'scope', 'session');
    v_observed := (r ->> 'observed_at')::timestamptz;
    INSERT INTO sessions.relayfacts_claims_v1 AS t (org_id, workspace_id, kind, scope, topic, title, statement, status, observed_at)
    VALUES (p_org_id, p_workspace_id, r ->> 'kind', v_scope, r ->> 'topic', r ->> 'title', r ->> 'statement',
            coalesce(r ->> 'status', 'decided'), v_observed)
    ON CONFLICT (org_id, workspace_id, kind, topic, title_key) DO NOTHING
    RETURNING t.id INTO v_id;
    v_fresh := v_id IS NOT NULL;
    IF NOT v_fresh THEN
      SELECT t.id INTO v_id FROM sessions.relayfacts_claims_v1 AS t
       WHERE t.org_id = p_org_id AND t.workspace_id = p_workspace_id AND t.kind = r ->> 'kind' AND t.topic = r ->> 'topic'
         AND t.title_key = regexp_replace(regexp_replace(lower(btrim(r ->> 'title')), '\s+', ' ', 'g'), '[[:punct:][:space:]]+$', '')
       FOR UPDATE;
      v_merged := v_merged + 1;
    ELSE
      v_ins := v_ins + 1;
    END IF;
    SELECT count(*)::integer INTO v_have FROM sessions.relayfacts_claim_evidence_v1 AS e WHERE e.claim_id = v_id;
    WITH src AS (
      SELECT e.source, e.session_id, e.turn_start, e.turn_end, e.claim, e.ref,
             e.covered_through, e.coverage_source_stamp, e.coverage_source_revision, e.ord
        FROM ROWS FROM (jsonb_to_recordset(r -> 'evidence') AS
               (source text, session_id text, turn_start integer, turn_end integer, claim text, ref text,
                covered_through timestamptz, coverage_source_stamp text, coverage_source_revision text))
             WITH ORDINALITY AS e(source, session_id, turn_start, turn_end, claim, ref,
                                  covered_through, coverage_source_stamp, coverage_source_revision, ord)
       WHERE NOT EXISTS (SELECT 1 FROM sessions.relayfacts_claim_evidence_v1 AS d
                          WHERE d.claim_id = v_id AND d.source = e.source AND d.session_id = e.session_id
                            AND d.turn_start = e.turn_start AND d.turn_end = e.turn_end)
       ORDER BY e.ord
       LIMIT greatest(0, 50 - v_have)
    ), ins AS (
      INSERT INTO sessions.relayfacts_claim_evidence_v1
        (claim_id, source, session_id, turn_start, turn_end, claim, ref,
         covered_through, coverage_source_stamp, coverage_source_revision)
      SELECT v_id, s.source, s.session_id, s.turn_start, s.turn_end, s.claim, s.ref,
             s.covered_through, s.coverage_source_stamp, s.coverage_source_revision FROM src AS s
      ON CONFLICT (claim_id, source, session_id, turn_start, turn_end) DO NOTHING
      RETURNING 1
    )
    SELECT count(*)::integer INTO v_add FROM ins;
    WITH src AS (
      SELECT * FROM jsonb_to_recordset(r -> 'evidence') AS e(
        source text, session_id text, turn_start integer, turn_end integer,
        covered_through timestamptz, coverage_source_stamp text, coverage_source_revision text)
       WHERE e.covered_through IS NOT NULL
    ), upd AS (
      UPDATE sessions.relayfacts_claim_evidence_v1 AS d
         SET covered_through = s.covered_through,
             coverage_source_stamp = s.coverage_source_stamp,
             coverage_source_revision = s.coverage_source_revision
        FROM src AS s
       WHERE d.claim_id = v_id AND d.source = s.source AND d.session_id = s.session_id
         AND d.turn_start = s.turn_start AND d.turn_end = s.turn_end
         AND (d.covered_through, d.coverage_source_stamp, d.coverage_source_revision)
             IS DISTINCT FROM (s.covered_through, s.coverage_source_stamp, s.coverage_source_revision)
       RETURNING 1
    ) SELECT count(*)::integer INTO v_cov FROM upd;
    v_ev := v_ev + v_add;
    IF NOT v_fresh AND (v_add > 0 OR v_cov > 0) THEN
      UPDATE sessions.relayfacts_claims_v1 AS t
         SET scope = CASE WHEN v_add > 0 AND array_position(ARRAY['session','project','repo'], v_scope)
                               > array_position(ARRAY['session','project','repo'], t.scope) THEN v_scope ELSE t.scope END,
             observed_at = CASE WHEN v_add > 0 THEN least(t.observed_at, v_observed) ELSE t.observed_at END,
             updated_at = now()
       WHERE t.id = v_id;
    END IF;
  END LOOP;
  RETURN QUERY SELECT v_ins, v_merged, v_ev;
END
$relayfacts_claims_insert$;

-- Same reader contract; evidence now carries the nullable coverage proof triple.
CREATE OR REPLACE FUNCTION sessions.relayfacts_claims_v1(
  p_org_id text, p_workspace_id text, p_topic text, p_kind text, p_since timestamptz, p_limit integer
) RETURNS TABLE (
  id uuid, kind text, scope text, topic text, title text, statement text, status text, supersedes uuid,
  observed_at timestamptz, created_at timestamptz, updated_at timestamptz, evidence jsonb
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $relayfacts_claims$
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'claim records: invalid workspace';
  END IF;
  IF (p_topic IS NOT NULL AND p_topic !~ '^[a-z0-9][a-z0-9-]{0,63}$')
     OR (p_kind IS NOT NULL AND p_kind NOT IN ('decision','intent','constraint'))
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 500 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'claim records: topic slug, kind decision, intent or constraint, and limit 1 to 500';
  END IF;
  RETURN QUERY
    SELECT u.id, u.kind, u.scope, u.topic, u.title, u.statement, u.status, u.supersedes, u.observed_at,
           u.created_at, u.updated_at, u.evidence
      FROM (
        SELECT c.id, c.kind, c.scope, c.topic, c.title, left(c.statement, 200) AS statement, c.status, c.supersedes,
               c.observed_at, c.created_at, c.updated_at,
               coalesce((SELECT jsonb_agg(jsonb_build_object(
                           'id', e.id, 'source', e.source, 'session_id', e.session_id, 'turn_start', e.turn_start,
                           'turn_end', e.turn_end, 'ref', e.ref, 'created_at', e.created_at,
                           'covered_through', e.covered_through, 'coverage_source_stamp', e.coverage_source_stamp,
                           'coverage_source_revision', e.coverage_source_revision)
                         ORDER BY e.created_at, e.id)
                           FROM sessions.relayfacts_claim_evidence_v1 AS e WHERE e.claim_id = c.id), '[]'::jsonb) AS evidence
          FROM sessions.relayfacts_claims_v1 AS c
         WHERE c.org_id = p_org_id AND c.workspace_id = p_workspace_id AND c.status <> 'superseded'
           AND (p_topic IS NULL OR c.topic = p_topic)
           AND (p_kind IS NULL OR c.kind = p_kind)
           AND (p_since IS NULL OR c.updated_at >= p_since)
        UNION ALL
        SELECT t.id, 'decision'::text, NULL::text, t.topic, t.title, left(t.statement, 200), t.status, t.supersedes,
               NULL::timestamptz, t.created_at, t.updated_at,
               coalesce((SELECT jsonb_agg(jsonb_build_object(
                           'id', e.id, 'source', e.source, 'session_id', e.session_id, 'turn_start', e.turn_start,
                           'turn_end', e.turn_end, 'ref', e.ref, 'created_at', e.created_at,
                           'covered_through', e.covered_through, 'coverage_source_stamp', e.coverage_source_stamp,
                           'coverage_source_revision', e.coverage_source_revision)
                         ORDER BY e.created_at, e.id)
                           FROM sessions.relayfacts_evidence_v1 AS e WHERE e.decision_id = t.id), '[]'::jsonb)
          FROM sessions.relayfacts_v1 AS t
         WHERE (p_kind IS NULL OR p_kind = 'decision')
           AND t.org_id = p_org_id AND t.workspace_id = p_workspace_id AND t.status <> 'superseded'
           AND (p_topic IS NULL OR t.topic = p_topic)
           AND (p_since IS NULL OR t.updated_at >= p_since)
      ) AS u
     ORDER BY u.updated_at DESC, u.id
     LIMIT p_limit;
END
$relayfacts_claims$;

-- Advisor: one bounded batch of current fenced revisions. The source is retained as the candidate identity;
-- session_analysis_source_revision binds every live pointer for the root id and returns NULL when none is live.
CREATE FUNCTION sessions.coordination_advisor_analysis_revisions_v1(
  p_org_id text, p_workspace_id text, p_refs jsonb
) RETURNS TABLE (source text, session_id text, source_revision text)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $coordination_advisor_analysis_revisions$
BEGIN
  PERFORM sessions.session_analysis_require_caller(ARRAY['service_role', '<runtime>']);
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'coordination advisor revisions: invalid workspace';
  END IF;
  IF p_refs IS NULL OR jsonb_typeof(p_refs) <> 'array' OR jsonb_array_length(p_refs) > 200 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'coordination advisor revisions: refs must be an array of at most 200';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_refs) AS r(v)
              WHERE jsonb_typeof(r.v) <> 'object'
                 OR (r.v ->> 'source') IS NULL OR (r.v ->> 'source') !~ '^[a-z][a-z0-9_-]{0,31}$'
                 OR (r.v ->> 'session_id') IS NULL OR char_length(r.v ->> 'session_id') NOT BETWEEN 1 AND 512
                 OR (r.v ->> 'session_id') ~ '[\r\n]') THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'coordination advisor revisions: each ref needs a bounded source and session_id';
  END IF;
  RETURN QUERY
    WITH refs AS (
      SELECT DISTINCT r.v ->> 'source' AS source, r.v ->> 'session_id' AS session_id
        FROM jsonb_array_elements(p_refs) AS r(v)
    )
    SELECT r.source, r.session_id,
           sessions.session_analysis_source_revision(p_org_id, p_workspace_id, r.session_id)
      FROM refs AS r
     ORDER BY r.source, r.session_id;
END
$coordination_advisor_analysis_revisions$;

REVOKE ALL ON FUNCTION sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)
  FROM PUBLIC, anon, authenticated, service_role, search_consumer_runtime, bulls96_read_api,
       bulls96_session_ingest, bulls96_session_ingest_seeder;
GRANT EXECUTE ON FUNCTION sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb) TO service_role;
