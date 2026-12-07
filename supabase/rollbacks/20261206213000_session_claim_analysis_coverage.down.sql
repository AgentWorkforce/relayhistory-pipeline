-- Roll back prepared slot 20261206213000. This removes analysis-coverage proof; code then skips live conflicts
-- when the revision reader is absent. Applying this to any real database needs Khaliq's separate, explicit OK.

BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996, 1);
DO $rollback_guard$
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='session claim analysis coverage: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
             WHERE name LIKE 'upstream:%' AND name COLLATE "C" > 'upstream:20261206213000_session_claim_analysis_coverage.sql') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='session claim analysis coverage: a later migration is applied';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
                 WHERE name='upstream:20261206213000_session_claim_analysis_coverage.sql'
                   AND sha256='0e9aaeef9370df2061cde2b07d466b148910b42b72d2755907973a2820797f06') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='session claim analysis coverage: own applied checksum required';
  END IF;
END
$rollback_guard$;

DROP FUNCTION sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb);

-- Restore 062080's decision writer exactly: coverage keys are ignored and exact ranges are not refreshed.
CREATE OR REPLACE FUNCTION sessions.relayfacts_insert_v1(p_org_id text, p_workspace_id text, p_records jsonb)
RETURNS TABLE (inserted integer, merged integer, evidence_added integer)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $relayfacts_insert$
DECLARE r jsonb; v_id uuid; v_fresh boolean; v_have integer; v_add integer;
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
      SELECT e.source, e.session_id, e.turn_start, e.turn_end, e.claim, e.ref, e.ord
        FROM ROWS FROM (jsonb_to_recordset(r -> 'evidence')
               AS (source text, session_id text, turn_start integer, turn_end integer, claim text, ref text))
             WITH ORDINALITY AS e(source, session_id, turn_start, turn_end, claim, ref, ord)
       WHERE NOT EXISTS (SELECT 1 FROM sessions.relayfacts_evidence_v1 AS d
                          WHERE d.decision_id = v_id AND d.source = e.source AND d.session_id = e.session_id
                            AND d.turn_start = e.turn_start AND d.turn_end = e.turn_end)
       ORDER BY e.ord
       LIMIT greatest(0, 50 - v_have)
    ), ins AS (
      INSERT INTO sessions.relayfacts_evidence_v1 (decision_id, source, session_id, turn_start, turn_end, claim, ref)
      SELECT v_id, s.source, s.session_id, s.turn_start, s.turn_end, s.claim, s.ref FROM src AS s
      ON CONFLICT (decision_id, source, session_id, turn_start, turn_end) DO NOTHING
      RETURNING 1
    )
    SELECT count(*)::integer INTO v_add FROM ins;
    v_ev := v_ev + v_add;
    IF v_add > 0 AND NOT v_fresh THEN
      UPDATE sessions.relayfacts_v1 AS t SET updated_at = now() WHERE t.id = v_id;
    END IF;
  END LOOP;
  RETURN QUERY SELECT v_ins, v_merged, v_ev;
END
$relayfacts_insert$;

-- Restore 062150's claims writer exactly.
CREATE OR REPLACE FUNCTION sessions.relayfacts_claims_insert_v1(p_org_id text, p_workspace_id text, p_records jsonb)
RETURNS TABLE (inserted integer, merged integer, evidence_added integer)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $relayfacts_claims_insert$
DECLARE r jsonb; v_id uuid; v_fresh boolean; v_have integer; v_add integer; v_scope text; v_observed timestamptz;
        v_ins integer := 0; v_merged integer := 0; v_ev integer := 0;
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
      SELECT e.source, e.session_id, e.turn_start, e.turn_end, e.claim, e.ref, e.ord
        FROM ROWS FROM (jsonb_to_recordset(r -> 'evidence')
               AS (source text, session_id text, turn_start integer, turn_end integer, claim text, ref text))
             WITH ORDINALITY AS e(source, session_id, turn_start, turn_end, claim, ref, ord)
       WHERE NOT EXISTS (SELECT 1 FROM sessions.relayfacts_claim_evidence_v1 AS d
                          WHERE d.claim_id = v_id AND d.source = e.source AND d.session_id = e.session_id
                            AND d.turn_start = e.turn_start AND d.turn_end = e.turn_end)
       ORDER BY e.ord
       LIMIT greatest(0, 50 - v_have)
    ), ins AS (
      INSERT INTO sessions.relayfacts_claim_evidence_v1 (claim_id, source, session_id, turn_start, turn_end, claim, ref)
      SELECT v_id, s.source, s.session_id, s.turn_start, s.turn_end, s.claim, s.ref FROM src AS s
      ON CONFLICT (claim_id, source, session_id, turn_start, turn_end) DO NOTHING
      RETURNING 1
    )
    SELECT count(*)::integer INTO v_add FROM ins;
    v_ev := v_ev + v_add;
    IF NOT v_fresh AND v_add > 0 THEN
      UPDATE sessions.relayfacts_claims_v1 AS t
         SET scope = CASE WHEN array_position(ARRAY['session','project','repo'], v_scope)
                               > array_position(ARRAY['session','project','repo'], t.scope) THEN v_scope ELSE t.scope END,
             observed_at = least(t.observed_at, v_observed),
             updated_at = now()
       WHERE t.id = v_id;
    END IF;
  END LOOP;
  RETURN QUERY SELECT v_ins, v_merged, v_ev;
END
$relayfacts_claims_insert$;

-- Restore 062150's evidence JSON exactly before removing the columns.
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
                           'turn_end', e.turn_end, 'ref', e.ref, 'created_at', e.created_at)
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
                           'turn_end', e.turn_end, 'ref', e.ref, 'created_at', e.created_at)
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

DROP FUNCTION sessions.relayfacts_validate_coverage_v1(jsonb);

ALTER TABLE sessions.relayfacts_evidence_v1
  DROP COLUMN coverage_source_revision,
  DROP COLUMN coverage_source_stamp,
  DROP COLUMN covered_through;
ALTER TABLE sessions.relayfacts_claim_evidence_v1
  DROP COLUMN coverage_source_revision,
  DROP COLUMN coverage_source_stamp,
  DROP COLUMN covered_through;

DELETE FROM sessions.__96bulls_migrations
 WHERE name='upstream:20261206213000_session_claim_analysis_coverage.sql'
   AND sha256='0e9aaeef9370df2061cde2b07d466b148910b42b72d2755907973a2820797f06';
COMMIT;
