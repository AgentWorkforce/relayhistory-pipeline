-- PLACEHOLDER (no slot assigned; layered-sessions-pipeline): restricted design R of docs/design/fanout-proof.md
-- (bc830bae, section 8.2) for the org admission hold's fan-out proof. NOT a migration: it lives under
-- supabase/proposals so no schema build applies it. Code only: applying it anywhere real needs Khaliq's explicit OK.
--
-- R admits an org to the hold only when no canonical fan-out can ever have existed for it:
--   R1  zero canonical events EVER since coverage began: sessions.ingest_fanout_r_canonical_events, insert-only,
--       one row per org and kind, first seen. Written by every canonical claim (a BEFORE INSERT trigger on
--       ingest_batches for a canonical-acceptance row, so no entry body can bypass it) and by every canonical commit
--       and fan-out fence (the two replaced entries below). Never pruned; it outlives a user erase of the batch (no
--       FK). Buffered claims, commits and publications are not recorded.
--   R2  lifetime-buffered evidence for the time before coverage, as ATTESTATIONS from an ACCEPTED custodian:
--       sessions.ingest_fanout_r_custodians (who is trusted, for which evidence kinds) and
--       sessions.ingest_fanout_r_attestations (per org and kind: evidence digest and the covered interval).
--       Enrollment requires, for BOTH kinds ('erased_history', 'presql_buffered'), that the caller's digest names an
--       attestation of that kind, for this org, by a custodian accepted for that kind, whose own closed interval
--       contains coverage start (the handoff into the SQL ledger), and that the union of the org's attestations of that kind covers
--       [-infinity, coverage start] with no gap. A well-formed digest alone never passes.
--       Trust: a custodian is accepted only by the database owner through ingest_fanout_r_custodian_accept, which
--       records the acceptance record's digest (a reviewed decision outside SQL; production has none today, so
--       every enrollment refuses).
--   R3  an enrolled org's canonical claim, commit and fan-out fence refuse (55000) under the org key SHARED (all
--       three are 062320 admission-class; the trigger re-takes the key itself), so no canonical staging (the
--       producer's S3 write follows its claim) can begin during the transition.
--   R4  no pending batch.
-- Coverage begins at this file's apply: the 'started' row is written last, after the trigger and the replaced entries
-- exist. CREATE TRIGGER takes SHARE ROW EXCLUSIVE on ingest_batches, so the apply waits for every transaction that
-- has already inserted a batch row and every later insert fires the trigger, even one whose entry body was read
-- before the apply: no canonical claim can commit without its event. The apply briefly blocks batch inserts (an
-- apply plan sets lock_timeout). A future register or lease path (option F
-- or the unit ledger) must, before it can issue any work, call ingest_fanout_r_canonical(org, '<its kind>') in the
-- same transaction (which also refuses for an enrolled org) and add its kind to the ledger CHECK; the predicate
-- counts every kind, so any such event disqualifies the org.

CREATE TABLE IF NOT EXISTS sessions.ingest_fanout_r_coverage (
  kind text NOT NULL CHECK (kind IN ('started', 'ended')),
  at timestamptz NOT NULL DEFAULT clock_timestamp(),
  xid xid8 NOT NULL DEFAULT pg_current_xact_id()
);
CREATE TABLE IF NOT EXISTS sessions.ingest_fanout_r_canonical_events (
  event_org text NOT NULL,
  kind text NOT NULL CHECK (kind IN ('claim', 'commit', 'fence')),
  at timestamptz NOT NULL DEFAULT clock_timestamp(),
  xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
  PRIMARY KEY (event_org, kind)
);
CREATE TABLE IF NOT EXISTS sessions.ingest_fanout_r_custodians (
  custodian text PRIMARY KEY CHECK (custodian ~ '^[a-z0-9][a-z0-9._-]{0,63}$'),
  kinds text[] NOT NULL CHECK (kinds <> '{}' AND kinds <@ ARRAY['erased_history', 'presql_buffered']::text[]),
  acceptance_sha256 text NOT NULL CHECK (acceptance_sha256 ~ '^[0-9a-f]{64}$'),
  accepted_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS sessions.ingest_fanout_r_attestations (
  attested_org text NOT NULL CHECK (attested_org ~ '^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$'),
  kind text NOT NULL CHECK (kind IN ('erased_history', 'presql_buffered')),
  custodian text NOT NULL REFERENCES sessions.ingest_fanout_r_custodians (custodian),
  evidence_sha256 text NOT NULL CHECK (evidence_sha256 ~ '^[0-9a-f]{64}$'),
  covered_from timestamptz NOT NULL,
  covered_until timestamptz NOT NULL CHECK (covered_until > covered_from),
  attested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (attested_org, kind, evidence_sha256)
);
CREATE TABLE IF NOT EXISTS sessions.ingest_fanout_r_enrollments (
  enrolled_org text PRIMARY KEY CHECK (enrolled_org ~ '^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$'),
  request_id uuid NOT NULL UNIQUE,
  erased_evidence_sha256 text NOT NULL,
  presql_evidence_sha256 text NOT NULL,
  enrolled_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE sessions.ingest_fanout_r_coverage ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.ingest_fanout_r_canonical_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.ingest_fanout_r_custodians ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.ingest_fanout_r_attestations ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.ingest_fanout_r_enrollments ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.ingest_fanout_r_coverage, sessions.ingest_fanout_r_canonical_events, sessions.ingest_fanout_r_custodians,
  sessions.ingest_fanout_r_attestations, sessions.ingest_fanout_r_enrollments
  FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest, bulls96_session_ingest_seeder;

-- Insert-only: no UPDATE, DELETE or TRUNCATE of any R record.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_guard() RETURNS trigger
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $fanout_r_guard$
BEGIN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: records are insert-only';
END
$fanout_r_guard$;
CREATE OR REPLACE TRIGGER ingest_fanout_r_coverage_guard BEFORE UPDATE OR DELETE ON sessions.ingest_fanout_r_coverage FOR EACH ROW EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_coverage_truncate BEFORE TRUNCATE ON sessions.ingest_fanout_r_coverage FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_canonical_events_guard BEFORE UPDATE OR DELETE ON sessions.ingest_fanout_r_canonical_events FOR EACH ROW EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_canonical_events_truncate BEFORE TRUNCATE ON sessions.ingest_fanout_r_canonical_events FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_custodians_guard BEFORE UPDATE OR DELETE ON sessions.ingest_fanout_r_custodians FOR EACH ROW EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_custodians_truncate BEFORE TRUNCATE ON sessions.ingest_fanout_r_custodians FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_attestations_guard BEFORE UPDATE OR DELETE ON sessions.ingest_fanout_r_attestations FOR EACH ROW EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_attestations_truncate BEFORE TRUNCATE ON sessions.ingest_fanout_r_attestations FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_enrollments_guard BEFORE UPDATE OR DELETE ON sessions.ingest_fanout_r_enrollments FOR EACH ROW EXECUTE FUNCTION sessions.ingest_fanout_r_guard();
CREATE OR REPLACE TRIGGER ingest_fanout_r_enrollments_truncate BEFORE TRUNCATE ON sessions.ingest_fanout_r_enrollments FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_fanout_r_guard();

-- The current coverage start: the latest 'started' with no later 'ended'; NULL otherwise.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_coverage_start() RETURNS timestamptz
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $fanout_r_coverage$
  SELECT s.at FROM (SELECT c.at FROM sessions.ingest_fanout_r_coverage AS c WHERE c.kind = 'started' ORDER BY c.at DESC LIMIT 1) AS s
   WHERE NOT EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_coverage AS e WHERE e.kind = 'ended' AND e.at >= s.at)
$fanout_r_coverage$;

-- Called first by every canonical commit and fan-out fence, by the canonical-claim trigger (and, later, by any register
-- or lease path): refuses for an enrolled org, else records the org's first event of the kind (later ones are no-ops,
-- so the ledger stays bounded). Runs as the owner (a SECURITY DEFINER entry, or its trigger), after the 062320 org key
-- SHARED; concurrent FIRST events of one org and kind wait on each other's unique-index entry only.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_canonical(p_org text, p_kind text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $fanout_r_canonical$
BEGIN
  IF EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_enrollments WHERE enrolled_org = p_org) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: canonical work refused for an enrolled org';
  END IF;
  INSERT INTO sessions.ingest_fanout_r_canonical_events (event_org, kind) VALUES (p_org, p_kind) ON CONFLICT DO NOTHING;
END
$fanout_r_canonical$;

-- The canonical claim, recorded where it lands: a canonical-acceptance ingest_batches row (a canonical claim inserts
-- publication_state 'canonical' with no buffer receipt; a buffered claim inserts 'buffered'). Takes the org key SHARED
-- first (062320's check, a no-op re-grant inside an entry; a direct owner insert is then serialized against an
-- enrollment too), then the ledger. Fires before a conflicting batch id is detected: a duplicate claim is recorded too.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_batch_ledger() RETURNS trigger
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $fanout_r_batch$
BEGIN
  IF NEW.publication_state = 'canonical' AND NEW.buffer_receipt_kind IS NULL THEN
    PERFORM sessions.ingest_org_admission_hold_check(NEW.org_id, 'admission');
    PERFORM sessions.ingest_fanout_r_canonical(NEW.org_id, 'claim');
  END IF;
  RETURN NEW;
END
$fanout_r_batch$;
CREATE OR REPLACE TRIGGER ingest_fanout_r_batch_ledger BEFORE INSERT ON sessions.ingest_batches
  FOR EACH ROW EXECUTE FUNCTION sessions.ingest_fanout_r_batch_ledger();

-- Owner-only: record a reviewed custodian acceptance (its decision record's digest) for the evidence kinds it may
-- attest. Insert-only; a second acceptance of the same custodian refuses.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_custodian_accept(p_custodian text, p_kinds text[], p_acceptance_sha256 text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $fanout_r_accept$
BEGIN
  INSERT INTO sessions.ingest_fanout_r_custodians (custodian, kinds, acceptance_sha256) VALUES (p_custodian, p_kinds, p_acceptance_sha256);
END
$fanout_r_accept$;

-- Owner-only: record one attestation by an accepted custodian for a kind it is accepted for.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_attest(p_org text, p_kind text, p_custodian text, p_evidence_sha256 text,
  p_covered_from timestamptz, p_covered_until timestamptz) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $fanout_r_attest$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_custodians c WHERE c.custodian = p_custodian AND p_kind = ANY (c.kinds)) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: custodian not accepted for this evidence kind';
  END IF;
  INSERT INTO sessions.ingest_fanout_r_attestations (attested_org, kind, custodian, evidence_sha256, covered_from, covered_until)
    VALUES (p_org, p_kind, p_custodian, p_evidence_sha256, p_covered_from, p_covered_until);
END
$fanout_r_attest$;

-- True only when the org's attestations of p_kind, by custodians accepted for p_kind, cover [-infinity, p_until]
-- as one gapless union. NULL bound: false.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_attested_through(p_org text, p_kind text, p_until timestamptz) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $fanout_r_through$
  WITH a AS (
    SELECT t.covered_from, t.covered_until FROM sessions.ingest_fanout_r_attestations t
      JOIN sessions.ingest_fanout_r_custodians c ON c.custodian = t.custodian AND t.kind = ANY (c.kinds)
     WHERE t.attested_org = p_org AND t.kind = p_kind),
  w AS (SELECT covered_from, covered_until,
               max(covered_until) OVER (ORDER BY covered_from, covered_until ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_reach
          FROM a)
  SELECT p_until IS NOT NULL
     AND EXISTS (SELECT 1 FROM a WHERE covered_from = '-infinity'::timestamptz)
     AND NOT EXISTS (SELECT 1 FROM w WHERE prev_reach IS NOT NULL AND covered_from > prev_reach)
     AND (SELECT max(covered_until) FROM a) >= p_until
$fanout_r_through$;

-- Enroll an org under R, once (the same request again is a no-op). Under 062320's lifecycle (the org key EXCLUSIVE),
-- so no canonical commit or fence can be in flight. Refuses (55000) unless: coverage has begun; the org has no
-- canonical-acceptance ingest_batches row (publication_state 'canonical' with no buffer receipt: a published
-- buffered batch also reads 'canonical' but carries buffer_receipt_kind 'staged') and no ledger event; and, for EACH
-- kind, the caller's digest names an attestation of that kind, for this org, by a custodian accepted for that kind,
-- whose own closed interval [covered_from, covered_until] contains coverage start (the handoff), and the org's attestations of that kind cover [-infinity, coverage
-- start] without a gap. 22023 for a malformed argument.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_enroll(p_org text, p_request uuid, p_erased_sha256 text, p_presql_sha256 text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $fanout_r_enroll$
DECLARE e sessions.ingest_fanout_r_enrollments%ROWTYPE; v_start timestamptz;
BEGIN
  IF p_request IS NULL OR p_erased_sha256 IS NULL OR p_erased_sha256 !~ '^[0-9a-f]{64}$'
     OR p_presql_sha256 IS NULL OR p_presql_sha256 !~ '^[0-9a-f]{64}$' THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'fanout r: enrollment input invalid';
  END IF;
  PERFORM sessions.ingest_org_admission_hold_lifecycle(p_org);
  SELECT * INTO e FROM sessions.ingest_fanout_r_enrollments WHERE enrolled_org = p_org;
  IF FOUND THEN
    IF e.request_id = p_request AND e.erased_evidence_sha256 = p_erased_sha256 AND e.presql_evidence_sha256 = p_presql_sha256 THEN RETURN; END IF;
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: org already enrolled';
  END IF;
  v_start := sessions.ingest_fanout_r_coverage_start();
  IF v_start IS NULL THEN RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: coverage not in force'; END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_batches WHERE org_id = p_org AND publication_state = 'canonical' AND buffer_receipt_kind IS NULL)
     OR EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_canonical_events WHERE event_org = p_org) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: org has canonical history';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_attestations t JOIN sessions.ingest_fanout_r_custodians c
                   ON c.custodian = t.custodian AND t.kind = ANY (c.kinds)
                  WHERE t.attested_org = p_org AND t.kind = 'erased_history' AND t.evidence_sha256 = p_erased_sha256
                    AND t.covered_from <= v_start AND t.covered_until >= v_start)
     OR NOT EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_attestations t JOIN sessions.ingest_fanout_r_custodians c
                   ON c.custodian = t.custodian AND t.kind = ANY (c.kinds)
                  WHERE t.attested_org = p_org AND t.kind = 'presql_buffered' AND t.evidence_sha256 = p_presql_sha256
                    AND t.covered_from <= v_start AND t.covered_until >= v_start) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: evidence not attested for this org and kind through coverage start';
  END IF;
  IF NOT sessions.ingest_fanout_r_attested_through(p_org, 'erased_history', v_start)
     OR NOT sessions.ingest_fanout_r_attested_through(p_org, 'presql_buffered', v_start) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'fanout r: attested coverage has a gap before the fence';
  END IF;
  INSERT INTO sessions.ingest_fanout_r_enrollments (enrolled_org, request_id, erased_evidence_sha256, presql_evidence_sha256)
    VALUES (p_org, p_request, p_erased_sha256, p_presql_sha256);
END
$fanout_r_enroll$;

-- The install's fan-out proof (R): read on the install transaction after _install, under the org key EXCLUSIVE.
CREATE OR REPLACE FUNCTION sessions.ingest_fanout_r_proven(p_org text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $fanout_r_proven$
  SELECT EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_enrollments e WHERE e.enrolled_org = p_org)
     AND sessions.ingest_fanout_r_coverage_start() IS NOT NULL
     AND sessions.ingest_fanout_r_coverage_start() <= (SELECT e.enrolled_at FROM sessions.ingest_fanout_r_enrollments e WHERE e.enrolled_org = p_org)
     AND NOT EXISTS (SELECT 1 FROM sessions.ingest_fanout_r_canonical_events WHERE event_org = p_org)
     AND NOT EXISTS (SELECT 1 FROM sessions.ingest_batches WHERE org_id = p_org
                      AND ((publication_state = 'canonical' AND buffer_receipt_kind IS NULL) OR state = 'pending'))
$fanout_r_proven$;

-- The two canonical entries, replaced: 062320's bodies verbatim plus one marked line after the hold check.
CREATE OR REPLACE FUNCTION sessions.ingest_commit_batch(p jsonb)
RETURNS jsonb
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $commit$
DECLARE
  k record;
  v_machine text;
  v_items jsonb;
  v_claimed_at timestamptz;
  v_rearmed integer;
  v_epochs jsonb;
  v_fenced jsonb;
  v_pairs jsonb;
  v_invalidated boolean;
BEGIN
 PERFORM sessions.ingest_org_admission_hold_check(sessions.ingest_identifier(p#>'{tenant,orgId}',false),'admission'); -- 062320 org admission hold
 PERFORM sessions.ingest_fanout_r_canonical(sessions.ingest_identifier(p#>'{tenant,orgId}',false),'commit'); -- fanout-proof-r
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  IF EXISTS(SELECT 1 FROM sessions.ingest_claim_attempts a JOIN sessions.ingest_batches b
    USING(org_id,workspace_id,origin_id,batch_id)
    WHERE a.claim_token::text=p->>'claimToken' AND (b.publication_state='buffered' OR b.buffer_receipt_kind='staged')) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest: buffered publication refused';
  END IF;

  PERFORM sessions.ingest_exact_keys(p,
    ARRAY['tenant', 'originId', 'batchId', 'batchDigest', 'sessions', 'records', 'machineId', 'claimToken']);
  k := sessions.ingest_batch_key(p);
  IF jsonb_typeof(p -> 'machineId') IS DISTINCT FROM 'string'
     OR (p ->> 'machineId') !~ '^srv_[0-9a-f]{32}$' THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session ingest: machineId is malformed';
  END IF;
  v_machine := p ->> 'machineId';
  v_items := sessions.ingest_records(p -> 'records');
  PERFORM sessions.ingest_session_pairs(p -> 'sessions');

  PERFORM sessions.ingest_lock_fences(k.org_id,k.workspace_id,k.user_id);

  v_epochs:=sessions.ingest_attempt_epochs(k.org_id,k.workspace_id,k.user_id,k.origin_id,k.batch_id,k.digest,p->>'claimToken');
  v_pairs:=(SELECT coalesce(jsonb_agg(jsonb_build_array(x.source,x.session_id)),'[]'::jsonb)
    FROM (SELECT q.source,q.session_id FROM sessions.ingest_session_pairs(p->'sessions') AS q
          UNION SELECT i.source,i.session_id FROM jsonb_to_recordset(v_items) AS i(source text,session_id text)
            WHERE i.session_id IS NOT NULL) AS x);
  -- 050010: an erase fence the claim did not see (the erase committed after it) deselects the pair now;
  -- the epoch bump makes ingest_attempt_fenced report it, so its records are skipped and its objects rearmed.
  PERFORM sessions.ingest_erase_fence_extend(k.org_id,k.workspace_id,k.user_id,k.origin_id,v_pairs);
  v_fenced:=sessions.ingest_attempt_fenced(k.org_id,k.workspace_id,k.user_id,k.origin_id,v_epochs,v_pairs);
  PERFORM sessions.ingest_acquisition_lock(k.org_id,k.workspace_id,v_pairs,false);
  PERFORM sessions.ingest_acquisition_refuse(sessions.ingest_acquisition_fenced(k.org_id,k.workspace_id,
    coalesce((SELECT c.acquisition FROM sessions.ingest_claim_attempts c WHERE c.claim_token=(p->>'claimToken')::uuid),'[]'::jsonb),v_pairs,'admit'));
  SELECT EXISTS(SELECT 1 FROM jsonb_array_elements(v_fenced) AS x(pair)
    WHERE NOT EXISTS(SELECT 1 FROM sessions.upload_deletions AS d
      WHERE d.org_id=k.org_id AND d.workspace_id=k.workspace_id AND d.user_id=k.user_id
        AND d.origin_id=k.origin_id AND d.source=x.pair->>0 AND d.session_id=x.pair->>1))
    INTO v_invalidated;
  SELECT b.claimed_at INTO v_claimed_at FROM sessions.ingest_batches AS b
   WHERE b.org_id=k.org_id AND b.workspace_id=k.workspace_id AND b.origin_id=k.origin_id
     AND b.batch_id=k.batch_id AND b.digest=k.digest AND b.user_id=k.user_id FOR UPDATE;
  IF NOT v_invalidated THEN
    UPDATE sessions.ingest_batches AS b SET state='committed',committed_at=coalesce(b.committed_at,now())
     WHERE b.org_id=k.org_id AND b.workspace_id=k.workspace_id AND b.origin_id=k.origin_id
       AND b.batch_id=k.batch_id AND b.digest=k.digest AND b.user_id=k.user_id;
  END IF;

  -- The written revisions become stored: per record its highest (first in identity
  -- order), inserted, or replacing a lower one only (#250: an equal revision keeps
  -- the stored row). Rows are touched in record_id order, so two commits sharing
  -- records lock them in the same order. Idempotent.
  INSERT INTO sessions.ingest_record_revisions AS t
         (org_id, workspace_id, origin_id, record_id, revision, revision_id, digest, user_id, source, session_id)
  SELECT DISTINCT ON (i.record_id) k.org_id, k.workspace_id, k.origin_id,
         i.record_id, i.revision, i.revision_id, i.digest, k.user_id, i.source, i.session_id
    FROM jsonb_to_recordset(v_items) AS i(ord integer, source text, session_id text, record_id text,
                                          revision_id text, revision bigint, digest text)
   WHERE i.session_id IS NULL OR NOT EXISTS(SELECT 1 FROM jsonb_array_elements(v_fenced) AS f(pair)
     WHERE f.pair->>0=i.source AND f.pair->>1=i.session_id)
   ORDER BY i.record_id, i.revision DESC, i.revision_id, i.ord
  ON CONFLICT (org_id, workspace_id, origin_id, record_id) DO UPDATE
     SET revision = EXCLUDED.revision, revision_id = EXCLUDED.revision_id,
         digest = EXCLUDED.digest, user_id = EXCLUDED.user_id, source = EXCLUDED.source,
         session_id = EXCLUDED.session_id, updated_at = now()
   WHERE EXCLUDED.revision > t.revision;

  -- The fence again: a tombstone, or a reset since the claim, that this batch's
  -- objects may have outrun. Those sessions are swept again.
  WITH reached AS (
    SELECT x.pair->>0 AS source,x.pair->>1 AS session_id FROM jsonb_array_elements(v_fenced) AS x(pair)
  ), queued AS (
    INSERT INTO sessions.upload_erasure_rearm
           (org_id, workspace_id, user_id, origin_id, machine_id, source, session_id)
    SELECT k.org_id, k.workspace_id, k.user_id, k.origin_id, v_machine, r.source, r.session_id
      FROM reached AS r
    ON CONFLICT DO NOTHING
  )
  SELECT count(*)::integer INTO v_rearmed FROM reached;
  RETURN jsonb_build_object('rearmed', v_rearmed,'invalidated',v_invalidated);
END
$commit$;

CREATE OR REPLACE FUNCTION sessions.ingest_fanout_fence(p jsonb)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $ffence$
DECLARE v_org text;v_ws text;v_user text;v_origin text;v_epochs jsonb;
BEGIN
 PERFORM sessions.ingest_org_admission_hold_check(sessions.ingest_identifier(p#>'{tenant,orgId}',false),'admission'); -- 062320 org admission hold
 PERFORM sessions.ingest_fanout_r_canonical(sessions.ingest_identifier(p#>'{tenant,orgId}',false),'fence'); -- fanout-proof-r
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  IF EXISTS(SELECT 1 FROM sessions.ingest_claim_attempts a JOIN sessions.ingest_batches b
    USING(org_id,workspace_id,origin_id,batch_id)
    WHERE a.claim_token::text=p->>'claimToken' AND (b.publication_state='buffered' OR b.buffer_receipt_kind='staged')) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest: buffered publication refused';
  END IF;

 PERFORM sessions.ingest_exact_keys(p,ARRAY['tenant','originId','sessions','batchDigest','claimToken']);
 PERFORM sessions.ingest_exact_keys(p->'tenant',ARRAY['orgId','workspaceId','userId']);
 v_org:=sessions.ingest_identifier(p#>'{tenant,orgId}',false);
 v_ws:=sessions.ingest_identifier(p#>'{tenant,workspaceId}',true);
 v_user:=sessions.ingest_identifier(p#>'{tenant,userId}',false);
 v_origin:=sessions.ingest_identifier(p->'originId',false);
 PERFORM sessions.ingest_lock_fences(v_org,v_ws,v_user);
 v_epochs:=sessions.ingest_attempt_epochs(v_org,v_ws,v_user,v_origin,
   NULL,sessions.ingest_digest(p->'batchDigest'),p->>'claimToken');
 RETURN jsonb_build_object('deleted',sessions.ingest_attempt_fenced(v_org,v_ws,v_user,v_origin,v_epochs,p->'sessions'));
END
$ffence$;

REVOKE ALL ON FUNCTION sessions.ingest_fanout_r_guard(), sessions.ingest_fanout_r_coverage_start(), sessions.ingest_fanout_r_batch_ledger(),
  sessions.ingest_fanout_r_canonical(text, text), sessions.ingest_fanout_r_custodian_accept(text, text[], text),
  sessions.ingest_fanout_r_attest(text, text, text, text, timestamptz, timestamptz),
  sessions.ingest_fanout_r_attested_through(text, text, timestamptz), sessions.ingest_fanout_r_enroll(text, uuid, text, text),
  sessions.ingest_fanout_r_proven(text)
  FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest, bulls96_session_ingest_seeder;

-- Coverage begins last, after the replaced entries exist.
INSERT INTO sessions.ingest_fanout_r_coverage (kind) VALUES ('started');
