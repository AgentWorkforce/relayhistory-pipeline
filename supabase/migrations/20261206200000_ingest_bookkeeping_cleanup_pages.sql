-- Extends 043880's Phase A with atomic claim retirement and adds Phase B.
-- Existing settings retain their values. Both new phase switches default off.
-- The operator builds supporting indexes outside the transactional migrator.

ALTER TABLE sessions.ingest_bookkeeping_cleanup_settings
 ADD COLUMN seats_enabled boolean NOT NULL DEFAULT false,
 ADD COLUMN custody_enabled boolean NOT NULL DEFAULT false;
ALTER TABLE sessions.ingest_bookkeeping_cleanup_audit
 DROP CONSTRAINT ingest_bookkeeping_cleanup_audit_phase_check,
 ADD CONSTRAINT ingest_bookkeeping_cleanup_audit_phase_check
 CHECK (phase IN ('decisions','seats','custody'));

-- Return a closed deferral reason. Acquire the same barriers as user erase
-- (058010), in the same order, using try-locks. An active erase owns its entire
-- lifecycle, including between SQL transactions. This conservative pause also
-- keeps cleanup out of erase verification and its accounting.
CREATE FUNCTION sessions.ingest_bookkeeping_cleanup_barrier() RETURNS text
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,pg_temp AS $barrier$
BEGIN
 IF NOT pg_try_advisory_xact_lock_shared(961996,50000) THEN
  RETURN 'erase_lock';
 END IF;
 IF NOT pg_try_advisory_xact_lock_shared(1919249529,96) THEN
  RETURN 'privacy_lock';
 END IF;
 IF EXISTS(SELECT 1 FROM sessions.operator_user_erasures WHERE state<>'bytes_verified') THEN
  RETURN 'user_erase_active';
 END IF;
 RETURN NULL;
END $barrier$;

CREATE OR REPLACE FUNCTION sessions.ingest_bookkeeping_cleanup_gate(p_phase text,p_execute boolean)
RETURNS sessions.ingest_bookkeeping_cleanup_settings
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $gate$
DECLARE
 s sessions.ingest_bookkeeping_cleanup_settings%ROWTYPE;
 v_timeout bigint;
BEGIN
 IF p_phase IS NULL OR p_phase NOT IN ('decisions','seats','custody') THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: unknown phase';
 END IF;
 SELECT setting::bigint INTO v_timeout FROM pg_settings WHERE name='statement_timeout';
 IF v_timeout IS NULL OR v_timeout NOT BETWEEN 1 AND 5000 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='bookkeeping cleanup: SET LOCAL statement_timeout to 1..5000 ms first';
 END IF;
 IF p_execute AND current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='bookkeeping cleanup: execution requires read committed';
 END IF;
 SELECT * INTO STRICT s FROM sessions.ingest_bookkeeping_cleanup_settings WHERE singleton;
 IF p_execute AND (NOT s.enabled OR s.dry_run OR NOT CASE p_phase
  WHEN 'decisions' THEN s.decisions_enabled
  WHEN 'seats' THEN s.seats_enabled
  ELSE s.custody_enabled END) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='bookkeeping cleanup: '||p_phase||' deletion is disabled';
 END IF;

 -- 058000 provides the four receipt-seat FK indexes. The custody packet adds
 -- the remaining three FKs and the RH040 lookup. Check exact definitions before counting.
 IF EXISTS (
  SELECT FROM (VALUES
   ('decisions','babysitter_evidence_index_claim_idx','babysitter_evidence_index','claim_token',''),
   ('decisions','ingest_buffer_outbox_active_stage_token_idx','ingest_buffer_outbox','active_stage_token',' WHERE (active_stage_token IS NOT NULL)'),
   ('seats','ingest_lazy_ack_decisions_seat_key_sha256_idx','ingest_lazy_ack_decisions','seat_key_sha256',''),
   ('seats','ingest_lazy_native_slots_current_seat_key_idx','ingest_lazy_native_slots','current_seat_key',''),
   ('seats','ingest_receipt_record_heads_winner_key_sha256_idx','ingest_receipt_record_heads','winner_key_sha256',''),
   ('seats','ingest_receipt_ord_seats_key_sha256_idx','ingest_receipt_ord_seats','key_sha256',''),
   ('custody','ingest_bookkeeping_custody_user_key_idx','ingest_custody_records','org_id, workspace_id, user_id, key_sha256',''),
   ('custody','ingest_lazy_native_slots_current_legacy_idx','ingest_lazy_native_slots','current_legacy_key',' WHERE (current_legacy_key IS NOT NULL)'),
   ('custody','ingest_receipt_record_heads_legacy_idx','ingest_receipt_record_heads','legacy_key_sha256',' WHERE (legacy_key_sha256 IS NOT NULL)'),
   ('custody','ingest_receipt_ord_seats_legacy_idx','ingest_receipt_ord_seats','legacy_custody_key_sha256',' WHERE (legacy_custody_key_sha256 IS NOT NULL)')
  ) AS v(phase,name,relation,col,predicate)
  WHERE v.phase=p_phase AND NOT sessions.ingest_bookkeeping_cleanup_index_ok(v.name,
   format('CREATE INDEX %s ON sessions.%s USING btree (%s)%s',v.name,v.relation,v.col,v.predicate))
 ) THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE='bookkeeping cleanup: '||CASE WHEN p_phase='decisions' THEN 'phase A index' ELSE 'phase B indexes' END||' missing or invalid';
 END IF;
 RETURN s;
END $gate$;

-- Preserve the original Phase A configure packet. An optional pair of flags
-- configures Phase B in the same atomic switch update and audit transaction.
CREATE OR REPLACE FUNCTION sessions.ingest_bookkeeping_cleanup_configure(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,pg_temp AS $configure$
DECLARE
 s sessions.ingest_bookkeeping_cleanup_settings%ROWTYPE;
 k text;
 flags text[]:=ARRAY['enabled','dryRun','decisions'];
BEGIN
 IF p ? 'seats' OR p ? 'custody' THEN
  flags:=flags||ARRAY['seats','custody'];
 END IF;
 PERFORM sessions.ingest_exact_keys(p,flags||ARRAY['minAgeDays']);
 FOREACH k IN ARRAY flags LOOP
  IF jsonb_typeof(p->k) IS DISTINCT FROM 'boolean' THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: '||k||' must be boolean';
  END IF;
 END LOOP;
 UPDATE sessions.ingest_bookkeeping_cleanup_settings
 SET enabled=(p->>'enabled')::boolean,dry_run=(p->>'dryRun')::boolean,decisions_enabled=(p->>'decisions')::boolean,
     seats_enabled=coalesce((p->>'seats')::boolean,seats_enabled),
     custody_enabled=coalesce((p->>'custody')::boolean,custody_enabled),
     min_age=make_interval(days=>sessions.ingest_bounded(p->'minAgeDays',1,90)),
     updated_at=clock_timestamp()
 WHERE singleton RETURNING * INTO STRICT s;
 INSERT INTO sessions.ingest_bookkeeping_cleanup_audit(action,settings) VALUES('configured',to_jsonb(s)-'singleton');
 RETURN to_jsonb(s)-'singleton';
END $configure$;

-- At most 200 whole claims (500 ordinals per claim) and rowBudget inspected
-- rows. New snapshots around the Babysitter interlock are part of the proof.
CREATE OR REPLACE FUNCTION sessions.ingest_bookkeeping_cleanup_decisions(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path=pg_catalog,pg_temp SET lock_timeout='100ms' SET plan_cache_mode='force_custom_plan' AS $decisions$
DECLARE
 s sessions.ingest_bookkeeping_cleanup_settings%ROWTYPE;
 v_after uuid;
 v_budget int;
 v_execute boolean;
 v_reason text;
 v_cutoff timestamptz;
 v_oldest timestamptz;
 v_rows int;
 v_claims uuid[];
 v_next uuid;
 v_end boolean;
 v_deleted int:=0;
 v_eligible int;
 v_terminal uuid[];
 v_live int;
 v_young int;
 v_babysitter int;
 v_retire uuid[]:='{}';
 v_registration int:=0;
 v_registration_claims int:=0;
 v_row_lock int:=0;
 v_expected_delete int;
 c uuid;
BEGIN
 PERFORM sessions.ingest_exact_keys(p,ARRAY['after','rowBudget','execute']);
 IF jsonb_typeof(p->'execute') IS DISTINCT FROM 'boolean' THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: execute must be boolean';
 END IF;
 v_execute:=(p->>'execute')::boolean;
 s:=sessions.ingest_bookkeeping_cleanup_gate('decisions',v_execute);
 v_cutoff:=statement_timestamp()-s.min_age;
 v_budget:=sessions.ingest_bounded(p->'rowBudget',500,5000);
 IF p->'after'='null'::jsonb THEN
  v_after:='00000000-0000-0000-0000-000000000000';
 ELSIF jsonb_typeof(p->'after')='string' AND p->>'after'~'^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN
  v_after:=(p->>'after')::uuid;
 ELSE
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: invalid cursor';
 END IF;
 IF NOT sessions.ingest_bookkeeping_cleanup_try_lock('decisions') THEN
  RETURN jsonb_build_object('phase','decisions','busy',true);
 END IF;
 IF v_execute THEN
  v_reason:=sessions.ingest_bookkeeping_cleanup_barrier();
  IF v_reason IS NOT NULL THEN
   RETURN jsonb_build_object('phase','decisions','busy',true,'reason',v_reason);
  END IF;
 END IF;

 WITH win AS MATERIALIZED (
  SELECT d.claim_token FROM sessions.ingest_lazy_ack_decisions d
  WHERE d.claim_token>v_after ORDER BY d.claim_token,d.ord LIMIT v_budget
 )
 SELECT count(*)::int,coalesce(array_agg(DISTINCT claim_token ORDER BY claim_token),'{}')
 INTO v_rows,v_claims FROM win;
 v_end:=v_rows<v_budget;
 -- A full window can end inside the last claim. A single claim fits in full.
 IF NOT v_end AND cardinality(v_claims)>1 THEN
  v_claims:=v_claims[:cardinality(v_claims)-1];
 END IF;
 IF cardinality(v_claims)>200 THEN
  v_claims:=v_claims[:200];
  v_end:=false;
 END IF;
 v_next:=v_claims[cardinality(v_claims)];

 WITH judged AS MATERIALIZED (
  SELECT x.claim_token,
   (SELECT b.committed_at FROM sessions.ingest_claim_attempts a JOIN sessions.ingest_batches b
    USING (org_id,workspace_id,origin_id,batch_id)
    WHERE a.claim_token=x.claim_token AND b.user_id=a.user_id AND b.digest=a.digest AND b.state='committed'
     AND b.committed_at<=v_cutoff) AS old_commit,
   EXISTS(SELECT 1 FROM sessions.ingest_stage_intents i WHERE i.claim_token=x.claim_token
    AND (i.cleanup_state<>'redacted' OR EXISTS(SELECT 1 FROM sessions.ingest_buffer_outbox o
     WHERE o.active_stage_token=i.stage_token AND o.state='buffered'))) AS live_stage,
   EXISTS(SELECT 1 FROM sessions.babysitter_evidence_index e WHERE e.claim_token=x.claim_token) AS babysitter
  FROM unnest(v_claims) AS x(claim_token)
 )
 SELECT coalesce(array_agg(claim_token ORDER BY claim_token) FILTER (WHERE old_commit IS NOT NULL AND NOT live_stage AND NOT babysitter),'{}'),
  min(old_commit) FILTER (WHERE NOT live_stage AND NOT babysitter),
  count(*) FILTER (WHERE live_stage)::int,count(*) FILTER (WHERE old_commit IS NULL)::int,count(*) FILTER (WHERE babysitter)::int
 INTO v_terminal,v_oldest,v_live,v_young,v_babysitter FROM judged;
 SELECT count(*)::int INTO v_eligible FROM sessions.ingest_lazy_ack_decisions d WHERE d.claim_token=ANY(v_terminal);

 IF v_execute AND cardinality(v_terminal)>0 THEN
  FOREACH c IN ARRAY v_terminal LOOP
   IF NOT pg_try_advisory_xact_lock(sessions.ingest_bookkeeping_claim_lock_key(c)) THEN
    v_registration_claims:=v_registration_claims+1;
    v_registration:=v_registration+(SELECT count(*)::int FROM sessions.ingest_lazy_ack_decisions d WHERE d.claim_token=c);
   ELSIF EXISTS(SELECT 1 FROM sessions.babysitter_evidence_index e WHERE e.claim_token=c) THEN
    v_babysitter:=v_babysitter+1;
    v_eligible:=v_eligible-(SELECT count(*)::int FROM sessions.ingest_lazy_ack_decisions d WHERE d.claim_token=c);
   ELSE
    v_retire:=v_retire||c;
   END IF;
  END LOOP;

  -- A row lock skips the WHOLE claim. A marker must never cover a partial
  -- decision set, since search interprets it as the original window's retirement.
  WITH wanted AS MATERIALIZED (
   SELECT d.claim_token,d.ord FROM sessions.ingest_lazy_ack_decisions d WHERE d.claim_token=ANY(v_retire)
  ), locked AS MATERIALIZED (
   SELECT d.claim_token,d.ord FROM sessions.ingest_lazy_ack_decisions d
   WHERE d.claim_token=ANY(v_retire) FOR UPDATE SKIP LOCKED
  ), complete AS MATERIALIZED (
   SELECT w.claim_token FROM wanted w LEFT JOIN locked l USING (claim_token,ord)
   GROUP BY w.claim_token HAVING count(*)=count(l.ord)
  ), marked AS (
   INSERT INTO sessions.ingest_bookkeeping_retired_claims(claim_token)
   SELECT claim_token FROM complete ON CONFLICT DO NOTHING
  ), gone AS (
   DELETE FROM sessions.ingest_lazy_ack_decisions d USING locked l,complete c
   WHERE d.claim_token=l.claim_token AND d.ord=l.ord AND l.claim_token=c.claim_token
   RETURNING 1
  )
  SELECT (SELECT count(*)::int FROM gone),(SELECT count(*)::int FROM wanted),
   (SELECT count(*)::int FROM locked l JOIN complete c USING (claim_token))
  INTO v_deleted,v_row_lock,v_expected_delete;
  IF v_deleted<>v_expected_delete THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='bookkeeping cleanup: incomplete claim deletion';
  END IF;
  v_row_lock:=v_row_lock-v_deleted;
  IF v_deleted>0 THEN
   INSERT INTO sessions.ingest_bookkeeping_cleanup_audit(action,phase,examined,deleted,settings)
   VALUES ('deleted','decisions',v_rows,v_deleted,'{"claimAtomic":true}');
  END IF;
 END IF;

 RETURN jsonb_build_object('phase','decisions','busy',false,'mode',CASE WHEN v_execute THEN 'execute' ELSE 'dry-run' END,
  'scannedRows',v_rows,'claims',cardinality(v_claims),'terminalClaims',cardinality(v_terminal),'eligibleRows',v_eligible,
  'deleted',v_deleted,'blocked',jsonb_build_object('liveStage',v_live,'uncommittedOrYoung',v_young,'babysitter',v_babysitter),
  'skipped',v_registration+v_row_lock,'skippedClaims',v_registration_claims,
  'skippedReasons',jsonb_build_object('registration',v_registration,'rowLock',v_row_lock),
  'lagSeconds',coalesce(floor(extract(epoch FROM v_cutoff-v_oldest)),0),
  'next',v_next,'end',v_end,'done',v_end AND v_registration+v_row_lock=0);
END $decisions$;

CREATE FUNCTION sessions.ingest_bookkeeping_cleanup_seats(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path=pg_catalog,pg_temp SET lock_timeout='100ms' SET plan_cache_mode='force_custom_plan' AS $seats$
DECLARE
 s sessions.ingest_bookkeeping_cleanup_settings%ROWTYPE;
 v_after bigint;
 v_limit int;
 v_execute boolean;
 v_reason text;
 v_cutoff timestamptz;
 v_oldest timestamptz;
 v_rows int;
 v_next bigint;
 v_eligible text[];
 v_deleted int:=0;
 v_young int;
 v_decision int;
 v_slot int;
 v_other int;
 v_skipped int:=0;
BEGIN
 PERFORM sessions.ingest_exact_keys(p,ARRAY['after','limit','execute']);
 IF jsonb_typeof(p->'execute') IS DISTINCT FROM 'boolean' THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: execute must be boolean';
 END IF;
 v_execute:=(p->>'execute')::boolean;
 s:=sessions.ingest_bookkeeping_cleanup_gate('seats',v_execute);
 v_cutoff:=statement_timestamp()-s.min_age;
 v_limit:=sessions.ingest_bounded(p->'limit',1,1000);
 IF p->'after'='null'::jsonb THEN
  v_after:=0;
 ELSIF jsonb_typeof(p->'after')='string' AND p->>'after'~'^(0|[1-9][0-9]{0,18})$' AND (p->>'after')::numeric<=9223372036854775807 THEN
  v_after:=(p->>'after')::bigint;
 ELSE
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: invalid cursor';
 END IF;
 IF NOT sessions.ingest_bookkeeping_cleanup_try_lock('seats') THEN
  RETURN jsonb_build_object('phase','seats','busy',true);
 END IF;
 IF v_execute THEN
  v_reason:=sessions.ingest_bookkeeping_cleanup_barrier();
  IF v_reason IS NOT NULL THEN
   RETURN jsonb_build_object('phase','seats','busy',true,'reason',v_reason);
  END IF;
 END IF;

 WITH win AS MATERIALIZED (
  SELECT x.key_sha256,x.seat,x.created_at FROM sessions.ingest_receipt_seats x
  WHERE x.seat>v_after ORDER BY x.seat LIMIT v_limit
 ), judged AS MATERIALIZED (
  SELECT w.*,
   EXISTS(SELECT 1 FROM sessions.ingest_lazy_ack_decisions d WHERE d.seat_key_sha256=w.key_sha256) AS by_decision,
   EXISTS(SELECT 1 FROM sessions.ingest_lazy_native_slots n WHERE n.current_seat_key=w.key_sha256) AS by_slot,
   EXISTS(SELECT 1 FROM sessions.ingest_receipt_record_heads h WHERE h.winner_key_sha256=w.key_sha256)
    OR EXISTS(SELECT 1 FROM sessions.ingest_receipt_ord_seats o WHERE o.key_sha256=w.key_sha256) AS by_other
  FROM win w
 ), eligible AS (
  SELECT * FROM judged WHERE created_at<=v_cutoff AND NOT by_decision AND NOT by_slot AND NOT by_other
 )
 SELECT count(*)::int,max(seat),ARRAY(SELECT e.key_sha256 FROM eligible e),(SELECT min(e.created_at) FROM eligible e),
  count(*) FILTER (WHERE created_at>v_cutoff)::int,count(*) FILTER (WHERE by_decision)::int,
  count(*) FILTER (WHERE by_slot)::int,count(*) FILTER (WHERE by_other)::int
 INTO v_rows,v_next,v_eligible,v_oldest,v_young,v_decision,v_slot,v_other FROM judged;

 IF v_execute AND cardinality(v_eligible)>0 THEN
  -- RI checks remain authoritative if a new reference races this delete.
  WITH locked AS (
   SELECT x.key_sha256 FROM sessions.ingest_receipt_seats x
   WHERE x.key_sha256=ANY(v_eligible) FOR UPDATE SKIP LOCKED
  ), gone AS (
   DELETE FROM sessions.ingest_receipt_seats x USING locked l WHERE x.key_sha256=l.key_sha256 RETURNING 1
  )
  SELECT count(*)::int INTO v_deleted FROM gone;
  v_skipped:=cardinality(v_eligible)-v_deleted;
  IF v_deleted>0 THEN
   INSERT INTO sessions.ingest_bookkeeping_cleanup_audit(action,phase,examined,deleted)
   VALUES ('deleted','seats',v_rows,v_deleted);
  END IF;
 END IF;

 RETURN jsonb_build_object('phase','seats','busy',false,'mode',CASE WHEN v_execute THEN 'execute' ELSE 'dry-run' END,
  'scannedRows',v_rows,'eligibleRows',cardinality(v_eligible),'deleted',v_deleted,
  'blocked',jsonb_build_object('young',v_young,'decision',v_decision,'currentSlot',v_slot,'headOrOrdSeat',v_other),
  'skipped',v_skipped,'skippedReasons',jsonb_build_object('rowLock',v_skipped),
  'lagSeconds',coalesce(floor(extract(epoch FROM v_cutoff-v_oldest)),0),
  'next',v_next::text,'end',v_rows<v_limit,'done',v_rows<v_limit AND v_skipped=0);
END $seats$;

CREATE FUNCTION sessions.ingest_bookkeeping_cleanup_custody(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path=pg_catalog,pg_temp SET lock_timeout='100ms' SET plan_cache_mode='force_custom_plan' AS $custody$
DECLARE
 s sessions.ingest_bookkeeping_cleanup_settings%ROWTYPE;
 v_after text;
 v_limit int;
 v_execute boolean;
 v_reason text;
 v_cutoff timestamptz;
 v_oldest timestamptz;
 v_rows int;
 v_next text;
 v_eligible text[];
 v_deleted int:=0;
 v_slot int;
 v_other int;
 v_imported int;
 v_young int;
 v_missing_slot int;
 v_erase_witness int;
 v_skipped int:=0;
BEGIN
 PERFORM sessions.ingest_exact_keys(p,ARRAY['after','limit','execute']);
 IF jsonb_typeof(p->'execute') IS DISTINCT FROM 'boolean' THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: execute must be boolean';
 END IF;
 v_execute:=(p->>'execute')::boolean;
 s:=sessions.ingest_bookkeeping_cleanup_gate('custody',v_execute);
 v_cutoff:=statement_timestamp()-s.min_age;
 v_limit:=sessions.ingest_bounded(p->'limit',1,1000);
 IF p->'after'='null'::jsonb THEN
  v_after:='';
 ELSIF jsonb_typeof(p->'after')='string' AND p->>'after'~'^[0-9a-f]{64}$' THEN
  v_after:=p->>'after';
 ELSE
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='bookkeeping cleanup: invalid cursor';
 END IF;
 IF NOT sessions.ingest_bookkeeping_cleanup_try_lock('custody') THEN
  RETURN jsonb_build_object('phase','custody','busy',true);
 END IF;
 IF v_execute THEN
  v_reason:=sessions.ingest_bookkeeping_cleanup_barrier();
  IF v_reason IS NOT NULL THEN
   RETURN jsonb_build_object('phase','custody','busy',true,'reason',v_reason);
  END IF;
 END IF;

 -- The live witness is created with its slot. A missing slot cannot establish
 -- the age floor. Use native collation for both the keyset and its PK index.
 WITH win AS MATERIALIZED (
  SELECT c.key_sha256,c.import_token,c.org_id,c.workspace_id,c.user_id,c.origin_id,c.record_id
  FROM sessions.ingest_custody_records c WHERE c.key_sha256>v_after ORDER BY c.key_sha256 LIMIT v_limit
 ), judged AS MATERIALIZED (
  SELECT w.key_sha256,w.import_token IS NOT NULL AS imported,
   -- RH040 uses custody presence per user as an authority check. Always keep
   -- the lowest key. A serialized page can remove any number of other keys
   -- while preserving that check, including on a later pass.
   NOT EXISTS(SELECT 1 FROM sessions.ingest_custody_records k
    WHERE (k.org_id,k.workspace_id,k.user_id)=(w.org_id,w.workspace_id,w.user_id)
     AND k.key_sha256<w.key_sha256) AS erase_witness,
   (SELECT n.initialized_at FROM sessions.ingest_lazy_native_slots n
    WHERE n.key_sha256=encode(sha256(convert_to(jsonb_build_array(
     'global-native-custody-v1',w.org_id,w.workspace_id,w.origin_id,w.record_id)::text,'UTF8')),'hex')) AS slot_at,
   EXISTS(SELECT 1 FROM sessions.ingest_lazy_native_slots n WHERE n.current_legacy_key=w.key_sha256) AS by_slot,
   EXISTS(SELECT 1 FROM sessions.ingest_receipt_record_heads h WHERE h.legacy_key_sha256=w.key_sha256)
    OR EXISTS(SELECT 1 FROM sessions.ingest_receipt_ord_seats o WHERE o.legacy_custody_key_sha256=w.key_sha256) AS by_other
  FROM win w
 ), eligible AS (
  SELECT * FROM judged WHERE slot_at<=v_cutoff AND NOT imported AND NOT by_slot AND NOT by_other AND NOT erase_witness
 )
 SELECT count(*)::int,max(key_sha256),ARRAY(SELECT e.key_sha256 FROM eligible e),(SELECT min(e.slot_at) FROM eligible e),
  count(*) FILTER (WHERE by_slot)::int,count(*) FILTER (WHERE by_other)::int,count(*) FILTER (WHERE imported)::int,
  count(*) FILTER (WHERE NOT imported AND slot_at>v_cutoff)::int,count(*) FILTER (WHERE NOT imported AND slot_at IS NULL)::int,
  count(*) FILTER (WHERE NOT imported AND erase_witness)::int
 INTO v_rows,v_next,v_eligible,v_oldest,v_slot,v_other,v_imported,v_young,v_missing_slot,v_erase_witness FROM judged;

 IF v_execute AND cardinality(v_eligible)>0 THEN
  WITH locked AS (
   SELECT c.key_sha256 FROM sessions.ingest_custody_records c
   WHERE c.key_sha256=ANY(v_eligible) AND c.import_token IS NULL FOR UPDATE SKIP LOCKED
  ), gone AS (
   DELETE FROM sessions.ingest_custody_records c USING locked l WHERE c.key_sha256=l.key_sha256 RETURNING 1
  )
  SELECT count(*)::int INTO v_deleted FROM gone;
  v_skipped:=cardinality(v_eligible)-v_deleted;
  IF v_deleted>0 THEN
   INSERT INTO sessions.ingest_bookkeeping_cleanup_audit(action,phase,examined,deleted)
   VALUES ('deleted','custody',v_rows,v_deleted);
  END IF;
 END IF;

 RETURN jsonb_build_object('phase','custody','busy',false,'mode',CASE WHEN v_execute THEN 'execute' ELSE 'dry-run' END,
  'scannedRows',v_rows,'eligibleRows',cardinality(v_eligible),'deleted',v_deleted,
  'blocked',jsonb_build_object('currentSlot',v_slot,'headOrOrdSeat',v_other,'imported',v_imported,'young',v_young,'missingSlot',v_missing_slot,'eraseWitness',v_erase_witness),
  'skipped',v_skipped,'skippedReasons',jsonb_build_object('rowLock',v_skipped),
  'lagSeconds',coalesce(floor(extract(epoch FROM v_cutoff-v_oldest)),0),
  'next',v_next,'end',v_rows<v_limit,'done',v_rows<v_limit AND v_skipped=0);
END $custody$;

-- Preserve 043880's interlock and privileges. Registration needs a fresh
-- snapshot after taking the shared claim lock, even if the caller began earlier.
CREATE OR REPLACE FUNCTION sessions.ingest_babysitter_retention_register(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $register$
DECLARE v_org text;v_ws text;v_user text;v_origin text;v_machine text;v_epoch bigint;v_epochs jsonb;v_pairs jsonb;v_fenced jsonb;
 o jsonb;v_ref text;v_source text;v_session text;v_after timestamptz;v_fence bigint;v_hour text;v_refs text[]:='{}';v_object text;
 v_rec jsonb;v_b integer;v_op text;v_rev bigint;v_rid text;v_n integer;
 v_prev sessions.babysitter_retention_objects%ROWTYPE;r sessions.babysitter_retention_objects%ROWTYPE;out jsonb:='[]'::jsonb;reopened integer:=0;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_exact_keys(p,ARRAY['tenant','originId','batchId','batchDigest','claimToken','generation','resetEpoch','buckets','records']);
 PERFORM sessions.ingest_exact_keys(p->'tenant',ARRAY['orgId','workspaceId','userId']);
 IF jsonb_typeof(p->'generation') IS DISTINCT FROM 'string' OR p->>'generation'!~'^[0-9a-f]{64}$' THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: generation malformed';END IF;
 PERFORM sessions.ingest_require_generation(p->>'generation');
 v_org:=sessions.ingest_identifier(p#>'{tenant,orgId}',false);
 v_ws:=sessions.ingest_identifier(p#>'{tenant,workspaceId}',true);
 v_user:=sessions.ingest_identifier(p#>'{tenant,userId}',false);
 v_origin:=sessions.ingest_identifier(p->'originId',false);
 IF jsonb_typeof(p->'resetEpoch') IS DISTINCT FROM 'number' OR (p->>'resetEpoch')::numeric<>trunc((p->>'resetEpoch')::numeric)
  OR (p->>'resetEpoch')::numeric<0 OR (p->>'resetEpoch')::numeric>9007199254740991 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: reset epoch malformed';END IF;
 v_epoch:=(p->>'resetEpoch')::bigint;
 IF v_epoch<>(SELECT count(*) FROM sessions.upload_resets x WHERE x.org_id=v_org AND x.workspace_id=v_ws AND x.user_id=v_user) THEN
  RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='babysitter retention: reset epoch changed';END IF;
 IF jsonb_typeof(p->'buckets') IS DISTINCT FROM 'array' OR jsonb_array_length(p->'buckets')>500 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: buckets malformed';END IF;
 -- The claim's own epoch snapshot (P0002/40001 if this is not that live claim attempt).
 v_epochs:=sessions.ingest_attempt_epochs(v_org,v_ws,v_user,v_origin,sessions.ingest_identifier(p->'batchId',false),
  sessions.ingest_digest(p->'batchDigest'),p->>'claimToken');
 -- Bookkeeping-cleanup interlock: serialize with decision retirement on the
 -- claim's lock, SHARED (registrations of one claim never block each other), BEFORE any write. The check is a
 -- new statement after the lock, so a retirement that committed while this waited is visible: refuse it.
 -- A transaction-wide snapshot could miss a marker committed while waiting.
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='babysitter retention: registration requires read committed';
 END IF;
 PERFORM pg_advisory_xact_lock_shared(sessions.ingest_bookkeeping_claim_lock_key((p->>'claimToken')::uuid));
 IF EXISTS(SELECT 1 FROM sessions.ingest_bookkeeping_retired_claims rc WHERE rc.claim_token=(p->>'claimToken')::uuid) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='babysitter retention: claim decisions retired; registration closed';END IF;
 SELECT coalesce(jsonb_agg(DISTINCT jsonb_build_array(x->>'source',x->>'sessionId')),'[]'::jsonb) INTO v_pairs
  FROM (SELECT bx.e FROM jsonb_array_elements(p->'buckets') bx(e) UNION ALL
        SELECT rx.e FROM jsonb_array_elements(CASE WHEN jsonb_typeof(p->'records')='array' THEN p->'records' ELSE '[]'::jsonb END) rx(e)) y(x)
  WHERE jsonb_typeof(x)='object' AND x->'sessionId'<>'null'::jsonb;
 IF jsonb_array_length(v_pairs)>0 THEN
  v_fenced:=sessions.ingest_attempt_fenced(v_org,v_ws,v_user,v_origin,v_epochs,v_pairs);
  IF jsonb_array_length(v_fenced)>0 THEN
   RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='babysitter retention: a claimed session is fenced now';END IF;
 END IF;
 v_machine:='srv_'||left(encode(sha256(convert_to(v_ws||chr(31)||v_origin||chr(31)||v_user,'UTF8')),'hex'),32);
 FOR o IN SELECT x FROM jsonb_array_elements(p->'buckets') x LOOP
  PERFORM sessions.ingest_exact_keys(o,ARRAY['source','sessionId','eraseAfterMs']);
  v_source:=sessions.ingest_identifier(o->'source',false);
  v_session:=CASE WHEN o->'sessionId'='null'::jsonb THEN NULL ELSE sessions.ingest_identifier(o->'sessionId',false) END;
  IF jsonb_typeof(o->'eraseAfterMs') IS DISTINCT FROM 'number' OR (o->>'eraseAfterMs')::numeric<>trunc((o->>'eraseAfterMs')::numeric)
   OR (o->>'eraseAfterMs')::numeric%3600000<>0 OR (o->>'eraseAfterMs')::numeric<=0
   OR (o->>'eraseAfterMs')::numeric>(extract(epoch FROM clock_timestamp())*1000+32::numeric*86400000) THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: erase hour malformed';END IF;
  v_after:=to_timestamp((o->>'eraseAfterMs')::numeric/1000);
  v_fence:=CASE WHEN v_session IS NULL THEN 0 ELSE (SELECT (e->>'epoch')::bigint FROM jsonb_array_elements(v_epochs) e
   WHERE e->>'source'=v_source AND e->>'session_id'=v_session LIMIT 1) END;
  IF v_fence IS NULL THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='babysitter retention: session outside claim attempt';END IF;
  v_hour:=to_char(v_after AT TIME ZONE 'UTC','YYYYMMDDHH24');
  v_ref:='_bx'||v_hour||'-'||left(encode(sha256(convert_to(v_source||chr(31)||coalesce(v_session,'')||chr(31)||v_epoch::text||chr(31)||v_fence::text,'UTF8')),'hex'),16);
  SELECT * INTO v_prev FROM sessions.babysitter_retention_objects WHERE org_id=v_org AND workspace_id=v_ws
   AND machine_id=v_machine AND object_ref=v_ref FOR UPDATE;
  -- Never write into a bucket an erase may be running on: retry after the lease.
  IF FOUND AND v_prev.state='leased' AND v_prev.lease_until>clock_timestamp() THEN
   RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='babysitter retention: bucket is being erased';END IF;
  INSERT INTO sessions.babysitter_retention_objects AS t(org_id,workspace_id,user_id,origin_id,machine_id,object_ref,source,session_id,reset_epoch,fence_epoch,erase_after)
   VALUES(v_org,v_ws,v_user,v_origin,v_machine,v_ref,v_source,v_session,v_epoch,v_fence,v_after)
  ON CONFLICT(org_id,workspace_id,machine_id,object_ref) DO UPDATE
   SET write_seq=t.write_seq+1,last_written_at=clock_timestamp(),
    state='pending',lease_token=NULL,lease_until=NULL,leased_write_seq=NULL,lease_reason=NULL,
    erased_at=NULL,erased_versions=NULL,erase_reason=NULL,erase_checkpoint=NULL
  RETURNING * INTO r;
  IF r.user_id<>v_user OR r.origin_id<>v_origin OR r.source<>v_source OR r.session_id IS DISTINCT FROM v_session
   OR r.reset_epoch<>v_epoch OR r.fence_epoch<>v_fence THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: ref identity changed';END IF;
  IF v_prev.state='erased' THEN
   reopened:=reopened+1;
   INSERT INTO sessions.babysitter_retention_audit(action,org_id,workspace_id,machine_id,object_ref,write_seq)
    VALUES('reopened',r.org_id,r.workspace_id,r.machine_id,r.object_ref,r.write_seq);
  END IF;
  out:=out||jsonb_build_array(jsonb_build_object('ref',v_ref,'source',v_source,'sessionId',v_session,'eraseAfterMs',(o->'eraseAfterMs')));
  v_refs:=v_refs||v_ref;
 END LOOP;
 -- The content-free key index: one IMMUTABLE candidate row per routed (record, revision) of
 -- this claim, upsert or delete. Never re-pointed: an equal-revision attempt adds its own row
 -- and only the ACK-accepted candidate is ever served (babysitter_evidence_page_for).
 IF jsonb_typeof(p->'records') IS DISTINCT FROM 'array' OR jsonb_array_length(p->'records') NOT BETWEEN 1 AND 5000 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: records malformed';END IF;
 v_object:='b='||left(encode(sha256(convert_to(p->>'batchDigest','UTF8')),'hex'),32)||'.ndjson.zst';
 v_n:=jsonb_array_length(p->'buckets');
 FOR v_rec IN SELECT e FROM jsonb_array_elements(p->'records') e LOOP
  PERFORM sessions.ingest_exact_keys(v_rec,ARRAY['bucket','originId','recordId','revision','revisionId','digest','operation','kind','source','sessionId','line','expiresAtMs']);
  -- Prepare binds every record's origin to its batch's (so to this user's machine).
  IF sessions.ingest_identifier(v_rec->'originId',false)<>v_origin THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: record origin is not the batch origin';END IF;
  IF jsonb_typeof(v_rec->'revision') IS DISTINCT FROM 'string' OR v_rec->>'revision'!~'^[1-9][0-9]{0,17}$' THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: record revision malformed';END IF;
  v_rev:=(v_rec->>'revision')::bigint;v_op:=v_rec->>'operation';v_rid:=sessions.ingest_identifier(v_rec->'revisionId',false);
  IF jsonb_typeof(v_rec->'operation') IS DISTINCT FROM 'string' OR v_op NOT IN('upsert','delete')
   OR jsonb_typeof(v_rec->'kind') IS DISTINCT FROM 'string' OR v_rec->>'kind' NOT IN('session_lineage','turn_receipt') THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: record operation or kind malformed';END IF;
  v_source:=sessions.ingest_identifier(v_rec->'source',false);
  v_session:=CASE WHEN v_rec->'sessionId'='null'::jsonb THEN NULL ELSE sessions.ingest_identifier(v_rec->'sessionId',false) END;
  v_fence:=CASE WHEN v_session IS NULL THEN 0 ELSE (SELECT (e->>'epoch')::bigint FROM jsonb_array_elements(v_epochs) e
   WHERE e->>'source'=v_source AND e->>'session_id'=v_session LIMIT 1) END;
  IF v_fence IS NULL THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='babysitter retention: session outside claim attempt';END IF;
  IF v_op='upsert' THEN
   IF jsonb_typeof(v_rec->'bucket') IS DISTINCT FROM 'number' OR (v_rec->>'bucket')::numeric<>trunc((v_rec->>'bucket')::numeric)
    OR (v_rec->>'bucket')::numeric<0 OR (v_rec->>'bucket')::numeric>=v_n
    OR jsonb_typeof(v_rec->'line') IS DISTINCT FROM 'number' OR (v_rec->>'line')::numeric<>trunc((v_rec->>'line')::numeric)
    OR (v_rec->>'line')::numeric NOT BETWEEN 0 AND 100000 OR jsonb_typeof(v_rec->'expiresAtMs') IS DISTINCT FROM 'number'
    OR (v_rec->>'expiresAtMs')::numeric<>trunc((v_rec->>'expiresAtMs')::numeric) OR (v_rec->>'expiresAtMs')::numeric NOT BETWEEN 1 AND 9007199254740991 THEN
    RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: record position malformed';END IF;
   v_b:=(v_rec->>'bucket')::integer+1;
   -- The record must live in its own (source, session) bucket.
   IF (p->'buckets'->(v_b-1)->>'source')<>v_source OR (p->'buckets'->(v_b-1)->'sessionId')<>(v_rec->'sessionId') THEN
    RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: record is not in its session bucket';END IF;
  ELSIF v_rec->'bucket'<>'null'::jsonb OR v_rec->'line'<>'null'::jsonb OR v_rec->'expiresAtMs'<>'null'::jsonb THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: record position malformed';
  END IF;
  INSERT INTO sessions.babysitter_evidence_index AS t(org_id,workspace_id,origin_id,record_id,revision,revision_id,digest,operation,kind,claim_token,
    user_id,source,session_id,reset_epoch,fence_epoch,machine_id,object_ref,object_name,line,expires_at_ms)
   VALUES(v_org,v_ws,v_origin,sessions.ingest_identifier(v_rec->'recordId',false),v_rev,v_rid,sessions.ingest_digest(v_rec->'digest'),v_op,v_rec->>'kind',
    (p->>'claimToken')::uuid,v_user,v_source,v_session,v_epoch,v_fence,
    CASE WHEN v_op='upsert' THEN v_machine END,CASE WHEN v_op='upsert' THEN v_refs[v_b] END,CASE WHEN v_op='upsert' THEN v_object END,
    CASE WHEN v_op='upsert' THEN (v_rec->>'line')::integer END,CASE WHEN v_op='upsert' THEN (v_rec->>'expiresAtMs')::bigint END)
  ON CONFLICT(org_id,workspace_id,origin_id,record_id,revision,claim_token) DO NOTHING;
  -- Idempotent only for the identical candidate of the same claim; never an update.
  IF NOT EXISTS(SELECT 1 FROM sessions.babysitter_evidence_index i WHERE i.org_id=v_org AND i.workspace_id=v_ws AND i.origin_id=v_origin
    AND i.record_id=v_rec->>'recordId' AND i.revision=v_rev AND i.claim_token=(p->>'claimToken')::uuid
    AND i.revision_id=v_rid AND i.digest=v_rec->>'digest' AND i.operation=v_op AND i.kind=v_rec->>'kind' AND i.user_id=v_user
    AND i.object_name IS NOT DISTINCT FROM CASE WHEN v_op='upsert' THEN v_object END
    AND i.line IS NOT DISTINCT FROM CASE WHEN v_op='upsert' THEN (v_rec->>'line')::integer END) THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='babysitter retention: candidate identity changed';END IF;
 END LOOP;
 -- One durable obligation per bucket object and one DISPATCHED invocation (this claim), BEFORE the PUT.
 FOR v_b IN 1..coalesce(array_length(v_refs,1),0) LOOP
  INSERT INTO sessions.babysitter_write_obligations AS w(org_id,workspace_id,machine_id,object_ref,object_name)
   VALUES(v_org,v_ws,v_machine,v_refs[v_b],v_object)
  ON CONFLICT(org_id,workspace_id,machine_id,object_ref,object_name) DO UPDATE SET rev=w.rev+1;
  INSERT INTO sessions.babysitter_write_invocations(org_id,workspace_id,machine_id,object_ref,object_name,invocation_id)
   VALUES(v_org,v_ws,v_machine,v_refs[v_b],v_object,(p->>'claimToken')::uuid)
  ON CONFLICT(org_id,workspace_id,machine_id,object_ref,object_name,invocation_id) DO NOTHING;
 END LOOP;
 RETURN jsonb_build_object('objects',out,'reopened',reopened);
END $register$;

REVOKE ALL ON FUNCTION sessions.ingest_bookkeeping_cleanup_barrier(),
 sessions.ingest_bookkeeping_cleanup_decisions(jsonb),sessions.ingest_bookkeeping_cleanup_seats(jsonb),
 sessions.ingest_bookkeeping_cleanup_custody(jsonb)
 FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder;
