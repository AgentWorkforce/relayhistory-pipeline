-- Reverse 20261208000000 after all later schema generations are rolled back.
-- Disarm the buffered GC runtime first: a job built for this generation sends
-- {"defer":true}, which the restored claim refuses (22023), failing that tick.
-- Rows a deferral moved keep their gc_checked_at; the restored claim orders
-- them as ordinary checked rows.
-- Read the ledger in a fresh snapshot after acquiring the migrator lock.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='buffer gc defer: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
             WHERE name LIKE 'upstream:%' AND name COLLATE "C" > 'upstream:20261208000000_buffered_gc_defer_over_budget.sql') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='buffer gc defer: a later migration is applied';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
                 WHERE name = 'upstream:20261208000000_buffered_gc_defer_over_budget.sql'
                   AND sha256 = '9dddf398da7a934f958e9b72b1cd83b9aaea100c80227b7aea5b632be47de7dc') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='buffer gc defer: own applied checksum required';
  END IF;
END $rollback_guard$;

DO $gc_defer$
DECLARE
 fn constant regprocedure:=to_regprocedure('sessions.ingest_buffer_gc_claim(jsonb)');
 original_sha constant text:='978dd079df1101125b64fee277671e40552797f6396d4f465c9fafae38561bfe';
 replacement_sha constant text:='897cf68a127dc331dfbf2170aae11a1405d515641349ae5ba30092bdc0fdfcfc';
 e record;
 src text;
 def text;
BEGIN
 SELECT prosrc INTO src FROM pg_proc WHERE oid=fn;
 IF encode(sha256(convert_to(src,'UTF8')),'hex') IS DISTINCT FROM original_sha THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='buffer gc defer: unexpected claim definition';
 END IF;
 def:=pg_get_functiondef(fn);
 FOR e IN SELECT * FROM (VALUES
  (1,$d_old$v_outbox_version bigint;
 v_defer boolean:=false;v_deferred integer:=0;
BEGIN
$d_old$,$d_new$v_outbox_version bigint;
BEGIN
$d_new$),
  (2,$k_old$ -- {"defer":true}: rotate the first acquirable candidate without evaluating it. The job
 -- sends it only after its own claim failed with 57014 (a timeout rolls back that
 -- claim's rotation), so one over-budget head cannot pin the queue.
 IF p ? 'defer' THEN
  PERFORM sessions.ingest_exact_keys(p,ARRAY['limit','generation','defer']);
  IF p->'defer' IS DISTINCT FROM 'true'::jsonb THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='buffer gc: defer must be true';END IF;
  v_defer:=true;
 ELSE
  PERFORM sessions.ingest_exact_keys(p,ARRAY['limit','generation']);
 END IF;
$k_old$,$k_new$ PERFORM sessions.ingest_exact_keys(p,ARRAY['limit','generation']);
$k_new$),
  (3,$i_old$  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='buffer gc: identity changed';END IF;
  IF v_defer THEN
   -- Same rotation as a healthy check; no lease, state or row_version change, and no
   -- seat-clock lock. A privacy-prioritised stage ('-infinity', or already deferred into
   -- the priority band) never leaves the band: it moves behind the other priority stages,
   -- still ahead of every ordinary key (>= created_at, 2026+). Others go to the tail.
   UPDATE sessions.ingest_stage_intents SET gc_checked_at=CASE WHEN s.gc_checked_at<clock_timestamp()-interval '50 years'
     THEN clock_timestamp()-interval '100 years' ELSE clock_timestamp() END
    WHERE stage_token=s.stage_token;
   v_deferred:=1;
   EXIT;
  END IF;
$i_old$,$i_new$  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='buffer gc: identity changed';END IF;
$i_new$),
  (4,$r_old$ RETURN CASE WHEN v_defer THEN jsonb_build_object('tickets',v_tickets,'deferred',v_deferred)
  ELSE jsonb_build_object('tickets',v_tickets) END;
$r_old$,$r_new$ RETURN jsonb_build_object('tickets',v_tickets);
$r_new$)
 ) AS t(n,old_text,new_text) ORDER BY n
 LOOP
  IF array_length(string_to_array(def,e.old_text),1) IS DISTINCT FROM 2 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='buffer gc defer: edit '||e.n||' does not match exactly once';
  END IF;
  def:=replace(def,e.old_text,e.new_text);
 END LOOP;
 EXECUTE def;
 SELECT prosrc INTO STRICT src FROM pg_proc WHERE oid=fn;
 IF encode(sha256(convert_to(src,'UTF8')),'hex') IS DISTINCT FROM replacement_sha THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='buffer gc defer: unexpected claim replacement';
 END IF;
END $gc_defer$;

DELETE FROM sessions.__96bulls_migrations
WHERE name = 'upstream:20261208000000_buffered_gc_defer_over_budget.sql'
  AND sha256 = '9dddf398da7a934f958e9b72b1cd83b9aaea100c80227b7aea5b632be47de7dc';
COMMIT;
