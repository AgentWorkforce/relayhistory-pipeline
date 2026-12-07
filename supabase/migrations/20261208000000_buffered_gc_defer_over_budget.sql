-- Let the buffered GC job skip one over-budget head. A claim that exceeds its
-- statement budget (57014) rolls back its own gc_checked_at rotation, so the
-- next claim evaluates the same head and the queue stalls. With
-- {"limit":n,"generation":g,"defer":true} the claim selects and acquires the
-- same candidate with the same nonblocking probes, then only rotates it: no
-- evaluation, seat-clock lock, lease, state or row_version change. It returns
-- {"tickets":[],"deferred":0|1}. Without "defer" the input, behaviour and
-- {"tickets":[...]} output are unchanged.
-- Re-emit the catalog definition so SECURITY DEFINER, settings and the ACL are
-- preserved. Pin the preimage (20261105058010's body) and the result body, so an
-- older or locally changed definition is never replaced silently.

DO $gc_defer$
DECLARE
 fn constant regprocedure:=to_regprocedure('sessions.ingest_buffer_gc_claim(jsonb)');
 original_sha constant text:='897cf68a127dc331dfbf2170aae11a1405d515641349ae5ba30092bdc0fdfcfc';
 replacement_sha constant text:='978dd079df1101125b64fee277671e40552797f6396d4f465c9fafae38561bfe';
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
BEGIN
$d_old$,$d_new$v_outbox_version bigint;
 v_defer boolean:=false;v_deferred integer:=0;
BEGIN
$d_new$),
  (2,$k_old$ PERFORM sessions.ingest_exact_keys(p,ARRAY['limit','generation']);
$k_old$,$k_new$ -- {"defer":true}: rotate the first acquirable candidate without evaluating it. The job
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
$k_new$),
  (3,$i_old$  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='buffer gc: identity changed';END IF;
$i_old$,$i_new$  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='buffer gc: identity changed';END IF;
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
$i_new$),
  (4,$r_old$ RETURN jsonb_build_object('tickets',v_tickets);
$r_old$,$r_new$ RETURN CASE WHEN v_defer THEN jsonb_build_object('tickets',v_tickets,'deferred',v_deferred)
  ELSE jsonb_build_object('tickets',v_tickets) END;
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
