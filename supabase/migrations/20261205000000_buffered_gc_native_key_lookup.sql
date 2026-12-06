-- Change only native-slot lookup order. Re-emit each catalog definition so
-- SECURITY DEFINER, ACLs and settings such as force_custom_plan are preserved.
-- Pin the preimage and result bodies from 055000 and 044090. This prevents an
-- older or locally changed definition from being replaced silently.

DO $native_point_lookup$
DECLARE
 p record;
 fn regprocedure;
 src text;
 old_join text;
 new_join text;
 gc_old constant text:=$gc_old$ JOIN sessions.ingest_lazy_native_slots n ON n.key_sha256=d.native_key_sha256$gc_old$;
 gc_new constant text:=$gc_new$ -- The ACK's native key identifies one slot. LIMIT preserves a point lookup
 -- instead of hashing all slots held by this owner before matching the ordinals.
 JOIN LATERAL (
  SELECT slot.org_id,slot.workspace_id,slot.origin_id,slot.record_id,slot.current_owner,
   slot.current_seat_key,slot.current_digest,slot.current_revision,slot.current_source,slot.current_session
  FROM sessions.ingest_lazy_native_slots AS slot
  WHERE slot.key_sha256=d.native_key_sha256
  LIMIT 1
 ) n ON true$gc_new$;
 reader_old constant text:=$reader_old$                JOIN sessions.ingest_lazy_native_slots AS ns ON ns.key_sha256 = ad.native_key_sha256$reader_old$;
 reader_new constant text:=$reader_new$                -- Bound the lookup to the ACK's unique native key before checking custody.
                JOIN LATERAL (
                  SELECT slot.org_id, slot.workspace_id, slot.origin_id, slot.record_id, slot.current_owner,
                         slot.current_seat_key, slot.current_digest, slot.current_revision,
                         slot.current_source, slot.current_session
                  FROM sessions.ingest_lazy_native_slots AS slot
                  WHERE slot.key_sha256 = ad.native_key_sha256
                  LIMIT 1
                ) AS ns ON true$reader_new$;
BEGIN
 FOR p IN SELECT * FROM (VALUES
  ('sessions.ingest_buffer_gc_ordinals(uuid)','e770672655eec0dfacc448b5b9d49bb6c27f6b58249af66368bcd2e04be623ad','9f4f8d5c73871b649f4dedc7f8bd3910b434d704539476ebe09ed119e8e756bc',true),
  ('sessions.buffered_sessions_for(text,timestamptz,text,text,integer,text,text,text,text,text,boolean,text)','f9cf124a60b025bf914d9283106bf54ca1d42c59b276df92289099517e28f8e1','d80d153f4960ef8c2fce68262fc3ee0bb93c7942c33d5049633bf931babb7ecd',false),
  ('sessions.buffered_session_stages_for(text,text,text,text,text,text,text,text,boolean,text)','7406fce85c19308e6ec53f7f714b9fa7a8c4f66acca876621892f443c43c4a04','ef33776e188c39394894247ffdf23db3fc9f6ac03c63300950d10fc973ce22c9',false)
 ) AS f(signature,original_sha,replacement_sha,gc)
 LOOP
  fn:=to_regprocedure(p.signature);
  SELECT prosrc INTO src FROM pg_proc WHERE oid=fn;
  IF encode(sha256(convert_to(src,'UTF8')),'hex') IS DISTINCT FROM p.original_sha THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='native slot lookup: unexpected definition for '||p.signature;
  END IF;
  old_join:=CASE WHEN p.gc THEN gc_old ELSE reader_old END;
  new_join:=CASE WHEN p.gc THEN gc_new ELSE reader_new END;
  EXECUTE replace(pg_get_functiondef(fn),old_join,new_join);
  SELECT prosrc INTO STRICT src FROM pg_proc WHERE oid=fn;
  IF encode(sha256(convert_to(src,'UTF8')),'hex') IS DISTINCT FROM p.replacement_sha THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='native slot lookup: unexpected replacement for '||p.signature;
  END IF;
 END LOOP;
END $native_point_lookup$;
