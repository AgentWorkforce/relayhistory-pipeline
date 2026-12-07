-- Reverse 20261205000000 after all later schema generations are rolled back.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='native slot lookup: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
             WHERE name LIKE 'upstream:%' AND name COLLATE "C" > 'upstream:20261205000000_buffered_gc_native_key_lookup.sql') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='native slot lookup: a later migration is applied';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
                 WHERE name = 'upstream:20261205000000_buffered_gc_native_key_lookup.sql'
                   AND sha256 = '2d27a48287daa8c1ac39a4a005ef58de4c1fd9a61035d57b876bfdd2d2e3426c') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='native slot lookup: own applied checksum required';
  END IF;
END $rollback_guard$;

DO $native_point_lookup$
DECLARE
 p record;
 fn regprocedure;
 src text;
 old_join text;
 new_join text;
 gc_old constant text:=$gc_old$ -- The ACK's native key identifies one slot. LIMIT preserves a point lookup
 -- instead of hashing all slots held by this owner before matching the ordinals.
 JOIN LATERAL (
  SELECT slot.org_id,slot.workspace_id,slot.origin_id,slot.record_id,slot.current_owner,
   slot.current_seat_key,slot.current_digest,slot.current_revision,slot.current_source,slot.current_session
  FROM sessions.ingest_lazy_native_slots AS slot
  WHERE slot.key_sha256=d.native_key_sha256
  LIMIT 1
 ) n ON true$gc_old$;
 gc_new constant text:=$gc_new$ JOIN sessions.ingest_lazy_native_slots n ON n.key_sha256=d.native_key_sha256$gc_new$;
 reader_old constant text:=$reader_old$                -- Bound the lookup to the ACK's unique native key before checking custody.
                JOIN LATERAL (
                  SELECT slot.org_id, slot.workspace_id, slot.origin_id, slot.record_id, slot.current_owner,
                         slot.current_seat_key, slot.current_digest, slot.current_revision,
                         slot.current_source, slot.current_session
                  FROM sessions.ingest_lazy_native_slots AS slot
                  WHERE slot.key_sha256 = ad.native_key_sha256
                  LIMIT 1
                ) AS ns ON true$reader_old$;
 reader_new constant text:=$reader_new$                JOIN sessions.ingest_lazy_native_slots AS ns ON ns.key_sha256 = ad.native_key_sha256$reader_new$;
BEGIN
 FOR p IN SELECT * FROM (VALUES
  ('sessions.ingest_buffer_gc_ordinals(uuid)','9f4f8d5c73871b649f4dedc7f8bd3910b434d704539476ebe09ed119e8e756bc','e770672655eec0dfacc448b5b9d49bb6c27f6b58249af66368bcd2e04be623ad',true),
  ('sessions.buffered_sessions_for(text,timestamptz,text,text,integer,text,text,text,text,text,boolean,text)','d80d153f4960ef8c2fce68262fc3ee0bb93c7942c33d5049633bf931babb7ecd','f9cf124a60b025bf914d9283106bf54ca1d42c59b276df92289099517e28f8e1',false),
  ('sessions.buffered_session_stages_for(text,text,text,text,text,text,text,text,boolean,text)','ef33776e188c39394894247ffdf23db3fc9f6ac03c63300950d10fc973ce22c9','7406fce85c19308e6ec53f7f714b9fa7a8c4f66acca876621892f443c43c4a04',false)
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

DELETE FROM sessions.__96bulls_migrations
WHERE name = 'upstream:20261205000000_buffered_gc_native_key_lookup.sql'
  AND sha256 = '2d27a48287daa8c1ac39a4a005ef58de4c1fd9a61035d57b876bfdd2d2e3426c';
COMMIT;
