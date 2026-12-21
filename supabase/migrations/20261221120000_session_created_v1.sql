-- SLOT 20261221120000. session.created.v1 producer, SQL side (docs/design/session-created-v1.md,
-- docs/session-created-v1-producer.md). Staging only. Code only: applying this to any real database needs
-- Khaliq's separate, explicit OK. Nothing here sends anything: the self-host ingest's sender does, and only
-- with SESSION_CREATED_V1_ENABLED=true and a Control URL and secret.
--
-- What it adds, and what it changes:
--   sessions.session_created_v1_state    one row: installed_at (this migration's commit, the watermark) and
--                                        history_complete_at (set once by the owner-only cutover below). Until
--                                        history is complete, no intent is ever minted.
--   sessions.session_created_v1_seen     the prior-seen fence and erasure tombstone, one row per canonical
--                                        session id ever seen, GLOBALLY (Relaygate keys access by that id
--                                        alone). Digests only, never raw ids: id_digest (the id) and key_digest
--                                        (org, workspace, harness, id). A second key for one id marks the row
--                                        ambiguous forever. Never deleted, by erasure or anything else.
--   sessions.session_created_v1_intents  the outbox: at most one immutable delivery intent per key, minted in
--                                        the SAME transaction as the final accepted commit.
--   two statement triggers on sessions.ingest_record_revisions (INSERT, UPDATE): every stored revision of any
--                                        writer (live commit, staged slice, seed, replay, reconstruction,
--                                        legacy import) records its session as seen, whatever the flag. This
--                                        is what keeps prior-seen facts during disabled periods.
--   functions:
--     ingest_commit_batch_session_created_v1(p)  (bulls96_session_ingest) the ONE minting entry: claims the
--         prior-seen fences, then runs the UNCHANGED sessions.ingest_commit_batch, then mints intents for the
--         keys it claimed fresh that pass every check, all in one statement (one transaction). Rollback leaves
--         none of it.
--     session_created_v1_claim(p) / session_created_v1_settle(p)  (bulls96_session_ingest) the sender's lease
--         and settle. The claim finalizes accepted_at from the commit witness (the intent transaction's commit
--         timestamp, track_commit_timestamp=on) and persists the exact envelope before the first send.
--     session_created_v1_cutover()  owner only, granted to no role: backfills the historical keys, then marks
--         history complete.
-- Nothing else is replaced: sessions.ingest_commit_batch and every other body is untouched, and the existing
-- entry points keep their exact behaviour (plus the seen trigger's insert).

SET LOCAL lock_timeout = '5s';

CREATE TABLE sessions.session_created_v1_state (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  history_complete_at timestamptz,
  backfilled bigint CHECK (backfilled IS NULL OR backfilled >= 0),
  CHECK ((history_complete_at IS NULL) = (backfilled IS NULL))
);
INSERT INTO sessions.session_created_v1_state(singleton) VALUES (true);

CREATE TABLE sessions.session_created_v1_seen (
  id_digest text PRIMARY KEY CHECK (id_digest ~ '^[0-9a-f]{64}$'),
  key_digest text NOT NULL CHECK (key_digest ~ '^[0-9a-f]{64}$'),
  ambiguous boolean NOT NULL DEFAULT false,
  provenance text NOT NULL CHECK (provenance IN ('backfill','recorded','live')),
  seen_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE sessions.session_created_v1_intents (
  event_id uuid PRIMARY KEY,
  key_digest text NOT NULL UNIQUE CHECK (key_digest ~ '^[0-9a-f]{64}$'),
  id_digest text NOT NULL CHECK (id_digest ~ '^[0-9a-f]{64}$'),
  -- Raw identity, needed only to build the envelope. Cleared (with the envelope) when an intent is suppressed.
  org_id text,
  workspace_id text,
  harness text,
  canonical_session_id text,
  creator_user_id text,
  attribution text NOT NULL CHECK (attribution = 'verified'),
  source text NOT NULL CHECK (source = 'live'),
  -- The minting transaction: its commit timestamp is the only accepted_at (the commit witness).
  commit_xid xid8 NOT NULL,
  accepted_at timestamptz,
  -- The exact envelope bytes, written once before the first send and never regenerated.
  body text,
  state text NOT NULL DEFAULT 'pending'
    CHECK (state IN ('pending','delivered','quarantined','tombstoned','exhausted','suppressed')),
  reason text CHECK (reason IS NULL OR reason ~ '^[a-z0-9_]{1,64}$'),
  attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  lease_token uuid,
  lease_until timestamptz,
  last_status integer CHECK (last_status IS NULL OR last_status BETWEEN 0 AND 599),
  last_code text CHECK (last_code IS NULL OR last_code ~ '^[a-z0-9_]{1,64}$'),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (body IS NULL OR accepted_at IS NOT NULL),
  CHECK (state = 'suppressed' OR (org_id IS NOT NULL AND workspace_id IS NOT NULL AND harness IS NOT NULL
    AND canonical_session_id IS NOT NULL AND creator_user_id IS NOT NULL)),
  CHECK (state <> 'suppressed' OR (body IS NULL AND org_id IS NULL AND workspace_id IS NULL AND harness IS NULL
    AND canonical_session_id IS NULL AND creator_user_id IS NULL))
);
CREATE INDEX session_created_v1_intents_due ON sessions.session_created_v1_intents (next_attempt_at, event_id)
  WHERE state = 'pending';
CREATE INDEX session_created_v1_intents_id ON sessions.session_created_v1_intents (id_digest)
  WHERE state = 'pending';

ALTER TABLE sessions.session_created_v1_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_seen ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_intents ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_created_v1_state, sessions.session_created_v1_seen, sessions.session_created_v1_intents
  FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;

-- Identity never changes once minted: event_id, keys, provenance, the witness transaction. accepted_at and the
-- envelope are written once (NULL -> value) and never rewritten; only a suppression clears them.
CREATE FUNCTION sessions.session_created_v1_intent_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $guard$
BEGIN
 IF NEW.event_id IS DISTINCT FROM OLD.event_id OR NEW.key_digest IS DISTINCT FROM OLD.key_digest
   OR NEW.id_digest IS DISTINCT FROM OLD.id_digest OR NEW.attribution IS DISTINCT FROM OLD.attribution
   OR NEW.source IS DISTINCT FROM OLD.source OR NEW.commit_xid IS DISTINCT FROM OLD.commit_xid
   OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: intent identity is immutable';
 END IF;
 IF NEW.state = 'suppressed' THEN RETURN NEW; END IF;
 IF OLD.state = 'suppressed' THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: a suppressed intent stays suppressed';
 END IF;
 IF (OLD.accepted_at IS NOT NULL AND NEW.accepted_at IS DISTINCT FROM OLD.accepted_at)
   OR (OLD.body IS NOT NULL AND NEW.body IS DISTINCT FROM OLD.body)
   OR NEW.org_id IS DISTINCT FROM OLD.org_id OR NEW.workspace_id IS DISTINCT FROM OLD.workspace_id
   OR NEW.harness IS DISTINCT FROM OLD.harness OR NEW.canonical_session_id IS DISTINCT FROM OLD.canonical_session_id
   OR NEW.creator_user_id IS DISTINCT FROM OLD.creator_user_id THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: the envelope is never regenerated';
 END IF;
 IF OLD.state <> 'pending' AND NEW.state IS DISTINCT FROM OLD.state THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: a settled intent stays settled';
 END IF;
 RETURN NEW;
END $guard$;
CREATE TRIGGER session_created_v1_intent_guard BEFORE UPDATE ON sessions.session_created_v1_intents
  FOR EACH ROW EXECUTE FUNCTION sessions.session_created_v1_intent_guard();

-- Non-reversible digests (sha256, domain-separated). Session ids are the Desktop's own random ids.
CREATE FUNCTION sessions.session_created_v1_id_digest(p_session text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $id$
 SELECT encode(sha256(convert_to('session.created.v1:id' || chr(10) || p_session, 'UTF8')), 'hex')
$id$;
CREATE FUNCTION sessions.session_created_v1_key_digest(p_org text, p_ws text, p_harness text, p_session text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $key$
 SELECT encode(sha256(convert_to(jsonb_build_array('session.created.v1:key', p_org, p_ws, p_harness, p_session)::text, 'UTF8')), 'hex')
$key$;

-- Records `p_keys` ([[org, ws, harness, session], ...]) as seen. Returns the key digests this call inserted
-- (the fences it claimed fresh). A key whose id is already seen under ANOTHER key marks that id ambiguous and
-- suppresses any pending intent for it: a conflicting binding across harnesses or tenants stays private.
-- Rows are inserted in id_digest order, so two callers never lock two fences in opposite orders.
CREATE FUNCTION sessions.session_created_v1_observe(p_keys jsonb, p_provenance text) RETURNS text[]
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $observe$
DECLARE v_fresh text[]; v_ambiguous text[];
BEGIN
 IF p_provenance NOT IN ('backfill','recorded','live') THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: provenance is malformed';
 END IF;
 IF p_keys IS NULL OR jsonb_typeof(p_keys) <> 'array' OR jsonb_array_length(p_keys) = 0 THEN RETURN ARRAY[]::text[]; END IF;
 WITH k AS (
  SELECT DISTINCT sessions.session_created_v1_id_digest(x->>3) AS id_digest,
         sessions.session_created_v1_key_digest(x->>0, x->>1, x->>2, x->>3) AS key_digest
    FROM jsonb_array_elements(p_keys) AS x
   WHERE jsonb_typeof(x) = 'array' AND jsonb_array_length(x) = 4
     AND x->>0 IS NOT NULL AND x->>1 IS NOT NULL AND x->>2 IS NOT NULL AND coalesce(x->>3, '') <> ''
 ), ins AS (
  INSERT INTO sessions.session_created_v1_seen AS s (id_digest, key_digest, provenance)
  SELECT k.id_digest, k.key_digest, p_provenance FROM k ORDER BY k.id_digest, k.key_digest
  ON CONFLICT (id_digest) DO NOTHING
  RETURNING s.key_digest
 ) SELECT coalesce(array_agg(key_digest), ARRAY[]::text[]) INTO v_fresh FROM ins;
 -- A second key for a seen id (including two keys for one new id in one call): ambiguous, for ever.
 WITH k AS (
  SELECT DISTINCT sessions.session_created_v1_id_digest(x->>3) AS id_digest,
         sessions.session_created_v1_key_digest(x->>0, x->>1, x->>2, x->>3) AS key_digest
    FROM jsonb_array_elements(p_keys) AS x
   WHERE jsonb_typeof(x) = 'array' AND jsonb_array_length(x) = 4
     AND x->>0 IS NOT NULL AND x->>1 IS NOT NULL AND x->>2 IS NOT NULL AND coalesce(x->>3, '') <> ''
 ), hit AS (
  UPDATE sessions.session_created_v1_seen AS s SET ambiguous = true
    FROM k WHERE s.id_digest = k.id_digest AND s.key_digest <> k.key_digest AND NOT s.ambiguous
  RETURNING s.id_digest
 ) SELECT coalesce(array_agg(DISTINCT id_digest), ARRAY[]::text[]) INTO v_ambiguous FROM hit;
 IF cardinality(v_ambiguous) > 0 THEN
  PERFORM sessions.session_created_v1_suppress(i.event_id, 'ambiguous_id')
     FROM sessions.session_created_v1_intents AS i
    WHERE i.id_digest = ANY(v_ambiguous) AND i.state = 'pending';
 END IF;
 RETURN v_fresh;
END $observe$;

-- Suppress one pending intent and clear everything that names the session: only the digests remain.
CREATE FUNCTION sessions.session_created_v1_suppress(p_event uuid, p_reason text) RETURNS void
LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp AS $suppress$
 UPDATE sessions.session_created_v1_intents
    SET state = 'suppressed', reason = p_reason, body = NULL, accepted_at = NULL, org_id = NULL, workspace_id = NULL,
        harness = NULL, canonical_session_id = NULL, creator_user_id = NULL, lease_token = NULL, lease_until = NULL,
        updated_at = clock_timestamp()
  WHERE event_id = p_event AND state = 'pending'
$suppress$;

-- Erased since minting? Per-session erase fences (operator and owner erase), the creator's own deselection of
-- the session from any origin, and an erase of the creator. Checked again before every send.
CREATE FUNCTION sessions.session_created_v1_erased(p_org text, p_ws text, p_harness text, p_session text, p_user text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $erased$
 SELECT EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
          WHERE f.org_id = p_org AND f.workspace_id = p_ws AND f.source = p_harness AND f.session_id = p_session)
     OR EXISTS(SELECT 1 FROM sessions.upload_deletions AS d
          WHERE d.org_id = p_org AND d.workspace_id = p_ws AND d.user_id = p_user
            AND d.source = p_harness AND d.session_id = p_session)
     OR EXISTS(SELECT 1 FROM sessions.operator_user_erasures AS u
          WHERE u.org_id = p_org AND u.workspace_id = p_ws AND u.user_id = p_user)
$erased$;

-- The seen trigger: every stored revision, from any writer, records its session (provenance `recorded`). A key
-- this transaction already claimed (the minting entry claims first) is a no-op here.
CREATE FUNCTION sessions.session_created_v1_record_seen() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $record$
DECLARE v_keys jsonb;
BEGIN
 SELECT jsonb_agg(jsonb_build_array(n.org_id, n.workspace_id, n.source, n.session_id))
   INTO v_keys
   FROM (SELECT DISTINCT r.org_id, r.workspace_id, r.source, r.session_id FROM new_rows AS r
          WHERE r.session_id IS NOT NULL AND r.session_id <> '') AS n;
 PERFORM sessions.session_created_v1_observe(v_keys, 'recorded');
 RETURN NULL;
END $record$;
CREATE TRIGGER session_created_v1_seen_insert AFTER INSERT ON sessions.ingest_record_revisions
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_record_seen();
CREATE TRIGGER session_created_v1_seen_update AFTER UPDATE ON sessions.ingest_record_revisions
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_record_seen();

-- The minting entry. `p` is exactly ingest_commit_batch's input plus `sessionCreated` {source}. The fences are
-- claimed BEFORE the commit (so the seen trigger inside it cannot claim them first), the commit runs unchanged,
-- and an intent is minted only for a key this call claimed fresh that is, after the commit:
--   live (source=live; replay, reconstruction, legacy_replay and unknown never mint), with history complete,
--   not ambiguous, stored by this tenant and origin, not deselected, re-armed or erased, with this user its sole
--   creator (no other user owns a claim of the session or has uploaded from this origin) and no alias binding.
-- Anything else still keeps the fence, so the session stays private for ever.
CREATE FUNCTION sessions.ingest_commit_batch_session_created_v1(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $mint$
DECLARE
 v_q jsonb; v_inner jsonb; v_result jsonb; v_keys jsonb; v_fresh text[]; v_complete boolean;
 v_org text; v_ws text; v_user text; v_origin text; v_machine text; v_minted integer := 0; v_reason text; c record;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: input is malformed';
 END IF;
 v_q := p->'sessionCreated';
 IF jsonb_typeof(v_q) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(v_q) AS k) IS DISTINCT FROM ARRAY['source']
   OR jsonb_typeof(v_q->'source') IS DISTINCT FROM 'string'
   OR (v_q->>'source') NOT IN ('live','replay','reconstruction','legacy_replay','unknown') THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: sessionCreated is malformed';
 END IF;
 v_inner := p - 'sessionCreated';
 v_org := v_inner#>>'{tenant,orgId}'; v_ws := v_inner#>>'{tenant,workspaceId}'; v_user := v_inner#>>'{tenant,userId}';
 v_origin := v_inner->>'originId'; v_machine := v_inner->>'machineId';
 SELECT jsonb_agg(jsonb_build_array(v_org, v_ws, x.source, x.session_id) ORDER BY x.source, x.session_id) INTO v_keys
   FROM (SELECT s->>0 AS source, s->>1 AS session_id FROM jsonb_array_elements(
           CASE WHEN jsonb_typeof(v_inner->'sessions') = 'array' THEN v_inner->'sessions' ELSE '[]'::jsonb END) AS s
          WHERE jsonb_typeof(s) = 'array'
         UNION
         SELECT r->>'source', r->>'sessionId' FROM jsonb_array_elements(
           CASE WHEN jsonb_typeof(v_inner->'records') = 'array' THEN v_inner->'records' ELSE '[]'::jsonb END) AS r
          WHERE jsonb_typeof(r) = 'object') AS x
  WHERE x.source IS NOT NULL AND coalesce(x.session_id, '') <> '';
 -- The fences first (the commit's own fence locks come after, in every minting call alike).
 v_fresh := CASE WHEN v_org IS NULL OR v_ws IS NULL THEN ARRAY[]::text[]
                 ELSE sessions.session_created_v1_observe(v_keys, 'live') END;
 v_result := sessions.ingest_commit_batch(v_inner);
 SELECT history_complete_at IS NOT NULL INTO v_complete FROM sessions.session_created_v1_state WHERE singleton;
 v_reason := CASE WHEN (v_result->>'invalidated')::boolean THEN 'invalidated'
                  WHEN v_q->>'source' <> 'live' THEN 'not_live'
                  WHEN NOT coalesce(v_complete, false) THEN 'history_incomplete'
                  WHEN v_keys IS NULL THEN 'no_sessions'
                  WHEN cardinality(v_fresh) = 0 THEN 'prior_seen' END;
 IF v_reason IS NULL THEN
  FOR c IN
   SELECT k->>2 AS harness, k->>3 AS session_id,
          sessions.session_created_v1_key_digest(v_org, v_ws, k->>2, k->>3) AS key_digest,
          sessions.session_created_v1_id_digest(k->>3) AS id_digest
     FROM jsonb_array_elements(v_keys) AS k
    WHERE sessions.session_created_v1_key_digest(v_org, v_ws, k->>2, k->>3) = ANY(v_fresh)
    ORDER BY 4
  LOOP
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.session_created_v1_seen AS s WHERE s.id_digest = c.id_digest AND s.ambiguous);
   CONTINUE WHEN NOT EXISTS(SELECT 1 FROM sessions.ingest_record_revisions AS r
     WHERE r.org_id = v_org AND r.workspace_id = v_ws AND r.user_id = v_user AND r.origin_id = v_origin
       AND r.source = c.harness AND r.session_id = c.session_id);
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.upload_erasure_rearm AS q
     WHERE q.org_id = v_org AND q.workspace_id = v_ws AND q.user_id = v_user AND q.origin_id = v_origin
       AND q.machine_id = v_machine AND q.source = c.harness AND q.session_id = c.session_id);
   CONTINUE WHEN sessions.session_created_v1_erased(v_org, v_ws, c.harness, c.session_id, v_user);
   -- Sole creator: no other user owns a claim of this session, and nobody else has uploaded from this origin.
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.ingest_session_ownership AS o
     WHERE o.org_id = v_org AND o.workspace_id = v_ws AND o.source = c.harness AND o.session_id = c.session_id
       AND o.user_id <> v_user);
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.ingest_batches AS b
     WHERE b.org_id = v_org AND b.workspace_id = v_ws AND b.origin_id = v_origin AND b.user_id <> v_user);
   -- No alias binding: the id is neither another row's canonical id nor bound to another canonical id.
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.session_index AS x
     WHERE x.org_id = v_org AND x.workspace_id = v_ws AND x.harness = c.harness
       AND ((x.canonical_session_id = c.session_id AND x.session_id <> c.session_id)
         OR (x.session_id = c.session_id AND x.canonical_session_id IS NOT NULL AND x.canonical_session_id <> c.session_id)));
   INSERT INTO sessions.session_created_v1_intents
     (event_id, key_digest, id_digest, org_id, workspace_id, harness, canonical_session_id, creator_user_id,
      attribution, source, commit_xid)
   VALUES (gen_random_uuid(), c.key_digest, c.id_digest, v_org, v_ws, c.harness, c.session_id, v_user,
      'verified', 'live', pg_current_xact_id())
   ON CONFLICT (key_digest) DO NOTHING;
   IF FOUND THEN v_minted := v_minted + 1; END IF;
  END LOOP;
 END IF;
 RETURN v_result || jsonb_build_object('sessionCreated', jsonb_build_object('minted', v_minted,
   'reason', CASE WHEN v_reason IS NOT NULL THEN v_reason WHEN v_minted = 0 THEN 'ineligible' END));
END $mint$;

-- The commit witness: the minting transaction's commit timestamp, or NULL when it is not (yet) provable
-- (track_commit_timestamp off, the transaction not committed, or its commit timestamp no longer retained).
CREATE FUNCTION sessions.session_created_v1_witness(p_xid xid8) RETURNS timestamptz
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $witness$
BEGIN
 IF current_setting('track_commit_timestamp') IS DISTINCT FROM 'on' THEN RETURN NULL; END IF;
 IF pg_xact_status(p_xid) IS DISTINCT FROM 'committed' THEN RETURN NULL; END IF;
 RETURN pg_xact_commit_timestamp((p_xid::text::numeric % 4294967296)::text::xid);
EXCEPTION WHEN OTHERS THEN
 RETURN NULL;
END $witness$;

-- The sender's lease. p = {limit 1..50, leaseSeconds 5..600, maxAgeSeconds 60..2592000}. For each due pending
-- intent: suppress it if erased since minting; retire it (exhausted, reason expired) past maxAgeSeconds so an
-- outstanding intent from before a disable is reconciled, never published on restart; otherwise finalize its
-- accepted_at from the witness and persist its exact envelope (once), then lease it. An intent whose witness is
-- missing is not sent (retried later, then expired). Answers {witness, intents:[{eventId, body, attempt, leaseToken}]}.
CREATE FUNCTION sessions.session_created_v1_claim(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $claim$
DECLARE
 v_limit integer; v_lease integer; v_age integer; r sessions.session_created_v1_intents%ROWTYPE;
 v_ts timestamptz; v_body text; v_token uuid; v_out jsonb := '[]'::jsonb; v_attempt integer;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(p) AS k) IS DISTINCT FROM ARRAY['leaseSeconds','limit','maxAgeSeconds']
   OR jsonb_typeof(p->'limit') IS DISTINCT FROM 'number' OR jsonb_typeof(p->'leaseSeconds') IS DISTINCT FROM 'number'
   OR jsonb_typeof(p->'maxAgeSeconds') IS DISTINCT FROM 'number' THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: claim input is malformed';
 END IF;
 v_limit := (p->>'limit')::integer; v_lease := (p->>'leaseSeconds')::integer; v_age := (p->>'maxAgeSeconds')::integer;
 IF v_limit NOT BETWEEN 1 AND 50 OR v_lease NOT BETWEEN 5 AND 600 OR v_age NOT BETWEEN 60 AND 2592000 THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: claim input is out of range';
 END IF;
 IF current_setting('track_commit_timestamp') IS DISTINCT FROM 'on' THEN
  RETURN jsonb_build_object('witness', 'unavailable', 'intents', '[]'::jsonb);
 END IF;
 FOR r IN
  SELECT * FROM sessions.session_created_v1_intents AS i
   WHERE i.state = 'pending' AND i.next_attempt_at <= clock_timestamp()
     AND (i.lease_until IS NULL OR i.lease_until <= clock_timestamp())
   ORDER BY i.next_attempt_at, i.event_id
   LIMIT v_limit
   FOR UPDATE SKIP LOCKED
 LOOP
  IF sessions.session_created_v1_erased(r.org_id, r.workspace_id, r.harness, r.canonical_session_id, r.creator_user_id) THEN
   PERFORM sessions.session_created_v1_suppress(r.event_id, 'erased');
   CONTINUE;
  END IF;
  IF r.created_at < clock_timestamp() - make_interval(secs => v_age) THEN
   UPDATE sessions.session_created_v1_intents SET state = 'exhausted', reason = 'expired', lease_token = NULL,
     lease_until = NULL, updated_at = clock_timestamp() WHERE event_id = r.event_id;
   CONTINUE;
  END IF;
  IF r.body IS NULL THEN
   v_ts := sessions.session_created_v1_witness(r.commit_xid);
   IF v_ts IS NULL THEN
    UPDATE sessions.session_created_v1_intents SET next_attempt_at = clock_timestamp() + interval '30 seconds',
      last_code = 'witness_missing', updated_at = clock_timestamp() WHERE event_id = r.event_id;
    CONTINUE;
   END IF;
   v_body := jsonb_build_object(
     'type', 'session.created.v1',
     'event_id', r.event_id::text,
     'org_id', r.org_id,
     'workspace_id', r.workspace_id,
     'harness', r.harness,
     'canonical_session_id', r.canonical_session_id,
     'creator_user_id', r.creator_user_id,
     'attribution', r.attribution,
     'source', r.source,
     'accepted_at', to_char(v_ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'))::text;
   UPDATE sessions.session_created_v1_intents SET accepted_at = v_ts, body = v_body, updated_at = clock_timestamp()
    WHERE event_id = r.event_id;
   r.body := v_body;
  END IF;
  v_token := gen_random_uuid();
  UPDATE sessions.session_created_v1_intents SET lease_token = v_token,
    lease_until = clock_timestamp() + make_interval(secs => v_lease), attempts = attempts + 1, updated_at = clock_timestamp()
   WHERE event_id = r.event_id RETURNING attempts INTO v_attempt;
  v_out := v_out || jsonb_build_array(jsonb_build_object('eventId', r.event_id::text, 'body', r.body,
    'attempt', v_attempt, 'leaseToken', v_token::text));
 END LOOP;
 RETURN jsonb_build_object('witness', 'on', 'intents', v_out);
END $claim$;

-- The sender's settle, under the lease it holds. p = {eventId, leaseToken, outcome, status, code, retryAfterSeconds}.
--   delivered    a 2xx (Control durably decided, or recognized an identical duplicate)
--   retry        timeout, 429, 5xx: due again after retryAfterSeconds (1..86400), the same bytes
--   quarantined  409 key_claimed / event_mismatch, 400 / 422: retained for reconciliation, never retried
--   tombstoned   409 tombstoned: Control keeps the audience private
--   exhausted    the attempt bound: retained for reconciliation
-- A lost lease (another sender re-leased it after expiry) settles nothing. Answers {settled}.
CREATE FUNCTION sessions.session_created_v1_settle(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $settle$
DECLARE v_outcome text; v_retry integer; v_status integer; v_code text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(p) AS k)
      IS DISTINCT FROM ARRAY['code','eventId','leaseToken','outcome','retryAfterSeconds','status']
   OR jsonb_typeof(p->'eventId') IS DISTINCT FROM 'string' OR jsonb_typeof(p->'leaseToken') IS DISTINCT FROM 'string'
   OR (p->>'outcome') NOT IN ('delivered','retry','quarantined','tombstoned','exhausted')
   OR jsonb_typeof(p->'status') NOT IN ('number','null') OR jsonb_typeof(p->'code') NOT IN ('string','null')
   OR jsonb_typeof(p->'retryAfterSeconds') NOT IN ('number','null') THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: settle input is malformed';
 END IF;
 v_outcome := p->>'outcome'; v_status := (p->>'status')::integer; v_code := p->>'code';
 v_retry := (p->>'retryAfterSeconds')::integer;
 IF (v_outcome = 'retry') <> (v_retry IS NOT NULL) OR (v_retry IS NOT NULL AND v_retry NOT BETWEEN 1 AND 86400)
   OR (v_status IS NOT NULL AND v_status NOT BETWEEN 0 AND 599) OR (v_code IS NOT NULL AND v_code !~ '^[a-z0-9_]{1,64}$') THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: settle input is out of range';
 END IF;
 UPDATE sessions.session_created_v1_intents AS i
    SET state = CASE WHEN v_outcome = 'retry' THEN 'pending' ELSE v_outcome END,
        reason = CASE WHEN v_outcome IN ('quarantined','tombstoned','exhausted') THEN coalesce(v_code, v_outcome) ELSE i.reason END,
        next_attempt_at = CASE WHEN v_outcome = 'retry' THEN clock_timestamp() + make_interval(secs => v_retry) ELSE i.next_attempt_at END,
        lease_token = NULL, lease_until = NULL, last_status = v_status, last_code = v_code, updated_at = clock_timestamp()
  WHERE i.event_id = (p->>'eventId')::uuid AND i.lease_token = (p->>'leaseToken')::uuid AND i.state = 'pending';
 RETURN jsonb_build_object('settled', FOUND);
END $settle$;

-- Owner only (granted to no role). Backfills every historical key into the seen fence (stored revisions,
-- claimed ownership, deselections, erase fences and the read-side pointer index with its aliases), then marks
-- history complete. The watermark is this migration's own commit: CREATE TRIGGER above took SHARE ROW EXCLUSIVE
-- on sessions.ingest_record_revisions, so every writer in flight finished before it, and every revision stored
-- after it fired the seen trigger. Anything older is visible to this backfill. Idempotent; never un-completes.
CREATE FUNCTION sessions.session_created_v1_cutover() RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $cutover$
DECLARE v_before bigint; v_after bigint; v_triggers integer; v_done timestamptz;
BEGIN
 SELECT history_complete_at INTO v_done FROM sessions.session_created_v1_state WHERE singleton FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: state row missing'; END IF;
 IF v_done IS NOT NULL THEN
  RETURN jsonb_build_object('historyCompleteAt', v_done, 'alreadyComplete', true);
 END IF;
 SELECT count(*) INTO v_triggers FROM pg_trigger AS g
  WHERE NOT g.tgisinternal AND g.tgenabled IN ('O','A')
    AND g.tgrelid = 'sessions.ingest_record_revisions'::regclass
    AND g.tgfoid = 'sessions.session_created_v1_record_seen()'::regprocedure
    AND g.tgname IN ('session_created_v1_seen_insert','session_created_v1_seen_update');
 IF v_triggers <> 2 THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: the seen triggers are not installed and enabled';
 END IF;
 SELECT count(*) INTO v_before FROM sessions.session_created_v1_seen;
 PERFORM sessions.session_created_v1_observe(
   (SELECT jsonb_agg(jsonb_build_array(org_id, workspace_id, source, session_id))
      FROM (SELECT DISTINCT org_id, workspace_id, source, session_id FROM sessions.ingest_record_revisions WHERE session_id IS NOT NULL
            UNION SELECT org_id, workspace_id, source, session_id FROM sessions.ingest_session_ownership
            UNION SELECT org_id, workspace_id, source, session_id FROM sessions.upload_deletions
            UNION SELECT org_id, workspace_id, source, session_id FROM sessions.session_erasure_fences
            UNION SELECT org_id, workspace_id, harness, session_id FROM sessions.session_index
            UNION SELECT org_id, workspace_id, harness, canonical_session_id FROM sessions.session_index
             WHERE canonical_session_id IS NOT NULL) AS h
     WHERE session_id <> ''), 'backfill');
 SELECT count(*) INTO v_after FROM sessions.session_created_v1_seen;
 UPDATE sessions.session_created_v1_state SET history_complete_at = clock_timestamp(), backfilled = v_after - v_before
  WHERE singleton RETURNING history_complete_at INTO v_done;
 RETURN jsonb_build_object('historyCompleteAt', v_done, 'backfilled', v_after - v_before, 'alreadyComplete', false);
END $cutover$;

REVOKE ALL ON FUNCTION sessions.session_created_v1_intent_guard(),
  sessions.session_created_v1_id_digest(text),
  sessions.session_created_v1_key_digest(text,text,text,text),
  sessions.session_created_v1_observe(jsonb,text),
  sessions.session_created_v1_suppress(uuid,text),
  sessions.session_created_v1_erased(text,text,text,text,text),
  sessions.session_created_v1_record_seen(),
  sessions.ingest_commit_batch_session_created_v1(jsonb),
  sessions.session_created_v1_witness(xid8),
  sessions.session_created_v1_claim(jsonb),
  sessions.session_created_v1_settle(jsonb),
  sessions.session_created_v1_cutover()
 FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_commit_batch_session_created_v1(jsonb),
  sessions.session_created_v1_claim(jsonb),
  sessions.session_created_v1_settle(jsonb)
 TO bulls96_session_ingest;
