-- SLOT 20261221120000. session.created.v1 producer, SQL side (docs/design/session-created-v1.md,
-- docs/session-created-v1-producer.md). Staging only. Code only: applying this to any real database needs
-- Khaliq's separate, explicit OK. Nothing here sends anything: the self-host ingest's sender does, and only
-- with SESSION_CREATED_V1_ENABLED=true and a Control URL and secret.
--
-- What it adds, and what it changes:
--   sessions.session_created_v1_state    one row: installed_at, history_complete_at (set once by the owner-only
--                                        cutover below; until then no intent is ever minted) and the sender's
--                                        heartbeat (a gap in it means a disabled era: see the claim).
--   sessions.session_created_v1_seen     the prior-seen fence and erasure tombstone, one row per canonical
--                                        session id ever seen, GLOBALLY (Relaygate keys access by that id
--                                        alone). Digests only, never raw ids: id_digest (the id), key_digest
--                                        (org, workspace, harness, id) and creator_digest (the first user). A
--                                        second key or a second user for one id marks the row ambiguous for
--                                        ever. Never deleted, by erasure or anything else.
--   sessions.session_created_v1_intents  the outbox: at most one immutable delivery intent per key, minted in
--                                        the SAME transaction as the final accepted commit.
--   statement triggers on sessions.ingest_record_revisions (INSERT, UPDATE, DELETE): every stored or deleted
--                                        revision of any writer (live commit, staged slice, seed, replay,
--                                        reconstruction, legacy import, reset, erase) records its session as
--                                        seen, whatever the flag. This keeps prior-seen facts during disabled
--                                        periods, and across the gap between this migration and the cutover.
--   a statement trigger on sessions.ingest_session_ownership (INSERT): another user's claim of a seen id marks
--                                        it ambiguous (and suppresses a pending intent); it never claims a fence.
--   index session_created_v1_ownership_session on sessions.ingest_session_ownership (org, workspace, source,
--                                        session): the minting entry's other-claimant check. IF NOT EXISTS, so an
--                                        index built CONCURRENTLY ahead of a production apply is adopted.
--   functions:
--     ingest_commit_batch_session_created_v1(p)  (bulls96_session_ingest) the ONE minting entry: takes the
--         user's fence lock (the same lock ingest_commit_batch takes first, so every writer locks fence, then
--         seen), claims the prior-seen fences, runs the UNCHANGED sessions.ingest_commit_batch, then mints
--         intents for the keys it claimed fresh that pass every check, all in one statement (one transaction).
--         Rollback leaves none of it.
--     session_created_v1_claim(p) / session_created_v1_settle(p)  (bulls96_session_ingest) the sender's lease
--         and settle. The claim finalizes accepted_at from the commit witness (the intent transaction's commit
--         timestamp, track_commit_timestamp=on) and persists the exact envelope; the claim's own transaction
--         commits before the sender's first POST.
--     session_created_v1_cutover()  owner only, granted to no role: backfills the historical keys, then marks
--         history complete.
-- Nothing else is replaced: sessions.ingest_commit_batch and every other body is untouched, and the existing
-- entry points keep their exact behaviour (plus the triggers' fence bookkeeping).

SET LOCAL lock_timeout = '5s';

CREATE TABLE sessions.session_created_v1_state (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  history_complete_at timestamptz,
  backfilled bigint CHECK (backfilled IS NULL OR backfilled >= 0),
  sender_heartbeat_at timestamptz,
  -- The claim's erase sweep resumes after this event_id (NULL: from the start). A round robin, so every intent that
  -- still holds raw ids is rechecked within a bounded number of claims, witness or not.
  erase_cursor uuid,
  CHECK ((history_complete_at IS NULL) = (backfilled IS NULL))
);
INSERT INTO sessions.session_created_v1_state(singleton) VALUES (true);

CREATE TABLE sessions.session_created_v1_seen (
  id_digest text PRIMARY KEY CHECK (id_digest ~ '^[0-9a-f]{64}$'),
  key_digest text NOT NULL CHECK (key_digest ~ '^[0-9a-f]{64}$'),
  creator_digest text CHECK (creator_digest IS NULL OR creator_digest ~ '^[0-9a-f]{64}$'),
  ambiguous boolean NOT NULL DEFAULT false,
  -- How the fence was first claimed: backfill (the cutover), recorded (a revision written by any other writer), or
  -- the minting commit's own wire source. Only a commit whose source is live is labelled live.
  provenance text NOT NULL CHECK (provenance IN ('backfill','recorded','live','replay','reconstruction','legacy_replay','unknown')),
  seen_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE sessions.session_created_v1_intents (
  event_id uuid PRIMARY KEY,
  key_digest text NOT NULL UNIQUE CHECK (key_digest ~ '^[0-9a-f]{64}$'),
  id_digest text NOT NULL CHECK (id_digest ~ '^[0-9a-f]{64}$'),
  -- The minting origin (org, workspace, origin), digested: another user uploading from it suppresses the intent.
  origin_digest text NOT NULL CHECK (origin_digest ~ '^[0-9a-f]{64}$'),
  -- Raw identity, needed only to build and send the envelope. Cleared (with the envelope) when an intent is
  -- suppressed, delivered or tombstoned, and when a retained one is erased.
  org_id text,
  workspace_id text,
  harness text,
  canonical_session_id text,
  creator_user_id text,
  origin_id text,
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
  CHECK (state <> 'pending' OR (coalesce(org_id, '') <> '' AND coalesce(workspace_id, '') <> '' AND coalesce(harness, '') <> ''
    AND coalesce(canonical_session_id, '') <> '' AND coalesce(creator_user_id, '') <> '' AND origin_id IS NOT NULL)),
  CHECK (state <> 'suppressed' OR (body IS NULL AND org_id IS NULL AND workspace_id IS NULL AND harness IS NULL
    AND canonical_session_id IS NULL AND creator_user_id IS NULL AND origin_id IS NULL))
);
CREATE INDEX session_created_v1_intents_due ON sessions.session_created_v1_intents (next_attempt_at, event_id)
  WHERE state = 'pending';
CREATE INDEX session_created_v1_intents_id ON sessions.session_created_v1_intents (id_digest)
  WHERE state = 'pending';
CREATE INDEX session_created_v1_intents_origin ON sessions.session_created_v1_intents (origin_digest)
  WHERE state = 'pending';
-- Every intent that still holds raw ids: the claim's erase sweep walks it in event_id order.
CREATE INDEX session_created_v1_intents_identified ON sessions.session_created_v1_intents (event_id)
  WHERE state IN ('pending','quarantined','exhausted') AND org_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS session_created_v1_ownership_session
  ON sessions.ingest_session_ownership (org_id, workspace_id, source, session_id);

ALTER TABLE sessions.session_created_v1_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_seen ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_intents ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_created_v1_state, sessions.session_created_v1_seen, sessions.session_created_v1_intents
  FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;

-- Identity never changes once minted: event_id, keys, provenance, the witness transaction. accepted_at and the
-- envelope are written once, while pending (NULL -> value), and never rewritten. The only other change to them
-- or to the raw ids is clearing: a suppression (from pending only), or a scrub of a settled intent.
CREATE FUNCTION sessions.session_created_v1_intent_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $guard$
BEGIN
 IF NEW.event_id IS DISTINCT FROM OLD.event_id OR NEW.key_digest IS DISTINCT FROM OLD.key_digest
   OR NEW.id_digest IS DISTINCT FROM OLD.id_digest OR NEW.origin_digest IS DISTINCT FROM OLD.origin_digest
   OR NEW.attribution IS DISTINCT FROM OLD.attribution
   OR NEW.source IS DISTINCT FROM OLD.source OR NEW.commit_xid IS DISTINCT FROM OLD.commit_xid
   OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: intent identity is immutable';
 END IF;
 IF OLD.state = 'suppressed' THEN
  IF NEW.state <> 'suppressed' THEN
   RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: a suppressed intent stays suppressed';
  END IF;
  RETURN NEW;
 END IF;
 IF NEW.state = 'suppressed' THEN
  IF OLD.state <> 'pending' THEN
   RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: only a pending intent is suppressed';
  END IF;
  RETURN NEW;
 END IF;
 IF OLD.state <> 'pending' AND NEW.state IS DISTINCT FROM OLD.state THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: a settled intent stays settled';
 END IF;
 -- Written once while pending; cleared only off pending.
 IF NOT (NEW.accepted_at IS NOT DISTINCT FROM OLD.accepted_at
         OR (OLD.accepted_at IS NULL AND OLD.state = 'pending' AND NEW.state = 'pending'))
   OR NOT (NEW.body IS NOT DISTINCT FROM OLD.body
         OR (OLD.body IS NULL AND OLD.state = 'pending' AND NEW.state = 'pending')
         OR (NEW.body IS NULL AND NEW.state <> 'pending'))
   OR NOT (NEW.org_id IS NOT DISTINCT FROM OLD.org_id OR (NEW.org_id IS NULL AND NEW.state <> 'pending'))
   OR NOT (NEW.workspace_id IS NOT DISTINCT FROM OLD.workspace_id OR (NEW.workspace_id IS NULL AND NEW.state <> 'pending'))
   OR NOT (NEW.harness IS NOT DISTINCT FROM OLD.harness OR (NEW.harness IS NULL AND NEW.state <> 'pending'))
   OR NOT (NEW.canonical_session_id IS NOT DISTINCT FROM OLD.canonical_session_id
         OR (NEW.canonical_session_id IS NULL AND NEW.state <> 'pending'))
   OR NOT (NEW.creator_user_id IS NOT DISTINCT FROM OLD.creator_user_id
         OR (NEW.creator_user_id IS NULL AND NEW.state <> 'pending'))
   OR NOT (NEW.origin_id IS NOT DISTINCT FROM OLD.origin_id OR (NEW.origin_id IS NULL AND NEW.state <> 'pending')) THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: the envelope is never regenerated';
 END IF;
 RETURN NEW;
END $guard$;
CREATE TRIGGER session_created_v1_intent_guard BEFORE UPDATE ON sessions.session_created_v1_intents
  FOR EACH ROW EXECUTE FUNCTION sessions.session_created_v1_intent_guard();

-- Non-reversible digests (sha256, domain-separated; unkeyed: see the producer doc's privacy note). Session ids
-- are the Desktop's own random ids.
CREATE FUNCTION sessions.session_created_v1_id_digest(p_session text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $id$
 SELECT encode(sha256(convert_to('session.created.v1:id' || chr(10) || p_session, 'UTF8')), 'hex')
$id$;
CREATE FUNCTION sessions.session_created_v1_key_digest(p_org text, p_ws text, p_harness text, p_session text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $key$
 SELECT encode(sha256(convert_to(jsonb_build_array('session.created.v1:key', p_org, p_ws, p_harness, p_session)::text, 'UTF8')), 'hex')
$key$;
CREATE FUNCTION sessions.session_created_v1_user_digest(p_org text, p_ws text, p_user text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $user$
 SELECT encode(sha256(convert_to(jsonb_build_array('session.created.v1:user', p_org, p_ws, p_user)::text, 'UTF8')), 'hex')
$user$;

-- `p_keys` ([[org, ws, harness, session, user|null], ...]) digested once: [{i, k, c}] sorted by i, k, c; NULL when
-- nothing is well formed.
CREATE FUNCTION sessions.session_created_v1_digests(p_keys jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $digests$
 SELECT jsonb_agg(jsonb_build_object('i', d.i, 'k', d.k, 'c', d.c) ORDER BY d.i, d.k, d.c)
   FROM (SELECT DISTINCT sessions.session_created_v1_id_digest(x->>3) AS i,
                sessions.session_created_v1_key_digest(x->>0, x->>1, x->>2, x->>3) AS k,
                sessions.session_created_v1_user_digest(x->>0, x->>1, x->>4) AS c
           FROM jsonb_array_elements(CASE WHEN jsonb_typeof(p_keys) = 'array' THEN p_keys ELSE '[]'::jsonb END) AS x
          WHERE jsonb_typeof(x) = 'array' AND jsonb_array_length(x) = 5
            AND x->>0 IS NOT NULL AND x->>1 IS NOT NULL AND x->>2 IS NOT NULL AND coalesce(x->>3, '') <> '') AS d
$digests$;

-- Marks every seen id in `p_d` (session_created_v1_digests) that arrives under another key, or from another
-- user, ambiguous for ever, and suppresses any pending intent for it: a conflicting binding across harnesses or
-- tenants, or a second creator, stays private. Only rows that change are locked, in id order.
CREATE FUNCTION sessions.session_created_v1_mark(p_d jsonb) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $mark$
DECLARE v_ids text[];
BEGIN
 IF p_d IS NULL THEN RETURN; END IF;
 SELECT array_agg(DISTINCT s.id_digest ORDER BY s.id_digest) INTO v_ids
   FROM sessions.session_created_v1_seen AS s JOIN jsonb_array_elements(p_d) AS e ON s.id_digest = e->>'i'
  WHERE NOT s.ambiguous AND (s.key_digest <> e->>'k'
     OR (s.creator_digest IS NOT NULL AND e->>'c' IS NOT NULL AND s.creator_digest <> e->>'c'));
 IF v_ids IS NULL THEN RETURN; END IF;
 PERFORM 1 FROM sessions.session_created_v1_seen AS s WHERE s.id_digest = ANY(v_ids) ORDER BY s.id_digest FOR UPDATE;
 UPDATE sessions.session_created_v1_seen SET ambiguous = true WHERE id_digest = ANY(v_ids) AND NOT ambiguous;
 PERFORM sessions.session_created_v1_suppress(i.event_id, 'ambiguous')
    FROM sessions.session_created_v1_intents AS i
   WHERE i.id_digest = ANY(v_ids) AND i.state = 'pending';
END $mark$;

-- Records `p_keys` ([[org, ws, harness, session, user|null], ...]) as seen. Returns the key digests this call
-- inserted (the fences it claimed fresh), then marks ambiguity (session_created_v1_mark). Rows are inserted in
-- id_digest order, so two callers never lock two fences in opposite orders.
CREATE FUNCTION sessions.session_created_v1_observe(p_keys jsonb, p_provenance text) RETURNS text[]
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $observe$
DECLARE v_d jsonb; v_fresh text[];
BEGIN
 IF p_provenance IS NULL OR p_provenance NOT IN ('backfill','recorded','live','replay','reconstruction','legacy_replay','unknown') THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: provenance is malformed';
 END IF;
 v_d := sessions.session_created_v1_digests(p_keys);
 IF v_d IS NULL THEN RETURN ARRAY[]::text[]; END IF;
 WITH k AS (
  SELECT DISTINCT ON (e->>'i') e->>'i' AS i, e->>'k' AS k, e->>'c' AS c
    FROM jsonb_array_elements(v_d) AS e ORDER BY e->>'i', e->>'k', e->>'c' NULLS LAST
 ), ins AS (
  INSERT INTO sessions.session_created_v1_seen AS s (id_digest, key_digest, creator_digest, provenance)
  SELECT k.i, k.k, k.c, p_provenance FROM k ORDER BY k.i
  ON CONFLICT (id_digest) DO NOTHING
  RETURNING s.key_digest
 ) SELECT coalesce(array_agg(key_digest), ARRAY[]::text[]) INTO v_fresh FROM ins;
 PERFORM sessions.session_created_v1_mark(v_d);
 RETURN v_fresh;
END $observe$;

-- Suppress one pending intent and clear everything that names the session: only the digests remain.
CREATE FUNCTION sessions.session_created_v1_suppress(p_event uuid, p_reason text) RETURNS void
LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp AS $suppress$
 UPDATE sessions.session_created_v1_intents
    SET state = 'suppressed', reason = p_reason, body = NULL, accepted_at = NULL, org_id = NULL, workspace_id = NULL,
        harness = NULL, canonical_session_id = NULL, creator_user_id = NULL, origin_id = NULL, lease_token = NULL,
        lease_until = NULL, updated_at = clock_timestamp()
  WHERE event_id = p_event AND state = 'pending'
$suppress$;

-- Erased? Per-session erase fences (operator and owner erase), the creator's own deselection of the session from
-- any origin, an erase of the creator (in any state), and a reset of the creator's uploads at or after `p_since`
-- (a reset deletes the revisions, so an intent minted before it must not go out).
CREATE FUNCTION sessions.session_created_v1_erased(p_org text, p_ws text, p_harness text, p_session text, p_user text, p_since timestamptz) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $erased$
 SELECT EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
          WHERE f.org_id = p_org AND f.workspace_id = p_ws AND f.source = p_harness AND f.session_id = p_session)
     OR EXISTS(SELECT 1 FROM sessions.upload_deletions AS d
          WHERE d.org_id = p_org AND d.workspace_id = p_ws AND d.user_id = p_user
            AND d.source = p_harness AND d.session_id = p_session)
     OR EXISTS(SELECT 1 FROM sessions.operator_user_erasures AS u
          WHERE u.org_id = p_org AND u.workspace_id = p_ws AND u.user_id = p_user)
     OR EXISTS(SELECT 1 FROM sessions.upload_resets AS r
          WHERE r.org_id = p_org AND r.workspace_id = p_ws AND r.user_id = p_user AND r.reset_at >= p_since)
$erased$;

-- The seen triggers: every stored revision, from any writer, records its session (provenance `recorded`), and so
-- does every deleted one. A key this transaction already claimed (the minting entry claims first) is a no-op.
CREATE FUNCTION sessions.session_created_v1_record_seen() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $record$
BEGIN
 PERFORM sessions.session_created_v1_observe(
   (SELECT jsonb_agg(jsonb_build_array(n.org_id, n.workspace_id, n.source, n.session_id, n.user_id))
      FROM (SELECT DISTINCT r.org_id, r.workspace_id, r.source, r.session_id, r.user_id FROM new_rows AS r
             WHERE r.session_id IS NOT NULL AND r.session_id <> '') AS n), 'recorded');
 RETURN NULL;
END $record$;
CREATE FUNCTION sessions.session_created_v1_record_deleted() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $deleted$
BEGIN
 PERFORM sessions.session_created_v1_observe(
   (SELECT jsonb_agg(jsonb_build_array(n.org_id, n.workspace_id, n.source, n.session_id, n.user_id))
      FROM (SELECT DISTINCT r.org_id, r.workspace_id, r.source, r.session_id, r.user_id FROM old_rows AS r
             WHERE r.session_id IS NOT NULL AND r.session_id <> '') AS n), 'recorded');
 RETURN NULL;
END $deleted$;
-- Another user's (or another harness's) claim of a seen id: ambiguous. Never claims a fence (a claim is not a
-- stored record; the claimant's own first commit still mints).
CREATE FUNCTION sessions.session_created_v1_record_claim() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $claimed$
BEGIN
 PERFORM sessions.session_created_v1_mark(sessions.session_created_v1_digests(
   (SELECT jsonb_agg(jsonb_build_array(n.org_id, n.workspace_id, n.source, n.session_id, n.user_id))
      FROM (SELECT DISTINCT r.org_id, r.workspace_id, r.source, r.session_id, r.user_id FROM new_rows AS r
             WHERE r.session_id IS NOT NULL AND r.session_id <> '') AS n)));
 RETURN NULL;
END $claimed$;
CREATE TRIGGER session_created_v1_seen_insert AFTER INSERT ON sessions.ingest_record_revisions
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_record_seen();
CREATE TRIGGER session_created_v1_seen_update AFTER UPDATE ON sessions.ingest_record_revisions
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_record_seen();
CREATE TRIGGER session_created_v1_seen_delete AFTER DELETE ON sessions.ingest_record_revisions
  REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_record_deleted();
CREATE TRIGGER session_created_v1_claim_insert AFTER INSERT ON sessions.ingest_session_ownership
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_record_claim();

-- The minting entry. `p` is exactly ingest_commit_batch's input plus `sessionCreated` {source}. The user's fence
-- lock first (ingest_commit_batch's own first lock, idempotent within the transaction), then the prior-seen
-- fences (so the seen trigger inside the commit cannot claim them first), then the unchanged commit. An intent is
-- minted only for a key this call claimed fresh that is, after the commit:
--   live (source=live; replay, reconstruction, legacy_replay and unknown never mint), with history complete,
--   from an origin whose first batch is after the cutover (a pre-cutover origin never mints) and that no other
--   user has uploaded from, from a user with no reset before the cutover, with a nonempty org, workspace and
--   harness, not ambiguous, stored by this tenant and origin, not deselected, re-armed or erased, with no other
--   claimant (no other user owns a claim of the session) and no alias binding.
-- Anything else still keeps the fence, so the session stays private for ever. Every call also suppresses any
-- pending intent another user minted from this origin: a machine two people upload from proves neither creator.
CREATE FUNCTION sessions.ingest_commit_batch_session_created_v1(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $mint$
DECLARE
 v_q jsonb; v_inner jsonb; v_result jsonb; v_keys jsonb; v_fresh text[]; v_complete timestamptz; k record;
 v_machine text; v_minted integer := 0; v_reason text; v_shared boolean; v_early boolean; c record; v_origin_digest text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: input is malformed';
 END IF;
 v_q := p->'sessionCreated';
 IF jsonb_typeof(v_q) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(v_q) AS x) IS DISTINCT FROM ARRAY['source']
   OR jsonb_typeof(v_q->'source') IS DISTINCT FROM 'string'
   OR (v_q->>'source') NOT IN ('live','replay','reconstruction','legacy_replay','unknown') THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: sessionCreated is malformed';
 END IF;
 v_inner := p - 'sessionCreated';
 -- ingest_commit_batch's own prefix, in its order: the org hold, the exact keys, the batch key, the fence lock.
 PERFORM sessions.ingest_org_admission_hold_check(sessions.ingest_identifier(v_inner#>'{tenant,orgId}',false),'admission');
 PERFORM sessions.ingest_exact_keys(v_inner,
   ARRAY['tenant', 'originId', 'batchId', 'batchDigest', 'sessions', 'records', 'machineId', 'claimToken']);
 k := sessions.ingest_batch_key(v_inner);
 PERFORM sessions.ingest_lock_fences(k.org_id, k.workspace_id, k.user_id);
 v_machine := v_inner->>'machineId';
 SELECT jsonb_agg(jsonb_build_array(k.org_id, k.workspace_id, x.source, x.session_id, k.user_id) ORDER BY x.source, x.session_id) INTO v_keys
   FROM (SELECT s->>0 AS source, s->>1 AS session_id FROM jsonb_array_elements(
           CASE WHEN jsonb_typeof(v_inner->'sessions') = 'array' THEN v_inner->'sessions' ELSE '[]'::jsonb END) AS s
          WHERE jsonb_typeof(s) = 'array'
         UNION
         SELECT r->>'source', r->>'sessionId' FROM jsonb_array_elements(
           CASE WHEN jsonb_typeof(v_inner->'records') = 'array' THEN v_inner->'records' ELSE '[]'::jsonb END) AS r
          WHERE jsonb_typeof(r) = 'object') AS x
  WHERE x.source IS NOT NULL AND coalesce(x.session_id, '') <> '';
 -- The fence is claimed whatever the source (a non-live commit still keeps the session private for ever), and it is
 -- labelled with that source, never upgraded to live.
 v_fresh := sessions.session_created_v1_observe(v_keys, v_q->>'source');
 v_result := sessions.ingest_commit_batch(v_inner);
 v_origin_digest := encode(sha256(convert_to(jsonb_build_array('session.created.v1:origin', k.org_id, k.workspace_id, k.origin_id)::text, 'UTF8')), 'hex');
 PERFORM sessions.session_created_v1_suppress(i.event_id, 'shared_origin')
    FROM sessions.session_created_v1_intents AS i
   WHERE i.origin_digest = v_origin_digest AND i.state = 'pending' AND i.creator_user_id IS DISTINCT FROM k.user_id;
 SELECT history_complete_at INTO v_complete FROM sessions.session_created_v1_state WHERE singleton;
 v_reason := CASE WHEN (v_result->>'invalidated')::boolean THEN 'invalidated'
                  WHEN v_q->>'source' <> 'live' THEN 'not_live'
                  WHEN v_complete IS NULL THEN 'history_incomplete'
                  WHEN v_keys IS NULL THEN 'no_sessions'
                  WHEN cardinality(v_fresh) = 0 THEN 'prior_seen'
                  WHEN k.org_id = '' OR k.workspace_id = '' OR k.user_id = '' THEN 'identity_incomplete' END;
 IF v_reason IS NULL THEN
  -- One scan of this origin's batches, for fresh sessions only: another user on it, or a batch before the cutover.
  SELECT coalesce(bool_or(b.user_id <> k.user_id), false), coalesce(bool_or(coalesce(b.claimed_at, b.committed_at) < v_complete), false)
    INTO v_shared, v_early
    FROM sessions.ingest_batches AS b
   WHERE b.org_id = k.org_id AND b.workspace_id = k.workspace_id AND b.origin_id = k.origin_id;
  v_reason := CASE WHEN v_early THEN 'pre_cutover_origin'
                   WHEN v_shared THEN 'shared_origin'
                   WHEN EXISTS(SELECT 1 FROM sessions.upload_resets AS r
                     WHERE r.org_id = k.org_id AND r.workspace_id = k.workspace_id AND r.user_id = k.user_id
                       AND r.reset_at < v_complete) THEN 'reset_before_cutover' END;
 END IF;
 IF v_reason IS NULL THEN
  FOR c IN
   SELECT k2->>2 AS harness, k2->>3 AS session_id,
          sessions.session_created_v1_key_digest(k.org_id, k.workspace_id, k2->>2, k2->>3) AS key_digest,
          sessions.session_created_v1_id_digest(k2->>3) AS id_digest
     FROM jsonb_array_elements(v_keys) AS k2
    WHERE sessions.session_created_v1_key_digest(k.org_id, k.workspace_id, k2->>2, k2->>3) = ANY(v_fresh)
    ORDER BY 4
  LOOP
   CONTINUE WHEN c.harness = '';
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.session_created_v1_seen AS s WHERE s.id_digest = c.id_digest AND s.ambiguous);
   CONTINUE WHEN NOT EXISTS(SELECT 1 FROM sessions.ingest_record_revisions AS r
     WHERE r.org_id = k.org_id AND r.workspace_id = k.workspace_id AND r.user_id = k.user_id AND r.origin_id = k.origin_id
       AND r.source = c.harness AND r.session_id = c.session_id);
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.upload_erasure_rearm AS q
     WHERE q.org_id = k.org_id AND q.workspace_id = k.workspace_id AND q.user_id = k.user_id AND q.origin_id = k.origin_id
       AND q.machine_id = v_machine AND q.source = c.harness AND q.session_id = c.session_id);
   CONTINUE WHEN sessions.session_created_v1_erased(k.org_id, k.workspace_id, c.harness, c.session_id, k.user_id, 'infinity');
   -- No other claimant: no other user owns a claim of this session.
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.ingest_session_ownership AS o
     WHERE o.org_id = k.org_id AND o.workspace_id = k.workspace_id AND o.source = c.harness AND o.session_id = c.session_id
       AND o.user_id <> k.user_id);
   -- No alias binding: the id is neither bound to another canonical id nor another row's canonical id.
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.session_index AS x
     WHERE x.org_id = k.org_id AND x.session_id = c.session_id AND x.workspace_id = k.workspace_id AND x.harness = c.harness
       AND x.canonical_session_id IS NOT NULL AND x.canonical_session_id <> c.session_id);
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.session_index AS x
     WHERE x.org_id = k.org_id AND x.workspace_id = k.workspace_id AND x.harness = c.harness AND x.deleted_at IS NULL
       AND coalesce(x.canonical_session_id, x.session_id) = c.session_id AND x.session_id <> c.session_id);
   INSERT INTO sessions.session_created_v1_intents
     (event_id, key_digest, id_digest, origin_digest, org_id, workspace_id, harness, canonical_session_id, creator_user_id,
      origin_id, attribution, source, commit_xid)
   VALUES (gen_random_uuid(), c.key_digest, c.id_digest, v_origin_digest, k.org_id, k.workspace_id, c.harness, c.session_id, k.user_id,
      k.origin_id,
      'verified', 'live', pg_current_xact_id())
   ON CONFLICT (key_digest) DO NOTHING;
   IF FOUND THEN v_minted := v_minted + 1; END IF;
  END LOOP;
 END IF;
 RETURN v_result || jsonb_build_object('sessionCreated', jsonb_build_object('minted', v_minted,
   'reason', CASE WHEN v_reason IS NOT NULL THEN v_reason WHEN v_minted = 0 THEN 'ineligible' END));
END $mint$;

-- Rechecked before the first send, after any commit that raced the minting one has landed: another user's claim of
-- the session, another user's batch on the minting origin, or an alias binding of the id. Any of them: not the
-- sole creator, so the intent is suppressed.
CREATE FUNCTION sessions.session_created_v1_contested(p_org text, p_ws text, p_harness text, p_session text, p_user text, p_origin text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $contested$
 SELECT EXISTS(SELECT 1 FROM sessions.ingest_session_ownership AS o
          WHERE o.org_id = p_org AND o.workspace_id = p_ws AND o.source = p_harness AND o.session_id = p_session AND o.user_id <> p_user)
     OR EXISTS(SELECT 1 FROM sessions.ingest_batches AS b
          WHERE b.org_id = p_org AND b.workspace_id = p_ws AND b.origin_id = p_origin AND b.user_id <> p_user)
     OR EXISTS(SELECT 1 FROM sessions.session_index AS x
          WHERE x.org_id = p_org AND x.session_id = p_session AND x.workspace_id = p_ws AND x.harness = p_harness
            AND x.canonical_session_id IS NOT NULL AND x.canonical_session_id <> p_session)
     OR EXISTS(SELECT 1 FROM sessions.session_index AS x
          WHERE x.org_id = p_org AND x.workspace_id = p_ws AND x.harness = p_harness AND x.deleted_at IS NULL
            AND coalesce(x.canonical_session_id, x.session_id) = p_session AND x.session_id <> p_session)
$contested$;

-- The commit witness: the minting transaction's commit timestamp, or NULL when it is not (yet) provable
-- (track_commit_timestamp off, the transaction not committed, or its commit timestamp no longer retained).
-- pg_xact_status has just proved the xid8 is within the current epoch's horizon, so its low 32 bits name it.
CREATE FUNCTION sessions.session_created_v1_witness(p_xid xid8) RETURNS timestamptz
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $witness$
BEGIN
 IF current_setting('track_commit_timestamp') IS DISTINCT FROM 'on' THEN RETURN NULL; END IF;
 IF pg_xact_status(p_xid) IS DISTINCT FROM 'committed' THEN RETURN NULL; END IF;
 RETURN pg_xact_commit_timestamp((p_xid::text::numeric % 4294967296)::text::xid);
EXCEPTION WHEN OTHERS THEN
 RETURN NULL;
END $witness$;

-- The sender's lease. p = {limit 1..50, leaseSeconds 5..900, maxAgeSeconds 60..2592000, reconcileGapSeconds
-- 60..86400}. First the heartbeat: when the previous claim is older than reconcileGapSeconds (every sender was
-- off: a disabled era), every pending intent minted before that gap ended is retired (exhausted, reason
-- reconcile), never sent on restart. Then the erase sweep, witness or not: a bounded round robin (at most 4 * limit
-- intents per claim, resuming at session_created_v1_state.erase_cursor) over every intent that still holds raw ids.
-- An erased pending intent, due or not, leased or not, is suppressed: raw ids, envelope and lease cleared, so it is
-- never sent and a sender still holding its old lease settles nothing. An erased retained (quarantined or exhausted)
-- intent keeps its state for reconciliation and only its digests. Then, without a commit witness, nothing. Then for each due pending
-- intent: suppress it if erased since minting or ambiguous now, or, before its first send, if it is contested
-- (session_created_v1_contested); retire it past maxAgeSeconds (exhausted, reason expired); otherwise finalize
-- its accepted_at from the witness and persist its exact envelope (once), then lease it. An intent whose witness is missing is
-- not sent (retried later, then expired). Answers {witness, reconciled, intents:[{eventId, body, attempt, leaseToken}]}.
CREATE FUNCTION sessions.session_created_v1_claim(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $claim$
DECLARE
 v_limit integer; v_lease integer; v_age integer; v_gap integer; r sessions.session_created_v1_intents%ROWTYPE;
 v_ts timestamptz; v_body text; v_token uuid; v_out jsonb := '[]'::jsonb; v_attempt integer; v_prev timestamptz;
 v_reconciled integer := 0; v_cursor uuid; v_scan integer; v_page uuid[];
 e record;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p) AS x)
      IS DISTINCT FROM ARRAY['leaseSeconds','limit','maxAgeSeconds','reconcileGapSeconds']
   OR jsonb_typeof(p->'limit') IS DISTINCT FROM 'number' OR jsonb_typeof(p->'leaseSeconds') IS DISTINCT FROM 'number'
   OR jsonb_typeof(p->'maxAgeSeconds') IS DISTINCT FROM 'number' OR jsonb_typeof(p->'reconcileGapSeconds') IS DISTINCT FROM 'number' THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: claim input is malformed';
 END IF;
 v_limit := (p->>'limit')::integer; v_lease := (p->>'leaseSeconds')::integer; v_age := (p->>'maxAgeSeconds')::integer;
 v_gap := (p->>'reconcileGapSeconds')::integer;
 IF v_limit NOT BETWEEN 1 AND 50 OR v_lease NOT BETWEEN 5 AND 900 OR v_age NOT BETWEEN 60 AND 2592000
   OR v_gap NOT BETWEEN 60 AND 86400 THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: claim input is out of range';
 END IF;
 -- Claims serialize here: the heartbeat and the erase cursor are read and written under this one row lock.
 SELECT sender_heartbeat_at, erase_cursor INTO v_prev, v_cursor FROM sessions.session_created_v1_state WHERE singleton FOR UPDATE;
 IF v_prev IS NOT NULL AND v_prev < clock_timestamp() - make_interval(secs => v_gap) THEN
  -- Only what was minted before the gap ended: an intent a restarting process minted just now is not of that era.
  UPDATE sessions.session_created_v1_intents SET state = 'exhausted', reason = 'reconcile', lease_token = NULL,
    lease_until = NULL, updated_at = clock_timestamp()
   WHERE state = 'pending' AND created_at <= v_prev + make_interval(secs => v_gap);
  GET DIAGNOSTICS v_reconciled = ROW_COUNT;
 END IF;
 -- Erasure wins whether or not a witness is available (the early return below must never strand an erased
 -- pending intent with its raw ids and a persisted envelope). Retained intents keep their raw ids for
 -- reconciliation only until the session or its creator is erased. Rows another transaction holds are skipped and
 -- come round again. The page is read without locks; only the erased rows in it are locked (SKIP LOCKED, the
 -- predicate rechecked on the latest version), so the sweep never holds a row a settle or a commit is waiting for
 -- unless it is about to clear it.
 v_scan := v_limit * 4;
 v_page := ARRAY(SELECT j.event_id FROM sessions.session_created_v1_intents AS j
   WHERE j.state IN ('pending','quarantined','exhausted') AND j.org_id IS NOT NULL
     AND (v_cursor IS NULL OR j.event_id > v_cursor)
   ORDER BY j.event_id LIMIT v_scan);
 FOR e IN
  SELECT j.event_id, j.state
    FROM sessions.session_created_v1_intents AS j
   WHERE j.event_id = ANY(v_page) AND j.state IN ('pending','quarantined','exhausted') AND j.org_id IS NOT NULL
     AND sessions.session_created_v1_erased(j.org_id, j.workspace_id, j.harness, j.canonical_session_id, j.creator_user_id, j.created_at)
   ORDER BY j.event_id
   FOR UPDATE SKIP LOCKED
 LOOP
  IF e.state = 'pending' THEN
   PERFORM sessions.session_created_v1_suppress(e.event_id, 'erased');
  ELSE
   UPDATE sessions.session_created_v1_intents
      SET body = NULL, org_id = NULL, workspace_id = NULL, harness = NULL, canonical_session_id = NULL,
          creator_user_id = NULL, origin_id = NULL, last_code = 'erased', updated_at = clock_timestamp()
    WHERE event_id = e.event_id;
  END IF;
 END LOOP;
 -- One write of the state row: the heartbeat, and the cursor (a short page means the end was reached: the next
 -- claim starts over).
 UPDATE sessions.session_created_v1_state SET sender_heartbeat_at = clock_timestamp(),
   erase_cursor = CASE WHEN cardinality(v_page) < v_scan THEN NULL ELSE v_page[cardinality(v_page)] END WHERE singleton;
 IF current_setting('track_commit_timestamp') IS DISTINCT FROM 'on' THEN
  RETURN jsonb_build_object('witness', 'unavailable', 'reconciled', v_reconciled, 'intents', '[]'::jsonb);
 END IF;
 FOR r IN
  SELECT * FROM sessions.session_created_v1_intents AS i
   WHERE i.state = 'pending' AND i.next_attempt_at <= clock_timestamp()
     AND (i.lease_until IS NULL OR i.lease_until <= clock_timestamp())
   ORDER BY i.next_attempt_at, i.event_id
   LIMIT v_limit
   FOR UPDATE SKIP LOCKED
 LOOP
  IF sessions.session_created_v1_erased(r.org_id, r.workspace_id, r.harness, r.canonical_session_id, r.creator_user_id, r.created_at) THEN
   PERFORM sessions.session_created_v1_suppress(r.event_id, 'erased');
   CONTINUE;
  END IF;
  IF EXISTS(SELECT 1 FROM sessions.session_created_v1_seen AS s WHERE s.id_digest = r.id_digest AND s.ambiguous) THEN
   PERFORM sessions.session_created_v1_suppress(r.event_id, 'ambiguous');
   CONTINUE;
  END IF;
  IF r.created_at < clock_timestamp() - make_interval(secs => v_age) THEN
   UPDATE sessions.session_created_v1_intents SET state = 'exhausted', reason = 'expired', lease_token = NULL,
     lease_until = NULL, updated_at = clock_timestamp() WHERE event_id = r.event_id;
   CONTINUE;
  END IF;
  IF r.body IS NULL AND sessions.session_created_v1_contested(r.org_id, r.workspace_id, r.harness, r.canonical_session_id,
       r.creator_user_id, r.origin_id) THEN
   PERFORM sessions.session_created_v1_suppress(r.event_id, 'contested');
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
 RETURN jsonb_build_object('witness', 'on', 'reconciled', v_reconciled, 'intents', v_out);
END $claim$;

-- The sender's settle, under the lease it holds. p = {eventId, leaseToken, outcome, status, code,
-- retryAfterSeconds, refund}.
--   delivered    a 2xx (Control durably decided, or recognized an identical duplicate); the raw ids and the
--                envelope are cleared (only the digests remain)
--   retry        timeout, 429, 5xx, ...: due again after retryAfterSeconds (1..86400), the same bytes. refund:
--                the attempt is not counted (Control refused the credential or route, not the event)
--   quarantined  409 key_claimed / event_mismatch, 400 / 422: retained for reconciliation, never retried
--   tombstoned   409 tombstoned: Control keeps the audience private; cleared like delivered
--   exhausted    the attempt bound: retained for reconciliation
-- A lost lease settles nothing and changes nothing. Answers {settled: true}, or {settled: false, reason}: suppressed
-- (erased, ambiguous or contested meanwhile), settled (already settled), lease_lost (pending under another lease or
-- none: re-leased after expiry, or released by a retry), or missing.
CREATE FUNCTION sessions.session_created_v1_settle(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $settle$
DECLARE v_outcome text; v_retry integer; v_status integer; v_code text; v_refund boolean; v_clear boolean; v_state text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p) AS x)
      IS DISTINCT FROM ARRAY['code','eventId','leaseToken','outcome','refund','retryAfterSeconds','status']
   OR jsonb_typeof(p->'eventId') IS DISTINCT FROM 'string' OR jsonb_typeof(p->'leaseToken') IS DISTINCT FROM 'string'
   OR (p->>'outcome') NOT IN ('delivered','retry','quarantined','tombstoned','exhausted')
   OR jsonb_typeof(p->'status') NOT IN ('number','null') OR jsonb_typeof(p->'code') NOT IN ('string','null')
   OR jsonb_typeof(p->'retryAfterSeconds') NOT IN ('number','null') OR jsonb_typeof(p->'refund') IS DISTINCT FROM 'boolean' THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: settle input is malformed';
 END IF;
 v_outcome := p->>'outcome'; v_status := (p->>'status')::integer; v_code := p->>'code';
 v_retry := (p->>'retryAfterSeconds')::integer; v_refund := (p->>'refund')::boolean;
 IF (v_outcome = 'retry') <> (v_retry IS NOT NULL) OR (v_retry IS NOT NULL AND v_retry NOT BETWEEN 1 AND 86400)
   OR (v_refund AND v_outcome <> 'retry')
   OR (v_status IS NOT NULL AND v_status NOT BETWEEN 0 AND 599) OR (v_code IS NOT NULL AND v_code !~ '^[a-z0-9_]{1,64}$') THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: settle input is out of range';
 END IF;
 v_clear := v_outcome IN ('delivered','tombstoned');
 UPDATE sessions.session_created_v1_intents AS i
    SET state = CASE WHEN v_outcome = 'retry' THEN 'pending' ELSE v_outcome END,
        reason = CASE WHEN v_outcome IN ('quarantined','tombstoned','exhausted') THEN coalesce(v_code, v_outcome) ELSE i.reason END,
        next_attempt_at = CASE WHEN v_outcome = 'retry' THEN clock_timestamp() + make_interval(secs => v_retry) ELSE i.next_attempt_at END,
        attempts = CASE WHEN v_refund THEN greatest(i.attempts - 1, 0) ELSE i.attempts END,
        body = CASE WHEN v_clear THEN NULL ELSE i.body END,
        org_id = CASE WHEN v_clear THEN NULL ELSE i.org_id END,
        workspace_id = CASE WHEN v_clear THEN NULL ELSE i.workspace_id END,
        harness = CASE WHEN v_clear THEN NULL ELSE i.harness END,
        canonical_session_id = CASE WHEN v_clear THEN NULL ELSE i.canonical_session_id END,
        creator_user_id = CASE WHEN v_clear THEN NULL ELSE i.creator_user_id END,
        origin_id = CASE WHEN v_clear THEN NULL ELSE i.origin_id END,
        lease_token = NULL, lease_until = NULL, last_status = v_status, last_code = v_code, updated_at = clock_timestamp()
  WHERE i.event_id = (p->>'eventId')::uuid AND i.lease_token = (p->>'leaseToken')::uuid AND i.state = 'pending';
 IF FOUND THEN RETURN jsonb_build_object('settled', true); END IF;
 SELECT i.state INTO v_state FROM sessions.session_created_v1_intents AS i WHERE i.event_id = (p->>'eventId')::uuid;
 RETURN jsonb_build_object('settled', false, 'reason', CASE WHEN v_state IS NULL THEN 'missing' WHEN v_state = 'suppressed' THEN 'suppressed'
   WHEN v_state <> 'pending' THEN 'settled' ELSE 'lease_lost' END);
END $settle$;

-- Owner only (granted to no role). Backfills every historical key into the seen fence (stored revisions,
-- claimed ownership, deselections, erase fences and the read-side pointer index with its aliases), then marks
-- history complete. The watermark is this migration's own commit: CREATE TRIGGER above took SHARE ROW EXCLUSIVE
-- on sessions.ingest_record_revisions, so every writer in flight finished before it, and every revision stored or
-- deleted after it fired a seen trigger. Anything older that still exists is visible to this backfill; a reset
-- before the cutover keeps its user from minting at all (the minting entry's reset_before_cutover). One
-- statement: on a large history, run it in a quiet window. Idempotent; never un-completes.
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
    AND ((g.tgrelid = 'sessions.ingest_record_revisions'::regclass
          AND g.tgfoid = 'sessions.session_created_v1_record_seen()'::regprocedure
          AND g.tgname IN ('session_created_v1_seen_insert','session_created_v1_seen_update'))
      OR (g.tgrelid = 'sessions.ingest_record_revisions'::regclass
          AND g.tgfoid = 'sessions.session_created_v1_record_deleted()'::regprocedure
          AND g.tgname = 'session_created_v1_seen_delete')
      OR (g.tgrelid = 'sessions.ingest_session_ownership'::regclass
          AND g.tgfoid = 'sessions.session_created_v1_record_claim()'::regprocedure
          AND g.tgname = 'session_created_v1_claim_insert'));
 IF v_triggers <> 4 THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: the seen triggers are not installed and enabled';
 END IF;
 SELECT count(*) INTO v_before FROM sessions.session_created_v1_seen;
 PERFORM sessions.session_created_v1_observe(
   (SELECT jsonb_agg(jsonb_build_array(org_id, workspace_id, source, session_id, user_id))
      FROM (SELECT DISTINCT org_id, workspace_id, source, session_id, user_id FROM sessions.ingest_record_revisions WHERE session_id IS NOT NULL
            UNION SELECT org_id, workspace_id, source, session_id, user_id FROM sessions.ingest_session_ownership
            UNION SELECT org_id, workspace_id, source, session_id, user_id FROM sessions.upload_deletions
            UNION SELECT org_id, workspace_id, source, session_id, NULL FROM sessions.session_erasure_fences
            UNION SELECT org_id, workspace_id, harness, session_id, NULL FROM sessions.session_index
            UNION SELECT org_id, workspace_id, harness, canonical_session_id, NULL FROM sessions.session_index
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
  sessions.session_created_v1_user_digest(text,text,text),
  sessions.session_created_v1_digests(jsonb),
  sessions.session_created_v1_mark(jsonb),
  sessions.session_created_v1_observe(jsonb,text),
  sessions.session_created_v1_suppress(uuid,text),
  sessions.session_created_v1_erased(text,text,text,text,text,timestamptz),
  sessions.session_created_v1_record_seen(),
  sessions.session_created_v1_record_deleted(),
  sessions.session_created_v1_record_claim(),
  sessions.ingest_commit_batch_session_created_v1(jsonb),
  sessions.session_created_v1_contested(text,text,text,text,text,text),
  sessions.session_created_v1_witness(xid8),
  sessions.session_created_v1_claim(jsonb),
  sessions.session_created_v1_settle(jsonb),
  sessions.session_created_v1_cutover()
 FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_commit_batch_session_created_v1(jsonb),
  sessions.session_created_v1_claim(jsonb),
  sessions.session_created_v1_settle(jsonb)
 TO bulls96_session_ingest;
