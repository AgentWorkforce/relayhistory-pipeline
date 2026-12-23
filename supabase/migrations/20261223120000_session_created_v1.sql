-- SLOT 20261223120000. session.created.v1 producer, SQL side (docs/design/session-created-v1.md,
-- docs/session-created-v1-producer.md). Staging only. Code only: applying this to any real database needs
-- Khaliq's separate, explicit OK. Nothing here sends anything: the self-host ingest's sender does, and only
-- with SESSION_CREATED_V1_ENABLED=true and a Control URL and secret.
--
-- What it adds, and what it changes:
--   sessions.session_created_v1_state    one row: installed_at, the paged cutover's progress and history_complete_at
--                                        (until then no intent is ever minted) and the sender's heartbeat (a gap in it
--                                        means a disabled era: see the claim).
--   sessions.session_created_v1_key      the tombstone key (owner only, never rotated): every digest below is
--                                        HMAC-SHA256 under it, so no runtime role can digest a guessed id.
--   sessions.session_created_v1_seen     the prior-seen fence and erasure tombstone, one row per canonical
--                                        session id ever seen, GLOBALLY (Relaygate keys access by that id
--                                        alone). Keyed digests only, never raw ids: id_digest (the id), key_digest
--                                        (org, workspace, harness, id) and creator_digest (the first user). A
--                                        second key or a second user for one id marks the row ambiguous for
--                                        ever. Never deleted, by erasure or anything else.
--   sessions.session_created_v1_live_starts  server-recorded live starts (POST /v1/delivery/live-start): the only
--                                        source of `live`.
--   sessions.session_created_v1_intents  the outbox: at most one immutable delivery intent per key, minted in
--                                        the SAME transaction as the final accepted commit (SQL ledger), or prepared
--                                        right before the S3 ledger's batch record CAS and witnessed from it.
--   statement triggers on sessions.ingest_record_revisions (INSERT, UPDATE, DELETE): every stored or deleted
--                                        revision of any writer (live commit, staged slice, seed, replay,
--                                        reconstruction, legacy import, reset, erase) records its session as
--                                        seen, whatever the flag. This keeps prior-seen facts during disabled
--                                        periods, and across the gap between this migration and the cutover.
--   a statement trigger on sessions.ingest_session_ownership (INSERT): another user's claim of a seen id marks
--                                        it ambiguous (and suppresses a pending intent); it never claims a fence.
--   erase triggers on sessions.session_erasure_fences, upload_deletions, operator_user_erasures and upload_resets:
--                                        an erasure clears matching intents in the eraser's own transaction.
--   index session_created_v1_ownership_session on sessions.ingest_session_ownership (org, workspace, source,
--                                        session): the minting entry's other-claimant check. IF NOT EXISTS, so an
--                                        index built CONCURRENTLY ahead of a production apply is adopted.
--   functions granted to bulls96_session_ingest:
--     ingest_commit_batch_session_created_v1(p)  the SQL ledger's minting entry: takes the user's fence lock (the
--         same lock ingest_commit_batch takes first, so every writer locks fence, then seen), claims the prior-seen
--         fences, runs the UNCHANGED sessions.ingest_commit_batch, then mints intents for the keys it claimed fresh
--         that pass every check (a live start among them), all in one statement (one transaction).
--     session_created_v1_live_start(p)  records live starts.
--     session_created_v1_prepare(p) / _s3_pending(p) / _s3_resolve(p)  the S3 ledger's prepare and witness.
--     session_created_v1_claim(p) / session_created_v1_settle(p)  the sender's lease and settle. The claim finalizes
--         accepted_at from the commit witness (track_commit_timestamp=on, or the S3 witness already recorded) and
--         persists the exact envelope; the claim's own transaction commits before the sender's first POST.
--   session_created_v1_cutover(p_limit)  owner only, granted to no role: the paged backfill of the historical keys.
-- Nothing else is replaced: sessions.ingest_commit_batch and every other body is untouched, and the existing
-- entry points keep their exact behaviour (plus the triggers' fence and erase bookkeeping).

SET LOCAL lock_timeout = '5s';

CREATE TABLE sessions.session_created_v1_state (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  history_complete_at timestamptz,
  -- The paged cutover (session_created_v1_cutover): fences it claimed so far, and where its next page starts.
  backfilled bigint NOT NULL DEFAULT 0 CHECK (backfilled >= 0),
  cutover_phase smallint NOT NULL DEFAULT 1 CHECK (cutover_phase BETWEEN 1 AND 7),
  cutover_after jsonb CHECK (cutover_after IS NULL OR jsonb_typeof(cutover_after) = 'array'),
  sender_heartbeat_at timestamptz,
  -- The claim's erase sweep resumes after this event_id (NULL: from the start). A round robin, so every intent that
  -- still holds raw ids is rechecked within a bounded number of claims, witness or not.
  erase_cursor uuid,
  CHECK (history_complete_at IS NULL OR (cutover_phase = 7 AND cutover_after IS NULL))
);
INSERT INTO sessions.session_created_v1_state(singleton) VALUES (true);

CREATE TABLE sessions.session_created_v1_seen (
  id_digest text PRIMARY KEY CHECK (id_digest ~ '^[0-9a-f]{64}$'),
  key_digest text NOT NULL CHECK (key_digest ~ '^[0-9a-f]{64}$'),
  creator_digest text CHECK (creator_digest IS NULL OR creator_digest ~ '^[0-9a-f]{64}$'),
  ambiguous boolean NOT NULL DEFAULT false,
  -- How the fence was first claimed: backfill (the cutover), recorded (a revision written by any other writer), unknown
  -- (a commit or S3 prepare that did not mint the key) or live (the one that minted it). The other three values are
  -- kept for the wire's source names and are never written.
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
  -- How accepted_at is witnessed. xact (the SQL ledger): the minting transaction's commit timestamp (commit_xid).
  -- s3 (the S3 ledger): the committed batch record version's LastModified, read back by the sender
  -- (session_created_v1_s3_resolve). Never the application clock.
  witness_kind text NOT NULL DEFAULT 'xact' CHECK (witness_kind IN ('xact','s3')),
  commit_xid xid8,
  -- S3 only, while prepared: the batch record's object key and the claim tokens of the attempts that prepared this
  -- intent. Cleared when it is resolved (pending) or suppressed.
  s3_batch_ref text CHECK (s3_batch_ref IS NULL OR char_length(s3_batch_ref) BETWEEN 1 AND 1024),
  s3_tokens text[],
  accepted_at timestamptz,
  -- The exact envelope bytes, written once before the first send and never regenerated.
  body text,
  state text NOT NULL DEFAULT 'pending'
    CHECK (state IN ('prepared','pending','delivered','quarantined','tombstoned','exhausted','suppressed')),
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
  CHECK ((witness_kind = 'xact') = (commit_xid IS NOT NULL)),
  -- A prepared intent is an S3 one awaiting its witness: never leased, no accepted_at, no envelope. Only it holds the
  -- batch reference; an S3 intent is pending only once its accepted_at is witnessed.
  CHECK (state <> 'prepared' OR (witness_kind = 's3' AND s3_batch_ref IS NOT NULL AND cardinality(s3_tokens) >= 1
    AND accepted_at IS NULL AND body IS NULL AND lease_token IS NULL)),
  CHECK ((s3_batch_ref IS NULL AND s3_tokens IS NULL) OR state = 'prepared'),
  CHECK (witness_kind <> 's3' OR state <> 'pending' OR accepted_at IS NOT NULL),
  CHECK (state NOT IN ('pending','prepared') OR (coalesce(org_id, '') <> '' AND coalesce(workspace_id, '') <> '' AND coalesce(harness, '') <> ''
    AND coalesce(canonical_session_id, '') <> '' AND coalesce(creator_user_id, '') <> '' AND origin_id IS NOT NULL)),
  CHECK (state <> 'suppressed' OR (body IS NULL AND org_id IS NULL AND workspace_id IS NULL AND harness IS NULL
    AND canonical_session_id IS NULL AND creator_user_id IS NULL AND origin_id IS NULL))
);
CREATE INDEX session_created_v1_intents_due ON sessions.session_created_v1_intents (next_attempt_at, event_id)
  WHERE state = 'pending';
CREATE INDEX session_created_v1_intents_id ON sessions.session_created_v1_intents (id_digest)
  WHERE state IN ('pending','prepared');
CREATE INDEX session_created_v1_intents_origin ON sessions.session_created_v1_intents (origin_digest)
  WHERE state IN ('pending','prepared');
-- S3 intents awaiting their witness, oldest first (session_created_v1_s3_pending).
CREATE INDEX session_created_v1_intents_prepared ON sessions.session_created_v1_intents (created_at, event_id)
  WHERE state = 'prepared';
-- Every intent that still holds raw ids: the claim's erase sweep walks it in event_id order.
CREATE INDEX session_created_v1_intents_identified ON sessions.session_created_v1_intents (event_id)
  WHERE state IN ('prepared','pending','quarantined','exhausted') AND org_id IS NOT NULL;
-- The erase triggers' lookups: by session, and by creator.
CREATE INDEX session_created_v1_intents_session ON sessions.session_created_v1_intents (org_id, workspace_id, canonical_session_id)
  WHERE org_id IS NOT NULL;
CREATE INDEX session_created_v1_intents_creator ON sessions.session_created_v1_intents (org_id, workspace_id, creator_user_id)
  WHERE org_id IS NOT NULL;

-- Server-recorded live starts (docs/design/session-created-v1.md, "Live provenance"): Desktop's live watcher
-- announces a session when it first sees it start, before its first upload (session_created_v1_live_start, behind
-- POST /v1/delivery/live-start). Written only for a key with no prior-seen fence and no session_index row; the
-- first start wins; started_at is the database clock. A commit (or S3 prepare) is live for a key only with a start
-- by the same user at most 15 minutes old. Digests only; pruned after a day.
CREATE TABLE sessions.session_created_v1_live_starts (
  key_digest text PRIMARY KEY CHECK (key_digest ~ '^[0-9a-f]{64}$'),
  creator_digest text NOT NULL CHECK (creator_digest ~ '^[0-9a-f]{64}$'),
  origin_digest text NOT NULL CHECK (origin_digest ~ '^[0-9a-f]{64}$'),
  started_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX session_created_v1_live_starts_age ON sessions.session_created_v1_live_starts (started_at);

-- The S3 ledger's record of who uploads from which origin (digests; written by every S3 prepare while the producer
-- is on). The SQL ledger reads ingest_batches instead. Another user on a minting origin proves neither creator.
CREATE TABLE sessions.session_created_v1_origin_users (
  origin_digest text NOT NULL CHECK (origin_digest ~ '^[0-9a-f]{64}$'),
  creator_digest text NOT NULL CHECK (creator_digest ~ '^[0-9a-f]{64}$'),
  first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (origin_digest, creator_digest)
);
-- The global prior-seen lookups in the read-side index (any tenant: Relaygate keys access by the id alone). IF NOT
-- EXISTS, so indexes built CONCURRENTLY ahead of a production apply are adopted.
CREATE INDEX IF NOT EXISTS session_created_v1_index_session ON sessions.session_index (session_id);
CREATE INDEX IF NOT EXISTS session_created_v1_index_canonical ON sessions.session_index (canonical_session_id)
  WHERE canonical_session_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS session_created_v1_ownership_session
  ON sessions.ingest_session_ownership (org_id, workspace_id, source, session_id);

ALTER TABLE sessions.session_created_v1_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_seen ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_intents ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_live_starts ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_created_v1_origin_users ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_created_v1_state, sessions.session_created_v1_seen, sessions.session_created_v1_intents,
  sessions.session_created_v1_live_starts, sessions.session_created_v1_origin_users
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
   OR NEW.witness_kind IS DISTINCT FROM OLD.witness_kind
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
  IF OLD.state NOT IN ('pending','prepared') THEN
   RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: only a pending or prepared intent is suppressed';
  END IF;
  RETURN NEW;
 END IF;
 -- prepared -> pending is the S3 witness (session_created_v1_s3_resolve); nothing else leaves prepared.
 IF OLD.state = 'prepared' AND NEW.state NOT IN ('prepared','pending') THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: a prepared intent is resolved or suppressed';
 END IF;
 IF OLD.state NOT IN ('pending','prepared') AND NEW.state IS DISTINCT FROM OLD.state THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: a settled intent stays settled';
 END IF;
 -- accepted_at and the envelope: written once while unsettled (NULL -> value), cleared only off pending. The raw ids
 -- never change and are cleared only off pending and prepared. The S3 batch reference is cleared, never rewritten;
 -- its tokens only grow while prepared.
 IF NOT (NEW.accepted_at IS NOT DISTINCT FROM OLD.accepted_at
         OR (OLD.accepted_at IS NULL AND OLD.state IN ('pending','prepared') AND NEW.state = 'pending'))
   OR NOT (NEW.body IS NOT DISTINCT FROM OLD.body
         OR (OLD.body IS NULL AND OLD.state = 'pending' AND NEW.state = 'pending')
         OR (NEW.body IS NULL AND NEW.state <> 'pending'))
   OR NOT (NEW.org_id IS NOT DISTINCT FROM OLD.org_id OR (NEW.org_id IS NULL AND NEW.state NOT IN ('pending','prepared')))
   OR NOT (NEW.workspace_id IS NOT DISTINCT FROM OLD.workspace_id OR (NEW.workspace_id IS NULL AND NEW.state NOT IN ('pending','prepared')))
   OR NOT (NEW.harness IS NOT DISTINCT FROM OLD.harness OR (NEW.harness IS NULL AND NEW.state NOT IN ('pending','prepared')))
   OR NOT (NEW.canonical_session_id IS NOT DISTINCT FROM OLD.canonical_session_id
         OR (NEW.canonical_session_id IS NULL AND NEW.state NOT IN ('pending','prepared')))
   OR NOT (NEW.creator_user_id IS NOT DISTINCT FROM OLD.creator_user_id
         OR (NEW.creator_user_id IS NULL AND NEW.state NOT IN ('pending','prepared')))
   OR NOT (NEW.origin_id IS NOT DISTINCT FROM OLD.origin_id OR (NEW.origin_id IS NULL AND NEW.state NOT IN ('pending','prepared')))
   OR NOT (NEW.s3_batch_ref IS NOT DISTINCT FROM OLD.s3_batch_ref OR NEW.s3_batch_ref IS NULL)
   OR NOT (NEW.s3_tokens IS NOT DISTINCT FROM OLD.s3_tokens OR NEW.s3_tokens IS NULL
         OR (OLD.state = 'prepared' AND NEW.state = 'prepared' AND NEW.s3_tokens @> OLD.s3_tokens)) THEN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: the envelope is never regenerated';
 END IF;
 RETURN NEW;
END $guard$;
CREATE TRIGGER session_created_v1_intent_guard BEFORE UPDATE ON sessions.session_created_v1_intents
  FOR EACH ROW EXECUTE FUNCTION sessions.session_created_v1_intent_guard();

-- The tombstone key (docs/design/session-created-v1.md, "Keyed tombstone"): 256 bits from the database's own strong
-- randomness (gen_random_uuid draws from pg_strong_random; four of them, hashed), stored only as its HMAC inner and
-- outer pads. Owner only: RLS on, every grant revoked, read only by the owner-only digest functions below. Never
-- rotated (a new key would make every fence a fresh key) and never exported; the down drops it with the fences.
CREATE TABLE sessions.session_created_v1_key (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  ipad bytea NOT NULL CHECK (length(ipad) = 64),
  opad bytea NOT NULL CHECK (length(opad) = 64)
);
ALTER TABLE sessions.session_created_v1_key ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_created_v1_key FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;
DO $key$
DECLARE v_k bytea; v_i bytea; v_o bytea;
BEGIN
 v_k := sha256(convert_to(gen_random_uuid()::text || gen_random_uuid()::text || gen_random_uuid()::text
   || gen_random_uuid()::text, 'UTF8')) || decode(repeat('00', 32), 'hex');
 v_i := v_k; v_o := v_k;
 FOR n IN 0..63 LOOP
  v_i := set_byte(v_i, n, get_byte(v_k, n) # 54);
  v_o := set_byte(v_o, n, get_byte(v_k, n) # 92);
 END LOOP;
 INSERT INTO sessions.session_created_v1_key(singleton, ipad, opad) VALUES (true, v_i, v_o);
END $key$;

-- Non-reversible keyed digests: HMAC-SHA256 under the tombstone key, domain-separated. Without the key (only the
-- owner holds it) nobody can compute the digest of a guessed session id, so a fence or an intent's digests confirm
-- nothing to a reader. NULL (and every insert refused, NOT NULL) if the key row is missing: fail closed.
CREATE FUNCTION sessions.session_created_v1_hmac(p_msg text) RETURNS text
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $hmac$
 SELECT encode(sha256(k.opad || sha256(k.ipad || convert_to(p_msg, 'UTF8'))), 'hex')
   FROM sessions.session_created_v1_key AS k WHERE k.singleton
$hmac$;
CREATE FUNCTION sessions.session_created_v1_id_digest(p_session text) RETURNS text
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $id$
 SELECT sessions.session_created_v1_hmac('session.created.v1:id' || chr(10) || p_session)
$id$;
CREATE FUNCTION sessions.session_created_v1_key_digest(p_org text, p_ws text, p_harness text, p_session text) RETURNS text
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $key$
 SELECT sessions.session_created_v1_hmac(jsonb_build_array('session.created.v1:key', p_org, p_ws, p_harness, p_session)::text)
$key$;
CREATE FUNCTION sessions.session_created_v1_user_digest(p_org text, p_ws text, p_user text) RETURNS text
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $user$
 SELECT sessions.session_created_v1_hmac(jsonb_build_array('session.created.v1:user', p_org, p_ws, p_user)::text)
$user$;
CREATE FUNCTION sessions.session_created_v1_origin_digest(p_org text, p_ws text, p_origin text) RETURNS text
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $origin$
 SELECT sessions.session_created_v1_hmac(jsonb_build_array('session.created.v1:origin', p_org, p_ws, p_origin)::text)
$origin$;

-- `p_keys` ([[org, ws, harness, session, user|null], ...]) digested once: [{i, k, c}] sorted by i, k, c; NULL when
-- nothing is well formed.
CREATE FUNCTION sessions.session_created_v1_digests(p_keys jsonb) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $digests$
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
   WHERE i.id_digest = ANY(v_ids) AND i.state IN ('pending','prepared');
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

-- Suppress one pending or prepared intent and clear everything that names the session: only the digests remain.
CREATE FUNCTION sessions.session_created_v1_suppress(p_event uuid, p_reason text) RETURNS void
LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp AS $suppress$
 UPDATE sessions.session_created_v1_intents
    SET state = 'suppressed', reason = p_reason, body = NULL, accepted_at = NULL, org_id = NULL, workspace_id = NULL,
        harness = NULL, canonical_session_id = NULL, creator_user_id = NULL, origin_id = NULL, lease_token = NULL,
        lease_until = NULL, s3_batch_ref = NULL, s3_tokens = NULL, updated_at = clock_timestamp()
  WHERE event_id = p_event AND state IN ('pending','prepared')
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

-- The prior-seen keys a batch names: [[org, ws, harness, session, user], ...] from its sessions and its records, or
-- NULL when it names none.
CREATE FUNCTION sessions.session_created_v1_batch_keys(p_org text, p_ws text, p_user text, p_sessions jsonb, p_records jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $keys$
 SELECT jsonb_agg(jsonb_build_array(p_org, p_ws, x.source, x.session_id, p_user) ORDER BY x.source, x.session_id)
   FROM (SELECT s->>0 AS source, s->>1 AS session_id FROM jsonb_array_elements(
           CASE WHEN jsonb_typeof(p_sessions) = 'array' THEN p_sessions ELSE '[]'::jsonb END) AS s
          WHERE jsonb_typeof(s) = 'array'
         UNION
         SELECT r->>'source', r->>'sessionId' FROM jsonb_array_elements(
           CASE WHEN jsonb_typeof(p_records) = 'array' THEN p_records ELSE '[]'::jsonb END) AS r
          WHERE jsonb_typeof(r) = 'object') AS x
  WHERE x.source IS NOT NULL AND coalesce(x.session_id, '') <> ''
$keys$;

-- Live? A server-recorded live start of this key by this user, at most 15 minutes old
-- (session_created_v1_live_starts). Nothing in the batch can make a commit live. Any of the user's origins may commit
-- it (one person's two machines capturing one session converge on one event); the announcing origin is kept for audit.
CREATE FUNCTION sessions.session_created_v1_live(p_key text, p_creator text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $live$
 SELECT EXISTS(SELECT 1 FROM sessions.session_created_v1_live_starts AS l
          WHERE l.key_digest = p_key AND l.creator_digest = p_creator
            AND l.started_at <= clock_timestamp() AND l.started_at > clock_timestamp() - interval '15 minutes')
$live$;

-- What a runtime caller may learn from a mint or prepare: never whether an id was seen. Only reasons decided before,
-- and regardless of, the id's prior-seen fence pass through (invalidated, history_incomplete, no_sessions); every
-- other refusal (prior_seen, not_live, shared_origin, reset_before_cutover, a per-key refusal) is ineligible, since
-- the later checks run only for a never-seen id.
CREATE FUNCTION sessions.session_created_v1_public_reason(p_reason text, p_minted integer) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $public_reason$
 SELECT CASE WHEN p_minted > 0 THEN NULL
             WHEN p_reason IN ('invalidated','history_incomplete','no_sessions') THEN p_reason
             ELSE 'ineligible' END
$public_reason$;

-- The minting entry (the SQL ledger). `p` is exactly ingest_commit_batch's input. The user's fence lock first
-- (ingest_commit_batch's own first lock, idempotent within the transaction), then the prior-seen fences (so the seen
-- trigger inside the commit cannot claim them first), then the unchanged commit. The source is derived here, never
-- taken from the caller: a key is live only with a server-recorded live start by this user (session_created_v1_live). An intent
-- is minted only for a key this call claimed fresh that is, after the commit:
--   live, with history complete, from an origin no other user has uploaded from, from a user with no reset before the
--   cutover, with a nonempty
--   org, workspace and harness, not ambiguous, stored by this tenant and origin, not deselected, re-armed or erased,
--   with no other claimant (no other user owns a claim of the session) and no alias binding.
-- Anything else still keeps the fence (labelled unknown), so the session stays private for ever; a minted key's fence
-- is labelled live. Every call also suppresses any pending intent another user minted from this origin: a machine two
-- people upload from proves neither creator.
CREATE FUNCTION sessions.ingest_commit_batch_session_created_v1(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $mint$
DECLARE
 v_result jsonb; v_keys jsonb; v_fresh text[]; v_complete timestamptz; k record; v_user_digest text;
 v_machine text; v_minted integer := 0; v_reason text; v_shared boolean; c record; v_origin_digest text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: input is malformed';
 END IF;
 -- ingest_commit_batch's own prefix, in its order: the org hold, the exact keys, the batch key, the fence lock.
 PERFORM sessions.ingest_org_admission_hold_check(sessions.ingest_identifier(p#>'{tenant,orgId}',false),'admission');
 PERFORM sessions.ingest_exact_keys(p,
   ARRAY['tenant', 'originId', 'batchId', 'batchDigest', 'sessions', 'records', 'machineId', 'claimToken']);
 k := sessions.ingest_batch_key(p);
 PERFORM sessions.ingest_lock_fences(k.org_id, k.workspace_id, k.user_id);
 v_machine := p->>'machineId';
 v_keys := sessions.session_created_v1_batch_keys(k.org_id, k.workspace_id, k.user_id, p->'sessions', p->'records');
 -- The fence is claimed whatever happens next, labelled unknown until (and unless) this commit mints the key.
 v_fresh := sessions.session_created_v1_observe(v_keys, 'unknown');
 v_result := sessions.ingest_commit_batch(p);
 v_origin_digest := sessions.session_created_v1_origin_digest(k.org_id, k.workspace_id, k.origin_id);
 v_user_digest := sessions.session_created_v1_user_digest(k.org_id, k.workspace_id, k.user_id);
 PERFORM sessions.session_created_v1_suppress(i.event_id, 'shared_origin')
    FROM sessions.session_created_v1_intents AS i
   WHERE i.origin_digest = v_origin_digest AND i.state IN ('pending','prepared') AND i.creator_user_id IS DISTINCT FROM k.user_id;
 SELECT history_complete_at INTO v_complete FROM sessions.session_created_v1_state WHERE singleton;
 v_reason := CASE WHEN (v_result->>'invalidated')::boolean THEN 'invalidated'
                  WHEN v_complete IS NULL THEN 'history_incomplete'
                  WHEN v_keys IS NULL THEN 'no_sessions'
                  WHEN cardinality(v_fresh) = 0 THEN 'prior_seen'
                  WHEN k.org_id = '' OR k.workspace_id = '' OR k.user_id = '' THEN 'identity_incomplete'
                  WHEN NOT EXISTS(SELECT 1 FROM unnest(v_fresh) AS f(key_digest)
                    WHERE sessions.session_created_v1_live(f.key_digest, v_user_digest)) THEN 'not_live' END;
 IF v_reason IS NULL THEN
  -- One scan of this origin's batches, for fresh sessions only: another user on it. (An origin with batches before
  -- the cutover is not refused any more: a never-seen session from it mints only with a live start recorded after
  -- the cutover, which is what that rule stood in for. docs/design/session-created-v1.md, "Pre-cutover origins".)
  SELECT coalesce(bool_or(b.user_id <> k.user_id), false)
    INTO v_shared
    FROM sessions.ingest_batches AS b
   WHERE b.org_id = k.org_id AND b.workspace_id = k.workspace_id AND b.origin_id = k.origin_id;
  v_reason := CASE WHEN v_shared THEN 'shared_origin'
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
   CONTINUE WHEN NOT sessions.session_created_v1_live(c.key_digest, v_user_digest);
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
   CONTINUE WHEN sessions.session_created_v1_aliased(k.org_id, k.workspace_id, c.harness, c.session_id);
   INSERT INTO sessions.session_created_v1_intents
     (event_id, key_digest, id_digest, origin_digest, org_id, workspace_id, harness, canonical_session_id, creator_user_id,
      origin_id, attribution, source, witness_kind, commit_xid)
   VALUES (gen_random_uuid(), c.key_digest, c.id_digest, v_origin_digest, k.org_id, k.workspace_id, c.harness, c.session_id, k.user_id,
      k.origin_id, 'verified', 'live', 'xact', pg_current_xact_id())
   ON CONFLICT (key_digest) DO NOTHING;
   IF FOUND THEN
    v_minted := v_minted + 1;
    UPDATE sessions.session_created_v1_seen SET provenance = 'live' WHERE id_digest = c.id_digest AND provenance = 'unknown';
   END IF;
  END LOOP;
 END IF;
 RETURN v_result || jsonb_build_object('sessionCreated', jsonb_build_object('minted', v_minted,
   'reason', sessions.session_created_v1_public_reason(v_reason, v_minted)));
END $mint$;

-- Indexed anywhere? Any read-side index row, in any tenant, with this id as its session or canonical id. The S3
-- ledger has no seen trigger, so this is its prior-seen record for sessions committed while the producer was off.
CREATE FUNCTION sessions.session_created_v1_indexed(p_session text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $indexed$
 SELECT EXISTS(SELECT 1 FROM sessions.session_index AS x WHERE x.session_id = p_session)
     OR EXISTS(SELECT 1 FROM sessions.session_index AS x WHERE x.canonical_session_id = p_session)
$indexed$;

-- An alias binding in the read-side index: the id is bound to another canonical id, or is another row's canonical id.
CREATE FUNCTION sessions.session_created_v1_aliased(p_org text, p_ws text, p_harness text, p_session text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $aliased$
 SELECT EXISTS(SELECT 1 FROM sessions.session_index AS x
          WHERE x.org_id = p_org AND x.session_id = p_session AND x.workspace_id = p_ws AND x.harness = p_harness
            AND x.canonical_session_id IS NOT NULL AND x.canonical_session_id <> p_session)
     OR EXISTS(SELECT 1 FROM sessions.session_index AS x
          WHERE x.org_id = p_org AND x.workspace_id = p_ws AND x.harness = p_harness AND x.deleted_at IS NULL
            AND coalesce(x.canonical_session_id, x.session_id) = p_session AND x.session_id <> p_session)
$aliased$;

-- Rechecked before the first send, after any commit that raced the minting one has landed: another user's claim of
-- the session, another user's batch on the minting origin, or an alias binding of the id. Any of them: not the
-- sole creator, so the intent is suppressed.
CREATE FUNCTION sessions.session_created_v1_contested(p_org text, p_ws text, p_harness text, p_session text, p_user text, p_origin text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $contested$
 SELECT EXISTS(SELECT 1 FROM sessions.ingest_session_ownership AS o
          WHERE o.org_id = p_org AND o.workspace_id = p_ws AND o.source = p_harness AND o.session_id = p_session AND o.user_id <> p_user)
     OR EXISTS(SELECT 1 FROM sessions.ingest_batches AS b
          WHERE b.org_id = p_org AND b.workspace_id = p_ws AND b.origin_id = p_origin AND b.user_id <> p_user)
     -- The S3 ledger's record of the origin's users (written by its prepares).
     OR EXISTS(SELECT 1 FROM sessions.session_created_v1_origin_users AS o
          WHERE o.origin_digest = sessions.session_created_v1_origin_digest(p_org, p_ws, p_origin)
            AND o.creator_digest <> sessions.session_created_v1_user_digest(p_org, p_ws, p_user))
     OR sessions.session_created_v1_aliased(p_org, p_ws, p_harness, p_session)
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

-- Erased: a pending or prepared intent is suppressed (raw ids, envelope, lease and batch reference cleared); a
-- retained (quarantined or exhausted) one keeps its state for reconciliation and only its digests.
CREATE FUNCTION sessions.session_created_v1_clear_erased(p_event uuid, p_state text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $clear$
BEGIN
 IF p_state IN ('pending','prepared') THEN
  PERFORM sessions.session_created_v1_suppress(p_event, 'erased');
 ELSIF p_state IN ('quarantined','exhausted') THEN
  UPDATE sessions.session_created_v1_intents
     SET body = NULL, org_id = NULL, workspace_id = NULL, harness = NULL, canonical_session_id = NULL,
         creator_user_id = NULL, origin_id = NULL, last_code = 'erased', updated_at = clock_timestamp()
   WHERE event_id = p_event AND org_id IS NOT NULL;
 END IF;
END $clear$;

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
 v_reconciled integer := 0; v_cursor uuid; v_scan integer; v_page uuid[]; v_xact boolean;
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
  -- A prepared (S3) intent of that era was never witnessed: suppressed, never sent.
  FOR e IN SELECT j.event_id FROM sessions.session_created_v1_intents AS j
    WHERE j.state = 'prepared' AND j.created_at <= v_prev + make_interval(secs => v_gap) ORDER BY j.event_id FOR UPDATE
  LOOP
   PERFORM sessions.session_created_v1_suppress(e.event_id, 'reconcile');
   v_reconciled := v_reconciled + 1;
  END LOOP;
 END IF;
 -- Erasure wins whether or not a witness is available (the early return below must never strand an erased
 -- pending intent with its raw ids and a persisted envelope). Retained intents keep their raw ids for
 -- reconciliation only until the session or its creator is erased. Rows another transaction holds are skipped and
 -- come round again. The page is read without locks; only the erased rows in it are locked (SKIP LOCKED, the
 -- predicate rechecked on the latest version), so the sweep never holds a row a settle or a commit is waiting for
 -- unless it is about to clear it.
 v_scan := v_limit * 4;
 v_page := ARRAY(SELECT j.event_id FROM sessions.session_created_v1_intents AS j
   WHERE j.state IN ('prepared','pending','quarantined','exhausted') AND j.org_id IS NOT NULL
     AND (v_cursor IS NULL OR j.event_id > v_cursor)
   ORDER BY j.event_id LIMIT v_scan);
 FOR e IN
  SELECT j.event_id, j.state
    FROM sessions.session_created_v1_intents AS j
   WHERE j.event_id = ANY(v_page) AND j.state IN ('prepared','pending','quarantined','exhausted') AND j.org_id IS NOT NULL
     AND sessions.session_created_v1_erased(j.org_id, j.workspace_id, j.harness, j.canonical_session_id, j.creator_user_id, j.created_at)
   ORDER BY j.event_id
   FOR UPDATE SKIP LOCKED
 LOOP
  PERFORM sessions.session_created_v1_clear_erased(e.event_id, e.state);
 END LOOP;
 -- One write of the state row: the heartbeat, and the cursor (a short page means the end was reached: the next
 -- claim starts over).
 UPDATE sessions.session_created_v1_state SET sender_heartbeat_at = clock_timestamp(),
   erase_cursor = CASE WHEN cardinality(v_page) < v_scan THEN NULL ELSE v_page[cardinality(v_page)] END WHERE singleton;
 -- Without track_commit_timestamp no SQL-ledger intent can be witnessed; an S3 one already was (its accepted_at is
 -- set when it became pending), so only those are leased.
 v_xact := current_setting('track_commit_timestamp') IS NOT DISTINCT FROM 'on';
 FOR r IN
  SELECT * FROM sessions.session_created_v1_intents AS i
   WHERE i.state = 'pending' AND i.next_attempt_at <= clock_timestamp()
     AND (i.lease_until IS NULL OR i.lease_until <= clock_timestamp())
     AND (v_xact OR i.witness_kind = 's3')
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
   v_ts := CASE WHEN r.witness_kind = 's3' THEN r.accepted_at ELSE sessions.session_created_v1_witness(r.commit_xid) END;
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
 RETURN jsonb_build_object('witness', CASE WHEN v_xact THEN 'on' ELSE 'unavailable' END, 'reconciled', v_reconciled, 'intents', v_out);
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

-- The live start (POST /v1/delivery/live-start; docs/design/session-created-v1.md, "Live provenance"). p =
-- {tenant: {orgId, workspaceId, userId}, originId, sessions: [[harness, sessionId], ...] (1..64)}; the tenant is the
-- route's authenticated identity, never the body's. Records a start for each session whose key has no prior-seen
-- fence and no session_index row (any tenant); the first start wins. Answers {} whatever it recorded, and the route 202,
-- so neither can be used to learn whether an id was seen. Refused while the org's admission is held. Prunes starts
-- older than a day.
CREATE FUNCTION sessions.session_created_v1_live_start(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $live_start$
DECLARE v_org text; v_ws text; v_user text; v_origin text; v_recorded integer := 0; v_s record; v_user_digest text; v_origin_digest text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p) AS x) IS DISTINCT FROM ARRAY['originId','sessions','tenant']
   OR jsonb_typeof(p->'tenant') IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p->'tenant') AS x) IS DISTINCT FROM ARRAY['orgId','userId','workspaceId']
   OR jsonb_typeof(p->'sessions') IS DISTINCT FROM 'array' OR jsonb_array_length(p->'sessions') NOT BETWEEN 1 AND 64
   OR EXISTS(SELECT 1 FROM jsonb_array_elements(p->'sessions') AS e
     WHERE jsonb_typeof(e) IS DISTINCT FROM 'array' OR jsonb_array_length(e) <> 2
       OR jsonb_typeof(e->0) IS DISTINCT FROM 'string' OR jsonb_typeof(e->1) IS DISTINCT FROM 'string'
       OR (e->>0) !~ '^[a-z0-9][a-z0-9._-]{0,63}$' OR char_length(e->>1) NOT BETWEEN 1 AND 255) THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: live start input is malformed';
 END IF;
 v_org := sessions.ingest_identifier(p#>'{tenant,orgId}', false);
 v_ws := sessions.ingest_identifier(p#>'{tenant,workspaceId}', false);
 v_user := sessions.ingest_identifier(p#>'{tenant,userId}', false);
 v_origin := sessions.ingest_identifier(p->'originId', false);
 PERFORM sessions.ingest_org_admission_hold_check(v_org, 'admission');
 v_user_digest := sessions.session_created_v1_user_digest(v_org, v_ws, v_user);
 v_origin_digest := sessions.session_created_v1_origin_digest(v_org, v_ws, v_origin);
 DELETE FROM sessions.session_created_v1_live_starts WHERE key_digest IN (SELECT l.key_digest
   FROM sessions.session_created_v1_live_starts AS l WHERE l.started_at < clock_timestamp() - interval '1 day'
   ORDER BY l.started_at LIMIT 1024);
 FOR v_s IN SELECT DISTINCT e->>0 AS harness, e->>1 AS session_id FROM jsonb_array_elements(p->'sessions') AS e ORDER BY 1, 2
 LOOP
  CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.session_created_v1_seen AS s
    WHERE s.id_digest = sessions.session_created_v1_id_digest(v_s.session_id));
  CONTINUE WHEN sessions.session_created_v1_indexed(v_s.session_id);
  INSERT INTO sessions.session_created_v1_live_starts(key_digest, creator_digest, origin_digest)
  VALUES (sessions.session_created_v1_key_digest(v_org, v_ws, v_s.harness, v_s.session_id), v_user_digest, v_origin_digest)
  ON CONFLICT (key_digest) DO NOTHING;
  IF FOUND THEN v_recorded := v_recorded + 1; END IF;
 END LOOP;
 -- Nothing about what was recorded reaches the caller (the runtime role must not learn whether an id was seen).
 RETURN '{}'::jsonb;
END $live_start$;

-- The S3 ledger's prepare (docs/design/session-created-v1.md, "S3 ledger"), called by the S3 commit after its fence
-- checks and index merge, right before the batch record's pending -> committed CAS (that CAS is the S3 path's commit
-- point). p = {tenant: {orgId, workspaceId, userId}, originId, batchRef, claimToken, sessions, stored}: `sessions`
-- every [harness, sessionId] the batch names, `stored` those this commit stores (not fenced). One transaction: the
-- user's fence lock (every SQL writer's first lock), the prior-seen fences of every named key (labelled unknown), the
-- shared-origin suppression, then a PREPARED intent for each stored key claimed fresh here that is live, not
-- ambiguous, not erased, not in the read-side index and not aliased. A prepared intent is never sent: the sender first
-- reads the batch record (session_created_v1_s3_pending / _s3_resolve). A resumed attempt of the same batch adds its
-- claim token to the intent it prepared before. Answers {prepared, reason}.
CREATE FUNCTION sessions.session_created_v1_prepare(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $prepare$
DECLARE
 v_org text; v_ws text; v_user text; v_origin text; v_ref text; v_token text; v_keys jsonb; v_fresh text[];
 v_complete timestamptz; v_user_digest text; v_origin_digest text; v_prepared integer := 0; v_reason text; c record;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p) AS x)
      IS DISTINCT FROM ARRAY['batchRef','claimToken','originId','sessions','stored','tenant']
   OR jsonb_typeof(p->'tenant') IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p->'tenant') AS x) IS DISTINCT FROM ARRAY['orgId','userId','workspaceId']
   OR jsonb_typeof(p->'batchRef') IS DISTINCT FROM 'string' OR char_length(p->>'batchRef') NOT BETWEEN 1 AND 1024
   OR jsonb_typeof(p->'claimToken') IS DISTINCT FROM 'string' OR (p->>'claimToken') !~ '^[A-Za-z0-9._-]{1,128}$'
   OR jsonb_typeof(p->'sessions') IS DISTINCT FROM 'array' OR jsonb_typeof(p->'stored') IS DISTINCT FROM 'array'
   OR EXISTS(SELECT 1 FROM jsonb_array_elements(p->'sessions' || p->'stored') AS e
     WHERE jsonb_typeof(e) IS DISTINCT FROM 'array' OR jsonb_array_length(e) <> 2
       OR jsonb_typeof(e->0) IS DISTINCT FROM 'string' OR jsonb_typeof(e->1) IS DISTINCT FROM 'string')
   OR EXISTS(SELECT 1 FROM jsonb_array_elements(p->'stored') AS e WHERE NOT (p->'sessions') @> jsonb_build_array(e)) THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: prepare input is malformed';
 END IF;
 v_org := sessions.ingest_identifier(p#>'{tenant,orgId}', false);
 v_ws := sessions.ingest_identifier(p#>'{tenant,workspaceId}', false);
 v_user := sessions.ingest_identifier(p#>'{tenant,userId}', false);
 v_origin := sessions.ingest_identifier(p->'originId', false);
 v_ref := p->>'batchRef'; v_token := p->>'claimToken';
 PERFORM sessions.ingest_lock_fences(v_org, v_ws, v_user);
 v_keys := sessions.session_created_v1_batch_keys(v_org, v_ws, v_user, p->'sessions', '[]'::jsonb);
 v_fresh := sessions.session_created_v1_observe(v_keys, 'unknown');
 v_origin_digest := sessions.session_created_v1_origin_digest(v_org, v_ws, v_origin);
 v_user_digest := sessions.session_created_v1_user_digest(v_org, v_ws, v_user);
 -- Who uploads from this origin (the SQL ledger's ingest_batches has no S3 rows): another user on it proves neither.
 INSERT INTO sessions.session_created_v1_origin_users(origin_digest, creator_digest) VALUES (v_origin_digest, v_user_digest)
 ON CONFLICT DO NOTHING;
 PERFORM sessions.session_created_v1_suppress(i.event_id, 'shared_origin')
    FROM sessions.session_created_v1_intents AS i
   WHERE i.origin_digest = v_origin_digest AND i.state IN ('pending','prepared') AND i.creator_user_id IS DISTINCT FROM v_user;
 -- A resumed attempt: the intent an earlier attempt of this same batch prepared gains this attempt's token, so
 -- whichever attempt's CAS lands witnesses it.
 UPDATE sessions.session_created_v1_intents AS i SET s3_tokens = i.s3_tokens || v_token, updated_at = clock_timestamp()
  WHERE i.state = 'prepared' AND i.s3_batch_ref = v_ref AND i.origin_digest = v_origin_digest AND i.creator_user_id = v_user
    AND NOT (v_token = ANY(i.s3_tokens));
 SELECT history_complete_at INTO v_complete FROM sessions.session_created_v1_state WHERE singleton;
 v_reason := CASE WHEN v_complete IS NULL THEN 'history_incomplete'
                  WHEN v_keys IS NULL OR jsonb_array_length(p->'stored') = 0 THEN 'no_sessions'
                  WHEN cardinality(v_fresh) = 0 THEN 'prior_seen'
                  WHEN v_org = '' OR v_ws = '' OR v_user = '' THEN 'identity_incomplete'
                  WHEN NOT EXISTS(SELECT 1 FROM unnest(v_fresh) AS f(key_digest)
                    WHERE sessions.session_created_v1_live(f.key_digest, v_user_digest)) THEN 'not_live'
                  WHEN EXISTS(SELECT 1 FROM sessions.session_created_v1_origin_users AS o
                    WHERE o.origin_digest = v_origin_digest AND o.creator_digest <> v_user_digest) THEN 'shared_origin'
                  WHEN EXISTS(SELECT 1 FROM sessions.upload_resets AS r
                    WHERE r.org_id = v_org AND r.workspace_id = v_ws AND r.user_id = v_user AND r.reset_at < v_complete) THEN 'reset_before_cutover' END;
 IF v_reason IS NULL THEN
  FOR c IN
   SELECT DISTINCT e->>0 AS harness, e->>1 AS session_id,
          sessions.session_created_v1_key_digest(v_org, v_ws, e->>0, e->>1) AS key_digest,
          sessions.session_created_v1_id_digest(e->>1) AS id_digest
     FROM jsonb_array_elements(p->'stored') AS e
    WHERE coalesce(e->>1, '') <> '' AND sessions.session_created_v1_key_digest(v_org, v_ws, e->>0, e->>1) = ANY(v_fresh)
    ORDER BY 4
  LOOP
   CONTINUE WHEN c.harness = '';
   CONTINUE WHEN NOT sessions.session_created_v1_live(c.key_digest, v_user_digest);
   CONTINUE WHEN EXISTS(SELECT 1 FROM sessions.session_created_v1_seen AS s WHERE s.id_digest = c.id_digest AND s.ambiguous);
   CONTINUE WHEN sessions.session_created_v1_erased(v_org, v_ws, c.harness, c.session_id, v_user, 'infinity');
   -- The S3 path's prior-seen record for disabled periods: the read-side index, in any tenant (no seen trigger fires
   -- on S3 commits, and Relaygate keys access by the id alone).
   CONTINUE WHEN sessions.session_created_v1_indexed(c.session_id);
   CONTINUE WHEN sessions.session_created_v1_aliased(v_org, v_ws, c.harness, c.session_id);
   INSERT INTO sessions.session_created_v1_intents
     (event_id, key_digest, id_digest, origin_digest, org_id, workspace_id, harness, canonical_session_id, creator_user_id,
      origin_id, attribution, source, witness_kind, commit_xid, state, s3_batch_ref, s3_tokens)
   VALUES (gen_random_uuid(), c.key_digest, c.id_digest, v_origin_digest, v_org, v_ws, c.harness, c.session_id, v_user,
      v_origin, 'verified', 'live', 's3', NULL, 'prepared', v_ref, ARRAY[v_token])
   ON CONFLICT (key_digest) DO NOTHING;
   IF FOUND THEN
    v_prepared := v_prepared + 1;
    UPDATE sessions.session_created_v1_seen SET provenance = 'live' WHERE id_digest = c.id_digest AND provenance = 'unknown';
   END IF;
  END LOOP;
 END IF;
 RETURN jsonb_build_object('prepared', v_prepared, 'reason', sessions.session_created_v1_public_reason(v_reason, v_prepared));
END $prepare$;

-- Prepared (S3) intents for the sender to resolve, oldest first: p = {limit 1..100, minAgeSeconds 0..3600}. Answers
-- {intents: [{eventId, batchRef, tokens, ageSeconds}]}. Reads only; the resolve locks.
CREATE FUNCTION sessions.session_created_v1_s3_pending(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $pending_witness$
DECLARE v_limit integer; v_min integer;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p) AS x) IS DISTINCT FROM ARRAY['limit','minAgeSeconds']
   OR jsonb_typeof(p->'limit') IS DISTINCT FROM 'number' OR jsonb_typeof(p->'minAgeSeconds') IS DISTINCT FROM 'number' THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: s3 pending input is malformed';
 END IF;
 v_limit := (p->>'limit')::integer; v_min := (p->>'minAgeSeconds')::integer;
 IF v_limit NOT BETWEEN 1 AND 100 OR v_min NOT BETWEEN 0 AND 3600 THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: s3 pending input is out of range';
 END IF;
 RETURN jsonb_build_object('intents', coalesce((SELECT jsonb_agg(jsonb_build_object('eventId', i.event_id::text,
     'batchRef', i.s3_batch_ref, 'tokens', to_jsonb(i.s3_tokens),
     'ageSeconds', floor(extract(epoch FROM clock_timestamp() - i.created_at))::bigint) ORDER BY i.created_at, i.event_id)
   FROM (SELECT * FROM sessions.session_created_v1_intents AS j
          WHERE j.state = 'prepared' AND j.created_at <= clock_timestamp() - make_interval(secs => v_min)
          ORDER BY j.created_at, j.event_id LIMIT v_limit) AS i), '[]'::jsonb));
END $pending_witness$;

-- The S3 witness. p = {eventId, outcome, claimToken, acceptedAt, reason}:
--   committed  the batch record is committed under claimToken (one of the intent's tokens); acceptedAt is that
--              committed version's LastModified (RFC 3339 UTC), assigned by the object store when the CAS landed. It
--              must fall between 5 minutes before the intent was prepared and 5 minutes from now (clock skew), else the
--              intent is suppressed (witness_invalid). The intent becomes pending with that accepted_at, its batch
--              reference cleared.
--   void       the batch never committed under the intent's tokens: reason superseded (committed under another
--              token), missing (no record) or uncommitted (still pending past the claim's lifetime). Suppressed.
-- Only a prepared intent changes. Answers {resolved: bool, state}.
CREATE FUNCTION sessions.session_created_v1_s3_resolve(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $resolve_witness$
DECLARE r sessions.session_created_v1_intents%ROWTYPE; v_at timestamptz;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF jsonb_typeof(p) IS DISTINCT FROM 'object'
   OR (SELECT array_agg(x ORDER BY x) FROM jsonb_object_keys(p) AS x)
      IS DISTINCT FROM ARRAY['acceptedAt','claimToken','eventId','outcome','reason']
   OR jsonb_typeof(p->'eventId') IS DISTINCT FROM 'string' OR (p->>'eventId') !~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
   OR (p->>'outcome') NOT IN ('committed','void')
   OR ((p->>'outcome') = 'committed' AND (jsonb_typeof(p->'claimToken') IS DISTINCT FROM 'string'
        OR jsonb_typeof(p->'acceptedAt') IS DISTINCT FROM 'string'
        OR (p->>'acceptedAt') !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z$'
        OR jsonb_typeof(p->'reason') IS DISTINCT FROM 'null'))
   OR ((p->>'outcome') = 'void' AND (jsonb_typeof(p->'claimToken') IS DISTINCT FROM 'null'
        OR jsonb_typeof(p->'acceptedAt') IS DISTINCT FROM 'null'
        OR (p->>'reason') IS NULL OR (p->>'reason') NOT IN ('superseded','missing','uncommitted'))) THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: s3 resolve input is malformed';
 END IF;
 SELECT * INTO r FROM sessions.session_created_v1_intents WHERE event_id = (p->>'eventId')::uuid FOR UPDATE;
 IF NOT FOUND OR r.state <> 'prepared' THEN
  RETURN jsonb_build_object('resolved', false, 'state', r.state);
 END IF;
 IF p->>'outcome' = 'void' THEN
  PERFORM sessions.session_created_v1_suppress(r.event_id, p->>'reason');
  RETURN jsonb_build_object('resolved', true, 'state', 'suppressed');
 END IF;
 IF NOT ((p->>'claimToken') = ANY(r.s3_tokens)) THEN
  PERFORM sessions.session_created_v1_suppress(r.event_id, 'superseded');
  RETURN jsonb_build_object('resolved', true, 'state', 'suppressed');
 END IF;
 v_at := (p->>'acceptedAt')::timestamptz;
 IF v_at < r.created_at - interval '5 minutes' OR v_at > clock_timestamp() + interval '5 minutes' THEN
  PERFORM sessions.session_created_v1_suppress(r.event_id, 'witness_invalid');
  RETURN jsonb_build_object('resolved', true, 'state', 'suppressed');
 END IF;
 UPDATE sessions.session_created_v1_intents SET state = 'pending', accepted_at = v_at, s3_batch_ref = NULL, s3_tokens = NULL,
   next_attempt_at = clock_timestamp(), updated_at = clock_timestamp() WHERE event_id = r.event_id;
 RETURN jsonb_build_object('resolved', true, 'state', 'pending');
END $resolve_witness$;

-- Erase flows touch the intents (docs/design/session-created-v1.md, "Erase flows touch the intents"): an erasure
-- clears every matching intent in the eraser's own transaction, sender or no sender. NULL harness/session matches every
-- session of the creator; NULL creator any creator; p_since: only intents created at or before it (a reset).
CREATE FUNCTION sessions.session_created_v1_erase_matching(p_org text, p_ws text, p_harness text, p_session text, p_user text, p_since timestamptz) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $erase_matching$
DECLARE e record;
BEGIN
 FOR e IN
  SELECT j.event_id, j.state FROM sessions.session_created_v1_intents AS j
   WHERE j.org_id = p_org AND j.workspace_id = p_ws AND j.state IN ('prepared','pending','quarantined','exhausted')
     AND (p_session IS NULL OR j.canonical_session_id = p_session) AND (p_harness IS NULL OR j.harness = p_harness)
     AND (p_user IS NULL OR j.creator_user_id = p_user) AND (p_since IS NULL OR j.created_at <= p_since)
   ORDER BY j.event_id FOR UPDATE
 LOOP
  PERFORM sessions.session_created_v1_clear_erased(e.event_id, e.state);
 END LOOP;
END $erase_matching$;
CREATE FUNCTION sessions.session_created_v1_erase_fenced() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $erase_fenced$
BEGIN
 PERFORM sessions.session_created_v1_erase_matching(n.org_id, n.workspace_id, n.source, n.session_id, NULL, NULL)
    FROM (SELECT DISTINCT org_id, workspace_id, source, session_id FROM new_rows) AS n;
 RETURN NULL;
END $erase_fenced$;
CREATE FUNCTION sessions.session_created_v1_erase_deselected() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $erase_deselected$
BEGIN
 PERFORM sessions.session_created_v1_erase_matching(n.org_id, n.workspace_id, n.source, n.session_id, n.user_id, NULL)
    FROM (SELECT DISTINCT org_id, workspace_id, source, session_id, user_id FROM new_rows) AS n;
 RETURN NULL;
END $erase_deselected$;
CREATE FUNCTION sessions.session_created_v1_erase_user() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $erase_user$
BEGIN
 PERFORM sessions.session_created_v1_erase_matching(n.org_id, n.workspace_id, NULL, NULL, n.user_id, NULL)
    FROM (SELECT DISTINCT org_id, workspace_id, user_id FROM new_rows) AS n;
 RETURN NULL;
END $erase_user$;
CREATE FUNCTION sessions.session_created_v1_erase_reset() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $erase_reset$
BEGIN
 PERFORM sessions.session_created_v1_erase_matching(n.org_id, n.workspace_id, NULL, NULL, n.user_id, n.reset_at)
    FROM (SELECT org_id, workspace_id, user_id, max(reset_at) AS reset_at FROM new_rows GROUP BY 1, 2, 3) AS n;
 RETURN NULL;
END $erase_reset$;
CREATE TRIGGER session_created_v1_erase_fence_insert AFTER INSERT ON sessions.session_erasure_fences
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_erase_fenced();
CREATE TRIGGER session_created_v1_erase_deletion_insert AFTER INSERT ON sessions.upload_deletions
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_erase_deselected();
CREATE TRIGGER session_created_v1_erase_deletion_update AFTER UPDATE ON sessions.upload_deletions
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_erase_deselected();
CREATE TRIGGER session_created_v1_erase_user_insert AFTER INSERT ON sessions.operator_user_erasures
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_erase_user();
CREATE TRIGGER session_created_v1_erase_reset_insert AFTER INSERT ON sessions.upload_resets
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_erase_reset();
CREATE TRIGGER session_created_v1_erase_reset_update AFTER UPDATE ON sessions.upload_resets
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sessions.session_created_v1_erase_reset();

-- Owner only (granted to no role). The paged cutover: each call backfills ONE page of at most p_limit historical keys
-- into the seen fence (labelled backfill) and answers where it stands; call it until it answers complete. The pages
-- walk six sources in turn, each in key order: stored revisions, claimed ownership, deselections, erase fences, the
-- read-side pointer index, and that index's canonical aliases. History is complete (and minting can start) only
-- after the call that finishes the last source.
-- The watermark is this migration's own commit: CREATE TRIGGER above took SHARE ROW EXCLUSIVE on
-- sessions.ingest_record_revisions, so every writer in flight finished before it, and every revision stored or deleted
-- after it fired a seen trigger, whichever page the cutover is on. A row added behind the cursor in the other sources
-- (a claim, a deselection, an erase fence, an index row) is checked again at mint time anyway (ownership, erasure,
-- the index), so no page can miss what matters. A reset before the cutover keeps its user from minting at all.
-- Answers {complete, historyCompleteAt?, phase, page, backfilled, alreadyComplete}. Idempotent; never un-completes.
CREATE FUNCTION sessions.session_created_v1_cutover(p_limit integer) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $cutover$
DECLARE
 v_done timestamptz; v_phase smallint; v_after jsonb; v_triggers integer; v_page jsonb; v_n integer; v_new integer := 0;
 v_total bigint;
 v_src text[] := ARRAY[
  'SELECT DISTINCT org_id, workspace_id, source, session_id, user_id FROM sessions.ingest_record_revisions WHERE session_id IS NOT NULL',
  'SELECT DISTINCT org_id, workspace_id, source, session_id, user_id FROM sessions.ingest_session_ownership',
  'SELECT DISTINCT org_id, workspace_id, source, session_id, user_id FROM sessions.upload_deletions',
  'SELECT DISTINCT org_id, workspace_id, source, session_id, NULL::text FROM sessions.session_erasure_fences',
  'SELECT DISTINCT org_id, workspace_id, harness, session_id, NULL::text FROM sessions.session_index',
  'SELECT DISTINCT org_id, workspace_id, harness, canonical_session_id, NULL::text FROM sessions.session_index WHERE canonical_session_id IS NOT NULL'];
BEGIN
 IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000000 THEN
  RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session.created.v1: cutover page size is out of range (1..1000000)';
 END IF;
 SELECT history_complete_at, cutover_phase, cutover_after INTO v_done, v_phase, v_after
   FROM sessions.session_created_v1_state WHERE singleton FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'session.created.v1: state row missing'; END IF;
 IF v_done IS NOT NULL THEN
  RETURN jsonb_build_object('complete', true, 'historyCompleteAt', v_done, 'alreadyComplete', true);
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
 IF v_phase <= 6 THEN
  EXECUTE format('SELECT jsonb_agg(jsonb_build_array(o, w, h, s, u) ORDER BY o, w, h, s, coalesce(u, %L)) FROM ('
    'SELECT o, w, h, s, u FROM (%s) AS q(o, w, h, s, u) WHERE s <> %L AND ($1 IS NULL OR '
    '(o, w, h, s, coalesce(u, %L)) > ($1->>0, $1->>1, $1->>2, $1->>3, coalesce($1->>4, %L))) '
    'ORDER BY o, w, h, s, coalesce(u, %L) LIMIT $2) AS t', '', v_src[v_phase], '', '', '', '')
   INTO v_page USING v_after, p_limit;
  v_n := coalesce(jsonb_array_length(v_page), 0);
  IF v_n > 0 THEN
   v_new := cardinality(sessions.session_created_v1_observe(v_page, 'backfill'));
  END IF;
  IF v_n < p_limit THEN
   v_phase := v_phase + 1; v_after := NULL;
  ELSE
   v_after := v_page->(v_n - 1);
  END IF;
 END IF;
 UPDATE sessions.session_created_v1_state SET backfilled = backfilled + v_new, cutover_phase = v_phase, cutover_after = v_after,
   history_complete_at = CASE WHEN v_phase > 6 THEN clock_timestamp() END
  WHERE singleton RETURNING history_complete_at, backfilled INTO v_done, v_total;
 RETURN jsonb_build_object('complete', v_done IS NOT NULL, 'historyCompleteAt', v_done, 'phase', v_phase,
   'page', coalesce(v_n, 0), 'backfilled', v_total, 'alreadyComplete', false);
END $cutover$;

REVOKE ALL ON FUNCTION sessions.session_created_v1_intent_guard(),
  sessions.session_created_v1_hmac(text),
  sessions.session_created_v1_id_digest(text),
  sessions.session_created_v1_key_digest(text,text,text,text),
  sessions.session_created_v1_user_digest(text,text,text),
  sessions.session_created_v1_origin_digest(text,text,text),
  sessions.session_created_v1_digests(jsonb),
  sessions.session_created_v1_mark(jsonb),
  sessions.session_created_v1_observe(jsonb,text),
  sessions.session_created_v1_suppress(uuid,text),
  sessions.session_created_v1_erased(text,text,text,text,text,timestamptz),
  sessions.session_created_v1_record_seen(),
  sessions.session_created_v1_record_deleted(),
  sessions.session_created_v1_record_claim(),
  sessions.session_created_v1_batch_keys(text,text,text,jsonb,jsonb),
  sessions.session_created_v1_live(text,text),
  sessions.session_created_v1_public_reason(text,integer),
  sessions.session_created_v1_indexed(text),
  sessions.ingest_commit_batch_session_created_v1(jsonb),
  sessions.session_created_v1_aliased(text,text,text,text),
  sessions.session_created_v1_contested(text,text,text,text,text,text),
  sessions.session_created_v1_witness(xid8),
  sessions.session_created_v1_clear_erased(uuid,text),
  sessions.session_created_v1_claim(jsonb),
  sessions.session_created_v1_settle(jsonb),
  sessions.session_created_v1_live_start(jsonb),
  sessions.session_created_v1_prepare(jsonb),
  sessions.session_created_v1_s3_pending(jsonb),
  sessions.session_created_v1_s3_resolve(jsonb),
  sessions.session_created_v1_erase_matching(text,text,text,text,text,timestamptz),
  sessions.session_created_v1_erase_fenced(),
  sessions.session_created_v1_erase_deselected(),
  sessions.session_created_v1_erase_user(),
  sessions.session_created_v1_erase_reset(),
  sessions.session_created_v1_cutover(integer)
 FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_commit_batch_session_created_v1(jsonb),
  sessions.session_created_v1_claim(jsonb),
  sessions.session_created_v1_settle(jsonb),
  sessions.session_created_v1_live_start(jsonb),
  sessions.session_created_v1_prepare(jsonb),
  sessions.session_created_v1_s3_pending(jsonb),
  sessions.session_created_v1_s3_resolve(jsonb)
 TO bulls96_session_ingest;
