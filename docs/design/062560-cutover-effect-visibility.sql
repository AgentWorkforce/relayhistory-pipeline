-- DESIGN FOR REVIEW: slot 20261105062560 (reserved by layered-sessions-pipeline, ref 84614053c9ad). NOT a migration
-- yet. It lives under docs/design so no schema build applies it. Landing it means moving it to
-- supabase/migrations/20261105062560_cutover_effect_visibility.sql with the function-boundary sync and role-verify
-- changes listed at the end. No real grant or apply.
--
-- W2 (docs/design/org-bridge-gate.md): the SQL visibility decision for an enrolled org's canonical effects, as the
-- drain publishes them and the readers ask.
--
-- One row per effect, keyed (effect_org, chunk_key): the chunk key the WRITER produced for that (stage, session)
-- write (writeGroups' parts[].chunkKey, a write or a replay). That is the only trusted chunk-to-effect mapping; readers
-- bind by chunk key alone (design F2).
--
-- Generation: the publish records SQL's OWN generation of the session, read under the org key EXCLUSIVE:
--   epoch  = sessions.ingest_fence_versions.epoch for (org, workspace, user, origin, source, session), absent = 0;
--   resets = the count of sessions.upload_resets for (org, workspace, user).
-- The verdict re-reads the same two sources. Any move past the recorded values makes the effect `stale` (refused).
-- The S3 fence's generation is not compared: its numbers are not guaranteed to equal SQL's.
--
-- Revocation: any 062340 erasure-history row of the org whose xid is not visible in the effect's publish snapshot
-- (committed after the publish) gives `revoked`. This is org-scoped until scope columns exist (option ii).
--
-- Precedence in the verdict: absent > revoked > stale > pending > ineligible > visible. Missing, unreadable or ambiguous evidence never
-- answers visible.
--
-- No org_id column and no ingest_/upload_ prefix, so the lazy-begin bootstrap scans ignore the table.

CREATE TABLE IF NOT EXISTS sessions.cutover_effects (
  effect_org      text        NOT NULL,
  chunk_key       text        NOT NULL,
  kind            text        NOT NULL CHECK (kind IN ('drain', 'direct')),
  effect_digest   text        NOT NULL CHECK (effect_digest ~ '^[0-9a-f]{64}$'),
  -- The session the effect wrote (raw, for the generation lookup) and its key (sessionKeyHash, for readers).
  workspace_id    text        NOT NULL,
  user_id         text        NOT NULL,
  origin_id       text        NOT NULL,
  source          text        NOT NULL,
  session_id      text        NOT NULL,
  session_key     text        NOT NULL CHECK (session_key ~ '^[0-9a-f]{32}$'),
  gen_epoch       bigint      NOT NULL CHECK (gen_epoch >= 0),
  gen_resets      bigint      NOT NULL CHECK (gen_resets >= 0),
  published_snapshot pg_snapshot NOT NULL,
  published_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
  -- Two steps (lander 69395907d8b3): the publish inserts the row PENDING. It is served only once the writer's own
  -- commit (the direct batch's pending-to-committed, or the drain's marker) flips it. A writer that crashes between
  -- the two leaves it pending, which means unserved.
  committed_at    timestamptz,
  -- Direct writes (design 2c, sessions-s3-admission-fence): the claim attempt that prepared the row, and the
  -- commit-bound eligibility the writer recorded at activation. A group its commit found fenced is `ineligible`:
  -- never served, durable across a lost acknowledgment. NULL for drain effects.
  attempt_token   uuid,
  eligible        boolean,
  -- Direct claims only (lander 808c0baeb756): the claim's attestation, immutable once prepared.
  --   attempt_seq, the claim's monotonic attempt (CAS on cutover_batch_attempts);
  --   chunk_sha, the chunk's sha256;
  --   claim_epoch and claim_resets, the claim's S3 fence generation for this group (BatchDoc epochs/resets);
  --   fence_instance, the S3 fence instance the claim read;
  --   applied_row_ids, the 062340 row_id of every history row the S3 fence (fence_instance) had APPLIED when the claim
  --     read it: per-effect enumeration, so several effects sharing one xid each need their own id. Independent of
  --     order and holes, and idempotent under retried mirrors (ids are unique).
  attempt_seq     bigint,
  chunk_sha       text CHECK (chunk_sha IS NULL OR chunk_sha ~ '^[0-9a-f]{64}$'),
  claim_epoch     bigint,
  claim_resets    bigint,
  fence_instance  text,
  applied_row_ids bigint[],
  PRIMARY KEY (effect_org, chunk_key)
);

-- FORWARD HISTORY COLUMN (lander 70ed13b38592): a durable, immutable per-row id on 062340's history, so the replay
-- barrier enumerates erasure EFFECTS (several may share one xid). Owner of this change: proposed to ride in 062560,
-- reviewed by 062340's owner (to be confirmed by Pipeline).
-- No backfill, ON PURPOSE: rows written before this migration keep row_id NULL, meaning UNIDENTIFIED. Assigning them
-- ids would not make any mirror's applied evidence cover them. The barrier refuses (refused_unidentified) whenever
-- an unidentified row falls inside a claim's window, so old history stays fail-closed through rollout. Only a hold
-- installed after this migration (all of its window identified) can certify direct claims.
-- ADD COLUMN without a default rewrites no row and fires no UPDATE trigger, so 062340's insert-only guard holds.
CREATE SEQUENCE IF NOT EXISTS sessions.ingest_org_erasure_history_row_id_seq;
ALTER TABLE sessions.ingest_org_erasure_history ADD COLUMN IF NOT EXISTS row_id bigint;
ALTER TABLE sessions.ingest_org_erasure_history ALTER COLUMN row_id SET DEFAULT nextval('sessions.ingest_org_erasure_history_row_id_seq');
CREATE UNIQUE INDEX IF NOT EXISTS ingest_org_erasure_history_row_id ON sessions.ingest_org_erasure_history (row_id) WHERE row_id IS NOT NULL;

-- Direct claim attempts per batch (lander eaf9823bf713): a MONOTONIC sequence, advanced only by CAS. An attempt is
-- current only while no successor exists. Token inequality alone is not ordering, so the sequence is the order.
CREATE TABLE IF NOT EXISTS sessions.cutover_batch_attempts (
  effect_org    text   NOT NULL,
  batch_digest  text   NOT NULL CHECK (batch_digest ~ '^[0-9a-f]{64}$'),
  attempt_seq   bigint NOT NULL CHECK (attempt_seq >= 1),
  attempt_token uuid   NOT NULL,
  PRIMARY KEY (effect_org, batch_digest)
);
ALTER TABLE sessions.cutover_batch_attempts ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.cutover_batch_attempts FROM PUBLIC;

-- Register a direct claim attempt: CAS from `p_predecessor` (NULL for the first) to (`p_seq`, `p_token`). It answers
-- current, refused_stale (a successor exists, or the predecessor does not match), or refused_conflict (the same seq
-- under another token). Idempotent for the same (seq, token).
CREATE OR REPLACE FUNCTION sessions.cutover_attempt_register(p_org text, p_batch_digest text, p_seq bigint, p_token uuid, p_predecessor uuid)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE cur sessions.cutover_batch_attempts%ROWTYPE;
BEGIN
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO cur FROM sessions.cutover_batch_attempts a WHERE a.effect_org = p_org AND a.batch_digest = p_batch_digest FOR UPDATE;
  IF NOT FOUND THEN
    IF p_predecessor IS NOT NULL OR p_seq <> 1 THEN RETURN 'refused_stale'; END IF;
    INSERT INTO sessions.cutover_batch_attempts VALUES (p_org, p_batch_digest, p_seq, p_token);
    RETURN 'current';
  END IF;
  IF cur.attempt_seq = p_seq THEN RETURN CASE WHEN cur.attempt_token = p_token THEN 'current' ELSE 'refused_conflict' END; END IF;
  IF p_seq <> cur.attempt_seq + 1 OR p_predecessor IS DISTINCT FROM cur.attempt_token THEN RETURN 'refused_stale'; END IF;
  UPDATE sessions.cutover_batch_attempts SET attempt_seq = p_seq, attempt_token = p_token WHERE effect_org = p_org AND batch_digest = p_batch_digest;
  RETURN 'current';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_attempt_register(text, text, bigint, uuid, uuid) FROM PUBLIC;
ALTER TABLE sessions.cutover_effects ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.cutover_effects FROM PUBLIC;

-- SQL's current generation of one session (the source the publish records and the verdict re-reads).
CREATE OR REPLACE FUNCTION sessions.cutover_effect_generation(
  p_org text, p_workspace text, p_user text, p_origin text, p_source text, p_session text,
  OUT epoch bigint, OUT resets bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT coalesce((SELECT v.epoch FROM sessions.ingest_fence_versions v
                     WHERE v.org_id = p_org AND v.workspace_id = p_workspace AND v.user_id = p_user
                       AND v.origin_id = p_origin AND v.source = p_source AND v.session_id = p_session), 0),
         (SELECT count(*) FROM sessions.upload_resets r
            WHERE r.org_id = p_org AND r.workspace_id = p_workspace AND r.user_id = p_user)
$$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_generation(text, text, text, text, text, text) FROM PUBLIC;

-- The EXCLUSIVE-key publish. Answers, in this order:
--   refused_released    no live hold for the org;
--   refused_erased      an erasure committed after the bound export snapshot;
--   refused_conflict    the chunk key is already bound to a DIFFERENT effect (kind, digest, session or generation);
--                       the existing row is unchanged;
--   visible             a new PENDING row, or an identical re-publish (replay-safe: the row, its snapshot and its
--                       commit state unchanged). "visible" here means admitted; the verdict serves the row only once committed.
CREATE OR REPLACE FUNCTION sessions.cutover_effect_publish(
  p_org text, p_chunk_key text, p_kind text, p_digest text,
  p_workspace text, p_user text, p_origin text, p_source text, p_session text, p_session_key text,
  p_bound pg_snapshot, p_attempt_token uuid DEFAULT NULL)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  g record;
  att sessions.cutover_batch_attempts%ROWTYPE;
  cur sessions.cutover_effects%ROWTYPE;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  -- EXCLUSIVE: waits for every in-flight write to any of the 15 erasure sources (their capture triggers hold it SHARED).
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  IF NOT EXISTS (SELECT 1 FROM sessions.ingest_org_admission_holds h WHERE h.held_org = p_org AND h.state <> 'released') THEN
    RETURN 'refused_released';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_bound)) THEN
    RETURN 'refused_erased';
  END IF;
  -- This entry point is the DRAIN's: a direct write uses cutover_direct_prepare (its claim attestation and replay
  -- barrier). A direct kind here, or an attempt token on a drain effect, refuses. The drain's erase coverage is the
  -- bound export snapshot: the export took SQL's own verdict in it.
  IF p_kind <> 'drain' THEN RETURN 'refused_stale'; END IF;
  IF p_attempt_token IS NOT NULL THEN RETURN 'refused_conflict'; END IF;
  -- SQL's generation now, recorded with the row. A disable or reset between the caller's write and this publish is an
  -- erasure-source write, so it is in the history after the bound (refused_erased above). Movement after the publish
  -- makes the effect stale in the verdict. The caller (S3-side) never supplies SQL's numbers.
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, p_workspace, p_user, p_origin, p_source, p_session);
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF FOUND THEN
    IF cur.kind = p_kind AND cur.effect_digest = p_digest AND cur.workspace_id = p_workspace AND cur.user_id = p_user
       AND cur.origin_id = p_origin AND cur.source = p_source AND cur.session_id = p_session AND cur.session_key = p_session_key
       AND cur.gen_epoch = g.epoch AND cur.gen_resets = g.resets AND cur.attempt_token IS NOT DISTINCT FROM p_attempt_token THEN
      RETURN 'visible';
    END IF;
    -- Immutable attribution: a chunk key once bound is never rebound, not even by a successor attempt.
    RETURN 'refused_conflict';
  END IF;
  INSERT INTO sessions.cutover_effects VALUES (p_org, p_chunk_key, p_kind, p_digest, p_workspace, p_user, p_origin, p_source,
    p_session, p_session_key, g.epoch, g.resets, pg_current_snapshot(), clock_timestamp(), NULL, p_attempt_token, NULL,
    NULL, NULL, NULL, NULL, NULL, NULL);
  RETURN 'visible';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_publish(text, text, text, text, text, text, text, text, text, text, pg_snapshot, uuid) FROM PUBLIC;

-- The writer's commit (activation) of a published effect, for the exact binding (org, chunk key, digest, attempt).
-- `p_eligible` is the writer's commit-bound evidence for THIS effect: false when its commit found the group fenced
-- (re-armed). The first commit records it durably, so a retry after a lost acknowledgment reads it back.
-- Every call, idempotent ones included, re-checks revocation and generation. Answers:
--   committed          committed (or already committed) and eligible;
--   ineligible         committed as fenced: never served;
--   absent             no such row;
--   refused_conflict   another digest, another attempt, or eligibility contradicting the recorded one;
--   refused_stale      a direct effect whose attempt is no longer the batch's current one;
--   refused_erased     an erasure committed after the publish (a revoked effect is never committed);
--   refused_generation SQL's generation of the session moved since the publish.
CREATE OR REPLACE FUNCTION sessions.cutover_effect_commit(p_org text, p_chunk_key text, p_digest text, p_eligible boolean, p_attempt_token uuid DEFAULT NULL)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  cur sessions.cutover_effects%ROWTYPE;
  att sessions.cutover_batch_attempts%ROWTYPE;
  g record;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF NOT FOUND THEN RETURN 'absent'; END IF;
  -- The DRAIN's commit: a direct effect is activated only through cutover_direct_activate.
  IF cur.kind <> 'drain' OR cur.effect_digest <> p_digest OR p_attempt_token IS NOT NULL THEN RETURN 'refused_conflict'; END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, cur.published_snapshot)) THEN
    RETURN 'refused_erased';
  END IF;
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id);
  IF g.epoch <> cur.gen_epoch OR g.resets <> cur.gen_resets THEN RETURN 'refused_generation'; END IF;
  IF cur.committed_at IS NOT NULL THEN
    IF cur.eligible IS DISTINCT FROM p_eligible THEN RETURN 'refused_conflict'; END IF;
    RETURN CASE WHEN cur.eligible THEN 'committed' ELSE 'ineligible' END;
  END IF;
  UPDATE sessions.cutover_effects SET committed_at = clock_timestamp(), eligible = p_eligible WHERE effect_org = p_org AND chunk_key = p_chunk_key;
  RETURN CASE WHEN p_eligible THEN 'committed' ELSE 'ineligible' END;
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_commit(text, text, text, boolean, uuid) FROM PUBLIC;

-- The batched, read-only verdict for one read scope. One row per requested chunk key, in a closed state set:
--   absent  no effect row for (org, chunk key): another org's key, a direct batch's chunk, or unpublished;
--   revoked an erasure-history row of the org committed after the publish snapshot;
--   stale   SQL's current generation of the effect's session moved past the recorded one;
--   pending published, not yet committed by its writer (including a writer that crashed before its commit);
--   ineligible committed as fenced by the writer's commit evidence (a mixed batch's fenced group);
--   visible otherwise (committed).
-- It writes nothing and returns no tenant data beyond the state, the kind and the session key of the caller's own
-- org's rows.
CREATE OR REPLACE FUNCTION sessions.cutover_effect_verdict(p_org text, p_chunk_keys text[])
RETURNS TABLE (chunk_key text, state text, kind text, session_key text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT k.key,
         CASE
           WHEN e.chunk_key IS NULL THEN 'absent'
           WHEN EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h
                         WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, e.published_snapshot)) THEN 'revoked'
           WHEN (SELECT g.epoch <> e.gen_epoch OR g.resets <> e.gen_resets
                   FROM sessions.cutover_effect_generation(p_org, e.workspace_id, e.user_id, e.origin_id, e.source, e.session_id) g) THEN 'stale'
           WHEN e.committed_at IS NULL THEN 'pending'
           WHEN e.eligible IS NOT TRUE THEN 'ineligible'
           WHEN e.kind = 'direct' AND NOT EXISTS (SELECT 1 FROM sessions.cutover_batch_attempts a
                  WHERE a.effect_org = p_org AND a.batch_digest = e.effect_digest AND a.attempt_token = e.attempt_token) THEN 'stale'
           ELSE 'visible'
         END,
         e.kind, e.session_key
    FROM unnest(p_chunk_keys) AS k(key)
    LEFT JOIN sessions.cutover_effects e ON e.effect_org = p_org AND e.chunk_key = k.key
$$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_verdict(text, text[]) FROM PUBLIC;

-- PROPOSED GRANTS (for Pipeline's review of the bulls96_read_api contract; not applied anywhere):
GRANT EXECUTE ON FUNCTION sessions.cutover_effect_verdict(text, text[]) TO bulls96_read_api;
-- The publisher role is TO BE CONFIRMED: the drain connects for the publish only. Proposed: bulls96_session_ingest.
GRANT EXECUTE ON FUNCTION sessions.cutover_effect_publish(text, text, text, text, text, text, text, text, text, text, pg_snapshot, uuid) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_effect_commit(text, text, text, boolean, uuid) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_attempt_register(text, text, bigint, uuid, uuid) TO bulls96_session_ingest;
-- Role-verify changes to propose with the landing: bulls96_read_api gains EXECUTE on cutover_effect_verdict ONLY. It
-- gets no privilege on sessions.cutover_effects, cutover_effect_publish, cutover_effect_commit or
-- cutover_effect_generation. The
-- function-boundary inventory classifies the three functions (SECURITY DEFINER, search_path pinned).

-- ---- direct writes (design 2c; owner of the writer contract: sessions-s3-admission-fence) ----

-- Prepare one (batch, group) effect of a direct claim, after the chunk write and before the S3 commit. The row is
-- PREPARED: never served. Requires the batch's CURRENT attempt (CAS order, cutover_batch_attempts). A chunk key once
-- bound is immutable: any other session, digest, chunk sha, generation or attempt refuses (refused_conflict), except
-- that a HIGHER current attempt may supersede an UNACTIVATED row of the same batch and group. Answers prepared,
-- refused_stale (not the current attempt), refused_conflict, refused_already_visible, refused_released or
-- refused_erased (an erasure committed after the claim's bound).
CREATE OR REPLACE FUNCTION sessions.cutover_direct_prepare(
  p_org text, p_chunk_key text, p_batch_digest text, p_chunk_sha text,
  p_workspace text, p_user text, p_origin text, p_source text, p_session text, p_session_key text,
  p_attempt_seq bigint, p_attempt_token uuid, p_claim_epoch bigint, p_claim_resets bigint,
  p_fence_instance text, p_applied_row_ids bigint[], p_bound pg_snapshot)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  att sessions.cutover_batch_attempts%ROWTYPE;
  cur sessions.cutover_effects%ROWTYPE;
  g record;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  IF NOT EXISTS (SELECT 1 FROM sessions.ingest_org_admission_holds h WHERE h.held_org = p_org AND h.state <> 'released') THEN
    RETURN 'refused_released';
  END IF;
  SELECT * INTO att FROM sessions.cutover_batch_attempts a WHERE a.effect_org = p_org AND a.batch_digest = p_batch_digest;
  IF NOT FOUND OR att.attempt_seq <> p_attempt_seq OR att.attempt_token <> p_attempt_token THEN RETURN 'refused_stale'; END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_bound)) THEN
    RETURN 'refused_erased';
  END IF;
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, p_workspace, p_user, p_origin, p_source, p_session);
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF FOUND THEN
    IF cur.kind <> 'direct' OR cur.effect_digest <> p_batch_digest OR cur.chunk_sha IS DISTINCT FROM p_chunk_sha
       OR cur.session_key <> p_session_key OR cur.workspace_id <> p_workspace OR cur.user_id <> p_user OR cur.origin_id <> p_origin
       OR cur.source <> p_source OR cur.session_id <> p_session THEN
      RETURN 'refused_conflict';
    END IF;
    IF cur.attempt_seq = p_attempt_seq AND cur.attempt_token = p_attempt_token THEN
      RETURN CASE WHEN cur.committed_at IS NULL THEN 'prepared' ELSE 'refused_already_visible' END;
    END IF;
    IF cur.committed_at IS NOT NULL THEN RETURN 'refused_already_visible'; END IF;
    IF p_attempt_seq <= cur.attempt_seq THEN RETURN 'refused_stale'; END IF;
    -- A higher current attempt supersedes the unactivated row: its claim's attestation replaces the old one.
    UPDATE sessions.cutover_effects SET attempt_seq = p_attempt_seq, attempt_token = p_attempt_token, claim_epoch = p_claim_epoch,
      claim_resets = p_claim_resets, fence_instance = p_fence_instance, applied_row_ids = p_applied_row_ids,
      published_snapshot = p_bound, gen_epoch = g.epoch, gen_resets = g.resets
      WHERE effect_org = p_org AND chunk_key = p_chunk_key;
    RETURN 'prepared';
  END IF;
  -- published_snapshot holds the CLAIM's bound for a direct effect (revocation is relative to it).
  INSERT INTO sessions.cutover_effects VALUES (p_org, p_chunk_key, 'direct', p_batch_digest, p_workspace, p_user, p_origin, p_source,
    p_session, p_session_key, g.epoch, g.resets, p_bound, clock_timestamp(), NULL, p_attempt_token, NULL,
    p_attempt_seq, p_chunk_sha, p_claim_epoch, p_claim_resets, p_fence_instance, p_applied_row_ids);
  RETURN 'prepared';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_direct_prepare(text, text, text, text, text, text, text, text, text, text, bigint, uuid, bigint, bigint, text, bigint[], pg_snapshot) FROM PUBLIC;

-- Activate a prepared direct effect, after the S3 commit, from the RE-READ committed batch record (the writer's
-- commit-bound evidence). The attestation must name exactly this group's chunk, batch digest, session and claim
-- generation, and its eligibility. Every call, idempotent ones included, re-checks the barrier, revocation and
-- generation. Answers:
--   committed / ineligible       as cutover_effect_commit;
--   refused_stale                not the batch's current attempt;
--   refused_conflict             the attestation names another chunk sha, session or generation, or contradicts the
--                                recorded eligibility;
--   refused_fence_recreated      the S3 fence instance differs from the one the claim read;
--   refused_stale_claim          REPLAY BARRIER: a history row in the window is not in the fence's applied set (the
--                                claim read a fence that had not applied it; a later receipt cannot qualify the stale
--                                claim, only a new claim can);
--   refused_unidentified         a history row in the window has no row_id (written before the forward column);
--   refused_erased / refused_generation / absent.
CREATE OR REPLACE FUNCTION sessions.cutover_direct_activate(
  p_org text, p_chunk_key text, p_batch_digest text, p_chunk_sha text, p_session_key text,
  p_attempt_seq bigint, p_attempt_token uuid, p_claim_epoch bigint, p_claim_resets bigint,
  p_fence_instance text, p_eligible boolean)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  att sessions.cutover_batch_attempts%ROWTYPE;
  cur sessions.cutover_effects%ROWTYPE;
  g record;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF NOT FOUND THEN RETURN 'absent'; END IF;
  IF cur.kind <> 'direct' OR cur.effect_digest <> p_batch_digest THEN RETURN 'refused_conflict'; END IF;
  SELECT * INTO att FROM sessions.cutover_batch_attempts a WHERE a.effect_org = p_org AND a.batch_digest = p_batch_digest;
  IF NOT FOUND OR att.attempt_seq <> p_attempt_seq OR att.attempt_token <> p_attempt_token
     OR cur.attempt_seq <> p_attempt_seq OR cur.attempt_token <> p_attempt_token THEN
    RETURN 'refused_stale';
  END IF;
  IF cur.chunk_sha IS DISTINCT FROM p_chunk_sha OR cur.session_key <> p_session_key
     OR cur.claim_epoch IS DISTINCT FROM p_claim_epoch OR cur.claim_resets IS DISTINCT FROM p_claim_resets THEN
    RETURN 'refused_conflict';
  END IF;
  IF cur.fence_instance IS DISTINCT FROM p_fence_instance THEN RETURN 'refused_fence_recreated'; END IF;
  -- REPLAY BARRIER, per erasure effect (lander 9e7fe0bed903 / 70ed13b38592). The window is every history row of the
  -- org at or after its latest hold's installed_at (the 062340 history fence; earlier rows are in the FULL, which read
  -- SQL directly) that is visible in the claim's bound. Any UNIDENTIFIED row (row_id NULL: written before the forward
  -- column) refuses; otherwise every row_id must be in the fence's applied set.
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h
              WHERE h.erased_org = p_org AND pg_visible_in_snapshot(h.xid, cur.published_snapshot) AND h.row_id IS NULL
                AND h.at >= coalesce((SELECT max(x.installed_at) FROM sessions.ingest_org_admission_holds x WHERE x.held_org = p_org), '-infinity')) THEN
    RETURN 'refused_unidentified';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h
              WHERE h.erased_org = p_org AND pg_visible_in_snapshot(h.xid, cur.published_snapshot) AND h.row_id IS NOT NULL
                AND h.at >= coalesce((SELECT max(x.installed_at) FROM sessions.ingest_org_admission_holds x WHERE x.held_org = p_org), '-infinity')
                AND NOT (h.row_id = ANY (coalesce(cur.applied_row_ids, '{}')))) THEN
    RETURN 'refused_stale_claim';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, cur.published_snapshot)) THEN
    RETURN 'refused_erased';
  END IF;
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id);
  IF g.epoch <> cur.gen_epoch OR g.resets <> cur.gen_resets THEN RETURN 'refused_generation'; END IF;
  IF cur.committed_at IS NOT NULL THEN
    IF cur.eligible IS DISTINCT FROM p_eligible THEN RETURN 'refused_conflict'; END IF;
    RETURN CASE WHEN cur.eligible THEN 'committed' ELSE 'ineligible' END;
  END IF;
  UPDATE sessions.cutover_effects SET committed_at = clock_timestamp(), eligible = p_eligible WHERE effect_org = p_org AND chunk_key = p_chunk_key;
  RETURN CASE WHEN p_eligible THEN 'committed' ELSE 'ineligible' END;
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_direct_activate(text, text, text, text, text, bigint, uuid, bigint, bigint, text, boolean) FROM PUBLIC;
-- PROPOSED: the direct pair to the ingest consumer role only (sessions-s3-admission-fence's writer).
GRANT EXECUTE ON FUNCTION sessions.cutover_direct_prepare(text, text, text, text, text, text, text, text, text, text, bigint, uuid, bigint, bigint, text, bigint[], pg_snapshot) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_direct_activate(text, text, text, text, text, bigint, uuid, bigint, bigint, text, boolean) TO bulls96_session_ingest;
