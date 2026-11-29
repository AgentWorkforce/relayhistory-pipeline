-- DESIGN FOR REVIEW: slot 20261105062560 (reserved by layered-sessions-pipeline, ref 84614053c9ad). NOT a migration
-- yet. It lives under docs/design so no schema build applies it. Landing it means moving it to
-- supabase/migrations/20261105062560_cutover_effect_visibility.sql, with its down
-- (docs/design/062560-cutover-effect-visibility.down.sql) under supabase/rollbacks, plus the function-boundary sync
-- and role-verify changes listed at the end. No real grant or apply.
--
-- W2 (docs/design/org-bridge-gate.md): the SQL visibility decision for an enrolled org's canonical effects, as the
-- drain publishes them and the readers ask.
--
-- One row per effect, keyed (effect_org, chunk_key): the chunk key the WRITER produced for that (stage, session)
-- write (writeGroups' parts[].chunkKey, a write or a replay). That is the only trusted chunk-to-effect mapping; readers
-- bind by chunk key alone (design F2).
--
-- Generation: SQL records its OWN generation of the session, read under the org key EXCLUSIVE:
--   epoch  = sessions.ingest_fence_versions.epoch for (org, workspace, user, origin, source, session), absent = 0;
--   resets = the count of sessions.upload_resets for (org, workspace, user).
-- Every commit, activation and verdict re-reads the same two sources; any move makes the effect stale or refused. A
-- direct claim's S3-side generation (BatchDoc epochs/resets) must EQUAL SQL's at prepare and at activation. A mirror
-- lag in either direction (S3 ahead of SQL, or behind it) is a mismatch, and a mismatch only ever refuses
-- (refused_generation) or makes the effect stale: never visible. This relies on SQL being the ordering authority for
-- controls after the cutover (S3 follows SQL's ordered controls through the mirror, ledger-s3).
--
-- Revocation: any 062340 erasure-history row of the org whose xid is not visible in the effect's publish snapshot
-- (committed after the publish) gives `revoked`. This is org-scoped until scope columns exist (option ii).
--
-- Hold binding (review 6fbfb004dd91, bee89c85eb5c, 5f716ebb129f; fence owner 45b0081b5dc1). Two predicates, one per
-- kind, because the two writers run on opposite sides of the release:
--   DRAIN  runs BEFORE the release. Its effect records the org's LIVE hold epoch at publish; a commit under any other
--          hold (a release then reinstall, or no live hold) refuses (refused_hold_changed).
--   DIRECT runs only AFTER bridge_complete: ledger-s3's enrolledGate refuses every claim and commit of an enrolled org
--          until the bridge record of its enrollment generation G exists, and that is written after
--          _release(bridge_complete). A direct claim names the hold epoch and the enrollment request hash
--          (OrgEnrollmentDoc.requestSha256 of G, sha256("96bulls:org-enrollment-request-v1:" || request_id)) it was
--          admitted under (cutover_direct_hold). The hold must be that request's, RELEASED with bridge_complete
--          (a live hold: refused_not_bridged; verified_rollback: refused_rolled_back), the org's LATEST hold (a newer
--          install for G+1: refused_hold_changed), sealed and bound (062340's binding row is immutable and survives
--          the release: refused_unbound), with 062340 coverage reaching its fence and the recorders armed
--          (refused_uncovered). The 062340 recorders do not stop at a release, so coverage continues through the
--          claim's bound; only a 062340 down or a permitted truncate ends or restarts it, and activation also
--          requires the coverage period in force at prepare.
--   The direct replay window is history at or after the BOUND fence_at (never a value recomputed later: a later
--   install cannot move it) and visible in the claim's bound, so erasures recorded after the release are inside it.
--
-- NULL inputs: every entry point refuses a NULL required argument (refused_invalid; the verdict raises 22004), and a
-- NULL element in an id array. Comparisons that decide a refusal use IS DISTINCT FROM, so an UNKNOWN can never pass a
-- guard. Set membership is two-valued (NOT EXISTS over the unnested ids).
--
-- Precedence in the verdict: absent > revoked > stale > pending > ineligible > visible. Missing, unreadable or
-- ambiguous evidence never answers visible.
--
-- Enrollment generations (lander c82427c59989): an effect is served only under the generation it was published or
-- prepared in. Once a NEWER hold (G+1) is installed for the org, every effect of G is closed (stale) until G+1
-- explicitly adopts it (cutover_effect_adopt). Adoption proves CONTINUITY (lander b21ecb700666): G released with
-- bridge_complete, 062340 coverage unbroken from G's bound fence_at through now (one continuous period), the same
-- S3 fence instance for a direct effect, no erasure after its publish, current generation, committed eligible, G+1
-- sealed and bound. The verdict re-checks coverage from G's fence for every adopted effect, so a later gap closes it
-- again. The verdict is
-- bound to the reader's ACTIVE enrollment: the caller passes its enrollment's requestSha256, and unless that names the
-- org's latest hold every existing effect is stale. Revocation is checked first and never depends on the hold.
--
-- No org_id column and no ingest_/upload_ prefix, so the lazy-begin bootstrap scans ignore the table.
--
-- Apply note: the ALTER TABLE on 062340's history takes ACCESS EXCLUSIVE, which briefly blocks every org's erasure
-- recorders (and waits out in-flight ones). The apply sets a short lock_timeout and is retried, never lengthened.
SET LOCAL lock_timeout = '5s';

-- FORWARD HISTORY IDENTITY (lander 70ed13b38592; 062340 owner review bee89c85eb5c / lander 99a9bdd96399): a durable,
-- immutable, NON-REUSABLE per-row id on 062340's history, so the replay barrier enumerates erasure EFFECTS (several
-- may share one xid).
--   uuid, gen_random_uuid(), and no sequence ON PURPOSE. The applied set is evidence held OUTSIDE this database (the
--   S3 fence). A sequence restarts after a drop/recreate and rewinds with a restore or a fork, so an old applied set
--   {5, 6} could match new, different rows. A random uuid never names a row it was not assigned to: after a
--   rollback/reapply, a restore or a fork, old evidence can only cover the exact rows it was recorded for, and every
--   newer row is uncovered (refused_stale_claim) until a fresh claim. Ids are a set: no range, max or contiguity
--   reasoning anywhere.
--   No backfill: rows written before this migration keep row_id NULL, meaning UNIDENTIFIED, forever (062340's guard
--   makes them immutable). The barrier refuses (refused_unidentified) whenever one falls inside a claim's window.
--   ADD COLUMN without a default rewrites no row and fires no row trigger, so 062340's insert-only guard holds. SET
--   DEFAULT takes ACCESS EXCLUSIVE, so every row committed after this migration gets an id and every NULL row
--   committed before it.
--   CHECK (row_id IS NOT NULL) NOT VALID: enforced on every future insert (no owner insert can land an explicit NULL
--   after rollout) without scanning or rewriting the old rows.
--   062340's bytes are unchanged. Its retained-shape predicate (up: "an existing history is not this slot's", down:
--   "retained history drifted") does not know these four objects, so this slot's down removes all of them first and
--   restores 062340's exact shape (the chain 062560 down, 062340 down, both reapplied, is tested).
ALTER TABLE sessions.ingest_org_erasure_history ADD COLUMN IF NOT EXISTS row_id uuid;
ALTER TABLE sessions.ingest_org_erasure_history ALTER COLUMN row_id SET DEFAULT gen_random_uuid();
ALTER TABLE sessions.ingest_org_erasure_history ADD CONSTRAINT ingest_org_erasure_history_row_id_present CHECK (row_id IS NOT NULL) NOT VALID;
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
  -- The drain's bound export snapshot, or the direct claim's bound: revocation is relative to it.
  published_snapshot pg_snapshot NOT NULL,
  published_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
  -- Drain: the org's live hold at publish. Direct: the bridged hold the claim was admitted under ("Hold binding").
  hold_epoch      uuid        NOT NULL,
  -- Two steps (lander 69395907d8b3): the publish inserts the row PENDING. It is served only once the writer's own
  -- commit (the direct batch's pending-to-committed, or the drain's marker) flips it. A writer that crashes between
  -- the two leaves it pending, which means unserved.
  committed_at    timestamptz,
  -- The writer's commit-bound eligibility, recorded with the commit: a group its commit found fenced is `ineligible`,
  -- never served, durable across a lost acknowledgment.
  eligible        boolean,
  -- Direct claims only (design 2c, sessions-s3-admission-fence; lander 808c0baeb756): the claim's attestation.
  --   attempt_seq/attempt_token, the claim's CAS attempt (cutover_batch_attempts);
  --   chunk_sha, the chunk's sha256;
  --   claim_epoch and claim_resets, the claim's S3 fence generation for this group (BatchDoc epochs/resets);
  --   fence_instance, the S3 fence instance the claim read;
  --   applied_row_ids, the 062340 row_id of every history row the S3 fence (fence_instance, hold_epoch) had APPLIED
  --     when the claim read it;
  --   coverage_start, the 062340 coverage period in force at prepare (its start).
  attempt_token   uuid,
  attempt_seq     bigint,
  chunk_sha       text CHECK (chunk_sha ~ '^[0-9a-f]{64}$'),
  claim_epoch     bigint,
  claim_resets    bigint,
  fence_instance  text,
  applied_row_ids uuid[] CHECK (array_position(applied_row_ids, NULL) IS NULL),
  coverage_start  timestamptz,
  -- The enrollment request (G's requestSha256) the claim was admitted under: the cross-store binding to the hold.
  enrollment_request_sha256 text CHECK (enrollment_request_sha256 ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (effect_org, chunk_key),
  -- A commit always records eligibility, and only a commit does.
  CHECK ((committed_at IS NULL) = (eligible IS NULL)),
  -- A drain row carries no claim fields; a direct row carries every one of them.
  CHECK (CASE kind
           WHEN 'drain' THEN num_nonnulls(attempt_token, attempt_seq, chunk_sha, claim_epoch, claim_resets, fence_instance, applied_row_ids, coverage_start, enrollment_request_sha256) = 0
           ELSE num_nulls(attempt_token, attempt_seq, chunk_sha, claim_epoch, claim_resets, fence_instance, applied_row_ids, coverage_start, enrollment_request_sha256) = 0
         END)
);
ALTER TABLE sessions.cutover_effects ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.cutover_effects FROM PUBLIC;

-- The org's single live (not released) hold epoch, or NULL (062320's ingest_org_admission_holds_live keeps it unique).
CREATE OR REPLACE FUNCTION sessions.cutover_live_hold(p_org text) RETURNS uuid
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT h.epoch FROM sessions.ingest_org_admission_holds h WHERE h.held_org = p_org AND h.state <> 'released'
$$;
REVOKE ALL ON FUNCTION sessions.cutover_live_hold(text) FROM PUBLIC;

-- The org's LATEST hold (live or released), and the enrollment request hash of its install request.
CREATE OR REPLACE FUNCTION sessions.cutover_latest_hold(p_org text, OUT epoch uuid, OUT request_sha256 text, OUT bound boolean)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT h.epoch,
         encode(sha256(convert_to('96bulls:org-enrollment-request-v1:' || h.request_id::text, 'UTF8')), 'hex'),
         EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history_bindings b WHERE b.epoch = h.epoch AND b.bound_org = p_org)
    FROM sessions.ingest_org_admission_holds h WHERE h.held_org = p_org ORDER BY h.installed_at DESC, h.epoch LIMIT 1
$$;
REVOKE ALL ON FUNCTION sessions.cutover_latest_hold(text) FROM PUBLIC;

-- Explicit adoption of an earlier generation's effect by the org's latest hold (see "Enrollment generations").
CREATE TABLE IF NOT EXISTS sessions.cutover_effect_adoptions (
  effect_org  text        NOT NULL,
  chunk_key   text        NOT NULL,
  hold_epoch  uuid        NOT NULL,
  adopted_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (effect_org, chunk_key, hold_epoch)
);
ALTER TABLE sessions.cutover_effect_adoptions ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.cutover_effect_adoptions FROM PUBLIC;

-- The DIRECT hold predicate ("Hold binding" above): 'ok', or the refusal. Read under the org key EXCLUSIVE.
CREATE OR REPLACE FUNCTION sessions.cutover_direct_hold(p_org text, p_hold_epoch uuid, p_request_sha256 text) RETURNS text
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE h sessions.ingest_org_admission_holds%ROWTYPE; b sessions.ingest_org_erasure_history_bindings%ROWTYPE;
BEGIN
  IF num_nulls(p_org, p_hold_epoch, p_request_sha256) > 0 THEN RETURN 'refused_invalid'; END IF;
  SELECT * INTO h FROM sessions.ingest_org_admission_holds x WHERE x.epoch = p_hold_epoch AND x.held_org = p_org;
  IF NOT FOUND THEN RETURN 'refused_hold_changed'; END IF;
  -- The cross-store binding: the S3 claim's enrollment generation names THIS hold's install request.
  IF encode(sha256(convert_to('96bulls:org-enrollment-request-v1:' || h.request_id::text, 'UTF8')), 'hex') IS DISTINCT FROM p_request_sha256 THEN
    RETURN 'refused_hold_changed';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_admission_holds n WHERE n.held_org = p_org AND n.epoch <> h.epoch AND n.installed_at >= h.installed_at) THEN
    RETURN 'refused_hold_changed'; -- a newer install (G+1): the claim's generation is stale
  END IF;
  IF h.state IS DISTINCT FROM 'released' THEN RETURN 'refused_not_bridged'; END IF;
  IF h.release_reason IS DISTINCT FROM 'bridge_complete' THEN RETURN 'refused_rolled_back'; END IF;
  SELECT * INTO b FROM sessions.ingest_org_erasure_history_bindings x WHERE x.epoch = h.epoch AND x.bound_org = p_org;
  IF NOT FOUND THEN RETURN 'refused_unbound'; END IF;
  IF NOT sessions.ingest_org_erasure_history_covers(b.fence_at) OR NOT sessions.ingest_org_erasure_history_recording() THEN
    RETURN 'refused_uncovered';
  END IF;
  RETURN 'ok';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_direct_hold(text, uuid, text) FROM PUBLIC;

-- Register a direct claim attempt: CAS from `p_predecessor` (NULL for the first) to (`p_seq`, `p_token`). It answers
-- current, refused_stale (a successor exists, or the predecessor does not match), refused_conflict (the same seq
-- under another token) or refused_invalid (a NULL org, digest, seq or token). Idempotent for the same (seq, token).
CREATE OR REPLACE FUNCTION sessions.cutover_attempt_register(p_org text, p_batch_digest text, p_seq bigint, p_token uuid, p_predecessor uuid)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE cur sessions.cutover_batch_attempts%ROWTYPE;
BEGIN
  IF num_nulls(p_org, p_batch_digest, p_seq, p_token) > 0 THEN RETURN 'refused_invalid'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO cur FROM sessions.cutover_batch_attempts a WHERE a.effect_org = p_org AND a.batch_digest = p_batch_digest FOR UPDATE;
  IF NOT FOUND THEN
    IF p_predecessor IS NOT NULL OR p_seq IS DISTINCT FROM 1 THEN RETURN 'refused_stale'; END IF;
    INSERT INTO sessions.cutover_batch_attempts VALUES (p_org, p_batch_digest, p_seq, p_token);
    RETURN 'current';
  END IF;
  IF cur.attempt_seq = p_seq THEN RETURN CASE WHEN cur.attempt_token = p_token THEN 'current' ELSE 'refused_conflict' END; END IF;
  IF p_seq IS DISTINCT FROM cur.attempt_seq + 1 OR p_predecessor IS DISTINCT FROM cur.attempt_token THEN RETURN 'refused_stale'; END IF;
  UPDATE sessions.cutover_batch_attempts SET attempt_seq = p_seq, attempt_token = p_token WHERE effect_org = p_org AND batch_digest = p_batch_digest;
  RETURN 'current';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_attempt_register(text, text, bigint, uuid, uuid) FROM PUBLIC;

-- DRAIN LEASE FENCING (fence owner 4136fbb64f6d; lander 6d994aa1e3d3): the S3 drain lease's monotonic fencing token
-- (buffered-drain.ts acquireDrainLock: previous + 1), registered here by CAS when a holder takes the lease. The drain's
-- publish and commit require the CURRENT token (refused_lease_stale otherwise), under the org key. A stale holder
-- (its lease expired or taken over) may still land object bytes, but it can never make them reader-visible: no effect
-- row of its is ever published or committed. It must then STOP (no marker, no re-arm: a re-arm would send the eraser
-- to the winner's bytes of the same session).
CREATE TABLE IF NOT EXISTS sessions.cutover_drain_leases (
  effect_org    text        PRIMARY KEY,
  token         bigint      NOT NULL CHECK (token >= 1),
  registered_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE sessions.cutover_drain_leases ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.cutover_drain_leases FROM PUBLIC;
-- Register `p_token` as the org's current drain lease: current (it is newer, or the same), refused_stale (an older
-- token: its holder was superseded), refused_invalid. Monotonic: the token never goes back.
CREATE OR REPLACE FUNCTION sessions.cutover_drain_lease_register(p_org text, p_token bigint) RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE cur bigint;
BEGIN
  IF p_org IS NULL OR p_token IS NULL OR p_token < 1 THEN RETURN 'refused_invalid'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT l.token INTO cur FROM sessions.cutover_drain_leases l WHERE l.effect_org = p_org FOR UPDATE;
  IF NOT FOUND THEN INSERT INTO sessions.cutover_drain_leases (effect_org, token) VALUES (p_org, p_token); RETURN 'current'; END IF;
  IF p_token < cur THEN RETURN 'refused_stale'; END IF;
  IF p_token > cur THEN UPDATE sessions.cutover_drain_leases SET token = p_token, registered_at = clock_timestamp() WHERE effect_org = p_org; END IF;
  RETURN 'current';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_drain_lease_register(text, bigint) FROM PUBLIC;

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

-- The DRAIN's EXCLUSIVE-key publish. Answers, in this order:
--   refused_invalid     a NULL required argument;
--   refused_released    no live hold for the org;
--   refused_lease_stale p_lease_token is not the org's current registered drain lease token;
--   refused_erased      an erasure committed after the bound export snapshot;
--   refused_stale       a non-drain kind (direct writes use cutover_direct_prepare);
--   refused_conflict    an attempt token on a drain effect, or the chunk key already bound to a DIFFERENT effect (kind,
--                       digest, session or generation); the existing row is unchanged;
--   refused_hold_changed an identical re-publish under another hold;
--   visible             a new PENDING row, or an identical re-publish (replay-safe: the row, its snapshot and its
--                       commit state unchanged). "visible" here means admitted; the verdict serves the row only once
--                       committed.
CREATE OR REPLACE FUNCTION sessions.cutover_effect_publish(
  p_org text, p_chunk_key text, p_kind text, p_digest text,
  p_workspace text, p_user text, p_origin text, p_source text, p_session text, p_session_key text,
  p_bound pg_snapshot, p_lease_token bigint, p_attempt_token uuid DEFAULT NULL)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  g record;
  v_hold uuid;
  cur sessions.cutover_effects%ROWTYPE;
BEGIN
  IF num_nulls(p_org, p_chunk_key, p_kind, p_digest, p_workspace, p_user, p_origin, p_source, p_session, p_session_key, p_bound, p_lease_token) > 0 THEN
    RETURN 'refused_invalid';
  END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  -- EXCLUSIVE: waits for every in-flight write to any of the 15 erasure sources (their capture triggers hold it SHARED).
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  v_hold := sessions.cutover_live_hold(p_org);
  IF v_hold IS NULL THEN RETURN 'refused_released'; END IF;
  -- Only the CURRENT drain lease holder publishes (a superseded holder can never make bytes visible).
  IF (SELECT l.token FROM sessions.cutover_drain_leases l WHERE l.effect_org = p_org) IS DISTINCT FROM p_lease_token THEN RETURN 'refused_lease_stale'; END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_bound)) THEN
    RETURN 'refused_erased';
  END IF;
  -- This entry point is the DRAIN's. The drain's erase coverage is the bound export snapshot: the export took SQL's
  -- own verdict in it.
  IF p_kind IS DISTINCT FROM 'drain' THEN RETURN 'refused_stale'; END IF;
  IF p_attempt_token IS NOT NULL THEN RETURN 'refused_conflict'; END IF;
  -- SQL's generation now, recorded with the row. A disable or reset between the caller's write and this publish is an
  -- erasure-source write, so it is in the history after the bound (refused_erased above).
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, p_workspace, p_user, p_origin, p_source, p_session);
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF FOUND THEN
    IF (cur.kind, cur.effect_digest, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id, cur.session_key, cur.gen_epoch, cur.gen_resets)
       IS DISTINCT FROM (p_kind, p_digest, p_workspace, p_user, p_origin, p_source, p_session, p_session_key, g.epoch, g.resets) THEN
      -- Immutable attribution: a chunk key once bound is never rebound.
      RETURN 'refused_conflict';
    END IF;
    IF cur.hold_epoch IS DISTINCT FROM v_hold THEN RETURN 'refused_hold_changed'; END IF;
    RETURN 'visible';
  END IF;
  INSERT INTO sessions.cutover_effects (effect_org, chunk_key, kind, effect_digest, workspace_id, user_id, origin_id, source,
      session_id, session_key, gen_epoch, gen_resets, published_snapshot, hold_epoch)
    VALUES (p_org, p_chunk_key, 'drain', p_digest, p_workspace, p_user, p_origin, p_source, p_session, p_session_key,
      g.epoch, g.resets, pg_current_snapshot(), v_hold);
  RETURN 'visible';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_publish(text, text, text, text, text, text, text, text, text, text, pg_snapshot, bigint, uuid) FROM PUBLIC;

-- The drain's commit of a published effect, for the exact binding (org, chunk key, digest). `p_eligible` is the
-- writer's commit-bound evidence for THIS effect: false when its commit found the group fenced (re-armed). The first
-- commit records it durably, so a retry after a lost acknowledgment reads it back. Every call, idempotent ones
-- included, re-checks the hold, revocation and generation. Answers:
--   committed          committed (or already committed) and eligible;
--   ineligible         committed as fenced: never served;
--   absent             no such row;
--   refused_invalid    a NULL org, chunk key, digest or eligibility;
--   refused_conflict   a direct effect, another digest, an attempt token, or eligibility contradicting the recorded one;
--   refused_hold_changed the org's live hold is not the one the effect was published under;
--   refused_lease_stale p_lease_token is not the org's current registered drain lease token;
--   refused_erased     an erasure committed after the publish (a revoked effect is never committed);
--   refused_generation SQL's generation of the session moved since the publish.
CREATE OR REPLACE FUNCTION sessions.cutover_effect_commit(p_org text, p_chunk_key text, p_digest text, p_eligible boolean, p_lease_token bigint, p_attempt_token uuid DEFAULT NULL)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  cur sessions.cutover_effects%ROWTYPE;
  g record;
BEGIN
  IF num_nulls(p_org, p_chunk_key, p_digest, p_eligible, p_lease_token) > 0 THEN RETURN 'refused_invalid'; END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF NOT FOUND THEN RETURN 'absent'; END IF;
  IF cur.kind IS DISTINCT FROM 'drain' OR cur.effect_digest IS DISTINCT FROM p_digest OR p_attempt_token IS NOT NULL THEN RETURN 'refused_conflict'; END IF;
  IF sessions.cutover_live_hold(p_org) IS DISTINCT FROM cur.hold_epoch THEN RETURN 'refused_hold_changed'; END IF;
  IF (SELECT l.token FROM sessions.cutover_drain_leases l WHERE l.effect_org = p_org) IS DISTINCT FROM p_lease_token THEN RETURN 'refused_lease_stale'; END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, cur.published_snapshot)) THEN
    RETURN 'refused_erased';
  END IF;
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id);
  IF (g.epoch, g.resets) IS DISTINCT FROM (cur.gen_epoch, cur.gen_resets) THEN RETURN 'refused_generation'; END IF;
  IF cur.committed_at IS NOT NULL THEN
    IF cur.eligible IS DISTINCT FROM p_eligible THEN RETURN 'refused_conflict'; END IF;
    RETURN CASE WHEN cur.eligible THEN 'committed' ELSE 'ineligible' END;
  END IF;
  UPDATE sessions.cutover_effects SET committed_at = clock_timestamp(), eligible = p_eligible WHERE effect_org = p_org AND chunk_key = p_chunk_key;
  RETURN CASE WHEN p_eligible THEN 'committed' ELSE 'ineligible' END;
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_commit(text, text, text, boolean, bigint, uuid) FROM PUBLIC;

-- ---- scoped revocation (docs/design/062560-scoped-revocation.md; lander 648b1ec42fb6, d10606309688, f5fbba99fcca;
-- 062340 owner 883ae0fe15e8 / 252741649528344576) ----
-- One scope per 062340 history row, bound to its EXACT row_id (PRIMARY KEY: never two), written at the writer's
-- COMMIT by a deferred constraint trigger on each of the 15 sources. A history row with no bound scope, a scope of
-- kind 'org', or any break in either recorder's continuity revokes the whole org (the org-wide rule). Only a bound,
-- non-org scope that does not cover an effect lets that effect survive an erase. The write side and the replay
-- barrier stay org-wide.
CREATE TABLE IF NOT EXISTS sessions.cutover_erasure_scopes (
  row_id       uuid        PRIMARY KEY,
  erased_org   text        NOT NULL,
  scope_kind   text        NOT NULL CHECK (scope_kind IN ('session', 'user', 'org')),
  workspace_id text,
  user_id      text,
  origin_id    text,
  source_kind  text,
  session_id   text,
  bound_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (scope_kind <> 'user' OR num_nulls(workspace_id, user_id) = 0),
  CHECK (scope_kind <> 'session' OR num_nulls(workspace_id, source_kind, session_id) = 0)
);
ALTER TABLE sessions.cutover_erasure_scopes ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.cutover_erasure_scopes FROM PUBLIC;
-- This slot's apply, whose xid every companion trigger row must carry (the continuity fingerprint).
CREATE TABLE IF NOT EXISTS sessions.cutover_scope_apply (
  applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  xid        xid8        NOT NULL DEFAULT pg_current_xact_id()
);
ALTER TABLE sessions.cutover_scope_apply ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.cutover_scope_apply FROM PUBLIC;
INSERT INTO sessions.cutover_scope_apply DEFAULT VALUES;
CREATE OR REPLACE FUNCTION sessions.cutover_scope_guard() RETURNS trigger
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cutover erasure scopes are immutable';
END $$;
CREATE TRIGGER cutover_scope_guard BEFORE UPDATE OR DELETE ON sessions.cutover_erasure_scopes FOR EACH ROW EXECUTE FUNCTION sessions.cutover_scope_guard();
CREATE TRIGGER cutover_scope_guard_truncate BEFORE TRUNCATE ON sessions.cutover_erasure_scopes FOR EACH STATEMENT EXECUTE FUNCTION sessions.cutover_scope_guard();
CREATE TRIGGER cutover_scope_apply_guard BEFORE UPDATE OR DELETE ON sessions.cutover_scope_apply FOR EACH ROW EXECUTE FUNCTION sessions.cutover_scope_guard();
CREATE TRIGGER cutover_scope_apply_guard_truncate BEFORE TRUNCATE ON sessions.cutover_scope_apply FOR EACH STATEMENT EXECUTE FUNCTION sessions.cutover_scope_guard();

-- The scope one source row names, per the 062340 owner's mapping. Anything missing, malformed or unmapped: 'org'.
CREATE OR REPLACE FUNCTION sessions.cutover_scope_of(p_table text, r jsonb,
  OUT kind text, OUT ws text, OUT usr text, OUT origin text, OUT src text, OUT sess text)
LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  kind := 'org';
  IF r IS NULL THEN RETURN; END IF;
  IF p_table IN ('upload_deletions', 'upload_erasure_rearm', 'ingest_frozen_source_deletions') THEN
    ws := r->>'workspace_id'; usr := r->>'user_id'; origin := r->>'origin_id'; src := r->>'source'; sess := r->>'session_id';
    IF num_nulls(ws, usr, origin, src, sess) = 0 THEN kind := 'session'; END IF;
  ELSIF p_table IN ('session_erasure_fences', 'session_erasure_receipts', 'session_erasure_events', 'session_erasure_runs') THEN
    ws := r->>'workspace_id'; src := r->>'source'; sess := r->>'session_id'; -- operator erase: every user and origin
    IF num_nulls(ws, src, sess) = 0 THEN kind := 'session'; END IF;
  ELSIF p_table IN ('upload_resets', 'operator_user_erasures', 'session_analysis_purge_authority', 'ingest_frozen_source_resets') THEN
    ws := r->>'workspace_id'; usr := r->>'user_id';
    IF num_nulls(ws, usr) = 0 THEN kind := 'user'; END IF;
  END IF;
  IF kind = 'org' THEN ws := NULL; usr := NULL; origin := NULL; src := NULL; sess := NULL; END IF;
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_scope_of(text, jsonb) FROM PUBLIC;

-- The companion: at the writer's COMMIT (deferred), bind this event's scope to one unbound history row of
-- (org, own xid, table, op) per org it names. Never raises: any error writes nothing (the row stays unbound, which
-- revokes the org), so an erasure write is never refused.
-- A writer that runs SET CONSTRAINTS ALL IMMEDIATE (or names this trigger) makes it fire at statement end, possibly
-- before 062340's recorder row of the same event exists; it then finds nothing to bind, and that row stays unbound and
-- revokes the org. Fail closed, tested; the progress guarantee below is the same in both modes.
CREATE OR REPLACE FUNCTION sessions.cutover_erasure_scope_record() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE o text; so record; sn record; v_row uuid; k text; w text; u text; og text; sr text; se text;
BEGIN
  -- ERASE PROGRESS (lander e9840e7f5daa / 6b59cf49ed21 / dc3841c92115; 062340 owner b8e0e92f587a). This runs inside
  -- the writer's COMMIT (or at statement end under SET CONSTRAINTS IMMEDIATE) and must never make it wait:
  --   * the scope table's ROW EXCLUSIVE lock is requested with NOWAIT before anything else. Granted, it is held for the
  --     rest of the transaction, so the INSERT and every later row's request are granted at once. Refused
  --     (lock_not_available, ONLY that is caught), a transaction-local flag makes every later row of this transaction
  --     skip at once: no lock wait from this trigger, whatever the row count. Skipped events stay unbound and revoke
  --     org-wide (fail closed). Reading 062340's history needs ACCESS SHARE, which only an ACCESS EXCLUSIVE holder
  --     blocks, and that holder blocks 062340's own recorder first: no wait is added beyond 062340's.
  --   * a caller that sets the flag itself only makes its own events unbound: permission to fail closed, nothing else.
  --     It is an AVAILABILITY lever (a writer can force its own org's effects to revoke), never a visibility one; the
  --     durable count cutover_scope_unbound(org) detects it.
  --   * the scope row's key is the writer's own history row_id, which no other transaction can hold, so the INSERT has
  --     no unique-key or tuple wait; it reads only history rows of its own xid.
  --   * cancellation is never swallowed: plpgsql's WHEN OTHERS does not match query_canceled (nor assert_failure), and
  --     admin shutdown is FATAL; a caller's cancel aborts the commit as it would without this trigger.
  IF current_setting('cutover.scope_degraded', true) = 'on' THEN RETURN NULL; END IF;
  -- Every row asks with NOWAIT; once granted, the transaction holds the lock and a repeat request is granted at once.
  BEGIN
    LOCK TABLE sessions.cutover_erasure_scopes IN ROW EXCLUSIVE MODE NOWAIT;
  EXCEPTION WHEN lock_not_available THEN
    PERFORM set_config('cutover.scope_degraded', 'on', true);
    -- Best-effort log, once for this refusal; later rows of the transaction skip silently (count: cutover_scope_unbound).
    RAISE WARNING USING ERRCODE = '01000', MESSAGE = 'cutover_scope_unbound', DETAIL = 'scope table lock refused; this transaction''s erasure events are unbound (org-wide revocation)';
    RETURN NULL;
  END;
  BEGIN
    IF TG_OP IN ('UPDATE', 'DELETE') THEN SELECT * INTO so FROM sessions.cutover_scope_of(TG_TABLE_NAME, to_jsonb(OLD)); END IF;
    IF TG_OP IN ('UPDATE', 'INSERT') THEN SELECT * INTO sn FROM sessions.cutover_scope_of(TG_TABLE_NAME, to_jsonb(NEW)); END IF;
    IF TG_OP = 'DELETE' THEN
      k := so.kind; w := so.ws; u := so.usr; og := so.origin; sr := so.src; se := so.sess;
    ELSE
      k := sn.kind; w := sn.ws; u := sn.usr; og := sn.origin; sr := sn.src; se := sn.sess;
      -- An UPDATE that moves the row's scope, or moves it between orgs, is ambiguous: org.
      IF TG_OP = 'UPDATE' THEN -- nested: plpgsql does not short-circuit a record field of an unassigned record
        IF (so.kind, so.ws, so.usr, so.origin, so.src, so.sess) IS DISTINCT FROM (sn.kind, sn.ws, sn.usr, sn.origin, sn.src, sn.sess)
           OR (to_jsonb(OLD)->>'org_id') IS DISTINCT FROM (to_jsonb(NEW)->>'org_id') THEN
          k := 'org'; w := NULL; u := NULL; og := NULL; sr := NULL; se := NULL;
        END IF;
      END IF;
    END IF;
    FOR o IN SELECT DISTINCT x FROM unnest(ARRAY[CASE WHEN TG_OP <> 'INSERT' THEN to_jsonb(OLD)->>'org_id' END,
                                                CASE WHEN TG_OP <> 'DELETE' THEN to_jsonb(NEW)->>'org_id' END]) AS x WHERE x IS NOT NULL LOOP
      SELECT h.row_id INTO v_row FROM sessions.ingest_org_erasure_history h
       WHERE h.erased_org = o AND h.xid = pg_current_xact_id() AND h.source = TG_TABLE_NAME AND h.op = TG_OP AND h.row_id IS NOT NULL
         AND NOT EXISTS (SELECT 1 FROM sessions.cutover_erasure_scopes s WHERE s.row_id = h.row_id)
       LIMIT 1;
      IF v_row IS NOT NULL THEN
        INSERT INTO sessions.cutover_erasure_scopes (row_id, erased_org, scope_kind, workspace_id, user_id, origin_id, source_kind, session_id)
          VALUES (v_row, o, k, w, u, og, sr, se);
      ELSE
        RAISE WARNING USING ERRCODE = '01000', MESSAGE = 'cutover_scope_unbound', DETAIL = 'no history row to bind (org-wide revocation)';
      END IF;
    END LOOP;
  EXCEPTION WHEN OTHERS THEN -- data errors only: query_canceled and assert_failure are not matched by OTHERS
    RAISE WARNING USING ERRCODE = '01000', MESSAGE = 'cutover_scope_unbound', DETAIL = 'scope write failed: ' || SQLSTATE;
  END;
  RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_erasure_scope_record() FROM PUBLIC;
DO $scope_triggers$ DECLARE t text; BEGIN
  FOREACH t IN ARRAY ARRAY['operator_user_erasures', 'session_erasure_fences', 'session_erasure_receipts', 'session_erasure_events',
    'session_erasure_runs', 'session_erasure_scopes', 'session_erasure_writes', 'upload_deletions', 'upload_resets', 'upload_erasure_rearm',
    'relayfacts_erasure_fences', 'session_analysis_purge_fences', 'session_analysis_purge_authority', 'ingest_frozen_source_deletions',
    'ingest_frozen_source_resets'] LOOP
    EXECUTE format('CREATE CONSTRAINT TRIGGER cutover_erasure_scope_record AFTER INSERT OR UPDATE OR DELETE ON sessions.%I
      DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION sessions.cutover_erasure_scope_record()', t);
  END LOOP;
END $scope_triggers$;

-- The companion's continuity fingerprint (062340 owner (c)): all 15 present, enabled, deferred, on this function, and
-- every pg_trigger row written by this slot's apply (a disable, enable, drop or recreate rewrites it: false for good).
CREATE OR REPLACE FUNCTION sessions.cutover_scope_recording() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT coalesce((
    SELECT count(*) = 15 FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = 'sessions' AND t.tgname = 'cutover_erasure_scope_record' AND t.tgenabled = 'O' AND t.tgdeferrable AND t.tginitdeferred
       AND t.tgfoid = 'sessions.cutover_erasure_scope_record()'::regprocedure
       AND c.relname = ANY (ARRAY['operator_user_erasures', 'session_erasure_fences', 'session_erasure_receipts', 'session_erasure_events',
         'session_erasure_runs', 'session_erasure_scopes', 'session_erasure_writes', 'upload_deletions', 'upload_resets', 'upload_erasure_rearm',
         'relayfacts_erasure_fences', 'session_analysis_purge_fences', 'session_analysis_purge_authority', 'ingest_frozen_source_deletions',
         'ingest_frozen_source_resets']::text[])
       AND t.xmin::text = (SELECT (a.xid::text::numeric % 4294967296)::text FROM sessions.cutover_scope_apply a ORDER BY a.applied_at DESC LIMIT 1)), false)
    AND (SELECT count(*) FROM pg_catalog.pg_trigger t WHERE t.tgname = 'cutover_erasure_scope_record') = 15
$$;
REVOKE ALL ON FUNCTION sessions.cutover_scope_recording() FROM PUBLIC;

-- Whether effect e (its session and its snapshot) is revoked. Org-wide unless BOTH recorders are continuous; then only
-- by history rows whose bound scope covers e, or that are unbound, or bound 'org'.
CREATE OR REPLACE FUNCTION sessions.cutover_effect_revoked(p_org text, p_snapshot pg_snapshot,
  p_ws text, p_user text, p_origin text, p_source text, p_session text) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT CASE WHEN sessions.ingest_org_erasure_history_recording() AND sessions.cutover_scope_recording() THEN
    EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h
             WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_snapshot)
               AND NOT EXISTS (SELECT 1 FROM sessions.cutover_erasure_scopes s
                                WHERE s.row_id = h.row_id AND s.erased_org = p_org AND s.scope_kind <> 'org'
                                  AND NOT coalesce(CASE s.scope_kind
                                        WHEN 'user' THEN s.workspace_id = p_ws AND s.user_id = p_user
                                        ELSE s.workspace_id = p_ws AND s.source_kind = p_source AND s.session_id = p_session
                                             AND (s.user_id IS NULL OR s.user_id = p_user) AND (s.origin_id IS NULL OR s.origin_id = p_origin)
                                      END, true)))
  ELSE
    EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_snapshot))
  END
$$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_revoked(text, pg_snapshot, text, text, text, text, text) FROM PUBLIC;

-- ALERTING (fence owner edccc265b523; lander a3040c2f43b0): the DURABLE count of unbound history rows of the org since
-- its latest hold's bound fence. Each one revokes org-wide, so the monitor ALARMS on any non-zero count inside an
-- enrolled org's window (not a trend). OWNER-ONLY in this design: it is SECURITY DEFINER over an arbitrary org, so
-- runtime monitor access needs a named principal and scope approved before placement. The companion's WARNING
-- cutover_scope_unbound is best-effort only (one per refused lock acquisition; none when the transaction-local flag
-- was already set, including by the caller): this count, not the log, is the authority for missed bindings.
CREATE OR REPLACE FUNCTION sessions.cutover_scope_unbound(p_org text) RETURNS bigint
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT count(*) FROM sessions.ingest_org_erasure_history h
   WHERE h.erased_org = p_org
     AND h.at >= coalesce((SELECT b.fence_at FROM sessions.ingest_org_erasure_history_bindings b JOIN sessions.ingest_org_admission_holds x ON x.epoch = b.epoch
                            WHERE b.bound_org = p_org ORDER BY x.installed_at DESC LIMIT 1), '-infinity')
     AND NOT EXISTS (SELECT 1 FROM sessions.cutover_erasure_scopes s WHERE s.row_id = h.row_id)
$$;
REVOKE ALL ON FUNCTION sessions.cutover_scope_unbound(text) FROM PUBLIC;

-- The batched, read-only verdict for one read scope, for the reader's ACTIVE enrollment (p_request_sha256: the
-- requestSha256 of the enrollment generation the reader read). One row per requested chunk key, in a closed state set:
--   absent  no effect row for (org, chunk key): another org's key, or unpublished;
--   revoked an erasure-history row of the org committed after the publish snapshot (whatever hold is live) that
--           covers the effect's session, is unbound, is bound 'org', or any history row at all while either recorder's
--           continuity is broken (cutover_effect_revoked, "scoped revocation" above);
--   stale   the reader's enrollment is not the org's latest hold; or the effect belongs to an earlier generation and the
--           latest hold has not adopted it; or SQL's current generation of the session moved; or a direct effect's
--           attempt is no longer its batch's current one;
--   pending published, not yet committed by its writer (including a writer that crashed before its commit);
--   ineligible committed as fenced by the writer's commit evidence (a mixed batch's fenced group);
--   visible otherwise (committed).
-- A NULL org, request hash, key array or key raises 22004 (never an empty answer a caller could read as nothing to
-- refuse); more than 10000 keys raises 22023.
-- SUBJECT BINDING: p_org is the caller's. bulls96_read_api is ONE shared service role for every tenant, so the
-- database cannot bind the authenticated subject. The read API passes only the org of the verified token's identity
-- (canonical.ts: scope.orgId = identity.orgId, after the pointer tenant check), which its tests pin. What the role can
-- learn for an org it names is the state, kind and session key of chunk keys it already knows, a strict subset of the
-- canonical pointers and objects the same service already reads for every tenant. It writes nothing.
CREATE OR REPLACE FUNCTION sessions.cutover_effect_verdict(p_org text, p_request_sha256 text, p_chunk_keys text[])
RETURNS TABLE (chunk_key text, state text, kind text, session_key text)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE l record;
BEGIN
  IF p_org IS NULL OR p_request_sha256 IS NULL OR p_chunk_keys IS NULL OR array_position(p_chunk_keys, NULL) IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE = '22004', MESSAGE = 'cutover verdict: null org, request or chunk key';
  END IF;
  IF cardinality(p_chunk_keys) > 10000 THEN RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'cutover verdict: too many keys'; END IF;
  SELECT * INTO l FROM sessions.cutover_latest_hold(p_org);
  RETURN QUERY
  SELECT k.key,
         CASE
           WHEN e.chunk_key IS NULL THEN 'absent'
           WHEN sessions.cutover_effect_revoked(p_org, e.published_snapshot, e.workspace_id, e.user_id, e.origin_id, e.source, e.session_id) THEN 'revoked'
           -- 062340's recorder broken: erasures may be missing from the history altogether, so nothing is served.
           WHEN NOT sessions.ingest_org_erasure_history_recording() THEN 'stale'
           WHEN l.epoch IS NULL OR l.request_sha256 IS DISTINCT FROM p_request_sha256 THEN 'stale'
           WHEN e.hold_epoch IS DISTINCT FROM l.epoch AND NOT (
                  EXISTS (SELECT 1 FROM sessions.cutover_effect_adoptions a
                           WHERE a.effect_org = p_org AND a.chunk_key = e.chunk_key AND a.hold_epoch = l.epoch)
                  AND coalesce((SELECT sessions.ingest_org_erasure_history_covers(b.fence_at) FROM sessions.ingest_org_erasure_history_bindings b
                                 WHERE b.epoch = e.hold_epoch AND b.bound_org = p_org), false)) THEN 'stale'
           WHEN (SELECT (g.epoch, g.resets) IS DISTINCT FROM (e.gen_epoch, e.gen_resets)
                   FROM sessions.cutover_effect_generation(p_org, e.workspace_id, e.user_id, e.origin_id, e.source, e.session_id) g) THEN 'stale'
           WHEN e.committed_at IS NULL THEN 'pending'
           WHEN e.eligible IS NOT TRUE THEN 'ineligible'
           WHEN e.kind = 'direct' AND NOT EXISTS (SELECT 1 FROM sessions.cutover_batch_attempts a
                  WHERE a.effect_org = p_org AND a.batch_digest = e.effect_digest AND a.attempt_token = e.attempt_token) THEN 'stale'
           ELSE 'visible'
         END,
         e.kind, e.session_key
    FROM unnest(p_chunk_keys) AS k(key)
    LEFT JOIN sessions.cutover_effects e ON e.effect_org = p_org AND e.chunk_key = k.key;
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_verdict(text, text, text[]) FROM PUBLIC;

-- Adopt an earlier generation's committed effect into the org's LATEST hold (G+1), for the new enrollment (its
-- requestSha256 and, for a direct effect, its S3 fence instance), proving continuity now. Idempotent. Answers adopted,
-- or (in order) refused_invalid, absent, refused_hold_changed (p_hold_epoch is not the latest hold, or the request does
-- not name it), refused_unbound (G+1 has no bound FULL yet, or G had none), refused_not_bridged (G was not released
-- with bridge_complete), refused_uncovered (coverage broken since G's fence, or recorders disarmed),
-- refused_fence_recreated (a direct effect under another fence instance), refused_erased (revoked),
-- refused_generation, refused_not_committed (pending or ineligible), refused_stale (a direct attempt superseded). An
-- effect of the latest hold itself needs no adoption (answers adopted, writes nothing).
CREATE OR REPLACE FUNCTION sessions.cutover_effect_adopt(p_org text, p_chunk_key text, p_hold_epoch uuid, p_request_sha256 text, p_fence_instance text)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE cur sessions.cutover_effects%ROWTYPE; l record; g record; gh sessions.ingest_org_admission_holds%ROWTYPE;
  gb sessions.ingest_org_erasure_history_bindings%ROWTYPE;
BEGIN
  IF num_nulls(p_org, p_chunk_key, p_hold_epoch, p_request_sha256) > 0 THEN RETURN 'refused_invalid'; END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF NOT FOUND THEN RETURN 'absent'; END IF;
  SELECT * INTO l FROM sessions.cutover_latest_hold(p_org);
  IF l.epoch IS DISTINCT FROM p_hold_epoch OR l.request_sha256 IS DISTINCT FROM p_request_sha256 THEN RETURN 'refused_hold_changed'; END IF;
  IF l.bound IS NOT TRUE THEN RETURN 'refused_unbound'; END IF;
  IF cur.hold_epoch IS DISTINCT FROM l.epoch THEN
    -- CONTINUITY from G (the effect's own hold) to now.
    SELECT * INTO gh FROM sessions.ingest_org_admission_holds x WHERE x.epoch = cur.hold_epoch AND x.held_org = p_org;
    IF NOT FOUND OR gh.state IS DISTINCT FROM 'released' OR gh.release_reason IS DISTINCT FROM 'bridge_complete' THEN RETURN 'refused_not_bridged'; END IF;
    SELECT * INTO gb FROM sessions.ingest_org_erasure_history_bindings x WHERE x.epoch = cur.hold_epoch AND x.bound_org = p_org;
    IF NOT FOUND THEN RETURN 'refused_unbound'; END IF;
    IF NOT sessions.ingest_org_erasure_history_covers(gb.fence_at) OR NOT sessions.ingest_org_erasure_history_recording() THEN RETURN 'refused_uncovered'; END IF;
    IF cur.kind = 'direct' AND cur.fence_instance IS DISTINCT FROM p_fence_instance THEN RETURN 'refused_fence_recreated'; END IF;
  END IF;
  -- Scoped, as the verdict: an erase of another session does not refuse the adoption.
  IF sessions.cutover_effect_revoked(p_org, cur.published_snapshot, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id) THEN
    RETURN 'refused_erased';
  END IF;
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id);
  IF (g.epoch, g.resets) IS DISTINCT FROM (cur.gen_epoch, cur.gen_resets) THEN RETURN 'refused_generation'; END IF;
  IF cur.committed_at IS NULL OR cur.eligible IS NOT TRUE THEN RETURN 'refused_not_committed'; END IF;
  IF cur.kind = 'direct' AND NOT EXISTS (SELECT 1 FROM sessions.cutover_batch_attempts a
       WHERE a.effect_org = p_org AND a.batch_digest = cur.effect_digest AND a.attempt_token = cur.attempt_token) THEN
    RETURN 'refused_stale';
  END IF;
  IF cur.hold_epoch IS DISTINCT FROM l.epoch THEN
    INSERT INTO sessions.cutover_effect_adoptions (effect_org, chunk_key, hold_epoch) VALUES (p_org, p_chunk_key, l.epoch) ON CONFLICT DO NOTHING;
  END IF;
  RETURN 'adopted';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_effect_adopt(text, text, uuid, text, text) FROM PUBLIC;

-- ---- direct writes (design 2c; owner of the writer contract: sessions-s3-admission-fence) ----

-- Prepare one (batch, group) effect of a direct claim, after the chunk write and before the S3 commit. The row is
-- PREPARED: never served. Requires, in order:
--   refused_invalid      every argument non-NULL, and no NULL element in p_applied_row_ids;
--   the DIRECT hold predicate (cutover_direct_hold): refused_hold_changed, refused_not_bridged, refused_rolled_back,
--                        refused_unbound or refused_uncovered;
--   refused_stale        the batch's CURRENT attempt (CAS order, cutover_batch_attempts);
--   refused_erased       no erasure committed after the claim's bound;
--   refused_generation   the claim's generation (S3 side) equals SQL's current one, in BOTH directions;
--   refused_conflict     a chunk key once bound is immutable: any other kind, session, digest or chunk sha refuses,
--                        and so does the same attempt with another attestation. A HIGHER current attempt may
--                        supersede an UNACTIVATED row of the same batch and group;
--   refused_already_visible the row is already committed.
-- Answers prepared otherwise.
CREATE OR REPLACE FUNCTION sessions.cutover_direct_prepare(
  p_org text, p_chunk_key text, p_batch_digest text, p_chunk_sha text,
  p_workspace text, p_user text, p_origin text, p_source text, p_session text, p_session_key text,
  p_attempt_seq bigint, p_attempt_token uuid, p_claim_epoch bigint, p_claim_resets bigint,
  p_fence_instance text, p_hold_epoch uuid, p_request_sha256 text, p_applied_row_ids uuid[], p_bound pg_snapshot)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  att sessions.cutover_batch_attempts%ROWTYPE;
  cur sessions.cutover_effects%ROWTYPE;
  v_ans text;
  v_cov timestamptz;
  g record;
BEGIN
  IF num_nulls(p_org, p_chunk_key, p_batch_digest, p_chunk_sha, p_workspace, p_user, p_origin, p_source, p_session, p_session_key,
               p_attempt_seq, p_attempt_token, p_claim_epoch, p_claim_resets, p_fence_instance, p_hold_epoch, p_request_sha256,
               p_applied_row_ids, p_bound) > 0
     OR array_position(p_applied_row_ids, NULL) IS NOT NULL THEN
    RETURN 'refused_invalid';
  END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  v_ans := sessions.cutover_direct_hold(p_org, p_hold_epoch, p_request_sha256);
  IF v_ans IS DISTINCT FROM 'ok' THEN RETURN v_ans; END IF;
  v_cov := sessions.ingest_org_erasure_history_coverage_start();
  IF v_cov IS NULL THEN RETURN 'refused_uncovered'; END IF;
  SELECT * INTO att FROM sessions.cutover_batch_attempts a WHERE a.effect_org = p_org AND a.batch_digest = p_batch_digest;
  IF NOT FOUND OR (att.attempt_seq, att.attempt_token) IS DISTINCT FROM (p_attempt_seq, p_attempt_token) THEN RETURN 'refused_stale'; END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_bound)) THEN
    RETURN 'refused_erased';
  END IF;
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, p_workspace, p_user, p_origin, p_source, p_session);
  IF (g.epoch, g.resets) IS DISTINCT FROM (p_claim_epoch, p_claim_resets) THEN RETURN 'refused_generation'; END IF;
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF FOUND THEN
    IF (cur.kind, cur.effect_digest, cur.chunk_sha, cur.session_key, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id)
       IS DISTINCT FROM ('direct', p_batch_digest, p_chunk_sha, p_session_key, p_workspace, p_user, p_origin, p_source, p_session) THEN
      RETURN 'refused_conflict';
    END IF;
    IF cur.committed_at IS NOT NULL THEN RETURN 'refused_already_visible'; END IF;
    IF (cur.attempt_seq, cur.attempt_token) IS NOT DISTINCT FROM (p_attempt_seq, p_attempt_token) THEN
      -- The same attempt again: replay-safe only with the identical attestation.
      IF (cur.claim_epoch, cur.claim_resets, cur.fence_instance, cur.hold_epoch, cur.enrollment_request_sha256, cur.applied_row_ids, cur.published_snapshot::text)
         IS DISTINCT FROM (p_claim_epoch, p_claim_resets, p_fence_instance, p_hold_epoch, p_request_sha256, p_applied_row_ids, p_bound::text) THEN
        RETURN 'refused_conflict';
      END IF;
      RETURN 'prepared';
    END IF;
    IF p_attempt_seq <= cur.attempt_seq THEN RETURN 'refused_stale'; END IF;
    -- A higher current attempt supersedes the unactivated row: its claim's attestation replaces the old one.
    UPDATE sessions.cutover_effects SET attempt_seq = p_attempt_seq, attempt_token = p_attempt_token, claim_epoch = p_claim_epoch,
      claim_resets = p_claim_resets, fence_instance = p_fence_instance, applied_row_ids = p_applied_row_ids,
      published_snapshot = p_bound, gen_epoch = g.epoch, gen_resets = g.resets, hold_epoch = p_hold_epoch, coverage_start = v_cov,
      enrollment_request_sha256 = p_request_sha256
      WHERE effect_org = p_org AND chunk_key = p_chunk_key;
    RETURN 'prepared';
  END IF;
  INSERT INTO sessions.cutover_effects (effect_org, chunk_key, kind, effect_digest, workspace_id, user_id, origin_id, source,
      session_id, session_key, gen_epoch, gen_resets, published_snapshot, hold_epoch, attempt_token, attempt_seq, chunk_sha,
      claim_epoch, claim_resets, fence_instance, applied_row_ids, coverage_start, enrollment_request_sha256)
    VALUES (p_org, p_chunk_key, 'direct', p_batch_digest, p_workspace, p_user, p_origin, p_source, p_session, p_session_key,
      g.epoch, g.resets, p_bound, p_hold_epoch, p_attempt_token, p_attempt_seq, p_chunk_sha,
      p_claim_epoch, p_claim_resets, p_fence_instance, p_applied_row_ids, v_cov, p_request_sha256);
  RETURN 'prepared';
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_direct_prepare(text, text, text, text, text, text, text, text, text, text, bigint, uuid, bigint, bigint, text, uuid, text, uuid[], pg_snapshot) FROM PUBLIC;

-- Activate a prepared direct effect, after the S3 commit, from the RE-READ committed batch record (the writer's
-- commit-bound evidence). The attestation must name exactly this group's chunk, batch digest, session, claim
-- generation, fence instance and hold epoch, and its eligibility. Every call, idempotent ones included, re-checks the
-- hold, the binding, coverage, the barrier, revocation and generation. Answers:
--   committed / ineligible       as cutover_effect_commit;
--   refused_invalid              a NULL argument;
--   absent                       no such row;
--   refused_conflict             another kind, batch, chunk sha, session, claim generation or hold epoch, or eligibility
--                                contradicting the recorded one;
--   refused_stale                not the batch's current attempt;
--   refused_fence_recreated      the S3 fence instance differs from the one the claim read;
--   the DIRECT hold predicate    re-checked on the recorded hold and request (cutover_direct_hold): a newer install,
--                                a not-yet-bridged or rolled-back hold refuse;
--   refused_uncovered            062340's coverage period is not the one in force at prepare (a truncate or a down
--                                and reapply since), or no longer reaches the fence;
--   refused_unidentified         a history row in the window has no row_id (written before the forward column);
--   refused_stale_claim          REPLAY BARRIER: a history row in the window is not in the claim's applied set (a later
--                                receipt cannot qualify the stale claim, only a new claim can);
--   refused_erased / refused_generation.
CREATE OR REPLACE FUNCTION sessions.cutover_direct_activate(
  p_org text, p_chunk_key text, p_batch_digest text, p_chunk_sha text, p_session_key text,
  p_attempt_seq bigint, p_attempt_token uuid, p_claim_epoch bigint, p_claim_resets bigint,
  p_fence_instance text, p_hold_epoch uuid, p_request_sha256 text, p_eligible boolean)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  att sessions.cutover_batch_attempts%ROWTYPE;
  cur sessions.cutover_effects%ROWTYPE;
  b sessions.ingest_org_erasure_history_bindings%ROWTYPE;
  v_ans text;
  g record;
BEGIN
  IF num_nulls(p_org, p_chunk_key, p_batch_digest, p_chunk_sha, p_session_key, p_attempt_seq, p_attempt_token,
               p_claim_epoch, p_claim_resets, p_fence_instance, p_hold_epoch, p_request_sha256, p_eligible) > 0 THEN
    RETURN 'refused_invalid';
  END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO cur FROM sessions.cutover_effects e WHERE e.effect_org = p_org AND e.chunk_key = p_chunk_key FOR UPDATE;
  IF NOT FOUND THEN RETURN 'absent'; END IF;
  IF cur.kind IS DISTINCT FROM 'direct' OR cur.effect_digest IS DISTINCT FROM p_batch_digest THEN RETURN 'refused_conflict'; END IF;
  SELECT * INTO att FROM sessions.cutover_batch_attempts a WHERE a.effect_org = p_org AND a.batch_digest = p_batch_digest;
  IF NOT FOUND OR (att.attempt_seq, att.attempt_token) IS DISTINCT FROM (p_attempt_seq, p_attempt_token)
     OR (cur.attempt_seq, cur.attempt_token) IS DISTINCT FROM (p_attempt_seq, p_attempt_token) THEN
    RETURN 'refused_stale';
  END IF;
  IF (cur.chunk_sha, cur.session_key, cur.claim_epoch, cur.claim_resets, cur.hold_epoch, cur.enrollment_request_sha256)
     IS DISTINCT FROM (p_chunk_sha, p_session_key, p_claim_epoch, p_claim_resets, p_hold_epoch, p_request_sha256) THEN
    RETURN 'refused_conflict';
  END IF;
  IF cur.fence_instance IS DISTINCT FROM p_fence_instance THEN RETURN 'refused_fence_recreated'; END IF;
  v_ans := sessions.cutover_direct_hold(p_org, cur.hold_epoch, cur.enrollment_request_sha256);
  IF v_ans IS DISTINCT FROM 'ok' THEN RETURN v_ans; END IF;
  -- The SAME immutable binding and coverage period as at prepare: the window cannot move.
  SELECT * INTO b FROM sessions.ingest_org_erasure_history_bindings x WHERE x.epoch = cur.hold_epoch AND x.bound_org = p_org;
  IF NOT FOUND OR sessions.ingest_org_erasure_history_coverage_start() IS DISTINCT FROM cur.coverage_start THEN
    RETURN 'refused_uncovered';
  END IF;
  -- REPLAY BARRIER, per erasure effect (lander 9e7fe0bed903 / 70ed13b38592): every history row of the org at or after
  -- the BOUND fence (earlier rows are in the hold's FULL, which read SQL directly) that is visible in the claim's bound.
  -- Any UNIDENTIFIED row refuses; every identified one must be in the applied set (two-valued: NOT EXISTS).
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h
              WHERE h.erased_org = p_org AND h.at >= b.fence_at AND pg_visible_in_snapshot(h.xid, cur.published_snapshot) AND h.row_id IS NULL) THEN
    RETURN 'refused_unidentified';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h
              WHERE h.erased_org = p_org AND h.at >= b.fence_at AND pg_visible_in_snapshot(h.xid, cur.published_snapshot)
                AND NOT EXISTS (SELECT 1 FROM unnest(cur.applied_row_ids) AS a(id) WHERE a.id = h.row_id)) THEN
    RETURN 'refused_stale_claim';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, cur.published_snapshot)) THEN
    RETURN 'refused_erased';
  END IF;
  SELECT * INTO g FROM sessions.cutover_effect_generation(p_org, cur.workspace_id, cur.user_id, cur.origin_id, cur.source, cur.session_id);
  IF (g.epoch, g.resets) IS DISTINCT FROM (cur.gen_epoch, cur.gen_resets) OR (g.epoch, g.resets) IS DISTINCT FROM (cur.claim_epoch, cur.claim_resets) THEN
    RETURN 'refused_generation';
  END IF;
  IF cur.committed_at IS NOT NULL THEN
    IF cur.eligible IS DISTINCT FROM p_eligible THEN RETURN 'refused_conflict'; END IF;
    RETURN CASE WHEN cur.eligible THEN 'committed' ELSE 'ineligible' END;
  END IF;
  UPDATE sessions.cutover_effects SET committed_at = clock_timestamp(), eligible = p_eligible WHERE effect_org = p_org AND chunk_key = p_chunk_key;
  RETURN CASE WHEN p_eligible THEN 'committed' ELSE 'ineligible' END;
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_direct_activate(text, text, text, text, text, bigint, uuid, bigint, bigint, text, uuid, text, boolean) FROM PUBLIC;

-- ---- T192 reader restore: the org's erasure watermark (lander 465909dea960; reader owner sessions-partial-canonical,
-- review 674e848a2b3b agreed in 249e842cdae7) ----
-- A cache key for the reader's ORG-scoped restored record: a JCS digest of the sorted 062340 history row_ids of the org
-- at or after the CURRENT enrollment's bound fence, plus a count, with whether that set is proven complete and
-- whether an erasure write of the org is uncommitted right now.
--
-- RECORDED CONDITIONS (review 674e848a2b3b, agreed by the reader owner):
--   (i)   bound to the CURRENT enrollment: p_request_sha256 must name the org's LATEST hold (cutover_latest_hold), else
--         state = 'stale' (covered false). fence_at comes from that hold's 062340 binding row, never from the caller.
--   (ii)  watermark_sha256 = sha256 of the JCS array of the row_id strings (lowercase canonical uuid text), sorted by
--         memcmp of their UTF-8 bytes (COLLATE "C" over ASCII). The empty set is "[]". The count is returned too.
--   (iii) it depends on 062560's forward row_id column. Until 062560 lands it does not exist, so the reader's restore
--         path stays disabled.
--   (iv)  EXECUTE for bulls96_read_api only. It reveals counts and digests of the org the read API names: the
--         verified token's org, as for cutover_effect_verdict.
-- covered = false when any of these holds: no binding row for the hold; coverage does not reach the fence
-- (covers(fence_at)); 062340's recording() or 062560's cutover_scope_recording() is broken (permanent); or any
-- UNIDENTIFIED row (row_id NULL) is in the window (permanent for that hold). The watermark is ORG-scoped: it moves on
-- ANY history row of the org, including a scoped erase of another session. Scoped revocation is NOT reused here.
--
-- AN UNCOMMITTED ERASE, DESPITE MVCC: its history row is invisible to every other snapshot until it commits. But
-- 062340's recorder takes the org's hold key SHARED (ingest_org_admission_hold_key) in the writer's transaction and
-- holds it until that transaction ends. `in_flight` is true while any OTHER backend holds that advisory key (granted,
-- in pg_locks). This is independent of snapshots.
--
-- ORDERING (why the lock check comes FIRST): the function is VOLATILE, so each statement inside it takes a NEW snapshot
-- (READ COMMITTED). It reads pg_locks first and the history set in a LATER statement. At commit, PostgreSQL makes a
-- transaction visible to new snapshots before it releases its locks. So an erase whose lock is not seen in step 1 has
-- either already committed, and is visible to step 2's later snapshot (it is in the set), or takes the key only after
-- step 1, which means it began after the check.
--
-- THE FINAL CHECK. The reader asks twice: before its reads, and after them before release, each time in a fresh
-- statement. It requires an identical watermark and count, covered = true and in_flight = false both times. The second
-- ask is the linearization point. An erase that begins (takes the key) after it is ordered after the read, and serving
-- what was read is then within the accepted "last verdict to external send" interval (lander c87b55a16c86).
--
-- False positives: any other holder of the org key (062320's admission _check takes it SHARED, the lifecycle takes it
-- EXCLUSIVE) also gives in_flight. The reader answers 503 and retries. That costs availability, never safety.
CREATE OR REPLACE FUNCTION sessions.cutover_hold_key_holders(p_org text) RETURNS bigint
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  -- A bigint advisory key appears in pg_locks as classid = its high 32 bits, objid = its low 32 bits, objsubid = 1.
  SELECT count(*) FROM pg_locks AS l, (SELECT sessions.ingest_org_admission_hold_key(p_org) AS k) AS key
   WHERE l.locktype = 'advisory' AND l.granted AND l.pid <> pg_backend_pid() AND l.objsubid = 1
     AND l.database = (SELECT d.oid FROM pg_database AS d WHERE d.datname = current_database())
     AND l.classid::bigint = ((key.k >> 32) & 4294967295) AND l.objid::bigint = (key.k & 4294967295)
$$;
REVOKE ALL ON FUNCTION sessions.cutover_hold_key_holders(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION sessions.cutover_restore_watermark(p_org text, p_request_sha256 text,
  OUT state text, OUT watermark_sha256 text, OUT count bigint, OUT covered boolean, OUT in_flight boolean)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE l record; b sessions.ingest_org_erasure_history_bindings%ROWTYPE; v_ids text;
BEGIN
  IF p_org IS NULL OR p_request_sha256 IS NULL THEN
    RAISE EXCEPTION USING ERRCODE = '22004', MESSAGE = 'cutover restore watermark: null org or request';
  END IF;
  -- READ COMMITTED only: the lock-first ORDERING needs each later statement to take a NEW snapshot. Under REPEATABLE READ
  -- or SERIALIZABLE the snapshot predates the lock check.
  IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION USING ERRCODE = '40001'; END IF;
  -- STEP 1, its own statement: an erasure write of the org that is uncommitted right now.
  in_flight := sessions.cutover_hold_key_holders(p_org) > 0;
  -- STEP 2 onward: later statements, so later snapshots (see ORDERING).
  SELECT * INTO l FROM sessions.cutover_latest_hold(p_org);
  IF l.epoch IS NULL OR l.request_sha256 IS DISTINCT FROM p_request_sha256 THEN
    state := 'stale'; watermark_sha256 := NULL; count := 0; covered := false; RETURN;
  END IF;
  state := 'current';
  SELECT * INTO b FROM sessions.ingest_org_erasure_history_bindings x WHERE x.epoch = l.epoch AND x.bound_org = p_org;
  IF NOT FOUND THEN watermark_sha256 := NULL; count := 0; covered := false; RETURN; END IF;
  SELECT count(*), coalesce('[' || string_agg('"' || h.row_id::text || '"', ',' ORDER BY h.row_id::text COLLATE "C") || ']', '[]')
    INTO count, v_ids
    FROM sessions.ingest_org_erasure_history AS h WHERE h.erased_org = p_org AND h.at >= b.fence_at AND h.row_id IS NOT NULL;
  watermark_sha256 := encode(sha256(convert_to(v_ids, 'UTF8')), 'hex');
  covered := sessions.ingest_org_erasure_history_covers(b.fence_at)
    AND sessions.ingest_org_erasure_history_recording() AND sessions.cutover_scope_recording()
    AND NOT EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history AS h WHERE h.erased_org = p_org AND h.at >= b.fence_at AND h.row_id IS NULL);
END $$;
REVOKE ALL ON FUNCTION sessions.cutover_restore_watermark(text, text) FROM PUBLIC;

-- PROPOSED GRANTS (for Pipeline's review; not applied anywhere). The publisher role needs runtime identity evidence
-- (which deployed process connects as it) before any grant lands (lander 6fbfb004dd91).
GRANT EXECUTE ON FUNCTION sessions.cutover_effect_verdict(text, text, text[]) TO bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.cutover_restore_watermark(text, text) TO bulls96_read_api; -- condition (iv)
-- The adopter is the new enrollment's bridge tool; its role is TO BE CONFIRMED (proposed: the ingest role).
GRANT EXECUTE ON FUNCTION sessions.cutover_effect_adopt(text, text, uuid, text, text) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_effect_publish(text, text, text, text, text, text, text, text, text, text, pg_snapshot, bigint, uuid) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_effect_commit(text, text, text, boolean, bigint, uuid) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_attempt_register(text, text, bigint, uuid, uuid) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_drain_lease_register(text, bigint) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_direct_prepare(text, text, text, text, text, text, text, text, text, text, bigint, uuid, bigint, bigint, text, uuid, text, uuid[], pg_snapshot) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.cutover_direct_activate(text, text, text, text, text, bigint, uuid, bigint, bigint, text, uuid, text, boolean) TO bulls96_session_ingest;
-- Role-verify changes to propose with the landing (Pipeline owns them): bulls96_read_api gains EXECUTE on
-- cutover_effect_verdict ONLY. No runtime role gets a privilege on sessions.cutover_effects, cutover_batch_attempts,
-- cutover_effect_adoptions, cutover_effect_generation, cutover_live_hold, cutover_latest_hold, cutover_direct_hold,
-- or the history's row_id (no sequence exists to grant). The function-boundary inventory classifies the eleven
-- functions (SECURITY DEFINER, search_path pinned).
--
-- AVAILABILITY (fence owner 45b0081b5dc1, for the lander to accept explicitly): after the cutover, EVERY direct write
-- of an enrolled org depends on this SQL authority (attempt_register, prepare, activate) on the ingest path, within
-- the consumer's 3 s budget. SQL unavailable means the write is refused or retried, never admitted unverified.
--
-- ROLLOUT (062340 owner review bee89c85eb5c, item 4): a hold installed BEFORE this slot whose window holds any
-- unidentified (pre-062560) history row can never certify a direct claim (refused_unidentified, permanent: those rows
-- are immutable and no backfill is proven against 062340's insert-only invariant). To requalify such an org: release
-- the old hold (verified_rollback, or bridge_complete through the drain path), then install a NEW hold after 062560
-- committed, run its fresh FULL, seal and bind it. The new hold's window starts at its own fence_at, after every
-- unidentified row, and its FULL covers everything before. A reinstall is a gated operation (Khaliq's OK).
