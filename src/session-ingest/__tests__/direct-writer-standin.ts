/**
 * DISPOSABLE, TEST-ONLY stand-in for the direct-writer contract (design 2c; lander 8c9446631a3f). Not a migration,
 * not product code: schema `direct_proof` in a test database over every real migration (062320 hold, 062340 history).
 * It pins the checks the 062560 authority must make for a DIRECT effect:
 *   - one row per (org, chunk_key), with attribution immutable: a prepare naming another session, batch or chunk
 *     digest for the same chunk key is `refused_conflict`;
 *   - attempts ordered by the authority: a prepare carries the S3 claim's monotonic attempt number. A higher attempt
 *     supersedes an UNACTIVATED row (compare-and-set on the stored attempt); a lower or equal-with-another-token one
 *     is `refused_delayed` / `refused_token`. Token inequality alone is never ordering;
 *   - prepare never makes anything servable (state `prepared`: verdict absent);
 *   - activate needs: the same (attempt, token); commit evidence for that attempt naming the effect ELIGIBLE (the
 *     durable, commit-bound per-effect eligibility the S3 batch record must carry); the replay barrier (every
 *     erasure the claim's bound sees must already be in the fence the claim read: `applied`, recorded at prepare,
 *     never replaced later); no erasure after the bound; the hold live. Idempotent, and it rechecks revocation.
 *   - the applied marker is an explicit SET of applied erasure-history EFFECTS (per-row identity, not per xid: one
 *     transaction may carry several effects of one org) for one fence instance (not a snapshot:
 *     a snapshot shows transaction visibility, not a successful S3 replay). Holes and out-of-order application show
 *     as missing members; a recreated fence (another instance) certifies nothing the claim recorded.
 *   - the activation attestation is the batch record re-read, and the authority extracts the ONE group entry for this
 *     chunk and binds session, generation (epoch, resets), batch digest, fence instance, attempt and token.
 */
export const DIRECT_STAND_IN = `
CREATE SCHEMA direct_proof;
CREATE TABLE direct_proof.effects (
  effect_org text NOT NULL, chunk_key text NOT NULL, session_key text NOT NULL, batch_digest text NOT NULL, chunk_sha text NOT NULL,
  attempt int NOT NULL, token text NOT NULL, bound pg_snapshot NOT NULL,
  -- The claim's fence read: its fence instance and generation, and the EXPLICIT set of erasure-history entries that
  -- fence certifies as applied (by xid), never a snapshot: holes stay visible as missing members.
  fence_instance text NOT NULL, epoch int NOT NULL, resets int NOT NULL, applied text[] NOT NULL,
  state text NOT NULL CHECK (state IN ('prepared', 'visible', 'refused')), activation_snapshot pg_snapshot,
  PRIMARY KEY (effect_org, chunk_key));
CREATE FUNCTION direct_proof.history_after(p_org text, p_snap pg_snapshot) RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_snap)) $$;
-- Per-EFFECT identity of one erasure-history row. 062340 gives rows only the transaction's xid (shared by every effect
-- of one transaction, no uniqueness), so the stand-in uses (xid, ctid): stable because the history is insert-only
-- (no UPDATE, no DELETE, TRUNCATE refused). Production needs a real per-row identity column (B's forward migration).
CREATE FUNCTION direct_proof.effect_id(p_xid xid8, p_ctid tid) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT p_xid::text || ':' || p_ctid::text $$;
-- The replay barrier: an erasure EFFECT visible in the claim's bound that the fence it read does not certify as
-- applied. Complete enumeration by effect, never by transaction: the first applied effect of a transaction never
-- certifies its siblings.
CREATE FUNCTION direct_proof.stale_claim(p_org text, p_bound pg_snapshot, p_applied text[]) RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org
                  AND pg_visible_in_snapshot(h.xid, p_bound) AND NOT (direct_proof.effect_id(h.xid, h.ctid) = ANY (p_applied))) $$;
CREATE FUNCTION direct_proof.prepare(p_org text, p_chunk text, p_session text, p_digest text, p_sha text, p_attempt int, p_token text,
  p_bound pg_snapshot, p_instance text, p_epoch int, p_resets int, p_applied text[]) RETURNS text LANGUAGE plpgsql VOLATILE AS $$
DECLARE r direct_proof.effects%ROWTYPE;
BEGIN
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO r FROM direct_proof.effects WHERE effect_org = p_org AND chunk_key = p_chunk FOR UPDATE;
  IF NOT FOUND THEN
    INSERT INTO direct_proof.effects VALUES (p_org, p_chunk, p_session, p_digest, p_sha, p_attempt, p_token, p_bound, p_instance, p_epoch, p_resets, p_applied, 'prepared', NULL);
    RETURN 'prepared';
  END IF;
  IF r.session_key <> p_session OR r.batch_digest <> p_digest OR r.chunk_sha <> p_sha THEN RETURN 'refused_conflict'; END IF;
  IF p_attempt < r.attempt THEN RETURN 'refused_delayed'; END IF;
  IF p_attempt = r.attempt THEN RETURN CASE WHEN p_token = r.token THEN r.state ELSE 'refused_token' END; END IF;
  -- A higher attempt: supersede only an unactivated row (CAS on the stored attempt). Bound and applied are the new claim's.
  IF r.state = 'visible' THEN RETURN 'refused_already_visible'; END IF;
  UPDATE direct_proof.effects SET attempt = p_attempt, token = p_token, bound = p_bound, fence_instance = p_instance, epoch = p_epoch,
         resets = p_resets, applied = p_applied, state = 'prepared'
   WHERE effect_org = p_org AND chunk_key = p_chunk AND attempt = r.attempt;
  RETURN 'prepared';
END $$;
-- p_evidence: the re-read S3 batch record, as jsonb {state, attempt, token, digest, fenceInstance, groups: [{chunkKey,
-- sessionKey, eligible, epoch, resets}]}. The authority extracts the entry for THIS chunk and binds every field.
CREATE FUNCTION direct_proof.activate(p_org text, p_chunk text, p_attempt int, p_token text, p_evidence jsonb) RETURNS text
LANGUAGE plpgsql VOLATILE AS $$
DECLARE r direct_proof.effects%ROWTYPE; g jsonb; n int;
BEGIN
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO r FROM direct_proof.effects WHERE effect_org = p_org AND chunk_key = p_chunk FOR UPDATE;
  IF NOT FOUND THEN RETURN 'refused_absent'; END IF;
  IF r.attempt <> p_attempt OR r.token <> p_token THEN RETURN 'refused_token'; END IF;
  -- Idempotent, with the revocation recheck: an already visible row answers revoked once an erase followed it.
  IF r.state = 'visible' THEN RETURN CASE WHEN direct_proof.history_after(p_org, r.activation_snapshot) THEN 'revoked' ELSE 'visible' END; END IF;
  IF r.state = 'refused' THEN RETURN 'refused'; END IF;
  IF p_evidence IS NULL OR p_evidence->>'state' IS DISTINCT FROM 'committed' OR (p_evidence->>'attempt')::int IS DISTINCT FROM p_attempt
     OR p_evidence->>'token' IS DISTINCT FROM p_token OR p_evidence->>'digest' IS DISTINCT FROM r.batch_digest
     OR p_evidence->>'fenceInstance' IS DISTINCT FROM r.fence_instance THEN RETURN 'refused_evidence'; END IF;
  -- Exactly one group entry for this chunk, naming the prepared session and generation.
  SELECT count(*) INTO n FROM jsonb_array_elements(coalesce(p_evidence->'groups', '[]'::jsonb)) x WHERE x->>'chunkKey' = p_chunk;
  IF n <> 1 THEN RETURN 'refused_evidence'; END IF;
  SELECT x INTO g FROM jsonb_array_elements(p_evidence->'groups') x WHERE x->>'chunkKey' = p_chunk;
  IF g->>'sessionKey' IS DISTINCT FROM r.session_key OR (g->>'epoch')::int IS DISTINCT FROM r.epoch OR (g->>'resets')::int IS DISTINCT FROM r.resets THEN
    RETURN 'refused_evidence';
  END IF;
  IF (g->>'eligible')::boolean IS NOT TRUE THEN
    UPDATE direct_proof.effects SET state = 'refused' WHERE effect_org = p_org AND chunk_key = p_chunk; RETURN 'refused_fenced';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM sessions.ingest_org_admission_holds h WHERE h.held_org = p_org AND (h.state <> 'released' OR h.release_reason = 'bridge_complete')) THEN
    RETURN 'refused_released';
  END IF;
  IF direct_proof.stale_claim(p_org, r.bound, r.applied) THEN RETURN 'refused_stale_claim'; END IF;
  IF direct_proof.history_after(p_org, r.bound) THEN
    UPDATE direct_proof.effects SET state = 'refused' WHERE effect_org = p_org AND chunk_key = p_chunk; RETURN 'refused_erased';
  END IF;
  UPDATE direct_proof.effects SET state = 'visible', activation_snapshot = pg_current_snapshot() WHERE effect_org = p_org AND chunk_key = p_chunk;
  RETURN 'visible';
END $$;
CREATE FUNCTION direct_proof.verdict(p_org text, p_chunk text) RETURNS text LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN e.state IS DISTINCT FROM 'visible' THEN 'absent'
              WHEN direct_proof.history_after(p_org, e.activation_snapshot) THEN 'revoked' ELSE 'visible' END
  FROM (SELECT 1) one LEFT JOIN direct_proof.effects e ON e.effect_org = p_org AND e.chunk_key = p_chunk $$;
`;
