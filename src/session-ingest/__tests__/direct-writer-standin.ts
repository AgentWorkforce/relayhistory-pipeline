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
 */
export const DIRECT_STAND_IN = `
CREATE SCHEMA direct_proof;
CREATE TABLE direct_proof.effects (
  effect_org text NOT NULL, chunk_key text NOT NULL, session_key text NOT NULL, batch_digest text NOT NULL, chunk_sha text NOT NULL,
  attempt int NOT NULL, token text NOT NULL, bound pg_snapshot NOT NULL, applied pg_snapshot NOT NULL,
  state text NOT NULL CHECK (state IN ('prepared', 'visible', 'refused')), activation_snapshot pg_snapshot,
  PRIMARY KEY (effect_org, chunk_key));
CREATE FUNCTION direct_proof.history_after(p_org text, p_snap pg_snapshot) RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org AND NOT pg_visible_in_snapshot(h.xid, p_snap)) $$;
-- The replay barrier: an erasure visible in the claim's bound but NOT in the fence it read (applied).
CREATE FUNCTION direct_proof.stale_claim(p_org text, p_bound pg_snapshot, p_applied pg_snapshot) RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT 1 FROM sessions.ingest_org_erasure_history h WHERE h.erased_org = p_org
                  AND pg_visible_in_snapshot(h.xid, p_bound) AND NOT pg_visible_in_snapshot(h.xid, p_applied)) $$;
CREATE FUNCTION direct_proof.prepare(p_org text, p_chunk text, p_session text, p_digest text, p_sha text, p_attempt int, p_token text,
  p_bound pg_snapshot, p_applied pg_snapshot) RETURNS text LANGUAGE plpgsql VOLATILE AS $$
DECLARE r direct_proof.effects%ROWTYPE;
BEGIN
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO r FROM direct_proof.effects WHERE effect_org = p_org AND chunk_key = p_chunk FOR UPDATE;
  IF NOT FOUND THEN
    INSERT INTO direct_proof.effects VALUES (p_org, p_chunk, p_session, p_digest, p_sha, p_attempt, p_token, p_bound, p_applied, 'prepared', NULL);
    RETURN 'prepared';
  END IF;
  IF r.session_key <> p_session OR r.batch_digest <> p_digest OR r.chunk_sha <> p_sha THEN RETURN 'refused_conflict'; END IF;
  IF p_attempt < r.attempt THEN RETURN 'refused_delayed'; END IF;
  IF p_attempt = r.attempt THEN RETURN CASE WHEN p_token = r.token THEN r.state ELSE 'refused_token' END; END IF;
  -- A higher attempt: supersede only an unactivated row (CAS on the stored attempt). Bound and applied are the new claim's.
  IF r.state = 'visible' THEN RETURN 'refused_already_visible'; END IF;
  UPDATE direct_proof.effects SET attempt = p_attempt, token = p_token, bound = p_bound, applied = p_applied, state = 'prepared'
   WHERE effect_org = p_org AND chunk_key = p_chunk AND attempt = r.attempt;
  RETURN 'prepared';
END $$;
CREATE FUNCTION direct_proof.activate(p_org text, p_chunk text, p_attempt int, p_token text,
  e_state text, e_attempt int, e_token text, e_eligible boolean) RETURNS text LANGUAGE plpgsql VOLATILE AS $$
DECLARE r direct_proof.effects%ROWTYPE;
BEGIN
  PERFORM pg_advisory_xact_lock(sessions.ingest_org_admission_hold_key(p_org));
  SELECT * INTO r FROM direct_proof.effects WHERE effect_org = p_org AND chunk_key = p_chunk FOR UPDATE;
  IF NOT FOUND THEN RETURN 'refused_absent'; END IF;
  IF r.attempt <> p_attempt OR r.token <> p_token THEN RETURN 'refused_token'; END IF;
  -- Idempotent, with the revocation recheck: an already visible row answers revoked once an erase followed it.
  IF r.state = 'visible' THEN RETURN CASE WHEN direct_proof.history_after(p_org, r.activation_snapshot) THEN 'revoked' ELSE 'visible' END; END IF;
  IF r.state = 'refused' THEN RETURN 'refused'; END IF;
  IF e_state IS DISTINCT FROM 'committed' OR e_attempt IS DISTINCT FROM p_attempt OR e_token IS DISTINCT FROM p_token THEN RETURN 'refused_evidence'; END IF;
  IF e_eligible IS NOT TRUE THEN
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
