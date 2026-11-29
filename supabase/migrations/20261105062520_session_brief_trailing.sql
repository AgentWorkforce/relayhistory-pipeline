-- Slot 20261105062520 (reserved, registry receipt 252413542110740480; migration-registry-v3.md line 366).
-- T144 (under T130) session-brief trigger: durable trailing state on sessions.session_brief_wakeups, and the
-- durable commit identity (sessions.session_brief_arms, its arm function and the default-deny 'brief' control).
-- Code only: applying it to any database needs Khaliq's separate explicit OK.
--
-- Why. A run claims a wakeup's generation; committed evidence armed while that lease is outstanding (expired or
-- not: finishWakeup fences by lease_id) is TRAILING work. Before this column, finishWakeup restarted the trailing
-- window at now(), so B's own uncovered time (B, then C, during A's lease) was lost and did not survive a failed
-- run and its retry.
--
-- What changes (1 of 2). One nullable column, no data change:
--   trailing_since  the first committed evidence armed while a lease was outstanding. Set by armWakeup when
--                   lease_id IS NOT NULL and it is NULL; cleared only by a claim (claimWakeups: a new generation
--                   boundary); kept by a failure (rescheduleWakeup); on a generation mismatch finishWakeup sets
--                   pending_since := coalesce(trailing_since, pending_since) (a legacy NULL keeps the conservative
--                   bound, never now()).
-- Existing rows get NULL. Readers that do not know the column are unaffected (store.ts names its columns).
ALTER TABLE sessions.session_brief_wakeups ADD COLUMN trailing_since timestamptz;
COMMENT ON COLUMN sessions.session_brief_wakeups.trailing_since IS
  'T144: first committed evidence armed while a lease was outstanding (the trailing work''s own oldest uncovered time); cleared by the next claim.';

-- ---- What changes (2 of 2). T144 durable commit identity: sessions.session_brief_arms (trigger.ts armIdentity; the SQL mirrors it) ----
-- One row per physical session row (org, workspace, harness, session, machine): the highest ARMED and CONSUMED
-- commit identities. Identity only, no content: the session_index revision, manifest key, raw content sha256,
-- manifest etag (NULL when the writer reported none) and whether that commit is a provable end. Erased with the
-- session (sessions.session_briefs_forget below), so a recreate after the rekey DELETE starts fresh. Owner-only:
-- written by the SECURITY DEFINER arm function, never by a runtime role.
CREATE TABLE sessions.session_brief_arms (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  harness text NOT NULL,
  session_id text NOT NULL,
  machine_id text NOT NULL,
  armed_revision bigint CHECK (armed_revision >= 0),
  armed_key text,
  armed_sha bytea CHECK (octet_length(armed_sha) = 32),
  armed_etag text CHECK (octet_length(armed_etag) <= 4096),
  armed_ended boolean NOT NULL DEFAULT false,
  consumed_revision bigint CHECK (consumed_revision >= 0),
  consumed_key text,
  consumed_sha bytea CHECK (octet_length(consumed_sha) = 32),
  consumed_etag text CHECK (octet_length(consumed_etag) <= 4096),
  consumed_ended boolean NOT NULL DEFAULT false,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (org_id, workspace_id, harness, session_id, machine_id),
  CHECK ((armed_revision IS NULL) = (armed_key IS NULL)),
  CHECK ((consumed_revision IS NULL) = (consumed_key IS NULL)),
  CHECK (armed_revision IS NOT NULL OR consumed_revision IS NOT NULL)
);
ALTER TABLE sessions.session_brief_arms ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_brief_arms FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
  search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;

-- The 'brief' control: optional session intelligence, default deny. session_intel_controls_v1 enumerates its own
-- five features, so its rowset is unchanged; the arm reads both rows directly (global AND workspace enabled).
ALTER TABLE sessions.session_intel_controls DROP CONSTRAINT session_intel_controls_feature_check;
ALTER TABLE sessions.session_intel_controls ADD CONSTRAINT session_intel_controls_feature_check
  CHECK (feature IN ('advisor', 'conflicts', 'dm', 'claims', 'regen', 'brief'));

CREATE FUNCTION sessions.session_brief_arm_enabled(p_org text, p_ws text) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, sessions, pg_temp AS $enabled$
  SELECT coalesce((SELECT g.enabled FROM sessions.session_intel_controls AS g
                    WHERE g.scope = 'global' AND g.feature = 'brief' AND g.org_id IS NULL AND g.workspace_id IS NULL), false)
     AND coalesce((SELECT w.enabled FROM sessions.session_intel_controls AS w
                    WHERE w.scope = 'workspace' AND w.feature = 'brief' AND w.org_id = p_org AND w.workspace_id = p_ws), false)
$enabled$;
REVOKE ALL ON FUNCTION sessions.session_brief_arm_enabled(text, text)
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;

-- Record a committed object as armed when it adds work (trigger.ts armIdentity). Revalidation first: it arms only
-- when it IS the current live session_index row, read FOR UPDATE (the writer already holds that row lock in the
-- same transaction, so both hook paths serialize on it). A reported etag must equal the stored one; a NULL etag
-- matches on (revision, key, raw sha) and arms, but never proves an end. Returns true when the arm record changed.
CREATE FUNCTION sessions.session_brief_arm_v1(p_org text, p_ws text, p_harness text, p_session text, p_machine text,
  p_revision bigint, p_key text, p_sha bytea, p_etag text, p_ended boolean) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, sessions, pg_temp AS $arm$
DECLARE cur record; a sessions.session_brief_arms%ROWTYPE; v_floor bigint; v_ended boolean;
  at_key text; at_sha bytea; at_etag text; at_ended boolean;
BEGIN
  IF p_revision IS NULL OR p_key IS NULL THEN RETURN false; END IF;
  SELECT s.revision, s.manifest_key, s.content_sha256, s.manifest_etag INTO cur FROM sessions.session_index AS s
   WHERE s.org_id = p_org AND s.workspace_id = p_ws AND s.harness = p_harness AND s.session_id = p_session
     AND s.machine_id = p_machine AND s.deleted_at IS NULL
   FOR UPDATE;
  IF NOT FOUND OR cur.revision <> p_revision OR cur.manifest_key <> p_key OR cur.content_sha256 IS DISTINCT FROM p_sha
  THEN RETURN false; END IF; -- not the authoritative current commit
  IF p_etag IS NOT NULL AND p_etag IS DISTINCT FROM cur.manifest_etag THEN RETURN false; END IF;
  v_ended := coalesce(p_ended, false) AND p_etag IS NOT NULL; -- an end needs a provable object
  SELECT * INTO a FROM sessions.session_brief_arms AS r
   WHERE r.org_id = p_org AND r.workspace_id = p_ws AND r.harness = p_harness AND r.session_id = p_session
     AND r.machine_id = p_machine
   FOR UPDATE;
  v_floor := greatest(coalesce(a.armed_revision, -1), coalesce(a.consumed_revision, -1));
  IF p_revision < v_floor THEN RETURN false; END IF; -- an older replay
  IF p_revision > v_floor THEN -- new evidence
    INSERT INTO sessions.session_brief_arms AS r (org_id, workspace_id, harness, session_id, machine_id,
      armed_revision, armed_key, armed_sha, armed_etag, armed_ended)
    VALUES (p_org, p_ws, p_harness, p_session, p_machine, p_revision, p_key, p_sha, p_etag, v_ended)
    ON CONFLICT (org_id, workspace_id, harness, session_id, machine_id) DO UPDATE SET
      armed_revision = excluded.armed_revision, armed_key = excluded.armed_key, armed_sha = excluded.armed_sha,
      armed_etag = excluded.armed_etag, armed_ended = excluded.armed_ended, updated_at = now();
    RETURN true;
  END IF;
  IF a.armed_revision = v_floor THEN at_key := a.armed_key; at_sha := a.armed_sha; at_etag := a.armed_etag; at_ended := a.armed_ended;
  ELSE at_key := a.consumed_key; at_sha := a.consumed_sha; at_etag := a.consumed_etag; at_ended := a.consumed_ended; END IF;
  IF at_key <> p_key OR at_sha IS DISTINCT FROM p_sha OR (at_etag IS NOT NULL AND p_etag IS NOT NULL AND at_etag <> p_etag)
  THEN RETURN false; END IF; -- a different object at a fenced revision
  -- The same object: an ended upgrade needs both etags reported and equal (never via a retained etag).
  IF v_ended AND NOT at_ended AND at_etag IS NOT NULL AND at_etag = p_etag
     AND NOT (a.consumed_revision = p_revision AND a.consumed_key = p_key AND a.consumed_ended) THEN
    UPDATE sessions.session_brief_arms AS r SET armed_revision = p_revision, armed_key = at_key, armed_sha = at_sha,
      armed_etag = at_etag, armed_ended = true, updated_at = now()
     WHERE r.org_id = p_org AND r.workspace_id = p_ws AND r.harness = p_harness AND r.session_id = p_session
       AND r.machine_id = p_machine;
    RETURN true;
  END IF;
  RETURN false; -- a replay, or the other hook path seeing the same commit
END $arm$;
REVOKE ALL ON FUNCTION sessions.session_brief_arm_v1(text, text, text, text, text, bigint, text, bytea, text, boolean)
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;

-- Exclusive producer selection [Pipeline 252594828513476608]: did the SQL producer already record this commit (or a
-- later one) for this physical row? The legacy indexer (service_role, the only role that arms wakeups) asks this after
-- its fenced upsert and skips its own armWakeup when true (src/hoopdb/index.ts sqlBriefProducerArmed), so exactly one
-- producer arms each commit. It reads the arm RECORD the trigger wrote, not the controls: a control flipped between
-- the upsert and this check can neither double-arm (the record exists, so the legacy arm is skipped) nor drop an arm
-- (no record, so the legacy arm runs). Returns one boolean; no identity leaves the function.
CREATE FUNCTION sessions.session_brief_armed_v1(p_org text, p_ws text, p_harness text, p_session text, p_machine text,
  p_revision bigint) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, sessions, pg_temp AS $armed$
  SELECT EXISTS(SELECT 1 FROM sessions.session_brief_arms AS r
    WHERE r.org_id = p_org AND r.workspace_id = p_ws AND r.harness = p_harness AND r.session_id = p_session
      AND r.machine_id = p_machine
      AND greatest(coalesce(r.armed_revision, -1), coalesce(r.consumed_revision, -1)) >= p_revision)
$armed$;
REVOKE ALL ON FUNCTION sessions.session_brief_armed_v1(text, text, text, text, text, bigint)
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;
GRANT EXECUTE ON FUNCTION sessions.session_brief_armed_v1(text, text, text, text, text, bigint) TO service_role;

-- Erase the arm record with the session: the 20261102000000 body plus the arms. A pointer row (session_index)
-- erases its own machine's record; a logical-session row (session_directory) erases every machine's.
CREATE OR REPLACE FUNCTION sessions.session_briefs_forget()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $forget$
BEGIN
  DELETE FROM sessions.session_briefs AS b
   WHERE b.org_id = OLD.org_id AND b.workspace_id = OLD.workspace_id
     AND b.harness = OLD.harness AND b.session_id = OLD.session_id;
  DELETE FROM sessions.session_brief_wakeups AS w
   WHERE w.org_id = OLD.org_id AND w.workspace_id = OLD.workspace_id
     AND w.harness = OLD.harness AND w.session_id = OLD.session_id;
  IF TG_TABLE_NAME = 'session_index' THEN
    DELETE FROM sessions.session_brief_arms AS r
     WHERE r.org_id = OLD.org_id AND r.workspace_id = OLD.workspace_id
       AND r.harness = OLD.harness AND r.session_id = OLD.session_id AND r.machine_id = OLD.machine_id;
  ELSE
    DELETE FROM sessions.session_brief_arms AS r
     WHERE r.org_id = OLD.org_id AND r.workspace_id = OLD.workspace_id
       AND r.harness = OLD.harness AND r.session_id = OLD.session_id;
  END IF;
  RETURN NULL;
END
$forget$;

-- The producer hook [Pipeline ruling 252479239501221888, option B]: ONE row trigger on sessions.session_index arms for
-- BOTH hook paths (the canonical publish and the legacy indexer both write through sessions.upsert_session_index), in
-- the writer's own transaction, so a refused or rolled-back write arms nothing and there is no consumer lag.
-- Eligibility: a LIVE row (deleted_at IS NULL; the erase paths that raise revision also tombstone, so they never arm),
-- on INSERT or on an UPDATE that RAISES the revision (UPDATE OF revision is selected by the SET list, so the strict
-- NEW.revision > OLD.revision check is explicit), with the 'brief' control on (global AND workspace).
-- Etag provability: the upsert keeps the stored etag when the incoming one is NULL (20261025000300), so an UPDATE whose
-- etag is unchanged cannot prove the new revision supplied one: it arms with a NULL etag (ordinary arming). ended is
-- false on both paths: session_index carries no end marker, so end acceleration is NOT wired (recorded follow-up).
-- Due time (trigger.ts planArm at FIXED timing, trigger.ts SQL_PRODUCER_TIMING: the config refuses any other
-- SESSION_BRIEF_MAX_DELAY / IDLE / MAX_WAIT_SECONDS, so producer and consumer never diverge): a first brief (no brief yet) is due pending_since + 8 s,
-- never later than a due already promised; a refresh LEAST(now + 600 s, pending_since + 3600 s). Trailing state as
-- store.ts armWakeup with SESSION_BRIEF_TRAILING on.
CREATE FUNCTION sessions.session_brief_arm_on_index() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, sessions, pg_temp AS $arm_on_index$
DECLARE v_etag text; v_has_brief boolean;
BEGIN
  IF NEW.deleted_at IS NOT NULL THEN RETURN NULL; END IF;
  IF TG_OP = 'UPDATE' AND NOT (NEW.revision > OLD.revision) THEN RETURN NULL; END IF;
  IF NOT sessions.session_brief_arm_enabled(NEW.org_id, NEW.workspace_id) THEN RETURN NULL; END IF;
  v_etag := CASE WHEN TG_OP = 'INSERT' OR NEW.manifest_etag IS DISTINCT FROM OLD.manifest_etag THEN NEW.manifest_etag END;
  IF octet_length(v_etag) > 4096 THEN v_etag := NULL; END IF; -- unprovable rather than a failed writer
  IF NOT sessions.session_brief_arm_v1(NEW.org_id, NEW.workspace_id, NEW.harness, NEW.session_id, NEW.machine_id,
    NEW.revision, NEW.manifest_key, NEW.content_sha256, v_etag, false) THEN RETURN NULL; END IF;
  v_has_brief := EXISTS(SELECT 1 FROM sessions.session_briefs AS b
    WHERE b.org_id = NEW.org_id AND b.workspace_id = NEW.workspace_id AND b.harness = NEW.harness
      AND b.session_id = NEW.session_id AND b.title IS NOT NULL);
  INSERT INTO sessions.session_brief_wakeups AS w
    (org_id, workspace_id, harness, session_id, admission, pending_since, evidence_at, due_at)
  VALUES (NEW.org_id, NEW.workspace_id, NEW.harness, NEW.session_id, 'background', now(), now(),
    now() + CASE WHEN v_has_brief THEN interval '600 seconds' ELSE interval '8 seconds' END)
  ON CONFLICT (org_id, workspace_id, harness, session_id) DO UPDATE SET
    admission = 'background',
    evidence_at = now(),
    due_at = CASE WHEN v_has_brief THEN LEAST(now() + interval '600 seconds', w.pending_since + interval '3600 seconds')
                  ELSE LEAST(w.pending_since + interval '8 seconds', w.due_at) END,
    generation = w.generation + 1,
    attempts = 0,
    last_error = NULL,
    trailing_since = CASE WHEN w.lease_id IS NOT NULL AND w.trailing_since IS NULL THEN now() ELSE w.trailing_since END;
  RETURN NULL;
END $arm_on_index$;
REVOKE ALL ON FUNCTION sessions.session_brief_arm_on_index()
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;
CREATE TRIGGER session_brief_arm_on_index
  AFTER INSERT OR UPDATE OF revision ON sessions.session_index
  FOR EACH ROW EXECUTE FUNCTION sessions.session_brief_arm_on_index();
