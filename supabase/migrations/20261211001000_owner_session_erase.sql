-- SLOT 20261211001000. Owner-only per-session erase ("delete your own session"), SQL side.
-- Code only: applying this to any real database needs Khaliq's separate, explicit OK.
-- Contract: docs/operator-session-erase-contract.md, "Owner route".
--
-- The operator erase (050000 / 050020 / 174327) erases the whole logical session, every user's copy, on the
-- operator's say. This slot adds a second entry that erases the same thing, the same way, through the SAME
-- unchanged operator functions, but only after ONE proof, in the erase's own transaction and before any receipt,
-- fence or other write, that every row naming the session belongs to the caller. It adds functions and one table;
-- it replaces nothing.
--
-- The proof (sessions.ingest_owner_erase_proof), over the session's whole alias closure
-- (sessions.ingest_operator_erase_ids: the same closure both storage variants fence):
--   pointers                sessions.session_index (session_id or canonical_session_id; live AND tombstoned rows)
--   directory membership    sessions.session_directory_users
--   authenticated ownership sessions.ingest_session_ownership
--   stored revisions        sessions.ingest_record_revisions
--   claims                  sessions.ingest_claim_sessions AND sessions.ingest_claim_attempts.records (the side table
--                           alone is incomplete: it is written only while its writer gate is on)
--   stages and buffers      sessions.ingest_stage_intents, sessions.ingest_buffer_outbox and sessions.ingest_batches of
--                           those claims
--   turns                   sessions.turn_writers
--   pending writers         sessions.session_erasure_writes (an open or failed write obligation: it records no user,
--                           so any row is UNKNOWN ownership)
-- Verdicts: `owner` (at least one row, every row the caller's, nothing unknown), `absent` (no row at all),
-- `foreign` (rows, none the caller's), `mixed` (the caller's and another's), `unknown` (an unattributable row, a
-- session already fenced or receipted without a binding for this caller, or an alias closure that cannot be
-- resolved). Only `owner` erases. Every other verdict returns {"authorized":false,"reason":...} and writes NOTHING:
-- no receipt, event, fence, scope, run or binding row. The route answers all four with one uniform 403.
--
-- Atomic: before it authorizes, the entry takes the global erase gate (advisory lock 961996,50000) exclusively and
-- holds it to the end of the transaction, across the authoritative proof and the operator begin it then calls. (A
-- request that an unlocked first read already refuses never takes the gate: see ingest_owner_erase_begin_any.)
-- Every writer of a proof source takes that gate shared first, so none can land between the proof and the fence:
--   claims, commits, ACKs   through sessions.ingest_lock_fences, whose INSERT fires 050010's statement trigger
--                           ingest_erase_fence_owner_lock on sessions.ingest_fence_owners;
--   pointer, directory      050010's statement triggers on sessions.session_index and sessions.session_directory;
--   write obligations       sessions.ingest_operator_runtime_write_begin (050020);
--   turn registration       sessions.operator_user_erase_control_gate (058010), called by sessions.ingest_turn_register.
-- The readiness function below is false unless those triggers are installed.
--
-- Durable authorization (sessions.session_erasure_owner_bindings): written in the proof's transaction, after the
-- operator begin created the receipt. The fence removes the ownership rows and the purge the pointer and directory
-- rows, so the proof cannot be repeated later; the binding is what lets the same caller read the receipt and retry.
-- It is keyed by the exact target and names one owner. A request id never authorizes: an operator's receipt with no
-- binding, or a binding for another caller, is `unknown` / `foreign` whatever request id is presented. Append-only.
--
-- Refusals after a successful proof are the operator erase's own, unchanged (RH010, RH011, RH013, the org admission
-- hold): the transaction rolls back, so no binding is kept for an erase that never began.

CREATE TABLE sessions.session_erasure_owner_bindings (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  source text NOT NULL,
  session_id text NOT NULL,
  owner_user_id text NOT NULL CHECK (owner_user_id <> ''),
  request_id text NOT NULL CHECK (request_id <> ''),
  bound_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT session_erasure_owner_bindings_pkey PRIMARY KEY (org_id, workspace_id, source, session_id),
  CONSTRAINT session_erasure_owner_bindings_receipt FOREIGN KEY (org_id, workspace_id, source, session_id)
    REFERENCES sessions.session_erasure_receipts
);
ALTER TABLE sessions.session_erasure_owner_bindings ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_erasure_owner_bindings FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest;
-- Never updated or deleted: the binding is the only owner proof left once the erase has run.
CREATE TRIGGER session_erasure_owner_bindings_append_only BEFORE UPDATE OR DELETE ON sessions.session_erasure_owner_bindings
  FOR EACH ROW EXECUTE FUNCTION sessions.ingest_operator_erase_append_only();
CREATE TRIGGER session_erasure_owner_bindings_no_truncate BEFORE TRUNCATE ON sessions.session_erasure_owner_bindings
  FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_operator_erase_append_only();

-- The ownership verdict for an alias closure. A plain read: the caller holds the erase gate exclusively.
CREATE FUNCTION sessions.ingest_owner_erase_proof(p_org text,p_ws text,p_source text,p_ids text[],p_owner text) RETURNS text
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $proof$
DECLARE v_users text[];v_unknown boolean;
BEGIN
 IF p_owner IS NULL OR p_owner='' OR p_ids IS NULL OR cardinality(p_ids)=0 THEN RETURN 'unknown';END IF;
 -- An open or failed write obligation names no user: its bytes may be anyone's.
 IF EXISTS(SELECT 1 FROM sessions.session_erasure_writes AS w
   WHERE w.org_id=p_org AND w.workspace_id=p_ws AND w.source=p_source AND w.session_id=ANY(p_ids)) THEN
  RETURN 'unknown';END IF;
 WITH claims AS MATERIALIZED (
  -- Every claim naming the session in its records, whoever made it: the side table is not the only source.
  SELECT a.claim_token,a.org_id,a.workspace_id,a.origin_id,a.batch_id,a.user_id
    FROM unnest(p_ids) AS i(id)
    JOIN sessions.ingest_claim_attempts AS a
      ON a.org_id=p_org AND a.workspace_id=p_ws AND jsonb_typeof(a.records)='array'
     AND a.records @> jsonb_build_array(jsonb_build_object('source',p_source,'session_id',i.id))
  UNION
  SELECT a.claim_token,a.org_id,a.workspace_id,a.origin_id,a.batch_id,a.user_id
    FROM sessions.ingest_claim_sessions AS cs
    JOIN sessions.ingest_claim_attempts AS a ON a.claim_token=cs.claim_token
   WHERE cs.org_id=p_org AND cs.workspace_id=p_ws AND cs.source=p_source AND cs.session_id=ANY(p_ids)
 ), seen(user_id) AS (
  SELECT s.user_id FROM sessions.session_index AS s
   WHERE s.org_id=p_org AND s.workspace_id=p_ws AND s.harness=p_source
     AND (s.session_id=ANY(p_ids) OR s.canonical_session_id=ANY(p_ids))
  UNION ALL SELECT d.user_id FROM sessions.session_directory_users AS d
   WHERE d.org_id=p_org AND d.workspace_id=p_ws AND d.harness=p_source AND d.session_id=ANY(p_ids)
  UNION ALL SELECT o.user_id FROM sessions.ingest_session_ownership AS o
   WHERE o.org_id=p_org AND o.workspace_id=p_ws AND o.source=p_source AND o.session_id=ANY(p_ids)
  UNION ALL SELECT r.user_id FROM sessions.ingest_record_revisions AS r
   WHERE r.org_id=p_org AND r.workspace_id=p_ws AND r.source=p_source AND r.session_id=ANY(p_ids)
  UNION ALL SELECT cs.user_id FROM sessions.ingest_claim_sessions AS cs
   WHERE cs.org_id=p_org AND cs.workspace_id=p_ws AND cs.source=p_source AND cs.session_id=ANY(p_ids)
  UNION ALL SELECT c.user_id FROM claims AS c
  UNION ALL SELECT st.user_id FROM claims AS c JOIN sessions.ingest_stage_intents AS st ON st.claim_token=c.claim_token
  UNION ALL SELECT ob.user_id FROM claims AS c JOIN sessions.ingest_stage_intents AS st ON st.claim_token=c.claim_token
    JOIN sessions.ingest_buffer_outbox AS ob ON ob.active_stage_token=st.stage_token
  UNION ALL SELECT b.user_id FROM claims AS c JOIN sessions.ingest_batches AS b
    ON b.org_id=c.org_id AND b.workspace_id=c.workspace_id AND b.origin_id=c.origin_id AND b.batch_id=c.batch_id
  UNION ALL SELECT t.user_id FROM sessions.turn_writers AS t
   WHERE t.org_id=p_org AND t.workspace_id=p_ws AND t.source=p_source AND t.session_id=ANY(p_ids)
 )
 SELECT coalesce(array_agg(DISTINCT s.user_id) FILTER (WHERE s.user_id IS NOT NULL AND s.user_id<>''),'{}'::text[]),
        coalesce(bool_or(s.user_id IS NULL OR s.user_id=''),false)
   INTO v_users,v_unknown FROM seen AS s;
 IF v_unknown THEN RETURN 'unknown';END IF;
 IF cardinality(v_users)=0 THEN RETURN 'absent';END IF;
 IF v_users=ARRAY[p_owner] THEN RETURN 'owner';END IF;
 IF p_owner=ANY(v_users) THEN RETURN 'mixed';END IF;
 RETURN 'foreign';
END $proof$;

-- The authorization decision for one exact target and caller. A plain read, used twice by the entry below: once
-- WITHOUT the erase gate, only to refuse early, and once under it, as the authority. Returns `bound` (a binding for
-- this caller: a retry), `owner` (the live proof), or a refusal: `absent`, `foreign`, `mixed`, `unknown`.
--   * a binding for another caller is `foreign`, whatever request id is presented;
--   * no binding, and a receipt, fence or scope already there (an operator erase, or one through an alias): the
--     ownership rows the proof needs are gone, so it is `unknown`, never assumed;
--   * an alias closure the operator erase would refuse (RH010 oversized, RH013 ambiguous) is `unknown`: nothing more
--     than the uniform refusal is said before ownership is known.
CREATE FUNCTION sessions.ingest_owner_erase_decide(p_org text,p_ws text,p_source text,p_session text,p_owner text) RETURNS text
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $decide$
DECLARE v_bound text;v_ids text[];v_verdict text;
BEGIN
 SELECT b.owner_user_id INTO v_bound FROM sessions.session_erasure_owner_bindings AS b
  WHERE b.org_id=p_org AND b.workspace_id=p_ws AND b.source=p_source AND b.session_id=p_session;
 IF FOUND THEN RETURN CASE WHEN v_bound IS NOT DISTINCT FROM p_owner THEN 'bound' ELSE 'foreign' END;END IF;
 BEGIN
  v_ids:=sessions.ingest_operator_erase_ids(p_org,p_ws,p_source,p_session);
 EXCEPTION WHEN SQLSTATE 'RH010' OR SQLSTATE 'RH013' THEN RETURN 'unknown';
 END;
 IF EXISTS(SELECT 1 FROM sessions.session_erasure_receipts AS r
    WHERE r.org_id=p_org AND r.workspace_id=p_ws AND r.source=p_source AND r.session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
    WHERE f.org_id=p_org AND f.workspace_id=p_ws AND f.source=p_source AND f.session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.session_erasure_scopes AS sc
    WHERE sc.org_id=p_org AND sc.workspace_id=p_ws AND sc.source=p_source AND sc.target_session_id=ANY(v_ids)) THEN
  RETURN 'unknown';
 END IF;
 v_verdict:=sessions.ingest_owner_erase_proof(p_org,p_ws,p_source,v_ids,p_owner);
 RETURN CASE WHEN v_verdict IN('owner','absent','foreign','mixed','unknown') THEN v_verdict ELSE 'unknown' END;
END $decide$;

-- One body for both storage variants: p_namespace NULL is the S3/R2 runtime (050020), else the Azure namespace
-- (174327). Not granted: the two entries below are the only callers.
--
-- Who takes the erase gate. The gate is global: every claim, commit, ACK, pointer or directory write and write
-- obligation of every org shares it, and an exclusive waiter queues ahead of new shared holders. This entry is
-- reachable by any member through Control, so a request that will be REFUSED must never take it:
--   1. the decision is first read WITHOUT the gate. A refusal returns at once (failing closed on a possibly stale
--      read is safe). No lock, no write;
--   2. a bound owner's retry of an erase that is not `failed` returns its receipt, also without the gate (the same
--      read the owner GET makes; each variant's own refusals of a repeat are repeated here);
--   3. only a request whose unlocked decision is `owner`, or a bound owner retrying a `failed` erase, takes the org
--      admission hold key (shared, first: the lock order of every ingest entry) and then the gate exclusively. The decision is then made AGAIN under it, and that one is the authority: a stale `owner` is
--      refused there, still before any write.
CREATE FUNCTION sessions.ingest_owner_erase_begin_any(p_org text,p_ws text,p_source text,p_session text,p_owner text,
  p_request text,p_bucket text,p_key_root text,p_store_ref text,p_namespace text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,pg_temp AS $owner_begin$
DECLARE v_org text;v_ws text;v_source text;v_session text;v_owner text;v_request text;
 v_decision text;v_receipt jsonb;
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='owner erase: read-committed transaction required';END IF;
 v_org:=sessions.ingest_identifier(to_jsonb(p_org),false);
 v_ws:=sessions.ingest_identifier(to_jsonb(p_ws),true);
 v_source:=sessions.ingest_identifier(to_jsonb(p_source),false);
 v_session:=sessions.ingest_identifier(to_jsonb(p_session),false);
 v_owner:=sessions.ingest_identifier(to_jsonb(p_owner),false);
 v_request:=sessions.ingest_identifier(to_jsonb(p_request),false);

 -- 1. Unlocked. Authorization before any receipt is read or resumed; a refusal ends here.
 v_decision:=sessions.ingest_owner_erase_decide(v_org,v_ws,v_source,v_session,v_owner);
 IF v_decision NOT IN('bound','owner') THEN RETURN jsonb_build_object('authorized',false,'reason',v_decision);END IF;

 -- 2. A bound owner's retry of an erase in progress or completed: the receipt, with no gate and no write.
 IF v_decision='bound' THEN
  v_receipt:=sessions.ingest_operator_erase_render(v_org,v_ws,v_source,v_session);
  IF v_receipt IS NOT NULL AND v_receipt->>'status'<>'failed' THEN
   -- This path does not call the operator begin, whose repeat path only returns the receipt (it resumes, re-enqueues
   -- and records nothing), so what each variant's begin refuses on a repeat is refused here in the same words
   -- (174327). The S3/R2 begin: an erase that runs under the Azure lifecycle is not this runtime's.
   IF p_namespace IS NULL AND EXISTS(SELECT 1 FROM sessions.session_erasure_runs AS q LEFT JOIN sessions.session_erasure_scopes AS sc
     USING(org_id,workspace_id,source,session_id) WHERE q.org_id=v_org AND q.workspace_id=v_ws AND q.source=v_source
     AND(q.session_id=v_session OR sc.target_session_id=v_session) AND q.storage_namespace_sha256 IS NOT NULL) THEN
    RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='owner erase: Azure lifecycle required';
   END IF;
   -- The Azure begin: the run and its scope must be this destination's.
   IF p_namespace IS NOT NULL AND (
     NOT EXISTS(SELECT 1 FROM sessions.session_erasure_runs AS q WHERE q.org_id=v_org AND q.workspace_id=v_ws AND q.source=v_source AND q.session_id=v_session
       AND q.storage_namespace_sha256=p_namespace AND q.bucket=p_bucket AND q.key_root=p_key_root AND q.store_ref=p_store_ref)
     OR NOT EXISTS(SELECT 1 FROM sessions.session_erasure_scopes AS sc WHERE sc.org_id=v_org AND sc.workspace_id=v_ws AND sc.source=v_source
       AND sc.session_id=v_session AND sc.target_session_id=v_session)) THEN
    RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='owner erase: qualified retry missing';
   END IF;
   RETURN jsonb_build_object('authorized',true,'receipt',v_receipt);
  END IF;
 END IF;

 -- 3. Lock order. The org admission hold key is the FIRST lock of every ingest entry (062320, design rev 4), and the
 -- operator begin called below takes it before the gate. Taking the gate first here and the org key inside that
 -- call would invert the order: a writer holding the org key shared and waiting for the gate, a hold release
 -- waiting for the org key exclusively behind it, and this transaction waiting behind that release, is a cycle.
 -- So the org key is taken here, shared (class 'erasure' is never refused: it only orders this erase against a
 -- release), BEFORE the gate. Only a request that got this far takes either.
 PERFORM sessions.ingest_org_admission_hold_check(v_org,'erasure'); -- 062320 org admission hold
 -- The gate, exclusively, held to the end of the transaction: the decision below and the operator begin see one
 -- state, and no claim, commit, index write, write obligation or turn registration (all shared holders) lands
 -- between them.
 PERFORM pg_advisory_xact_lock(961996,50000);
 -- No user fence row is locked here: sessions.ingest_lock_fences would INSERT the caller's row, a write on a path
 -- that may still refuse. It is not needed: every claim, commit and ACK reaches its user lock through that same
 -- INSERT, whose statement trigger (050010 ingest_erase_fence_owner_lock) takes the gate shared first, so none of
 -- them runs while this transaction holds it exclusively.
 v_decision:=sessions.ingest_owner_erase_decide(v_org,v_ws,v_source,v_session,v_owner);
 IF v_decision NOT IN('bound','owner') THEN RETURN jsonb_build_object('authorized',false,'reason',v_decision);END IF;

 -- Authorized. The operator begin, unchanged, in this transaction; its refusals are its own.
 IF p_namespace IS NULL THEN
  v_receipt:=sessions.ingest_operator_runtime_begin(v_org,v_ws,v_source,v_session,v_request,'user',v_owner,p_bucket,p_key_root,p_store_ref);
 ELSE
  v_receipt:=sessions.ingest_operator_runtime_begin_azure(v_org,v_ws,v_source,v_session,v_request,'user',v_owner,p_bucket,p_key_root,p_store_ref,p_namespace);
 END IF;
 IF v_receipt IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='owner erase: operator begin returned no receipt';END IF;
 INSERT INTO sessions.session_erasure_owner_bindings(org_id,workspace_id,source,session_id,owner_user_id,request_id)
 VALUES(v_org,v_ws,v_source,v_session,v_owner,v_request)
 ON CONFLICT ON CONSTRAINT session_erasure_owner_bindings_pkey DO NOTHING;
 RETURN jsonb_build_object('authorized',true,'receipt',v_receipt);
END $owner_begin$;

CREATE FUNCTION sessions.ingest_owner_erase_begin(p_org text,p_ws text,p_source text,p_session text,p_owner text,
  p_request text,p_bucket text,p_key_root text,p_store_ref text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $owner_begin_entry$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 RETURN sessions.ingest_owner_erase_begin_any(p_org,p_ws,p_source,p_session,p_owner,p_request,p_bucket,p_key_root,p_store_ref,NULL);
END $owner_begin_entry$;

CREATE FUNCTION sessions.ingest_owner_erase_begin_azure(p_org text,p_ws text,p_source text,p_session text,p_owner text,
  p_request text,p_bucket text,p_key_root text,p_store_ref text,p_namespace_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $owner_begin_azure$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 -- NULL would select the S3 variant: an Azure caller always names its namespace.
 IF p_namespace_sha256 IS NULL OR p_namespace_sha256!~'^[0-9a-f]{64}$' THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='owner erase: invalid namespace';END IF;
 RETURN sessions.ingest_owner_erase_begin_any(p_org,p_ws,p_source,p_session,p_owner,p_request,p_bucket,p_key_root,p_store_ref,p_namespace_sha256);
END $owner_begin_azure$;

-- The receipt, for the bound owner only. Reads the binding and nothing else before deciding; never a live proof
-- (the rows it would need are gone once the erase ran), so a caller with no binding is refused whatever exists.
CREATE FUNCTION sessions.ingest_owner_erase_receipt(p_org text,p_ws text,p_source text,p_session text,p_owner text) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $owner_receipt$
DECLARE v_org text;v_ws text;v_source text;v_session text;v_owner text;v_receipt jsonb;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 v_org:=sessions.ingest_identifier(to_jsonb(p_org),false);
 v_ws:=sessions.ingest_identifier(to_jsonb(p_ws),true);
 v_source:=sessions.ingest_identifier(to_jsonb(p_source),false);
 v_session:=sessions.ingest_identifier(to_jsonb(p_session),false);
 v_owner:=sessions.ingest_identifier(to_jsonb(p_owner),false);
 IF NOT EXISTS(SELECT 1 FROM sessions.session_erasure_owner_bindings AS b
   WHERE b.org_id=v_org AND b.workspace_id=v_ws AND b.source=v_source AND b.session_id=v_session AND b.owner_user_id=v_owner) THEN
  RETURN jsonb_build_object('authorized',false,'reason','unbound');
 END IF;
 v_receipt:=sessions.ingest_operator_erase_render(v_org,v_ws,v_source,v_session);
 IF v_receipt IS NULL THEN RETURN jsonb_build_object('authorized',false,'reason','unbound');END IF;
 RETURN jsonb_build_object('authorized',true,'receipt',v_receipt);
END $owner_receipt$;

-- Readiness, read-only. `sessionDeleteOwn` is true only when the owner entries and the operator functions they call
-- exist and the ingest role may execute the entries, the 050010 admission checks and gate triggers are installed and
-- enabled, and NO org is in a
-- storage mode the operator erase refuses (RH011: lazy, buffered or ordered ingest), so a true is never contradicted
-- by an org that would answer 503. p_azure selects which begin the runtime will call.
CREATE FUNCTION sessions.ingest_owner_erase_capability(p_azure boolean) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $owner_capability$
DECLARE v_begin regprocedure;v_ready boolean;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF p_azure IS NULL THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='owner erase capability: variant required';END IF;
 v_begin:=CASE WHEN p_azure
   THEN to_regprocedure('sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text)')
   ELSE to_regprocedure('sessions.ingest_owner_erase_begin(text,text,text,text,text,text,text,text,text)') END;
 v_ready:=v_begin IS NOT NULL
  AND to_regprocedure('sessions.ingest_owner_erase_receipt(text,text,text,text,text)') IS NOT NULL
  AND to_regprocedure(CASE WHEN p_azure
    THEN 'sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)'
    ELSE 'sessions.ingest_operator_runtime_begin(text,text,text,text,text,text,text,text,text,text)' END) IS NOT NULL
  AND to_regprocedure('sessions.ingest_erase_fence_index_guard()') IS NOT NULL
  AND to_regprocedure('sessions.ingest_erase_fence_extend(text,text,text,text,jsonb)') IS NOT NULL
  AND to_regprocedure('sessions.ingest_erase_fence_index_lock()') IS NOT NULL
  AND to_regclass('sessions.session_erasure_owner_bindings') IS NOT NULL
  -- The gate is only a gate while every writer takes it: the three statement triggers that make them, enabled.
  AND (SELECT count(*) FROM pg_trigger AS g
        WHERE NOT g.tgisinternal AND g.tgenabled IN ('O','A')
          AND g.tgfoid=to_regprocedure('sessions.ingest_erase_fence_index_lock()')
          AND (g.tgrelid,g.tgname) IN (
            (to_regclass('sessions.ingest_fence_owners')::oid,'ingest_erase_fence_owner_lock'::name),
            (to_regclass('sessions.session_index')::oid,'ingest_erase_fence_index_lock'::name),
            (to_regclass('sessions.session_directory')::oid,'ingest_erase_fence_directory_lock'::name)))=3;
 IF v_ready THEN
  v_ready:=has_function_privilege('bulls96_session_ingest',v_begin,'EXECUTE')
   AND has_function_privilege('bulls96_session_ingest','sessions.ingest_owner_erase_receipt(text,text,text,text,text)','EXECUTE')
   AND NOT EXISTS(SELECT 1 FROM sessions.ingest_lazy_policy WHERE singleton)
   AND NOT EXISTS(SELECT 1 FROM sessions.ingest_buffer_admission)
   AND NOT EXISTS(SELECT 1 FROM sessions.ingest_batches WHERE publication_state='buffered');
 END IF;
 RETURN jsonb_build_object('sessionDeleteOwn',coalesce(v_ready,false));
END $owner_capability$;

REVOKE ALL ON FUNCTION sessions.ingest_owner_erase_proof(text,text,text,text[],text),
  sessions.ingest_owner_erase_decide(text,text,text,text,text),
  sessions.ingest_owner_erase_begin_any(text,text,text,text,text,text,text,text,text,text),
  sessions.ingest_owner_erase_begin(text,text,text,text,text,text,text,text,text),
  sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text),
  sessions.ingest_owner_erase_receipt(text,text,text,text,text),
  sessions.ingest_owner_erase_capability(boolean)
 FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_owner_erase_begin(text,text,text,text,text,text,text,text,text),
  sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text),
  sessions.ingest_owner_erase_receipt(text,text,text,text,text),
  sessions.ingest_owner_erase_capability(boolean)
 TO bulls96_session_ingest;
