-- Preserve the delivered tool-use reference on relationship catalog rows. The
-- sessions pipeline resolves this reference against the parent's projected
-- tool-call events; an unresolved or ambiguous reference is never evidence.
--
-- No existing row is backfilled here. Replaying its retained delivery record
-- through the normal catalog projection fills the column without a migration
-- scan or a second projection authority.

ALTER TABLE sessions.session_relationships
  ADD COLUMN evidence_ref text;

COMMENT ON COLUMN sessions.session_relationships.evidence_ref IS
  'Delivered tool-use reference; resolve only against a unique readable projected event.';

CREATE FUNCTION sessions.session_relationship_prepare_evidence_ref()
RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, sessions, pg_temp AS $evidence_ref$
DECLARE
  p jsonb;
BEGIN
  IF NEW.evidence_kind IS DISTINCT FROM 'tool_use' THEN
    NEW.evidence_ref := NULL;
    RETURN NEW;
  END IF;

  SELECT d.payload INTO p
    FROM sessions.delivery_records AS d
   WHERE d.org_id = NEW.org_id AND d.workspace_id = NEW.workspace_id
     AND d.origin_id = NEW.origin_id AND d.record_id = NEW.record_id
     AND d.kind = 'relationship' AND d.operation = 'upsert';
  NEW.evidence_ref := sessions.delivery_catalog_text(p->'evidence_ref');
  RETURN NEW;
END
$evidence_ref$;

REVOKE ALL ON FUNCTION sessions.session_relationship_prepare_evidence_ref() FROM PUBLIC;

CREATE TRIGGER session_relationship_prepare_evidence_ref
  BEFORE INSERT OR UPDATE ON sessions.session_relationships
  FOR EACH ROW EXECUTE FUNCTION sessions.session_relationship_prepare_evidence_ref();
