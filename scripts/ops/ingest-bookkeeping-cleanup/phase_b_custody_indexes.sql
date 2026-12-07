-- Operator packet. Run each CREATE INDEX CONCURRENTLY in autocommit, one at
-- a time. See docs/packets/ingest-bookkeeping-cleanup-indexes.md for gates.
SET lock_timeout='5s';

CREATE INDEX CONCURRENTLY ingest_lazy_native_slots_current_legacy_idx
 ON sessions.ingest_lazy_native_slots(current_legacy_key) WHERE current_legacy_key IS NOT NULL;

CREATE INDEX CONCURRENTLY ingest_receipt_record_heads_legacy_idx
 ON sessions.ingest_receipt_record_heads(legacy_key_sha256) WHERE legacy_key_sha256 IS NOT NULL;

CREATE INDEX CONCURRENTLY ingest_receipt_ord_seats_legacy_idx
 ON sessions.ingest_receipt_ord_seats(legacy_custody_key_sha256) WHERE legacy_custody_key_sha256 IS NOT NULL;

CREATE INDEX CONCURRENTLY ingest_bookkeeping_custody_user_key_idx
 ON sessions.ingest_custody_records(org_id,workspace_id,user_id,key_sha256);
