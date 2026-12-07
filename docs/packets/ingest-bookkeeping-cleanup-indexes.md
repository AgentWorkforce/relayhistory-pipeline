# Ingest bookkeeping cleanup index packet

The page functions in 20261206200000 check the exact B-tree definitions and
require live, valid, ready indexes before counting or deleting. Build indexes
individually with autocommit, one concurrent build at a time. Each production
build needs its own explicit approval. The migration creates no supporting
indexes.

| Cleanup phase | Required indexes | Source |
|---|---|---|
| Decisions | `babysitter_evidence_index_claim_idx`, plus 058000's `ingest_buffer_outbox_active_stage_token_idx` | [Phase A operator SQL](../../scripts/ops/ingest-bookkeeping-cleanup/phase_a_index.sql) |
| Seats | `ingest_lazy_ack_decisions_seat_key_sha256_idx`, `ingest_lazy_native_slots_current_seat_key_idx`, `ingest_receipt_record_heads_winner_key_sha256_idx`, `ingest_receipt_ord_seats_key_sha256_idx` | [058000 index packet](operator-user-erase-index-packet.md) |
| Custody | `ingest_lazy_native_slots_current_legacy_idx`, `ingest_receipt_record_heads_legacy_idx`, `ingest_receipt_ord_seats_legacy_idx`, `ingest_bookkeeping_custody_user_key_idx` | [Custody operator SQL](../../scripts/ops/ingest-bookkeeping-cleanup/phase_b_custody_indexes.sql) |

The receipt-side indexes already belong to the user-erase migration. Verify and
reuse them. For an instance missing those indexes, follow the 058000 packet.
Duplicating them under the names in the historical cleanup draft would increase
storage, WAL and the cost of each ACK.

## Preflight and verification

Run the catalog query at preflight and after each build. Compare definitions
against the gate in 20261206200000. Inspect the individual reference probes
with plain `EXPLAIN` to confirm they can use the indexes before opening the
cleanup phase.

```sql
SELECT i.indexrelid::regclass AS index_name, i.indislive, i.indisready, i.indisvalid,
       pg_get_indexdef(i.indexrelid) AS definition
FROM pg_index i
WHERE i.indexrelid IN (
  to_regclass('sessions.babysitter_evidence_index_claim_idx'),
  to_regclass('sessions.ingest_buffer_outbox_active_stage_token_idx'),
  to_regclass('sessions.ingest_lazy_ack_decisions_seat_key_sha256_idx'),
  to_regclass('sessions.ingest_lazy_native_slots_current_seat_key_idx'),
  to_regclass('sessions.ingest_receipt_record_heads_winner_key_sha256_idx'),
  to_regclass('sessions.ingest_receipt_ord_seats_key_sha256_idx'),
  to_regclass('sessions.ingest_lazy_native_slots_current_legacy_idx'),
  to_regclass('sessions.ingest_receipt_record_heads_legacy_idx'),
  to_regclass('sessions.ingest_receipt_ord_seats_legacy_idx'),
  to_regclass('sessions.ingest_bookkeeping_custody_user_key_idx')
)
ORDER BY i.indexrelid::regclass::text;
```

Record disk and WAL headroom, both heap scan and write rates, replica lag, and
ingest ACK p99 before starting. Monitor `pg_stat_progress_create_index`, long
snapshots and write latency throughout. Estimate each window using its heap
size, two concurrent-build scans, index size, and sustained I/O from a rehearsal
or a previous build. The native-slot legacy index is partial, but its build
still scans the slot heap. Updates that change `current_legacy_key` can lose
HOT eligibility.

If a build is cancelled or fails, check for an active builder before taking
any action. An invalid leftover can still add write overhead. Obtain separate
approval for a concurrent drop of the invalid copy, verify removal, then
request approval for a retry. A valid same-name index with a different
definition needs a separate review. Keep valid shared 058000 indexes during
cleanup rollback.
