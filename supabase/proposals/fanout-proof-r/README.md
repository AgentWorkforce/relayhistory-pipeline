# fanout-proof-r (placeholder, no slot)

Restricted design R of [docs/design/fanout-proof.md](../../../docs/design/fanout-proof.md) section 8.2 (accepted at
bc830bae): the org admission hold's fan-out proof for wave 1. This directory is not a migration and no schema build
applies it. Applying it to any real database needs Khaliq's explicit OK and a reviewed apply plan.

- `fanout-proof-r.up.sql`: the ledger, custodian, attestation and enrollment tables (insert-only, owner-only), the
  canonical-claim trigger on `ingest_batches`, and 062320's `ingest_commit_batch` and `ingest_fanout_fence`
  verbatim plus one marked line each. Coverage starts last.
- `fanout-proof-r.down.sql`: restores the two bodies exactly, drops the trigger and the functions, records the end of
  coverage, and keeps the records.
- `src/session-ingest/fanout-proof-r.ts`: `fanoutProofR(org, q)`, the hold installer's `fanoutProof` hook.
- Tests: `src/session-ingest/__tests__/fanout-proof-r.pglite.test.ts` and `fanout-proof-r.postgres.test.ts`
  (the PG 15, 16 and 17 lane).

Production has no accepted custodian, so every enrollment refuses there, even with two well-formed digests.

## Where this departs from the design text

- **R2, the first bullet.** The design says "zero `ingest_batches` rows with `publication_state = 'canonical'`".
  A published buffered batch also reads `'canonical'`, because `ingest_publication_claim` and
  `ingest_history_plan_claim` flip it. Taken literally, that bullet would refuse every buffered org that has
  published. Canonical acceptance is `publication_state = 'canonical' AND buffer_receipt_kind IS NULL`, since a
  buffered commit always sets `'staged'`. That is what this proposal tests.
- **R3.** Every canonical commit refuses for an enrolled org, not only the staged shape. A canonical claim also
  refuses, through the trigger, so no producer S3 staging write follows. `ingest_fanout_register` does not exist on
  `main`. Any register or lease path must call `ingest_fanout_r_canonical(org, kind)` before it issues work, and
  add its kind to the ledger CHECK.
- **R1.** The ledger keeps one row per org and kind (first seen), not per-unit counters.
- **Alerting.** R's refusal message is not in `DB_REFUSAL_PREFIXES`. It is classed `other`, so it counts toward
  the ingest error alert. That is intended, because canonical work for an enrolled org is unexpected.
