# Rolling back H3 to H2: 96bulls 0007 (summary erase cutover) and the H3 upstream steps

Full-H2 rollback of the hosted H3 release (decision: layered-sessions-pipeline, receipt 256127339607453696). It removes
`96bulls:0007_summary_erase_cutover.sql` with a guarded operator artifact, runs the upstream downs, and lets the **H2
image's own migrator** restore the runtime ACL, the function boundary and readiness. Forward migration bytes and the
release generation are unchanged: the artifact is not a migrator step.

Running any of this against a real database needs Khaliq's explicit approval, a frozen release driver, and an owner
on call. Nothing here is automatic.

## When it is possible

| State of the install | Full-H2 rollback |
| --- | --- |
| H3 applied; worker transition **never selected**; only `zero_worker` receipts | Possible: steps 1-6 below |
| Worker transition selected, or any `legacy_unverified` / `erased_unverified` receipt, sweep row or outcome | **Not possible by design**: the `20261208030000` down refuses (55000). Roll forward only. The receipts and the 90-day sweep must not be lost. |
| Any later step ledgered (a later 96bulls step, or an upstream step after `20261208030000`) | Roll that step back first. The artifact and the downs refuse. |

## Sequence

1. **Quiesce writers.** Scale Bob Costas (`summary-short`, `summary-long`) and Referee (`status-classify`) to zero.
   H3 Bob calls the 0007 functions, and H2 Bob writes `sessions.session_summaries` directly. Neither can run between
   steps 2 and 4.
2. **The 0007 artifact**, as the migration owner, in one psql session:
   `psql -v ON_ERROR_STOP=1 -f supabase/operations/hoopdb_0007_summary_erase_cutover_rollback.sql`
   - Takes the migrator lock (961996,1) and GLOBAL (961996,50000) EXCLUSIVE, then ACCESS EXCLUSIVE on
     `session_summaries` and `session_verdicts`, all with `lock_timeout 5s`. An open writer transaction times it out,
     and nothing changes: go back to step 1.
   - Guards (55000, nothing changed):
     - the ledger row must carry the up file's sha256 (`e51b7d32…`)
     - no later 96bulls step is ledgered
     - exactly the 7 objects exist
     - objects without the ledger row refuse ("manual review")
   - Removes:
     - the triggers `ingest_erase_fence_summary_lock` and `ingest_erase_fence_verdict_lock`
     - `summary_erase_statement_gate()`
     - the view `session_summaries_runtime`
     - `summary_write_fenced_v1`, `summary_publish_v1` and `summary_stamp_turns_v1`
     - the ledger row
   - Sets the readiness marker to **pending**.
   - A re-run after success is a no-op (NOTICE).
3. **The upstream downs, newest first**, each its own file and transaction:
   `20261208030000_operator_erase_unverified_receipts.down.sql`, then
   `20261208012000_work_group_evidence_bootstrap_activation.down.sql`, then
   `20261208011000_work_group_evidence_catch_up.down.sql` (all in `supabase/rollbacks/`).
4. **The H2 image's migrator** (the normal migrate job of the H2 release). With the 0007 objects gone, its role check
   passes. It re-grants the runtime role `session_summaries` SELECT/INSERT/UPDATE/DELETE, rewrites the function boundary
   to H2, and marks readiness PASS at the H2 generation (`6d6890ec…`).
5. **Verify**, before any H2 image starts:
   - The marker is `pass` at the H2 generation.
   - `SELECT to_regclass('sessions.session_summaries_runtime')` is NULL.
   - `has_table_privilege('<runtime role>','sessions.session_summaries','INSERT')` is true.
   - No `ingest_erase_fence_summary_lock` / `_verdict_lock` trigger remains.
   - The ledger has no `96bulls:0007…` row and no 011000/012000/030000 rows.
6. **H2 images back in** (Bob, Referee, then the rest), and scale writers up.

## Readiness marker

The upstream down files do **not** touch the readiness marker. Only the 0007 artifact sets it to pending. Never treat
the marker alone as proof of the schema state during a rollback. Readiness checks the schema too, and fails closed (H3
`schema_pending`, H2 `validation_pending`) until step 4 passes.

## Recovery on partial completion

Every step is one transaction: it either completes or changes nothing. Resume from the first incomplete step.

| Observed state | Meaning | Action |
| --- | --- | --- |
| 0007 ledger row present, 7 objects present | Step 2 not done, or it timed out | Re-check writers are at zero, then re-run step 2 |
| No 0007 row, no objects, marker pending, 030000 row present | Step 2 done, step 3 not started | Run step 3 |
| Some upstream rows removed | Step 3 partly done | Continue with the remaining downs, newest first |
| All four rows gone, marker pending | Steps 2-3 done | Run step 4 |
| 0007 objects present without the ledger row, or a partial object set | Foreign or partial state | Stop. The artifact refuses. Manual review with the erase owner. |
| Any down refuses because the worker transition exists | The install already did pilot erases | Abort the rollback. Re-apply H3 (roll forward) with the H3 migrator. |

To **abandon** a rollback midway and return to H3: run the H3 image's migrator. It re-applies whatever is missing
(0007 and any rolled-back upstream steps) and marks PASS at the H3 generation (`96300ff9…`).

## Evidence

- In-tree (synthetic PGlite, real self-hosted migrator), in `src/hoopdb/__tests__/migration-target.pglite.test.ts`:
  - "full-H2 rollback of 96bulls 0007 … reapply to H3 with catalog parity"
  - "the 0007 rollback artifact fails closed …"
- Real PG16 with main's H2 migrator, and a concurrent writer during step 2: pipeline-3's disposable fixture (see its
  receipts).
