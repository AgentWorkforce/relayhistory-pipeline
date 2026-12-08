# Rolling back H3 to H2: 96bulls 0007 (summary erase cutover) and the H3 upstream steps

Full-H2 rollback of the hosted H3 release (decision: layered-sessions-pipeline, receipt 256127339607453696). It removes
`96bulls:0007_summary_erase_cutover.sql` with a guarded operator artifact, then runs the upstream downs. The **H2
release's boundary wrapper** restores the function boundary (`scripts/hoopdb-release-boundary.ts refresh`, run against an
exact H2 checkout), and the **H2 image's own migrator** restores the runtime ACL and readiness. The migrator never
rewrites the boundary. Forward migration bytes and the release generation are unchanged: the artifact is not a migrator
step. The sequence is several transactions and is **not atomic** (see "Recovery").

Pins: H2 = `b55656d16d06c3954015af6770aefb3232f249b9` (main at H2). H3 = the exact H3 release commit being rolled back.
Check out each at its pin (`git worktree add --detach <dir> <sha>`, then `bun install --frozen-lockfile` in it). Give the
owner URL only through `HOOPDB_OWNER_URL` in the environment.

Running any of this against a real database needs Khaliq's explicit approval, a frozen release driver, and an owner
on call. Nothing here is automatic.

## When it is possible

| State of the install | Full-H2 rollback |
| --- | --- |
| H3 applied; worker transition **never selected**; only `zero_worker` receipts | Possible: steps 1-6 below |
| Worker transition selected, or any `legacy_unverified` / `erased_unverified` receipt, sweep row or outcome | **Not possible by design**: the `20261208030000` down refuses (55000). Roll forward only. The receipts and the 90-day sweep must not be lost. |
| Any later step ledgered (a later 96bulls step, or an upstream step after `20261208030000`) | Roll that step back first. The artifact and the downs refuse. |

## Sequence

1. **Quiesce writers and freeze transition writers.** Scale Bob Costas (`summary-short`, `summary-long`) and Referee
   (`status-classify`) to zero. H3 Bob calls the 0007 functions, and H2 Bob writes `sessions.session_summaries`
   directly, so neither can run between steps 2 and 5. **Stop the H3 work-group evidence catch-up** before step 3 drops
   its wrappers: the session-pipeline Lambda's `SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED` (or the whole `searchJobs`
   component) set off and deployed, with no catch-up invocation in flight. It calls
   `sessions.work_group_evidence_catch_up_run_v1` and `…_catch_up_v1`, which the 012000 and 011000 downs drop. **Freeze operator erase:** no erase request (Control and Web
   erase actions off, the ingest erase worker at zero) and no worker-transition selection. Keep it frozen from now until
   **verified H2 PASS (step 6)** or H3 recovery. The artifact proves the whole path eligible under its locks, but those
   locks end at its COMMIT. A worker-transition selection or a new receipt after that would make the 030000 down refuse.
2. **The 0007 artifact**, as the migration owner, in one psql session:
   `psql -v ON_ERROR_STOP=1 -f supabase/operations/hoopdb_0007_summary_erase_cutover_rollback.sql`
   - Takes the migrator lock (961996,1) and GLOBAL (961996,50000) EXCLUSIVE, then ACCESS EXCLUSIVE on
     `session_summaries` and `session_verdicts`, all with `lock_timeout 5s`. An open writer transaction times it out,
     and nothing changes: go back to step 1.
   - Guards (55000, nothing changed), all checked **before any drop**:
     - the 0007 ledger row with the up file's sha256 (`e51b7d32…`)
     - no later 96bulls step
     - exactly the 7 objects
     - exactly one readiness marker row
     - objects without the ledger row, or a partial set, refuse ("manual review")
   - **Full-H2 eligibility of the downs that follow**, with their own guards evaluated now:
     - the exact upstream suffix above the ledgered H2 tip `20261208010000`: only 011000, 012000 and 030000 (an
       intermediate `20261208020000`, or anything later, refuses)
     - every object, constraint and column the three downs drop or alter exists (for example
       `work_group_evidence_catch_up_health`), and every existing receipt and event row satisfies the constraints the
       030000 down re-adds
     - **no object outside the rollback depends** (normal `pg_depend`) on any relation, row type, function, trigger,
       constraint or dropped column of the four steps. All their DROPs are RESTRICT, so a dependent view would
       otherwise fail a later step with 2BP01 after earlier steps committed. Unsupported relation kinds refuse too.
     - the three downs' applied checksums (`32052f12…`, `fb39253b…`, `d3883656…`)
     - the `20261208030000` data guard, on its tables locked as it locks them: install mode `preexisting`, no
       classified/unverified receipt, no sweep row or outcome, no sweep/withheld event
     So no down can refuse after 0007 is gone.
   - Removes:
     - the triggers `ingest_erase_fence_summary_lock` and `ingest_erase_fence_verdict_lock`
     - `summary_erase_statement_gate()`
     - the view `session_summaries_runtime`
     - `summary_write_fenced_v1`, `summary_publish_v1` and `summary_stamp_turns_v1`
     - the ledger row
   - Sets the readiness marker to **pending**, updating exactly one row or refusing.
   - A re-run after success is a no-op (NOTICE).
3. **The upstream downs, newest first**, each its own file and transaction:
   `20261208030000_operator_erase_unverified_receipts.down.sql`, then
   `20261208012000_work_group_evidence_bootstrap_activation.down.sql`, then
   `20261208011000_work_group_evidence_catch_up.down.sql` (all in `supabase/rollbacks/`).
4. **The H2 function boundary**, before the H2 migrator. The standard migrator (profile `global-default-revoke`) never
   rewrites `hoopdb_boundary.sessions_function_boundary()`, so after steps 2-3 it still carries the H3 allowlist (0007,
   011000 and 030000 functions). In event-trigger mode the H2 migrator then refuses `function_boundary_unproven`. Apply the
   **H2 tree's** boundary wrapper under the migrator lock (961996,1): `inspectReleaseBoundary` then
   `refreshReleaseBoundary` from `src/hoopdb/schema-release-boundary.ts` of the H2 release, as its release apply
   (`scripts/schema-release-database.ts`) does. After it, the boundary body equals pure H2 (pipeline-3 PG16:
   `ce11ddb6…`). Executable form, run from the H3 checkout:
   ```
   bun scripts/hoopdb-release-boundary.ts inspect --tree <H3 checkout> --expect-commit <H3 sha>   # record prosrc_sha256 (H3 body)
   bun scripts/hoopdb-release-boundary.ts refresh --tree <H2 checkout> --expect-commit b55656d16d06c3954015af6770aefb3232f249b9 \
     --from-prosrc-sha256 <the H3 body sha recorded above>
   ```
   `refresh` takes the migrator lock, refuses unless the current boundary is exactly the expected source body, and then
   applies the H2 tree's reviewed wrapper.
5. **The H2 image's migrator** (the normal migrate job of the H2 release). With the 0007 objects gone, its role check
   passes. It re-grants the runtime role `session_summaries` SELECT/INSERT/UPDATE/DELETE and marks readiness PASS at the
   H2 generation (`6d6890ec…`).
6. **Verify H2**, before any H2 image starts, with the full check (never the marker or boundary body alone):
   `bun scripts/hoopdb-release-boundary.ts verify --tree <H2 checkout> --expect-commit b55656d16d06c3954015af6770aefb3232f249b9 --expect-acl h2`.
   It checks the H2 tree's exact reviewed boundary, the marker PASS at the H2 generation, readiness for the H2 expected
   schema (ledger and objects) as the runtime role, and the runtime role's summary ACL. It confirms:
   - The marker is `pass` **at the H2 generation** (`6d6890ec…`). A `pending` marker, or a `pass` naming the H3
     generation, is NOT a verified H2: rerun steps 4-5.
   - `SELECT to_regclass('sessions.session_summaries_runtime')` is NULL.
   - `has_table_privilege('<runtime role>','sessions.session_summaries','INSERT')` is true.
   - No `ingest_erase_fence_summary_lock` / `_verdict_lock` trigger remains.
   - The ledger has no `96bulls:0007…` row and no 011000/012000/030000 rows.
   - The body of `hoopdb_boundary.sessions_function_boundary()` is EXACTLY the H2 tree's reviewed boundary. Use the H2
     tree's `verifyReleaseBoundary` (`src/hoopdb/schema-release-boundary.ts`), which checks the reviewed prosrc
     sha256. Pipeline-3's PG16 measured H2 `ce11ddb6…` against H3 `782d2cb8…`. In event-trigger mode, the H2 migrator
     itself refuses until this holds.
7. **H2 images back in** (Bob, Referee, then the rest), and scale writers up.

## Readiness marker: pending is not verified H2

| Marker | Meaning |
| --- | --- |
| `pass` at `96300ff9…` (H3), 0007 present | H3, before the rollback |
| `pending` at `96300ff9…` | The artifact ran (step 2). H2 is **not** verified yet. |
| `pending` at `6d6890ec…` | The H2 migrator is running or failed (step 5) |
| `pass` at `6d6890ec…` | **Verified H2** (step 6). Only now may H2 images start. |

The upstream down files do **not** touch the readiness marker. Only the 0007 artifact sets it to pending. Never treat
the marker alone as proof of the schema state during a rollback. Readiness checks the schema too, and fails closed (H3
`schema_pending`, H2 `validation_pending`) until step 5 passes.

## Recovery on partial completion

Every step is its own transaction: it either completes or changes nothing. The **sequence as a whole is NOT atomic**.
Between steps, the database sits in an intermediate state that no image is ready for: readiness fails closed, and
writers stay frozen. A lock timeout or refusal inside a step changes nothing for that step: fix the cause, then re-run
it. Resume from the first incomplete step.

| Observed state | Meaning | Action |
| --- | --- | --- |
| 0007 ledger row present, 7 objects present | Step 2 not done, timed out, or refused | Read the refusal. If 'roll forward only', abort (H3 stays). Otherwise re-check writers, then re-run step 2 |
| No 0007 row, no objects, marker pending, 030000 row present | Step 2 done, step 3 not started | Run step 3 |
| Some upstream rows removed | Step 3 partly done | Continue with the remaining downs, newest first |
| All four rows gone, boundary still H3 | Steps 2-3 done | Run step 4 (boundary), then step 5 |
| All four rows gone, boundary H2, marker pending | Steps 2-4 done, H2 not verified | Run step 5, then verify step 6 |
| All four rows gone, boundary H2, marker `pass` at `6d6890ec…` | Verified H2 | Step 7 |
| 0007 objects present without the ledger row, or a partial object set | Foreign or partial state | Stop. The artifact refuses. Manual review with the erase owner. |
| Any down refuses because the worker transition exists | The install already did pilot erases | Abort the rollback. Re-apply H3 (roll forward) with the H3 migrator. |

To **abandon** a rollback midway, or to return to H3 later: if step 4 already ran, the boundary is H2's, so first apply
the **H3 tree's** boundary wrapper:
`bun scripts/hoopdb-release-boundary.ts refresh --tree <H3 checkout> --expect-commit <H3 sha> --from-prosrc-sha256 <H2 body sha>`.
The standard migrator never rewrites the boundary, and in event-trigger mode the H3 migrator refuses
`function_boundary_unproven` on the H2 boundary. Then run the H3 image's migrator. It re-applies whatever is missing (0007
and any rolled-back upstream steps) and marks PASS at the H3 generation (`96300ff9…`). Verify with
`… verify --tree <H3 checkout> --expect-commit <H3 sha> --expect-acl h3` before any writer restarts. Every
restart-to-writers path, to H2 or to H3, runs the full `verify`.

## Evidence

- In-tree (synthetic PGlite, the real migrators of both trees), in `src/hoopdb/__tests__/migration-target.pglite.test.ts`:
  - "real tree (hosted, …): full-H2 rollback of 96bulls 0007 via the pinned H2 boundary wrapper and migrator…", run in
    BOTH boundary profiles (global-default-revoke and event-trigger):
    - the setup is a Supabase-shaped hosted DB: the reviewed boundary bootstrap, `bulls96_runtime`, an owner-scoped
      default revoke
    - the H2 install, then the H3 release (the H3 wrapper, then the H3 migrator)
    - the artifact, then the downs, then the pinned H2 wrapper and the original H2 migrator (main `b55656d1`, from a
      temporary worktree): catalog parity with a fresh pure-H2 reference, including `hoopdb_boundary` and event triggers
    - non-null exact H2 and H3 boundary bodies
    - in event-trigger mode, the H2 migrator refuses before the refresh
    - the reapply (the H3 wrapper, then the H3 migrator) equals the original H3
  - "… (recovery): abandon after the H2 boundary refresh committed…", in both profiles.
  - "the 0007 rollback artifact proves the whole path eligible first…": refusals with zero state change for a wrong
    checksum, a later 96bulls step, a later or intermediate (`20261208020000`) upstream step, a down checksum, a missing
    marker row, a selected worker transition, dependent views (on a 012000 table, a 030000-dropped column, the 0007
    view), a missing catch-up health table, and a partial object set.
- Real PG16: pipeline-3's disposable gate (main's H2 release tooling, concurrent writer quiescence, both profiles).
- `scripts/hoopdb-release-boundary.ts` needs a real Postgres connection (`pg`). It is exercised by the PG16 gate, not
  by the PGlite tests.
